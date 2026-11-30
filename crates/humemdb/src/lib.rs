//! HumemDB: an embedded database for agent memory, over one SQLite file.
//!
//! **Pre-release. Everything here is unstable and will change without notice**: the public API
//! is decided in [#19](https://github.com/humemai/humemdb/issues/19), and this is the minimal
//! base of [#21](https://github.com/humemai/humemdb/issues/21) that it builds on.
//!
//! A [`Database`] is one file, or one database in memory. A [`Connection`] runs SQL (SQLite's
//! dialect) with [`Connection::execute`] and [`Connection::query`], and Cypher with
//! [`Connection::cypher`], in the same transactions. HumemDB always runs its own bundled SQLite
//! (3.54.1), with FTS5 and `vec1` built in, so keyword and vector search never load an
//! extension. Cypher compiles with `humemdb-cypher` against the mapping read from the database
//! (inferred from its tables, or declared at open, plus the record of what HumemDB's schema
//! commands created), and compiled programs are cached per statement text and mapping version.
//!
//! ```
//! use humemdb::{Database, Value};
//!
//! let db = Database::open_in_memory()?;
//! let conn = db.connect()?;
//! conn.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)", &[])?;
//! conn.begin()?;
//! conn.execute("INSERT INTO person VALUES (?1, ?2)", &[1.into(), "Ada".into()])?;
//! // Cypher sees the transaction's own SQL writes
//! let rows = conn.cypher(
//!     "MATCH (p:person) WHERE p.id = $id RETURN p.name AS name",
//!     &[("id", 1.into())],
//! )?;
//! assert_eq!(rows.rows, vec![vec![Value::from("Ada")]]);
//! conn.rollback()?;
//! # Ok::<(), humemdb::Error>(())
//! ```

mod cache;
mod catalog;
mod error;
mod value;

use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use humemdb_cypher::resolve::{Notice, Type};
use humemdb_cypher::{Access, CheckedValue, Dialect, Program, REFUSAL_PREFIX, Step};
use rusqlite::types::ValueRef;

pub use cache::CacheStats;
use cache::{Cache, MappingVersion};
pub use error::Error;
pub use humemdb_cypher::mapping::Mapping;
pub use value::Value;

/// The crate name.
pub const NAME: &str = "humemdb";

/// The oldest SQLite HumemDB opens a file with: 3.51.3 fixed the WAL-reset bug that can corrupt
/// a database (`docs/research/concurrency-and-durability.md`, "Version floor"). The bundled
/// SQLite is newer; the check guards a build against another library.
pub const SQLITE_FLOOR: i32 = 3_051_003;

/// How long a connection waits for a lock held by another connection before it fails
/// (`docs/research/concurrency-and-durability.md`).
pub const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Settings of [`Database::open_with`]. Unstable.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Options {
    /// The most compiled programs kept (#131); 0 keeps none.
    pub cache_entries: usize,
    /// A mapping to use in place of the one inferred from the tables. The record of what
    /// HumemDB's schema commands created is still read from the database and added to it. Held
    /// by the handle only: storing the mapping in the file is not built yet.
    pub mapping: Option<Mapping>,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            cache_entries: 256,
            mapping: None,
        }
    }
}

impl Options {
    /// The defaults, with this declared mapping.
    pub fn with_mapping(mapping: Mapping) -> Options {
        Options {
            mapping: Some(mapping),
            ..Options::default()
        }
    }
}

/// The rows of a statement.
#[derive(Debug, Clone, PartialEq, Default)]
#[non_exhaustive]
pub struct Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    /// For Cypher: the labels, relationship types, and properties that the mapping does not
    /// have, which match nothing (as Neo4j notifies them).
    pub notices: Vec<String>,
}

/// One database: a file, or a database in memory that lives as long as this handle. Cheap to
/// clone and shared between threads; each thread opens its own [`Connection`].
#[derive(Clone)]
pub struct Database {
    shared: Arc<Shared>,
}

struct Shared {
    /// The file, or the `memdb` URI of a database in memory.
    target: String,
    path: Option<PathBuf>,
    /// A database in memory lives while a connection to it is open: this one.
    _keep: Option<Mutex<rusqlite::Connection>>,
    declared: Option<Mapping>,
    programs: Mutex<Cache>,
    mapping: Mutex<Option<(MappingVersion, Arc<Mapping>)>>,
}

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database")
            .field("target", &self.shared.target)
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn check_floor() -> Result<()> {
    if rusqlite::version_number() < SQLITE_FLOOR {
        return Err(Error::SqliteTooOld {
            version: rusqlite::version().to_owned(),
        });
    }
    Ok(())
}

impl Database {
    /// Open the file, creating it when it does not exist, in WAL mode with foreign keys on.
    pub fn open(path: impl AsRef<Path>) -> Result<Database> {
        Database::open_with(path, Options::default())
    }

    /// A new database in memory, gone when the last handle and connection to it close. Its
    /// journal stays in memory (no WAL).
    pub fn open_in_memory() -> Result<Database> {
        Database::open_in_memory_with(Options::default())
    }

    pub fn open_with(path: impl AsRef<Path>, options: Options) -> Result<Database> {
        check_floor()?;
        let path = path.as_ref().to_path_buf();
        let target = path
            .to_str()
            .ok_or_else(|| Error::Open(format!("{} is not UTF-8", path.display())))?
            .to_owned();
        let db = Database::new(target, Some(path), None, options);
        // set the file up once: WAL is kept in the file
        db.connect()?;
        Ok(db)
    }

    pub fn open_in_memory_with(options: Options) -> Result<Database> {
        check_floor()?;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        // a memdb database whose name starts with '/' is shared by the connections of this
        // process that open the same name, with SQLite's ordinary locking
        let target = format!(
            "file:/humemdb-{}-{}?vfs=memdb",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let keep = open_sqlite(&target, false)?;
        Ok(Database::new(target, None, Some(keep), options))
    }

    fn new(
        target: String,
        path: Option<PathBuf>,
        keep: Option<rusqlite::Connection>,
        options: Options,
    ) -> Database {
        Database {
            shared: Arc::new(Shared {
                target,
                path,
                _keep: keep.map(Mutex::new),
                declared: options.mapping,
                programs: Mutex::new(Cache::new(options.cache_entries)),
                mapping: Mutex::new(None),
            }),
        }
    }

    /// The file, or `None` in memory.
    pub fn path(&self) -> Option<&Path> {
        self.shared.path.as_deref()
    }

    /// A new connection, with `vec1` registered, foreign keys on, and a busy timeout of
    /// [`BUSY_TIMEOUT`].
    pub fn connect(&self) -> Result<Connection> {
        let conn = open_sqlite(&self.shared.target, self.shared.path.is_some())?;
        Ok(Connection {
            conn,
            shared: self.shared.clone(),
            txn_start: Cell::new(None),
        })
    }

    /// The counts of the program cache.
    pub fn cache_stats(&self) -> CacheStats {
        lock(&self.shared.programs).stats()
    }
}

#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
fn register_vec1(conn: &rusqlite::Connection) -> Result<()> {
    use std::ffi::{CStr, c_char, c_int, c_void};
    unsafe extern "C" {
        // ext/vec1/vec1.c, built by build.rs with VEC1_STATIC
        fn humemdb_vec1_init(
            db: *mut rusqlite::ffi::sqlite3,
            err: *mut *mut c_char,
            api: *const c_void,
        ) -> c_int;
    }
    let mut err: *mut c_char = std::ptr::null_mut();
    // SAFETY: the handle is open and owned by `conn` on this thread; with VEC1_STATIC the API
    // table is not read, and an error message is SQLite memory, freed here.
    let rc = unsafe { humemdb_vec1_init(conn.handle(), &mut err, std::ptr::null()) };
    if rc != rusqlite::ffi::SQLITE_OK {
        let message = if err.is_null() {
            format!("error code {rc}")
        } else {
            // SAFETY: SQLite wrote a NUL-terminated string
            let m = unsafe { CStr::from_ptr(err) }
                .to_string_lossy()
                .into_owned();
            unsafe { rusqlite::ffi::sqlite3_free(err.cast()) };
            m
        };
        return Err(Error::Open(format!("vec1 did not register: {message}")));
    }
    Ok(())
}

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
fn register_vec1(_conn: &rusqlite::Connection) -> Result<()> {
    Err(Error::Open("vec1 is not built for this target".into()))
}

fn open_sqlite(target: &str, file: bool) -> Result<rusqlite::Connection> {
    let conn = rusqlite::Connection::open(target)?;
    register_vec1(&conn)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.execute_batch("PRAGMA foreign_keys = ON")?;
    if file {
        let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::Open(format!(
                "{target}: the journal mode is {mode}, and HumemDB needs WAL"
            )));
        }
    }
    Ok(conn)
}

/// A connection: SQL and Cypher on one SQLite connection, in its transactions. Used from one
/// thread at a time.
pub struct Connection {
    conn: rusqlite::Connection,
    shared: Arc<Shared>,
    /// The mapping version when the open transaction started, when known. A program compiled
    /// in a transaction that has changed the schema is not cached: a rollback takes the change
    /// back, and the next change would reuse the same schema version.
    txn_start: Cell<Option<MappingVersion>>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("target", &self.shared.target)
            .field("in_transaction", &self.in_transaction())
            .finish_non_exhaustive()
    }
}

/// Whether a SQL text starts a transaction (`BEGIN`, `SAVEPOINT`).
fn starts_transaction(sql: &str) -> bool {
    let word: String = sql
        .trim_start()
        .chars()
        .take_while(char::is_ascii_alphabetic)
        .collect();
    word.eq_ignore_ascii_case("begin") || word.eq_ignore_ascii_case("savepoint")
}

impl Connection {
    /// Run one SQL statement that returns no rows; the number of rows it changed.
    pub fn execute(&self, sql: &str, params: &[Value]) -> Result<usize> {
        self.tracked(sql, || {
            Ok(self
                .conn
                .execute(sql, rusqlite::params_from_iter(params.iter()))?)
        })
    }

    /// Run SQL statements separated by semicolons, without parameters.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        self.tracked(sql, || Ok(self.conn.execute_batch(sql)?))
    }

    /// Run one SQL query; its rows as SQLite stored them.
    pub fn query(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        self.tracked(sql, || {
            let mut st = self.conn.prepare(sql)?;
            let columns: Vec<String> = st.column_names().map(str::to_owned).collect();
            let n = columns.len();
            let mut rows = st.query(rusqlite::params_from_iter(params.iter()))?;
            let mut out = Vec::new();
            while let Some(r) = rows.next()? {
                let mut row = Vec::with_capacity(n);
                for i in 0..n {
                    row.push(Value::from_sql(r.get_ref(i)?));
                }
                out.push(row);
            }
            Ok(Rows {
                columns,
                rows: out,
                notices: Vec::new(),
            })
        })
    }

    /// Start a transaction that SQL and Cypher share, taking the write lock at once
    /// (`BEGIN IMMEDIATE`).
    pub fn begin(&self) -> Result<()> {
        self.conn.execute_batch("BEGIN IMMEDIATE")?;
        self.txn_start.set(Some(self.mapping_version()?));
        Ok(())
    }

    pub fn commit(&self) -> Result<()> {
        self.conn.execute_batch("COMMIT")?;
        self.txn_start.set(None);
        Ok(())
    }

    /// Undo everything the transaction did, in SQL and in Cypher.
    pub fn rollback(&self) -> Result<()> {
        self.conn.execute_batch("ROLLBACK")?;
        self.txn_start.set(None);
        Ok(())
    }

    pub fn in_transaction(&self) -> bool {
        !self.conn.is_autocommit()
    }

    /// Run SQL and keep track of a transaction it starts, so that the program cache knows when
    /// the schema changed inside it.
    fn tracked<T>(&self, sql: &str, run: impl FnOnce() -> Result<T>) -> Result<T> {
        let was_auto = self.conn.is_autocommit();
        let before = if was_auto && starts_transaction(sql) {
            Some(self.mapping_version()?)
        } else {
            None
        };
        let out = run();
        if self.conn.is_autocommit() {
            self.txn_start.set(None);
        } else if was_auto {
            // started here: known when the text began it, else unknown (never cached)
            self.txn_start.set(before);
        }
        out
    }

    fn mapping_version(&self) -> Result<MappingVersion> {
        let schema: i64 = self
            .conn
            .prepare_cached("PRAGMA schema_version")?
            .query_row([], |r| r.get(0))?;
        let foreign_keys: bool = self
            .conn
            .prepare_cached("PRAGMA foreign_keys")?
            .query_row([], |r| r.get(0))?;
        Ok(MappingVersion {
            schema,
            foreign_keys,
        })
    }

    /// Run one Cypher statement, a read or a schema command, with its parameters by name.
    /// It compiles with `humemdb-cypher` against the mapping read from the database and runs
    /// on this connection, inside the open transaction if there is one, under a savepoint that
    /// a failure rolls back.
    pub fn cypher(&self, query: &str, params: &[(&str, Value)]) -> Result<Rows> {
        let was_auto = self.conn.is_autocommit();
        if was_auto {
            self.txn_start.set(None);
        }
        self.conn.execute_batch("SAVEPOINT humemdb_program")?;
        let out = self.compile_and_run(query, params, was_auto);
        let end = match &out {
            Ok(_) => self.conn.execute_batch("RELEASE humemdb_program"),
            Err(_) => self
                .conn
                .execute_batch("ROLLBACK TO humemdb_program; RELEASE humemdb_program"),
        };
        let rows = out?;
        end?;
        Ok(rows)
    }

    fn compile_and_run(
        &self,
        query: &str,
        params: &[(&str, Value)],
        was_auto: bool,
    ) -> Result<Rows> {
        // read inside the savepoint, so that the mapping and the program see one snapshot
        let version = self.mapping_version()?;
        let clean = was_auto || self.txn_start.get() == Some(version);
        let program = if clean {
            let cached = lock(&self.shared.programs).get(query, version);
            match cached {
                Some(p) => p,
                None => {
                    let p = Arc::new(self.compile(query, version, true)?);
                    lock(&self.shared.programs).insert(query, version, p.clone());
                    p
                }
            }
        } else {
            lock(&self.shared.programs).bypass();
            Arc::new(self.compile(query, version, false)?)
        };
        self.run(&program, params)
    }

    fn compile(&self, query: &str, version: MappingVersion, clean: bool) -> Result<Program> {
        let mapping = if clean {
            let held = lock(&self.shared.mapping)
                .as_ref()
                .filter(|(v, _)| *v == version)
                .map(|(_, m)| m.clone());
            match held {
                Some(m) => m,
                None => {
                    let m = Arc::new(catalog::mapping(&self.conn, self.shared.declared.as_ref())?);
                    *lock(&self.shared.mapping) = Some((version, m.clone()));
                    m
                }
            }
        } else {
            Arc::new(catalog::mapping(&self.conn, self.shared.declared.as_ref())?)
        };
        Ok(humemdb_cypher::compile(
            query,
            &mapping,
            Dialect::Sqlite,
            &humemdb_cypher::Options::default(),
        )?)
    }

    /// Run a program as `humemdb_cypher::Step` asks of a runner: the parameter checks first,
    /// then the steps in order; a check that returns a row stops it with that row's error.
    fn run(&self, program: &Program, params: &[(&str, Value)]) -> Result<Rows> {
        let value = |name: &str| params.iter().find(|(n, _)| *n == name).map(|(_, v)| v);
        for p in &program.parameters {
            let Some(v) = value(&p.name) else {
                return Err(Error::ParameterMissing(p.name.clone()));
            };
            if let Some(check) = &p.check {
                let value = match v {
                    Value::Integer(i) => CheckedValue::Integer(*i),
                    Value::Null => CheckedValue::Null,
                    _ => CheckedValue::Other,
                };
                if let Some((code, message)) = check.violation(&p.name, value) {
                    return Err(Error::Statement {
                        code: code.to_owned(),
                        message,
                    });
                }
            }
        }
        let binds = |binds: &[humemdb_cypher::plan::Bind]| -> Vec<rusqlite::types::Value> {
            binds
                .iter()
                .map(|b| {
                    let v = value(&b.parameter).unwrap_or(&Value::Null);
                    if b.json {
                        rusqlite::types::Value::Text(v.to_json().to_string())
                    } else {
                        sql_value(v)
                    }
                })
                .collect()
        };
        let mut rows = Vec::new();
        for step in &program.steps {
            match step {
                Step::Check { sql, binds: b } => {
                    let mut st = self.conn.prepare_cached(sql)?;
                    let mut found = st.query(rusqlite::params_from_iter(binds(b)))?;
                    if let Some(r) = found.next()? {
                        let code: String = r.get(0)?;
                        let message: String = r.get(1)?;
                        return Err(match code.strip_prefix(REFUSAL_PREFIX) {
                            Some(feature) => Error::Refused {
                                feature: feature.to_owned(),
                                fix: message,
                            },
                            None => Error::Statement { code, message },
                        });
                    }
                }
                Step::Execute { sql, binds: b } => {
                    let done = if b.is_empty() {
                        self.conn.execute_batch(sql)
                    } else {
                        self.conn
                            .execute(sql, rusqlite::params_from_iter(binds(b)))
                            .map(drop)
                    };
                    if let Err(e) = done {
                        return Err(schema_error(e, program.access));
                    }
                }
                Step::Query { sql, binds: b } => {
                    let mut st = self.conn.prepare_cached(sql)?;
                    let mut found = st.query(rusqlite::params_from_iter(binds(b)))?;
                    while let Some(r) = found.next()? {
                        let mut row = Vec::with_capacity(program.columns.len());
                        for (i, c) in program.columns.iter().enumerate() {
                            row.push(decode(r.get_ref(i)?, &c.ty));
                        }
                        rows.push(row);
                    }
                }
                other => {
                    return Err(Error::Program(format!(
                        "a step this version cannot run: {other:?}"
                    )));
                }
            }
        }
        Ok(Rows {
            columns: program.columns.iter().map(|c| c.name.clone()).collect(),
            rows,
            notices: program.notes.iter().map(notice).collect(),
        })
    }

    /// The counts of the program cache of the database.
    pub fn cache_stats(&self) -> CacheStats {
        lock(&self.shared.programs).stats()
    }
}

/// A unique index over values that repeat is where Neo4j raises `ConstraintCreationFailed`.
fn schema_error(e: rusqlite::Error, access: Access) -> Error {
    let unique = matches!(&e, rusqlite::Error::SqliteFailure(f, _)
        if f.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE);
    if unique && access == Access::Schema {
        return Error::Statement {
            code: "Neo.ClientError.Schema.ConstraintCreationFailed".into(),
            message: e.to_string(),
        };
    }
    Error::Sqlite(e)
}

fn sql_value(v: &Value) -> rusqlite::types::Value {
    use rusqlite::types::Value as S;
    match v {
        Value::Null => S::Null,
        Value::Boolean(b) => S::Integer(i64::from(*b)),
        Value::Integer(i) => S::Integer(*i),
        Value::Real(f) => S::Real(*f),
        Value::Text(s) => S::Text(s.clone()),
        Value::Blob(b) => S::Blob(b.clone()),
        Value::List(_) | Value::Map(_) => S::Text(v.to_json().to_string()),
    }
}

/// A value of a Cypher result column, read with the column's type: booleans from 0 and 1, and
/// lists, maps, nodes, and relationships parsed from their JSON text.
fn decode(v: ValueRef<'_>, ty: &Type) -> Value {
    match v {
        ValueRef::Integer(i) if *ty == Type::Boolean => Value::Boolean(i != 0),
        ValueRef::Text(t) if ty.is_json() => match serde_json::from_slice(t) {
            Ok(j) => Value::from_json(j),
            Err(_) => Value::from_sql(v),
        },
        v => Value::from_sql(v),
    }
}

fn notice(n: &Notice) -> String {
    match n {
        Notice::UnknownLabel(l) => format!("the label {l} is not in the mapping"),
        Notice::UnknownRelationshipType(t) => {
            format!("the relationship type {t} is not in the mapping")
        }
        Notice::UnknownProperty { variable, property } => {
            format!("the property {property} of {variable} is not in the mapping")
        }
    }
}
