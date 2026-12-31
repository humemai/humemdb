//! The Python binding of HumemDB: the extension module `humemdb._humemdb`, which
//! `python/humemdb/__init__.py` re-exports as `humemdb`. Early release and unstable (#19).
//!
//! `humemdb.connect(path)` returns a [`Connection`], a thin handle on the one shared
//! [`humemdb::Database`] of that file in this process. SQL follows PEP 249 (`execute`,
//! cursors, `qmark` parameters) in SQLite's autocommit; `with conn.transaction():` runs a block
//! in one transaction on the writer ([`humemdb::OwnedTransaction`]); `cypher()` returns a
//! [`Result`] of [`Record`]s with the accessors of the Neo4j driver. Every engine call runs with
//! the interpreter lock released, and values are built in Rust: dates and datetimes of Cypher
//! columns (and the `{"$date": ...}` tags inside maps) become `datetime.date` and
//! `datetime.datetime`. A cursor and a Cypher result also leave as Arrow through
//! `__arrow_c_stream__` (see [`arrow`] for the column types).

mod arrow;
mod arrow_in;

use std::collections::BTreeMap;
use std::ffi::CString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use humemdb::{
    CellRef, Database, Durability, FileId, Options, OwnedTransaction, Row, Rows, Type, Value,
};
use pyo3::PyTypeInfo;
use pyo3::exceptions::{
    PyException, PyImportError, PyIndexError, PyKeyError, PyKeyboardInterrupt, PyTypeError,
    PyUserWarning, PyValueError,
};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyCapsule, PyDict, PyFloat, PyInt, PyIterator, PyList, PyMapping,
    PyString, PyTuple, PyType,
};

pyo3::create_exception!(
    humemdb,
    Warning,
    PyException,
    "PEP 249: an important warning."
);
pyo3::create_exception!(
    humemdb,
    Error,
    PyException,
    "PEP 249: the base of every error."
);
pyo3::create_exception!(
    humemdb,
    InterfaceError,
    Error,
    "The interface, not the database."
);
pyo3::create_exception!(humemdb, DatabaseError, Error, "An error of the database.");
pyo3::create_exception!(
    humemdb,
    DataError,
    DatabaseError,
    "A value is wrong or too big."
);
pyo3::create_exception!(
    humemdb,
    OperationalError,
    DatabaseError,
    "Busy, I/O, or opening."
);
pyo3::create_exception!(
    humemdb,
    IntegrityError,
    DatabaseError,
    "A constraint failed."
);
pyo3::create_exception!(
    humemdb,
    InternalError,
    DatabaseError,
    "HumemDB or SQLite failed."
);
pyo3::create_exception!(
    humemdb,
    ProgrammingError,
    DatabaseError,
    "Wrong statement or use."
);
pyo3::create_exception!(
    humemdb,
    NotSupportedError,
    DatabaseError,
    "Not supported yet."
);

/// How many instructions of a statement SQLite runs between two looks at the signals (#161). A
/// look is a clock reading and, at most every [`SIGNAL_GAP`], a brief attach to the interpreter.
const SIGNAL_EVERY: i32 = 10_000;

/// The least time between two attaches to the interpreter to look for a signal while a statement
/// runs: often enough to stop a query within 100 ms of Ctrl-C, rarely enough that another Python
/// thread loses almost none of its time.
const SIGNAL_GAP: std::time::Duration = std::time::Duration::from_millis(10);

thread_local! {
    /// When this thread last looked for a signal while a statement ran.
    static LAST_LOOK: std::cell::Cell<Option<std::time::Instant>> = const { std::cell::Cell::new(None) };
    /// Whether this thread is the interpreter's main thread, the only one that sees signals, read
    /// once per thread and process (a forked child keeps the thread, not the process id).
    static IS_MAIN: std::cell::Cell<Option<(u32, bool)>> = const { std::cell::Cell::new(None) };
    /// The exception of a signal that stopped the statement of this thread, for its call to raise.
    static SIGNAL: std::cell::RefCell<Option<PyErr>> = const { std::cell::RefCell::new(None) };
}

/// SQLite calls this every [`SIGNAL_EVERY`] instructions of a statement, on the thread that runs
/// it, without the interpreter lock. It looks for a signal at most every [`SIGNAL_GAP`]: the
/// handler of Python's `signal` module runs on the main thread only, and `KeyboardInterrupt` is
/// what it raises for Ctrl-C. True stops the statement.
fn signal_check() -> bool {
    // a worker thread can never see a signal: it does not attach to the interpreter at all
    let pid = std::process::id();
    let main = IS_MAIN.with(|m| match m.get() {
        Some((p, main)) if p == pid => main,
        _ => {
            let main = Python::try_attach(|py| -> PyResult<bool> {
                let thread = py.import("_thread")?;
                let current: u64 = thread.call_method0("get_ident")?.extract()?;
                // before Python 3.13 the interpreter names no main thread: look on every thread, as
                // before this check existed
                let Ok(f) = thread.getattr("_get_main_thread_ident") else {
                    return Ok(true);
                };
                let main: u64 = f.call0()?.extract()?;
                Ok(current == main)
            })
            .and_then(Result::ok)
            .unwrap_or(true);
            m.set(Some((pid, main)));
            main
        }
    });
    if !main {
        return false;
    }
    let now = std::time::Instant::now();
    let due = LAST_LOOK.with(|last| match last.get() {
        Some(t) if now.duration_since(t) < SIGNAL_GAP => false,
        _ => {
            last.set(Some(now));
            true
        }
    });
    if !due {
        return false;
    }
    let seen = Python::try_attach(|py| py.check_signals().err());
    match seen.flatten() {
        Some(e) => {
            SIGNAL.with(|s| *s.borrow_mut() = Some(e));
            true
        }
        None => false,
    }
}

/// The exception of a signal that stopped a statement of this thread, once.
fn take_signal() -> Option<PyErr> {
    SIGNAL.with(|s| s.borrow_mut().take())
}

/// Why `connect` refuses.
enum ConnectError {
    Db(humemdb::Error),
    Options(String),
    Forked(String),
}

/// What `connect` says of a file that was open when the process was forked.
const FORKED_FILE: &str = "{} was open when this process was forked from its parent: ";

/// The advice that ends [`FORKED_FILE`].
const FORKED_FIX: &str = "close \
    every connection before os.fork() and let the statements and transactions on the file end, \
    or start the child with the `spawn` start method \
    (multiprocessing.set_start_method(\"spawn\")); a child can open another file, or :memory:";

/// The `os.fork()` calls this process has seen in a child: a handle opened before one refuses
/// to run, since SQLite connections must not cross a fork.
static FORKS: AtomicU64 = AtomicU64::new(0);

/// The open databases of this process by file, so that connecting twice to one file shares one
/// `Database` (one writer).
struct Registry {
    /// One entry per file name. The map is locked only to find or add an entry, never while a
    /// file opens: the open holds the entry of its own name, so that two threads do not open
    /// two databases on one file and one slow open delays no other file.
    files: Mutex<BTreeMap<PathBuf, Arc<Entry>>>,
    /// The files that were open in the parent when this process was forked (by name, and by
    /// identity when it was known): a child must not open them again.
    inherited: Vec<(PathBuf, Option<FileId>)>,
    /// The registry of a child of `os.fork()`. The fork may copy `files` locked by a thread that
    /// was inside `connect()` and that the child does not have, so a child never locks it and
    /// takes a registry of its own (#201). Only the child's fork handler ([`fork`]) sets this, while the
    /// child has one thread, so no fork copies it half set.
    child: OnceLock<Box<Registry>>,
}

/// The database that is open under one file name, if any.
#[derive(Default)]
struct Entry {
    opened: Mutex<Weak<Opened>>,
    /// The databases opened under this name that may still have connections, which can be long
    /// after the last `Connection` let go of them (#880): the identity of each one's file, and
    /// the tag that the database holds until its connections are closed.
    held: Mutex<Vec<(Option<FileId>, Weak<()>)>>,
}

impl Entry {
    /// Keep the file of a database just opened listed until its connections are closed.
    fn keep(&self, db: &Database, file: Option<FileId>) {
        let tag = Arc::new(());
        let mut held = lock(&self.held);
        held.retain(|(_, t)| t.strong_count() > 0);
        held.push((file, Arc::downgrade(&tag)));
        db.keep_until_closed(tag);
    }

    /// Whether a database opened under this name still has connections.
    fn is_held(&self) -> bool {
        self.held
            .try_lock()
            .map_or(true, |h| h.iter().any(|(_, t)| t.strong_count() > 0))
    }
}

impl Registry {
    const fn new() -> Registry {
        Registry {
            files: Mutex::new(BTreeMap::new()),
            inherited: Vec::new(),
            child: OnceLock::new(),
        }
    }

    /// The registry of this process: the last of the chain.
    fn current() -> &'static Registry {
        let mut r = &OPEN;
        while let Some(child) = r.child.get() {
            r = child;
        }
        r
    }
}

static OPEN: Registry = Registry::new();

static DATE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DATETIME: PyOnceLock<Py<PyType>> = PyOnceLock::new();

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A `Database` and the options it was opened with.
struct Opened {
    db: Database,
    /// The file's identity (device and inode, or the platform's equivalent) when it was opened.
    file: Option<FileId>,
    readers: usize,
    cache_entries: usize,
    durability: Durability,
    open_graph: bool,
    duckdb: bool,
    restricted: bool,
    duckdb_memory: Option<u64>,
    search_oversampling: Option<u32>,
}

/// What `humemdb.limits` returns: the limits hold on this thread inside its `with` block.
#[pyclass(unsendable, module = "humemdb")]
struct Limits {
    limits: humemdb::Limits,
    scopes: Vec<humemdb::LimitsScope>,
}

#[pymethods]
impl Limits {
    fn __enter__(mut slf: PyRefMut<'_, Self>) -> PyRefMut<'_, Self> {
        let scope = slf.limits.enter();
        slf.scopes.push(scope);
        slf
    }

    #[pyo3(signature = (*_exc))]
    fn __exit__(&mut self, _exc: &Bound<'_, PyTuple>) {
        self.scopes.pop();
    }
}

/// Limits for the calls made inside `with humemdb.limits(...):`, on this thread (added in
/// 0.9.0). `timeout` is in seconds, counted from entering the block: it covers the wait for the
/// writer and for a free reader, and stops SQLite and DuckDB with `OperationalError`, code
/// `timeout`; a write it stops is rolled back whole. `max_rows` and `max_bytes` cut each result
/// (texts and blobs by their length, 8 bytes for each other value) and set `truncated` on it: a
/// read stops there, a statement that writes runs to its end.
#[pyfunction]
#[pyo3(signature = (*, timeout=None, max_rows=None, max_bytes=None))]
fn limits(
    timeout: Option<f64>,
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
) -> PyResult<Limits> {
    let mut limits = humemdb::Limits::default();
    limits.time = timeout
        .map(|s| {
            std::time::Duration::try_from_secs_f64(s).map_err(|_| {
                advised::<ProgrammingError>(
                    format!("timeout={s}: "),
                    "pass a number of seconds, 0 or more",
                )
            })
        })
        .transpose()?;
    limits.rows = max_rows;
    limits.bytes = max_bytes;
    Ok(Limits {
        limits,
        scopes: Vec::new(),
    })
}

/// An exception of the package's own: `before`, followed by its advice `fix`.
fn advised<E: PyTypeInfo>(before: impl Into<String>, fix: &str) -> PyErr {
    let message = humemdb::Message::with_fix(before, fix);
    let err = PyErr::new::<E, _>(message.to_string());
    // best effort, as in `error`
    Python::attach(|py| {
        let _ = err.value(py).setattr("fix", fix);
    });
    err
}

/// The refusal of a call that a transaction block does not take.
fn run_outside(call: &str) -> humemdb::Error {
    humemdb::Error::Misuse(humemdb::Message::with_fix(
        format!("{call} cannot run inside a transaction block: "),
        "run it outside",
    ))
}

/// The advice that ends the refusal of other options.
const OPTIONS_FIX: &str = "leave the options out, pass the same ones, \
                     or close its connections first";

/// What to do about several statements in one call.
const SCRIPT_FIX: &str = "run a script with executescript()";

/// What to do when another process holds the file.
const SHARE_FIX: &str = "another process is writing to the file: send the statement again, or let \
    `humemdb serve FILE` own the file and connect to its URL, so that several programs share it";

/// The error of a Rust call, as the PEP 249 exception that fits it. Every one carries the
/// engine's stable `code` and, where there is advice, `fix`; a statement error of Cypher also
/// carries Neo4j's code as `neo4j_code`.
fn error(py: Python<'_>, e: humemdb::Error) -> PyErr {
    use humemdb::Error as E;
    let message = for_python(e.to_string());
    let code = e.code();
    let fix = match &e {
        E::Sqlite(rusqlite::Error::MultipleStatement) => Some(SCRIPT_FIX.to_owned()),
        // the writers of one process share one `Database`: another process holds the file
        E::Sqlite(rusqlite::Error::SqliteFailure(f, _))
            if f.code == rusqlite::ErrorCode::DatabaseBusy =>
        {
            Some(SHARE_FIX.to_owned())
        }
        e => e.fix().map(|fix| for_python(fix.to_owned())),
    };
    let neo4j_code = match &e {
        // not the codes HumemDB makes up for its own failures, which are not Neo4j's
        E::Statement { code, .. } if code.starts_with("Neo.") => Some(code.clone()),
        E::ParameterMissing(_) => Some("Neo.ClientError.Statement.ParameterMissing".to_owned()),
        _ => None,
    };
    let err = match &e {
        E::Sqlite(s) => sqlite_error(s, message),
        E::Cypher(_) | E::ParameterMissing(_) | E::Misuse(_) | E::ReadOnly(_) | E::Forbidden(_) => {
            ProgrammingError::new_err(message)
        }
        E::Refused { .. } => NotSupportedError::new_err(message),
        E::Statement { code, .. } if code.contains(".Schema.Constraint") => {
            IntegrityError::new_err(message)
        }
        E::Statement { code, .. }
            if ["TypeError", "ArgumentError", "ArithmeticError"]
                .iter()
                .any(|k| code.ends_with(k)) =>
        {
            DataError::new_err(message)
        }
        E::Statement { .. } => ProgrammingError::new_err(message),
        // a result of more than 4 GiB of text (#331): the fix is in the message
        E::ResultTooLarge(_) => DataError::new_err(message),
        // a file or a row of it that an import cannot take (#751)
        E::Data(_) => DataError::new_err(message),
        // a block whose transaction SQLite rolled back by itself (#175)
        // and a wait for the writer that a block held for too long
        E::Open(_) | E::SqliteTooOld { .. } | E::Rollback(_) | E::Busy(_) | E::Timeout(_) => {
            OperationalError::new_err(message)
        }
        E::Program(_) => InternalError::new_err(message),
        _ => DatabaseError::new_err(message),
    };
    // best effort: the exception is still right without the attributes
    let value = err.value(py);
    let _ = value.setattr("code", code);
    if let Some(fix) = fix {
        let _ = value.setattr("fix", fix);
    }
    if let Some(neo4j_code) = neo4j_code {
        let _ = value.setattr("neo4j_code", neo4j_code);
    }
    err
}

/// SQLite's result codes as Python's `sqlite3` maps them, and `rusqlite`'s own errors.
fn sqlite_error(e: &rusqlite::Error, message: String) -> PyErr {
    use rusqlite::ffi;
    match e {
        rusqlite::Error::SqliteFailure(f, _) | rusqlite::Error::SqlInputError { error: f, .. } => {
            match f.extended_code.get() & 0xff {
                ffi::SQLITE_INTERNAL | ffi::SQLITE_NOTFOUND => InternalError::new_err(message),
                ffi::SQLITE_CORRUPT | ffi::SQLITE_NOTADB => DatabaseError::new_err(message),
                ffi::SQLITE_TOOBIG => DataError::new_err(message),
                ffi::SQLITE_CONSTRAINT | ffi::SQLITE_MISMATCH => IntegrityError::new_err(message),
                ffi::SQLITE_MISUSE | ffi::SQLITE_RANGE => InterfaceError::new_err(message),
                _ => OperationalError::new_err(message),
            }
        }
        rusqlite::Error::MultipleStatement => ProgrammingError::new_err(format!(
            "you can only execute one statement at a time: {SCRIPT_FIX}"
        )),
        rusqlite::Error::InvalidParameterCount(..)
        | rusqlite::Error::InvalidParameterName(_)
        | rusqlite::Error::ExecuteReturnedResults
        | rusqlite::Error::InvalidQuery => ProgrammingError::new_err(message),
        _ => DatabaseError::new_err(message),
    }
}

fn closed() -> PyErr {
    ProgrammingError::new_err("cannot operate on a closed connection")
}

/// The file's key in [`OPEN`], the same before and after the file is created (#173): the
/// canonical path of its directory and its name, with each symlink of the name followed, also
/// to a target that does not exist yet, as SQLite follows them when it opens the file.
fn key(path: &Path) -> PathBuf {
    let mut p = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    // SQLite gives up after 100 links (SQLITE_MAX_SYMLINK), and so does this
    for _ in 0..100 {
        let (Some(dir), Some(name)) = (p.parent(), p.file_name()) else {
            return p;
        };
        let dir = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        let full = dir.join(name);
        match std::fs::read_link(&full) {
            // a relative target is relative to the link's directory
            Ok(target) => p = dir.join(target),
            Err(_) => return full,
        }
    }
    p
}

/// The refusal of a read that never writes in a block that can.
fn read_in_write_block() -> humemdb::Error {
    humemdb::Error::Misuse(humemdb::Message::with_fix(
        "read() and read_cypher() are not taken in a transaction that can write: ",
        "use execute() or cypher() there, or end it, or use `conn.transaction(read_only=True)`",
    ))
}

/// What a statement runs on: the shared `Database` (each call its own transaction), or the
/// connection's open transaction block.
enum Target<'a> {
    Db(&'a Database),
    Tx(&'a OwnedTransaction),
}

impl Target<'_> {
    fn query(&self, sql: &str, params: &[Value]) -> humemdb::Result<Rows> {
        match self {
            Target::Db(db) => db.query(sql, params),
            Target::Tx(tx) => tx.query(sql, params),
        }
    }

    /// A query that can never write. A block that can write is not a place for one: its
    /// connection is the writer's.
    fn read(&self, sql: &str, params: &[Value]) -> humemdb::Result<Rows> {
        match self {
            Target::Db(db) => db.read(sql, params),
            Target::Tx(tx) if tx.is_read_only() => tx.query(sql, params),
            Target::Tx(_) => Err(read_in_write_block()),
        }
    }

    fn read_cypher(&self, query: &str, params: &[(&str, Value)]) -> humemdb::Result<Rows> {
        match self {
            Target::Db(db) => db.read_cypher(query, params),
            Target::Tx(tx) if tx.is_read_only() => tx.cypher(query, params),
            Target::Tx(_) => Err(read_in_write_block()),
        }
    }

    fn declared_types(&self, sql: &str) -> humemdb::Result<Vec<Option<String>>> {
        match self {
            Target::Db(db) => db.declared_types(sql),
            // the types are a help for Arrow: an earlier statement that a read-only block does
            // not take, or whose table its state lacks, is exported without them
            Target::Tx(tx) => match tx.declared_types(sql) {
                Err(_) if tx.is_read_only() => Ok(Vec::new()),
                types => types,
            },
        }
    }
}

/// The error of a call that ran in a block, when the block ended while it ran.
fn ended_block() -> humemdb::Error {
    humemdb::Error::Rollback("the transaction block ended while executemany ran".into())
}

/// What failed before the engine ran.
enum Refusal {
    Closed,
    Nested,
    NoBlock,
    /// A call of `executemany` with chunks runs in the block.
    Busy(&'static str),
}

impl Refusal {
    fn into_err(self) -> PyErr {
        match self {
            Refusal::Closed => closed(),
            Refusal::Nested => advised::<ProgrammingError>(
                "a transaction is already open on this connection: ",
                "end it first, with COMMIT or \
                 ROLLBACK or at the end of its `with` block, since transactions do not nest",
            ),
            Refusal::NoBlock => {
                ProgrammingError::new_err("no transaction block is open on this connection")
            }
            Refusal::Busy(why) => ProgrammingError::new_err(why),
        }
    }
}

struct State {
    /// `None` once closed.
    opened: Option<Arc<Opened>>,
    /// The open `with conn.transaction():` block.
    tx: Option<OwnedTransaction>,
    /// A call of `executemany` with chunks runs in the block: its savepoint must not cross
    /// another call's, and the block must not end under it.
    call: bool,
    /// The open transaction was begun by `execute("BEGIN")` and ends with `COMMIT` or
    /// `ROLLBACK`, `commit()` or `rollback()`: not by `with conn.transaction():`, which ends
    /// with its block.
    manual: bool,
}

/// A connection: a thin handle on the shared database of its file. Statements outside a block
/// run in autocommit; inside `with conn.transaction():` they run in the block's transaction,
/// whichever thread runs them.
#[pyclass(frozen, module = "humemdb")]
struct Connection {
    state: Mutex<State>,
    forks: u64,
}

impl Drop for Connection {
    fn drop(&mut self) {
        let st = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
        if self.forks != FORKS.load(Ordering::Relaxed) {
            // in a child after fork: closing the parent's SQLite connections here could
            // checkpoint and remove the WAL the parent still uses, so they are leaked
            std::mem::forget(st.tx.take());
            std::mem::forget(st.opened.take());
            return;
        }
        let held = (st.tx.take(), st.opened.take());
        if held.0.is_none() && held.1.is_none() {
            return;
        }
        // A collected object is dropped with the interpreter lock held, and the ROLLBACK and
        // the close of the last handle (which may checkpoint the WAL) can take long: release it
        // (#201). The block ends before the database closes. When the interpreter is shutting
        // down and cannot be attached to, `try_attach` drops the closure, and `held` with it.
        let _ = Python::try_attach(|py| py.detach(move || drop(held)));
    }
}

thread_local! {
    /// The connections whose blocks an `import_arrow` of this thread runs in, holding their
    /// locks while the streams' own code runs (a stream may import into another connection).
    static IMPORTING: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Marks a connection as [`IMPORTING`] until it is dropped.
struct Importing;

impl Importing {
    fn of(conn: &Connection) -> Importing {
        IMPORTING.with_borrow_mut(|c| c.push(std::ptr::from_ref(conn) as usize));
        Importing
    }
}

impl Drop for Importing {
    fn drop(&mut self) {
        IMPORTING.with_borrow_mut(Vec::pop);
    }
}

impl Connection {
    /// Whether this call comes from the stream that the connection is importing in its block,
    /// which would wait for ever for the lock that the import holds. Other threads wait for it,
    /// as for any long statement of the block.
    fn importing(&self) -> bool {
        IMPORTING.with_borrow(|c| c.contains(&(std::ptr::from_ref(self) as usize)))
    }

    /// What every use of the connection checks first.
    fn check_fork(&self) -> PyResult<()> {
        if self.importing() {
            return Err(advised::<ProgrammingError>(
                "the stream that import_arrow reads cannot use the connection inside its \
                 transaction block: ",
                "read what it needs before the import",
            ));
        }
        if self.forks != FORKS.load(Ordering::Relaxed) {
            return Err(advised::<InterfaceError>(
                "this connection was opened before os.fork() and cannot be used in the child: ",
                "close \
                 every connection before os.fork(), or start the child with the `spawn` start \
                 method (multiprocessing.set_start_method(\"spawn\")); a child can open \
                 another file, or :memory:",
            ));
        }
        Ok(())
    }

    fn run_cypher(
        &self,
        py: Python<'_>,
        query: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        vectors: &str,
        kwparameters: Option<&Bound<'_, PyDict>>,
        read: bool,
    ) -> PyResult<CypherResult> {
        // checked before the statement runs, so that a write is never done and then refused
        let numpy = match vectors {
            "list" => false,
            "numpy" => {
                PyModule::import(py, "numpy").map_err(|_| {
                    advised::<ProgrammingError>(
                        "vectors=\"numpy\" needs NumPy, which is not installed: ",
                        "run `uv add numpy`, or read the vectors as lists with vectors=\"list\"",
                    )
                })?;
                true
            }
            other => {
                return Err(advised::<ProgrammingError>(
                    format!("vectors is \"list\" or \"numpy\", not {other:?}: "),
                    "write vectors=\"numpy\" for float32 arrays, or leave it out for lists",
                ));
            }
        };
        let mut pairs = named_parameters(parameters, kwparameters)?;
        let params = borrowed_parameters(&mut pairs)?;
        let rows = self.run(py, |t| match (read, t) {
            (true, t) => t.read_cypher(query, &params),
            (false, Target::Db(db)) => db.cypher(query, &params),
            (false, Target::Tx(tx)) => tx.cypher(query, &params),
        })?;
        Ok(CypherResult::from_rows(rows, numpy))
    }

    /// Run `f` on the block's transaction or on the database, with the interpreter lock
    /// released.
    fn run<T: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(Target<'_>) -> humemdb::Result<T> + Send,
    ) -> PyResult<T> {
        self.check_fork()?;
        let out = py.detach(|| -> Result<humemdb::Result<T>, Refusal> {
            let st = lock(&self.state);
            if let Some(tx) = &st.tx {
                return Ok(f(Target::Tx(tx)));
            }
            let db = st.opened.as_ref().ok_or(Refusal::Closed)?.db.clone();
            drop(st);
            Ok(f(Target::Db(&db)))
        });
        // Ctrl-C seen while the statement ran: that is what the call raises, whatever SQLite says
        if let Some(signal) = take_signal() {
            return Err(signal);
        }
        match out {
            Ok(done) => done.map_err(|e| error(py, e)),
            Err(refusal) => Err(Refusal::into_err(refusal)),
        }
    }

    /// A call of `executemany` whose rows are all in `batch`: all or nothing. Outside a block it
    /// is a transaction of its own; inside one, a savepoint that a failure rolls back, so that
    /// the block's earlier writes stay.
    fn run_many_whole(&self, py: Python<'_>, sql: &str, batch: &[Vec<Value>]) -> PyResult<Changed> {
        self.run(py, |t| match t {
            Target::Tx(tx) => {
                tx.begin_call()?;
                let out = tx.query_many(sql, batch);
                tx.end_call(out.is_ok())?;
                out
            }
            Target::Db(db) => {
                let tx = db.begin()?;
                let out = tx.query_many(sql, batch)?;
                tx.commit()?;
                Ok(out)
            }
        })
    }

    /// A call of `executemany` with more rows than one chunk, all or nothing: `first` is the
    /// first chunk, the rest comes from `rows` one chunk at a time, so that memory does not grow
    /// with the number of rows. The writer is held from the first chunk to the end, also while
    /// `rows` runs Python code. That code runs with no lock of this connection held and with the
    /// interpreter lock held only by itself: it may use the connection. A read sees the last
    /// commit (the call's own rows too, inside a block); a write waits for the writer, which this
    /// call holds, so outside a block it fails after the wait of any other writer, and inside a
    /// block it joins the block.
    fn run_many_chunked(
        &self,
        py: Python<'_>,
        sql: &str,
        first: Vec<Vec<Value>>,
        rows: &mut Bound<'_, PyIterator>,
    ) -> PyResult<Changed> {
        self.check_fork()?;
        // outside a block this call owns a transaction, kept here and not in the state, so that
        // other statements on the connection keep their own meaning
        let own = match self.begin_call(py)? {
            Some(tx) => Some(tx),
            None => {
                self.claim_block(py)?;
                let began = self.run(py, |t| match t {
                    Target::Tx(tx) => tx.begin_call(),
                    Target::Db(_) => Err(ended_block()),
                });
                if let Err(e) = began {
                    py.detach(|| lock(&self.state).call = false);
                    return Err(e);
                }
                None
            }
        };
        let mut own = own;
        let mut total: Changed = (None, None);
        let mut chunk = first;
        let mut more = true;
        let outcome = loop {
            let step = match own.take() {
                Some(tx) => {
                    let (tx, step) = self.chunk_in(py, tx, sql, &chunk);
                    own = Some(tx);
                    step
                }
                None => self.run(py, |t| match t {
                    Target::Tx(tx) => tx.query_many(sql, &chunk),
                    Target::Db(_) => Err(ended_block()),
                }),
            };
            match step {
                Ok((c, l)) => {
                    total.0 = match (total.0, c) {
                        (t, None) => t,
                        (t, Some(c)) => Some(t.unwrap_or(0) + c),
                    };
                    total.1 = l.or(total.1);
                }
                Err(e) => break Err(e),
            }
            if !more {
                break Ok(total);
            }
            // a Ctrl-C that arrived while no code of the engine ran
            if let Err(e) = py.check_signals() {
                break Err(e);
            }
            match many_chunk(rows) {
                Ok((next, m)) => (chunk, more) = (next, m),
                Err(e) => break Err(e),
            }
        };
        self.end_call(py, own, outcome.is_ok())?;
        outcome
    }

    /// Mark the open block as running a call of `executemany` with chunks.
    fn claim_block(&self, py: Python<'_>) -> PyResult<()> {
        let out = py.detach(|| {
            let mut st = lock(&self.state);
            if st.tx.is_none() {
                return Err(Refusal::NoBlock);
            }
            if st.call {
                return Err(Refusal::Busy(
                    "another executemany is already running in this transaction block",
                ));
            }
            st.call = true;
            Ok(())
        });
        out.map_err(Refusal::into_err)
    }

    /// The transaction a call of `executemany` owns: `None` when a block is open on the
    /// connection, which the call then runs in.
    fn begin_call(&self, py: Python<'_>) -> PyResult<Option<OwnedTransaction>> {
        let out = py.detach(
            || -> Result<humemdb::Result<Option<OwnedTransaction>>, Refusal> {
                let db = {
                    let st = lock(&self.state);
                    if st.tx.is_some() {
                        return Ok(Ok(None));
                    }
                    st.opened.as_ref().ok_or(Refusal::Closed)?.db.clone()
                };
                // the writer is waited for with no lock of the connection held
                Ok(db.begin().map(Some))
            },
        );
        match out {
            Ok(done) => done.map_err(|e| error(py, e)),
            Err(refusal) => Err(refusal.into_err()),
        }
    }

    /// One chunk in the call's own transaction, which is handed back with the result. The
    /// connection closing meanwhile ends the call.
    fn chunk_in(
        &self,
        py: Python<'_>,
        tx: OwnedTransaction,
        sql: &str,
        chunk: &[Vec<Value>],
    ) -> (OwnedTransaction, PyResult<Changed>) {
        // a generator may have forked: the child must not use the inherited transaction
        if let Err(e) = self.check_fork() {
            return (tx, Err(e));
        }
        let (tx, out) = py.detach(move || {
            if lock(&self.state).opened.is_none() {
                return (tx, Err(Refusal::Closed));
            }
            let out = tx.query_many(sql, chunk);
            (tx, Ok(out))
        });
        let out = match take_signal() {
            Some(signal) => Err(signal),
            None => match out {
                Ok(done) => done.map_err(|e| error(py, e)),
                Err(refusal) => Err(refusal.into_err()),
            },
        };
        (tx, out)
    }

    /// Finish a call of `executemany` with chunks: commit it, or undo it. A failure to undo does
    /// not hide the error that caused it, since the rollback happens when the transaction drops.
    fn end_call(&self, py: Python<'_>, own: Option<OwnedTransaction>, keep: bool) -> PyResult<()> {
        match own {
            Some(tx) => {
                if let Err(e) = self.check_fork() {
                    // in a child after fork: the parent's transaction is leaked, as in `Drop`
                    std::mem::forget(tx);
                    return if keep { Err(e) } else { Ok(()) };
                }
                let out = py.detach(move || if keep { tx.commit() } else { tx.rollback() });
                if keep {
                    out.map_err(|e| error(py, e))?;
                }
                Ok(())
            }
            None => {
                let ended = self.run(py, |t| match t {
                    Target::Tx(tx) => tx.end_call(keep),
                    Target::Db(_) => Ok(()),
                });
                py.detach(|| lock(&self.state).call = false);
                // closed meanwhile: the block went with it
                if keep { ended } else { Ok(()) }
            }
        }
    }

    fn begin_block(&self, py: Python<'_>, manual: bool, read_only: bool) -> PyResult<()> {
        self.check_fork()?;
        let out = py.detach(|| -> Result<humemdb::Result<()>, Refusal> {
            let db = {
                let st = lock(&self.state);
                if st.tx.is_some() {
                    return Err(Refusal::Nested);
                }
                st.opened.as_ref().ok_or(Refusal::Closed)?.db.clone()
            };
            // wait for the writer without holding the state, which other threads may need to
            // end what holds the writer
            let tx = match if read_only {
                db.begin_read()
            } else {
                db.begin()
            } {
                Ok(tx) => tx,
                Err(e) => return Ok(Err(e)),
            };
            let mut st = lock(&self.state);
            // close() may have run while this waited: a closed connection gets no block, and
            // `tx`, dropped on return, rolls back and gives the writer back
            if st.opened.is_none() {
                return Err(Refusal::Closed);
            }
            if st.tx.is_some() {
                return Err(Refusal::Nested);
            }
            st.tx = Some(tx);
            st.manual = manual;
            Ok(Ok(()))
        });
        match out {
            Ok(done) => done.map_err(|e| error(py, e)),
            Err(refusal) => Err(refusal.into_err()),
        }
    }

    fn end_block(&self, py: Python<'_>, commit: bool) -> PyResult<()> {
        self.check_fork()?;
        let out = py.detach(|| -> Result<humemdb::Result<()>, Refusal> {
            let tx = {
                let mut st = lock(&self.state);
                if st.call {
                    return Err(Refusal::Busy(
                        "the transaction block cannot end while an executemany of it is running",
                    ));
                }
                st.manual = false;
                st.tx.take().ok_or(Refusal::NoBlock)?
            };
            Ok(if commit { tx.commit() } else { tx.rollback() })
        });
        match out {
            Ok(done) => done.map_err(|e| error(py, e)),
            Err(refusal) => Err(refusal.into_err()),
        }
    }

    /// End the transaction that `BEGIN` opened, taking it under one lock so that it is still the
    /// one that was seen. `None` when it ended. With none open that `BEGIN` opened, what that same
    /// look saw: whether the connection is open, and whether a transaction is open on it.
    fn end_by_hand(&self, py: Python<'_>, commit: bool) -> PyResult<Option<(bool, bool)>> {
        self.check_fork()?;
        let out = py.detach(
            || -> Result<Result<humemdb::Result<()>, (bool, bool)>, Refusal> {
                let tx = {
                    let mut st = lock(&self.state);
                    if !st.manual || st.tx.is_none() {
                        return Ok(Err((st.opened.is_some(), st.tx.is_some())));
                    }
                    if st.call {
                        return Err(Refusal::Busy(
                            "the transaction cannot end while an executemany of it is running",
                        ));
                    }
                    st.manual = false;
                    st.tx.take().ok_or(Refusal::NoBlock)?
                };
                Ok(Ok(if commit { tx.commit() } else { tx.rollback() }))
            },
        );
        match out {
            Ok(Ok(done)) => done.map(|()| None).map_err(|e| error(py, e)),
            Ok(Err(seen)) => Ok(Some(seen)),
            Err(refusal) => Err(refusal.into_err()),
        }
    }

    /// Whether the connection is open, whether a transaction is open on it, and whether
    /// `BEGIN` opened it. Call it with the interpreter lock released (#172): inside a block, a
    /// statement of another thread holds the state until it ends.
    fn peek(&self) -> (bool, bool, bool) {
        let st = lock(&self.state);
        (st.opened.is_some(), st.tx.is_some(), st.manual)
    }

    /// PEP 249's `commit` and `rollback`: they end a transaction that `BEGIN` opened. Inside a
    /// `with` block they are an error, since the block ends its own transaction, and with
    /// nothing open `commit` has nothing to do (each statement committed when it ran).
    fn end_manual(&self, py: Python<'_>, commit: bool) -> PyResult<()> {
        let Some((open, block)) = self.end_by_hand(py, commit)? else {
            return Ok(());
        };
        if !open {
            return Err(closed());
        }
        let what = if commit { "commit" } else { "rollback" };
        if block {
            return Err(ProgrammingError::new_err(format!(
                "{what}() inside a transaction block: the block commits when it ends, and an \
                 exception raised in it rolls it back"
            )));
        }
        if !commit {
            return Err(advised::<ProgrammingError>(
                "rollback() with no transaction open, so there is nothing to undo: each statement \
                 is saved when it runs. ",
                "Open a transaction first with execute(\"BEGIN\") or \
                 `with conn.transaction():`",
            ));
        }
        Ok(())
    }

    /// A `BEGIN`, `COMMIT`, `END`, or `ROLLBACK` statement of `execute`. `false` when the
    /// engine is to run it as it always did: inside a `with` block, which refuses it, or to end
    /// what was not begun.
    fn control(&self, py: Python<'_>, ctl: Control) -> PyResult<bool> {
        self.check_fork()?;
        let (open, block, manual) = py.detach(|| self.peek());
        if !open {
            return Err(closed());
        }
        match ctl {
            Control::Begin if manual => Err(Refusal::Nested.into_err()),
            Control::Begin if block => Ok(false),
            Control::Begin => self.begin_block(py, true, false).map(|()| true),
            Control::End(commit) => Ok(self.end_by_hand(py, commit)?.is_none()),
        }
    }
}

/// Whether a text is nothing but blanks and comments, which `sqlite3` runs as no statement.
fn only_blanks_and_comments(sql: &str) -> bool {
    let mut rest = sql;
    loop {
        rest = rest.trim_start();
        if let Some(after) = rest.strip_prefix("--") {
            rest = after.split_once('\n').map_or("", |(_, tail)| tail);
        } else if let Some(after) = rest.strip_prefix("/*")
            && let Some((_, tail)) = after.split_once("*/")
        {
            rest = tail;
        } else {
            return rest.is_empty();
        }
    }
}

/// A transaction statement that `execute` handles itself.
#[derive(Clone, Copy)]
enum Control {
    Begin,
    /// `COMMIT` or `END` (true), `ROLLBACK` (false).
    End(bool),
}

/// `BEGIN [DEFERRED | IMMEDIATE | EXCLUSIVE] [TRANSACTION]`, `COMMIT` or `END [TRANSACTION]`, and
/// `ROLLBACK [TRANSACTION]`, alone. `ROLLBACK TO`, `SAVEPOINT`, and `RELEASE` are not these.
fn control_of(sql: &str) -> Option<Control> {
    if sql.len() > 200 {
        return None;
    }
    // SQL comments are blanks
    let mut plain = String::with_capacity(sql.len());
    let mut rest = sql;
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix("--") {
            rest = after.find('\n').map_or("", |i| &after[i..]);
        } else if let Some(after) = rest.strip_prefix("/*") {
            rest = after.find("*/").map_or("", |i| &after[i + 2..]);
            plain.push(' ');
        } else {
            let c = rest.chars().next()?;
            plain.push(c);
            rest = &rest[c.len_utf8()..];
        }
    }
    let sql = plain.trim().trim_end_matches(';').trim_end();
    if sql.contains(';') {
        return None;
    }
    let mut words = sql.split_ascii_whitespace().map(str::to_ascii_lowercase);
    let first = words.next()?;
    let mut rest: Vec<String> = words.collect();
    if rest.last().is_some_and(|w| w == "transaction") {
        rest.pop();
    }
    match (first.as_str(), rest.as_slice()) {
        ("begin", []) => Some(Control::Begin),
        ("begin", [kind]) if ["deferred", "immediate", "exclusive"].contains(&kind.as_str()) => {
            Some(Control::Begin)
        }
        ("commit" | "end", []) => Some(Control::End(true)),
        ("rollback", []) => Some(Control::End(false)),
        _ => None,
    }
}

/// The text of an engine error for a Python user: the Rust API in it, said for Python.
fn for_python(message: String) -> String {
    message
        .replace(
            "run a transaction with Database::transaction",
            "run the statements in `with conn.transaction():`",
        )
        .replace(
            "run the statement on the block's Transaction",
            "an executemany or import_arrow of this connection holds the writer until it ends, so write after it, or \
             from another connection",
        )
        .replace(
            "(return Ok or Err from Database::transaction, or call OwnedTransaction::commit or \
             OwnedTransaction::rollback; in Python, leave the `with` block, or raise an exception in it)",
            "(leave the `with` block or raise an exception in it, or end a transaction that BEGIN \
             opened with COMMIT or ROLLBACK)",
        )
}

/// The rows changed and the last rowid inserted, as `query_many` gives them.
type Changed = (Option<u64>, Option<i64>);

/// The most rows of one chunk of `executemany`.
const CHUNK_ROWS: usize = 10_000;
/// The most bytes of values in one chunk of `executemany`, as far as they are counted: a chunk
/// ends at the row that passes it, so a single large row is a chunk of its own.
const CHUNK_BYTES: usize = 4 << 20;

/// The size of a value in a chunk, roughly: its own bytes and a fixed cost.
fn value_size(v: &Value) -> usize {
    16 + match v {
        Value::Text(s) | Value::Date(s) | Value::DateTime(s) => s.len(),
        Value::Blob(b) => b.len(),
        Value::List(l) => l.iter().map(value_size).sum(),
        Value::Map(m) => m.iter().map(|(k, v)| k.len() + value_size(v)).sum(),
        _ => 0,
    }
}

/// The next chunk of the rows of `executemany`, and whether the sequence has more after it.
fn many_chunk(rows: &mut Bound<'_, PyIterator>) -> PyResult<(Vec<Vec<Value>>, bool)> {
    let mut chunk = Vec::new();
    let mut bytes = 0usize;
    for p in rows.by_ref() {
        let row = sql_params(Some(&p?))?;
        bytes += row.iter().map(value_size).sum::<usize>();
        chunk.push(row);
        if chunk.len() >= CHUNK_ROWS || bytes >= CHUNK_BYTES {
            return Ok((chunk, true));
        }
    }
    Ok((chunk, false))
}

/// The parameters of a SQL statement: a sequence, for the `qmark` style.
fn sql_params(params: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<Value>> {
    let Some(params) = params else {
        return Ok(Vec::new());
    };
    // a tuple, which is what a call passes: no iterator object and no length hint
    if let Ok(t) = params.cast::<PyTuple>() {
        let mut out = Vec::with_capacity(t.len());
        for p in t.iter() {
            out.push(value(&p)?);
        }
        return Ok(out);
    }
    if params.is_instance_of::<PyString>() || params.is_instance_of::<PyDict>() {
        return Err(ProgrammingError::new_err(
            "parameters are a sequence such as a tuple, for the ? placeholders (paramstyle \
             qmark)",
        ));
    }
    params.try_iter()?.map(|p| value(&p?)).collect()
}

/// The most levels of lists, tuples, and dicts that one parameter may hold.
const MAX_NESTING: usize = 100;

/// A Python value as a HumemDB value.
fn value(ob: &Bound<'_, PyAny>) -> PyResult<Value> {
    value_at(ob, 0)
}

/// [`value`] inside `depth` levels of lists, tuples, and dicts.
fn value_at(ob: &Bound<'_, PyAny>, depth: usize) -> PyResult<Value> {
    let py = ob.py();
    let too_deep = || {
        advised::<DataError>(
            format!("a parameter is nested more than {MAX_NESTING} levels deep: "),
            "flatten it, or pass it as \
             JSON text",
        )
    };
    if ob.is_none() {
        Ok(Value::Null)
    } else if let Ok(b) = ob.cast::<PyBool>() {
        Ok(Value::Boolean(b.is_true()))
    } else if ob.is_instance_of::<PyInt>() {
        ob.extract::<i64>().map(Value::Integer).map_err(|_| {
            DataError::new_err("an integer outside 64 bits: SQLite stores 64-bit integers")
        })
    } else if let Ok(f) = ob.cast::<PyFloat>() {
        Ok(Value::Real(f.value()))
    } else if let Ok(s) = ob.cast::<PyString>() {
        Ok(Value::Text(s.to_str()?.to_owned()))
    } else if let Ok(b) = ob.cast::<PyBytes>() {
        Ok(Value::Blob(b.as_bytes().to_vec()))
    } else if let Ok(b) = ob.cast::<PyByteArray>() {
        Ok(Value::Blob(b.to_vec()))
    } else if let Ok(l) = ob.cast::<PyList>() {
        if depth >= MAX_NESTING {
            return Err(too_deep());
        }
        l.iter()
            .map(|x| value_at(&x, depth + 1))
            .collect::<PyResult<_>>()
            .map(Value::List)
    } else if let Ok(t) = ob.cast::<PyTuple>() {
        if depth >= MAX_NESTING {
            return Err(too_deep());
        }
        t.iter()
            .map(|x| value_at(&x, depth + 1))
            .collect::<PyResult<_>>()
            .map(Value::List)
    } else if let Ok(d) = ob.cast::<PyDict>() {
        if depth >= MAX_NESTING {
            return Err(too_deep());
        }
        let mut map = BTreeMap::new();
        for (k, v) in d.iter() {
            let k = k.cast::<PyString>().map_err(|_| {
                ProgrammingError::new_err("a map parameter has keys that are strings")
            })?;
            map.insert(k.to_str()?.to_owned(), value_at(&v, depth + 1)?);
        }
        Ok(Value::Map(map))
    } else if ob.is_instance(DATETIME.import(py, "datetime", "datetime")?.as_any())? {
        // before date, whose subclass it is; isoformat() writes the offset of an aware datetime
        // and none for a naive one
        Ok(Value::DateTime(ob.call_method0("isoformat")?.extract()?))
    } else if ob.is_instance(DATE.import(py, "datetime", "date")?.as_any())? {
        Ok(Value::Date(ob.call_method0("isoformat")?.extract()?))
    } else if let Some(number) = scalar_buffer(ob)? {
        Ok(number)
    } else if let Some(blob) = float32_buffer(ob)? {
        Ok(Value::Blob(blob))
    } else {
        Err(advised::<ProgrammingError>(
            format!(
                "a parameter of type {} is not supported: ",
                ob.get_type().name()?
            ),
            "pass None, bool, int, float, str, bytes, \
             a date, a datetime, a list, a dict, or a one-dimensional float32 array",
        ))
    }
}

/// A NumPy scalar (`np.int64`, `np.float32`, `np.bool_`) is a number, not a vector: an object
/// with the buffer protocol and no dimensions. It is an integer when it has `__index__`, a real
/// when it has `__float__`, a boolean when its buffer format is `?`; an array has dimensions
/// and stays a vector. `None` for any other object.
fn scalar_buffer(ob: &Bound<'_, PyAny>) -> PyResult<Option<Value>> {
    let py = ob.py();
    // SAFETY: only reads whether the object offers the buffer protocol
    if unsafe { pyo3::ffi::PyObject_CheckBuffer(ob.as_ptr()) } == 0 {
        return Ok(None);
    }
    let Ok(view) = PyModule::import(py, "builtins")?
        .getattr("memoryview")?
        .call1((ob,))
    else {
        return Ok(None);
    };
    if view.getattr("ndim")?.extract::<usize>()? != 0 {
        return Ok(None);
    }
    let format: String = view.getattr("format")?.extract()?;
    if format == "?" {
        return Ok(Some(Value::Boolean(ob.is_truthy()?)));
    }
    // `__float__` of a complex number drops its imaginary part: never a conversion
    if format.contains('Z') {
        return Err(advised::<ProgrammingError>(
            format!(
                "a complex number ({}) cannot be a parameter: ",
                ob.get_type().name()?
            ),
            "pass its real and imaginary parts as \
             two floats",
        ));
    }
    if ob.hasattr("__index__")? {
        let n = ob.call_method0("__index__")?;
        return n
            .extract::<i64>()
            .map(|n| Some(Value::Integer(n)))
            .map_err(|_| {
                DataError::new_err("an integer outside 64 bits: SQLite stores 64-bit integers")
            });
    }
    if ob.hasattr("__float__")? {
        return Ok(Some(Value::Real(ob.call_method0("__float__")?.extract()?)));
    }
    Ok(None)
}

/// A vector parameter: an object with the buffer protocol (a NumPy array, `array.array("f")`, a
/// `memoryview`) that is one-dimensional, C-contiguous and of format `f`, copied once into the
/// blob of 32-bit floats that a vector column holds (#487). `None` when the object has no buffer;
/// an error naming the fix when it has one of another shape or format, never a conversion. The
/// bytes are read through a `memoryview`, which does not care whether the buffer starts on a
/// 4-byte boundary (a typed PyO3 buffer refuses one that does not, #505).
fn float32_buffer(ob: &Bound<'_, PyAny>) -> PyResult<Option<Vec<u8>>> {
    let py = ob.py();
    // SAFETY: only reads whether the object offers the buffer protocol
    if unsafe { pyo3::ffi::PyObject_CheckBuffer(ob.as_ptr()) } == 0 {
        return Ok(None);
    }
    let view = PyModule::import(py, "builtins")?
        .getattr("memoryview")?
        .call1((ob,))?;
    let format: String = view.getattr("format")?.extract()?;
    // `@f` is native float32 written out, which the typed PyO3 buffer accepted before #505
    if !matches!(format.as_str(), "f" | "@f" | "=f") {
        return Err(advised::<ProgrammingError>(
            format!(
                "a vector parameter is a float32 buffer (format 'f'), this buffer has format \
             '{format}': "
            ),
            "pass `array.astype(\"float32\")`, or bytes for a blob",
        ));
    }
    let dimensions: usize = view.getattr("ndim")?.extract()?;
    if dimensions != 1 {
        return Err(advised::<ProgrammingError>(
            format!(
                "a vector parameter is one-dimensional, this buffer has {dimensions} dimensions: "
            ),
            "pass \
             one row, for example `array[i]`, or `array.ravel()`",
        ));
    }
    if !view.getattr("c_contiguous")?.extract::<bool>()? {
        return Err(advised::<ProgrammingError>(
            "a vector parameter is C-contiguous, this buffer is strided: ",
            "pass \
             `np.ascontiguousarray(array)`",
        ));
    }
    let mut bytes: Vec<u8> = view.call_method0("tobytes")?.extract()?;
    // a vector blob is little-endian on every machine
    if cfg!(target_endian = "big") {
        for number in bytes.as_chunks_mut::<4>().0 {
            number.reverse();
        }
    }
    Ok(Some(bytes))
}

/// Keeps the cyclic garbage collector off while a result is turned into Python objects, and puts
/// it back as it was. The collector counts the containers (tuples, lists, dicts) that a call
/// makes and runs after every few thousand, each run walking the ones made so far; a result of a
/// few hundred thousand rows made that cost an eighth of the instructions of the whole read, for
/// objects that hold no cycle (#347). The count stays, so the first allocation after the guard
/// runs one collection of what was made.
struct GcPause {
    was_on: bool,
}

impl GcPause {
    fn new(_py: Python<'_>) -> GcPause {
        // SAFETY: the `Python` token says the thread holds the GIL, which these two calls need;
        // they flip a flag of the interpreter and return the state it had
        let was_on = unsafe { pyo3::ffi::PyGC_Disable() } != 0;
        GcPause { was_on }
    }
}

impl Drop for GcPause {
    fn drop(&mut self) {
        if self.was_on {
            // SAFETY: the guard lives inside one call that holds the GIL, see `new`
            unsafe { pyo3::ffi::PyGC_Enable() };
        }
    }
}

/// How a text value of a Cypher column reads: as text, a date, or a datetime.
#[derive(Clone, Copy, PartialEq)]
enum Hint {
    Text,
    Date,
    DateTime,
}

fn hint(t: &Type) -> Hint {
    match t {
        Type::Date => Hint::Date,
        Type::DateTime | Type::LocalDateTime => Hint::DateTime,
        _ => Hint::Text,
    }
}

/// `datetime.date.fromisoformat(text)` or `datetime.datetime.fromisoformat(text)`; the text
/// itself when it does not parse (SQLite does not check what a column holds).
fn temporal<'py>(py: Python<'py>, text: &str, h: Hint) -> PyResult<Bound<'py, PyAny>> {
    let ty = if h == Hint::Date {
        DATE.import(py, "datetime", "date")?
    } else {
        DATETIME.import(py, "datetime", "datetime")?
    };
    match ty.call_method1("fromisoformat", (text,)) {
        Ok(v) => Ok(v),
        Err(_) => Ok(PyString::new(py, text).into_any()),
    }
}

/// The Python strings of the keys of the maps in one result, made once each: every node of a
/// result has the same keys, and a new `str` per key per node cost more than the rest of the
/// dict (#268).
/// The strings of a list of names, with the `Arc` of names that they were made for.
type SharedStrings = (Arc<[String]>, std::rc::Rc<Vec<Py<PyString>>>);

#[derive(Default)]
struct Keys {
    map: std::collections::HashMap<String, Py<PyString>>,
    /// The strings of the property names and of the tag of the last entity column read, found
    /// again by the `Arc` that all its entities share.
    names: Option<SharedStrings>,
    tag: Option<SharedStrings>,
    /// The strings `_labels` and `_type`, made once: a node needs `_labels`, and a lookup of a
    /// map by `String` hashes the text again for every node.
    labels_key: Option<Py<PyString>>,
    type_key: Option<Py<PyString>>,
}

impl Keys {
    fn labels_key<'py>(&mut self, py: Python<'py>) -> Bound<'py, PyString> {
        self.labels_key
            .get_or_insert_with(|| PyString::intern(py, "_labels").unbind())
            .bind(py)
            .clone()
    }

    fn type_key<'py>(&mut self, py: Python<'py>) -> Bound<'py, PyString> {
        self.type_key
            .get_or_insert_with(|| PyString::intern(py, "_type").unbind())
            .bind(py)
            .clone()
    }

    fn strings(py: Python<'_>, of: &Arc<[String]>) -> std::rc::Rc<Vec<Py<PyString>>> {
        std::rc::Rc::new(of.iter().map(|s| PyString::new(py, s).unbind()).collect())
    }

    fn names(&mut self, py: Python<'_>, of: &Arc<[String]>) -> std::rc::Rc<Vec<Py<PyString>>> {
        match &self.names {
            Some((a, v)) if Arc::ptr_eq(a, of) => v.clone(),
            _ => {
                let v = Keys::strings(py, of);
                self.names = Some((of.clone(), v.clone()));
                v
            }
        }
    }

    fn tag(&mut self, py: Python<'_>, of: &Arc<[String]>) -> std::rc::Rc<Vec<Py<PyString>>> {
        match &self.tag {
            Some((a, v)) if Arc::ptr_eq(a, of) => v.clone(),
            _ => {
                let v = Keys::strings(py, of);
                self.tag = Some((of.clone(), v.clone()));
                v
            }
        }
    }

    fn get<'py>(&mut self, py: Python<'py>, key: &str) -> Bound<'py, PyString> {
        if let Some(s) = self.map.get(key) {
            return s.bind(py).clone();
        }
        let s = PyString::new(py, key);
        self.map.insert(key.to_owned(), s.clone().unbind());
        s
    }
}

/// A HumemDB value as a Python value. `h` says how text reads, and `each` how the text items
/// of a list read; a map `{"$date": text}`, `{"$datetime": text}`, or `{"$localdatetime": text}` is tagged.
fn to_py<'py>(
    py: Python<'py>,
    v: &Value,
    h: Hint,
    each: Hint,
    keys: &mut Keys,
) -> PyResult<Bound<'py, PyAny>> {
    Ok(match v {
        Value::Null => py.None().into_bound(py),
        Value::Boolean(b) => PyBool::new(py, *b).to_owned().into_any(),
        Value::Integer(i) => i.into_pyobject(py)?.into_any(),
        Value::Real(f) => PyFloat::new(py, *f).into_any(),
        Value::Text(s) if h == Hint::Text => PyString::new(py, s).into_any(),
        Value::Text(s) => temporal(py, s, h)?,
        Value::Date(s) => temporal(py, s, Hint::Date)?,
        Value::DateTime(s) => temporal(py, s, Hint::DateTime)?,
        Value::Blob(b) => PyBytes::new(py, b).into_any(),
        Value::List(items) => {
            let out = PyList::empty(py);
            for x in items {
                out.append(to_py(py, x, each, Hint::Text, keys)?)?;
            }
            out.into_any()
        }
        Value::Map(m) => {
            if m.len() == 1 {
                let tagged = match m.iter().next() {
                    Some((k, Value::Text(s))) if k == "$date" => Some((s, Hint::Date)),
                    Some((k, Value::Text(s))) if k == "$datetime" || k == "$localdatetime" => {
                        Some((s, Hint::DateTime))
                    }
                    _ => None,
                };
                if let Some((s, h)) = tagged {
                    return temporal(py, s, h);
                }
            }
            let out = PyDict::new(py);
            for (k, x) in m {
                out.set_item(keys.get(py, k), to_py(py, x, Hint::Text, Hint::Text, keys)?)?;
            }
            out.into_any()
        }
        // the map it stands for: `_labels` or `_type` and the properties that are not null
        // a dict built from the columns: `_labels` or `_type`, then the properties that are not
        // null in the order of the mapping, with the key strings made once for the result
        Value::Entity(e) => {
            let (names, values) = e.columns();
            let out = PyDict::new(py);
            if e.is_relationship() {
                out.set_item(
                    keys.type_key(py),
                    PyString::new(py, e.rel_type().unwrap_or_default()),
                )?;
            } else {
                let labels = keys.tag(py, e.tag());
                let list = PyList::new(py, labels.iter().map(|s| s.bind(py).clone()))?;
                out.set_item(keys.labels_key(py), list)?;
            }
            let strings = keys.names(py, names);
            for (key, v) in strings.iter().zip(values) {
                if *v != Value::Null {
                    out.set_item(key.bind(py), to_py(py, v, Hint::Text, Hint::Text, keys)?)?;
                }
            }
            out.into_any()
        }
        other => {
            return Err(InternalError::new_err(format!(
                "a value this version cannot convert: {other:?}"
            )));
        }
    })
}

/// A row of SQL as a tuple, as SQLite stored the values.
fn sql_row<'py>(py: Python<'py>, row: Row<'_>) -> PyResult<Bound<'py, PyTuple>> {
    let items = row
        .iter()
        .map(|v| sql_value(py, v))
        .collect::<PyResult<Vec<_>>>()?;
    PyTuple::new(py, items)
}

/// A value of a SQL row. SQLite stores five types, which need no strings of keys and no hints:
/// they take a path of their own, so that a row costs what it did before maps and entities came
/// through `to_py` (#161).
#[inline]
fn sql_value<'py>(py: Python<'py>, v: CellRef<'_>) -> PyResult<Bound<'py, PyAny>> {
    Ok(match v {
        CellRef::Null => py.None().into_bound(py),
        CellRef::Integer(i) => i.into_pyobject(py)?.into_any(),
        CellRef::Real(f) => PyFloat::new(py, f).into_any(),
        CellRef::Text(s) => PyString::new(py, s).into_any(),
        CellRef::Blob(b) => PyBytes::new(py, b).into_any(),
        other => to_py_cell(py, other, Hint::Text, Hint::Text, &mut Keys::default())?,
    })
}

/// [`to_py`] for a value of a result, which keeps its text in the result's buffer.
#[inline]
fn to_py_cell<'py>(
    py: Python<'py>,
    v: CellRef<'_>,
    h: Hint,
    each: Hint,
    keys: &mut Keys,
) -> PyResult<Bound<'py, PyAny>> {
    Ok(match v {
        CellRef::Null => py.None().into_bound(py),
        CellRef::Boolean(b) => PyBool::new(py, b).to_owned().into_any(),
        CellRef::Integer(i) => i.into_pyobject(py)?.into_any(),
        CellRef::Real(f) => PyFloat::new(py, f).into_any(),
        CellRef::Text(s) if h == Hint::Text => PyString::new(py, s).into_any(),
        CellRef::Text(s) => temporal(py, s, h)?,
        CellRef::Date(s) => temporal(py, s, Hint::Date)?,
        CellRef::DateTime(s) => temporal(py, s, Hint::DateTime)?,
        CellRef::Blob(b) => PyBytes::new(py, b).into_any(),
        CellRef::Other(v) => to_py(py, v, h, each, keys)?,
    })
}

/// Write the page checksums of a closed file again, after another SQLite program wrote it (a
/// Litestream restore, the `sqlite3` shell): the step that a checksum error names. The file
/// must pass `PRAGMA integrity_check` first; no connection may use it meanwhile.
#[pyfunction]
fn repair_checksums(py: Python<'_>, database: PathBuf) -> PyResult<()> {
    py.detach(|| humemdb::repair_checksums(&database))
        .map_err(|e| error(py, e))
}

/// `humemdb serve` with the arguments after `serve`: it returns the exit code when the server has
/// stopped. Only for the command of the package, which is a process of its own; a Python program is
/// offered no server inside itself.
#[pyfunction(name = "_serve")]
fn serve(py: Python<'_>, args: Vec<String>) -> u8 {
    py.detach(|| humemdb_server::run(args))
}

/// The full-text query that searches `text` as plain words: the SQL function `fts_text`, for a
/// parameter of a Cypher search.
#[pyfunction]
fn fts_text(text: &str) -> String {
    humemdb::fts_text(text)
}

/// Open a connection: a handle on the database of `database`, a path or `":memory:"`.
///
/// `open_graph=True` lets Cypher writes use labels, relationship types, and properties that
/// nobody declared: HumemDB keeps them in two tables of its own (off by default; the writes are
/// then refused).
///
/// `restricted=True` (added in 0.9.0) is for a file that callers who are not trusted send
/// statements to: it refuses `ATTACH`, `VACUUM`, temporary objects, extensions, and most PRAGMAs.
/// `duckdb=False` keeps DuckDB off (from 0.7.0): every read runs on SQLite, no copy of the file is built,
/// DuckDB is never started, and the triggers and change log of an earlier copy are dropped at the open. DuckDB is on by
/// default.
///
/// Connecting again to a file that is open in this process returns another handle on the same
/// database. Options given must match the ones it was opened with; options left out take
/// those. `":memory:"` opens a new database each time. A file is found under any name: symlinks
/// are followed (also to a file not created yet), and on Unix a hard link is found by device and
/// inode.
#[pyfunction]
#[pyo3(signature = (database, *, readers=None, cache_entries=None, durability=None, open_graph=None, duckdb=None, restricted=None, duckdb_memory=None, search_oversampling=None))]
#[allow(clippy::too_many_arguments)] // one per keyword of humemdb.connect
fn connect(
    py: Python<'_>,
    database: PathBuf,
    readers: Option<usize>,
    cache_entries: Option<usize>,
    durability: Option<&str>,
    open_graph: Option<bool>,
    duckdb: Option<bool>,
    restricted: Option<bool>,
    duckdb_memory: Option<u64>,
    search_oversampling: Option<u32>,
) -> PyResult<Connection> {
    let durability = durability
        .map(|d| match d {
            "strict" => Ok(Durability::Strict),
            "relaxed" => Ok(Durability::Relaxed),
            other => Err(advised::<ProgrammingError>(format!(
                "durability={other:?}: "
            ), "write \"relaxed\" (the default: a power cut may lose the newest commits) or \"strict\" (a \
                 commit returns after the log is on the device)")),
        })
        .transpose()?;
    let mut options = Options::default();
    options.durability = durability.unwrap_or(options.durability);
    options.readers = readers.unwrap_or(options.readers);
    options.cache_entries = cache_entries.unwrap_or(options.cache_entries);
    options.open_graph = open_graph.unwrap_or(options.open_graph);
    options.duckdb = duckdb.unwrap_or(options.duckdb);
    options.restricted = restricted.unwrap_or(options.restricted);
    options.duckdb_memory = duckdb_memory;
    options.search_oversampling = search_oversampling;
    options.progress = Some(humemdb::Progress {
        every: SIGNAL_EVERY,
        check: Arc::new(signal_check),
    });
    let forks = FORKS.load(Ordering::Relaxed);
    let new = |db, file| Opened {
        db,
        file,
        readers: options.readers,
        cache_entries: options.cache_entries,
        durability: options.durability,
        open_graph: options.open_graph,
        duckdb: options.duckdb,
        restricted: options.restricted,
        duckdb_memory: options.duckdb_memory,
        search_oversampling: options.search_oversampling,
    };
    let out = py.detach(|| -> Result<Arc<Opened>, ConnectError> {
        if database.to_str().is_some_and(|s| s.starts_with("file:")) {
            // refused before the registry is read, as Database::open refuses it (#179)
            let name = database.display();
            return Err(ConnectError::Db(humemdb::Error::Open(
                humemdb::Message::with_fix(
                    format!(
                        "{name}: a name that starts with `file:` is a SQLite URI, and HumemDB \
                         takes a path: "
                    ),
                    format!(
                        "pass the plain path (for a file whose name starts with `file:`, write \
                         `./{name}`)"
                    ),
                ),
            )));
        }
        if database.as_os_str() == ":memory:" {
            let db = Database::open_in_memory_with(options.clone()).map_err(ConnectError::Db)?;
            return Ok(Arc::new(new(db, None)));
        }
        let registry = Registry::current();
        let key = key(&database);
        let id = humemdb::file_identity(&key);
        // a file that the parent had open at the fork: SQLite's locks of it are the parent's
        if registry
            .inherited
            .iter()
            .any(|(k, i)| *k == key || (id.is_some() && *i == id))
        {
            return Err(ConnectError::Forked(FORKED_FILE.replace("{}", &key.display().to_string())));
        }
        // the map is locked only to find the entry of the name and to look for another name of
        // the same file (a hard link); the open below holds the entry alone. A database that the search
        // looked at and passed over is dropped after the map is unlocked: its handle may be the last by then,
        // and a close may wait for a thread that wants the interpreter lock, which a fork holds while it waits
        // for the map ([`fork`])
        let mut passed = Vec::new();
        let entry = {
            let mut files = lock(&registry.files);
            files.retain(|_, e| {
                Arc::strong_count(e) > 1
                    || e.is_held()
                    || e.opened.try_lock().map_or(true, |w| w.strong_count() > 0)
            });
            let linked = id.and_then(|id| {
                files.iter().filter(|(k, _)| **k != key).find_map(|(_, e)| {
                    let o = e.opened.try_lock().ok()?.upgrade()?;
                    if o.file == Some(id) {
                        return Some(o);
                    }
                    passed.push(o);
                    None
                })
            });
            match linked {
                Some(o) => Err(o),
                None => Ok(files.entry(key.clone()).or_default().clone()),
            }
        };
        drop(passed);
        let (found, mut slot) = match &entry {
            Err(o) => (Some(o.clone()), None),
            Ok(e) => {
                let slot = lock(&e.opened);
                (slot.upgrade(), Some(slot))
            }
        };
        if let Some(opened) = found {
            // the file at the name must be the one that was opened: after a delete or a
            // replace the connections still hold the old file (or none at all)
            if opened.file.is_some() && opened.file != id {
                return Err(ConnectError::Db(humemdb::file_replaced(&key)));
            }
            let differs = readers.is_some_and(|n| n != opened.readers)
                || cache_entries.is_some_and(|n| n != opened.cache_entries)
                || durability.is_some_and(|d| d != opened.durability)
                || open_graph.is_some_and(|o| o != opened.open_graph)
                || duckdb.is_some_and(|d| d != opened.duckdb)
                || restricted.is_some_and(|r| r != opened.restricted)
                || duckdb_memory.is_some_and(|m| Some(m) != opened.duckdb_memory)
                || search_oversampling.is_some_and(|n| Some(n) != opened.search_oversampling);
            if differs {
                return Err(ConnectError::Options(format!(
                    "{} is open in this process with other options (readers={}, \
                     cache_entries={}, durability={}, open_graph={}, duckdb={}, restricted={}, duckdb_memory={}, search_oversampling={}): ",
                    key.display(),
                    opened.readers,
                    opened.cache_entries,
                    opened.durability.name(),
                    opened.open_graph,
                    opened.duckdb,
                    opened.restricted,
                    opened.duckdb_memory.map_or("None".to_owned(), |m| m.to_string()),
                    opened.search_oversampling.map_or("None".to_owned(), |n| n.to_string()),
                )));
            }
            return Ok(opened);
        }
        let db = Database::open_with(&database, options.clone()).map_err(ConnectError::Db)?;
        let file = db.file_id();
        if let Ok(e) = &entry {
            e.keep(&db, file);
        }
        let opened = Arc::new(new(db, file));
        if let Some(slot) = slot.as_mut() {
            **slot = Arc::downgrade(&opened);
        }
        Ok(opened)
    });
    let opened = match out {
        Ok(o) => o,
        Err(ConnectError::Db(e)) => return Err(error(py, e)),
        Err(ConnectError::Options(m)) => {
            return Err(advised::<ProgrammingError>(m, OPTIONS_FIX));
        }
        Err(ConnectError::Forked(m)) => {
            return Err(advised::<InterfaceError>(m, FORKED_FIX));
        }
    };
    Ok(Connection {
        state: Mutex::new(State {
            opened: Some(opened),
            tx: None,
            call: false,
            manual: false,
        }),
        forks,
    })
}

#[pymethods]
impl Connection {
    /// A new cursor on this connection.
    fn cursor(slf: Py<Self>) -> Cursor {
        Cursor::new(slf)
    }

    /// Run one SQL statement with `?` parameters; a cursor over its rows.
    #[pyo3(signature = (sql, parameters=None))]
    fn execute(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &Bound<'_, PyString>,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Cursor> {
        let mut cur = Cursor::new(slf);
        let params = sql_params(parameters)?;
        cur.run(py, sql, params, false)?;
        Ok(cur)
    }

    /// Run one SQL query that can never write; a cursor over its rows. Added in 0.9.0.
    #[pyo3(signature = (sql, parameters=None))]
    fn read(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &Bound<'_, PyString>,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Cursor> {
        let mut cur = Cursor::new(slf);
        let params = sql_params(parameters)?;
        cur.run(py, sql, params, true)?;
        Ok(cur)
    }

    /// Read one SQL statement as a pyarrow.Table. A result cut by a limit raises DataError.
    #[pyo3(signature = (sql, parameters=None))]
    fn read_arrow<'py>(
        slf: Py<Self>,
        py: Python<'py>,
        sql: &Bound<'py, PyString>,
        parameters: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pa = py.import("pyarrow").map_err(|e| {
            if e.is_instance_of::<PyImportError>(py) {
                error(
                    py,
                    humemdb::Error::Refused {
                        feature: "read_arrow() without pyarrow".into(),
                        fix: "run `uv add pyarrow` for Arrow reads".into(),
                    },
                )
            } else {
                e
            }
        })?;
        let mut cursor = Self::read(slf, py, sql, parameters)?;
        // As on HTTP, infer types only from the returned rows. Preparing the SQL again to
        // ask for declared types could require the writer or observe a different schema.
        cursor.sql = None;
        if cursor.rows.truncated {
            return Err(error(
                py,
                humemdb::Error::ResultTooLarge(humemdb::Message::with_fix(
                    "read_arrow() exceeded the row or byte limit: ",
                    "return fewer rows or increase the limit",
                )),
            ));
        }
        pa.call_method1("table", (Py::new(py, cursor)?,))
    }

    /// Run one SQL statement once for each sequence of parameters, in one transaction.
    fn executemany(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &str,
        seq_of_parameters: &Bound<'_, PyAny>,
    ) -> PyResult<Cursor> {
        let (changes, last) = Cursor::many(py, slf.get(), sql, seq_of_parameters)?;
        let mut cur = Cursor::new(slf);
        cur.store_many(changes, last);
        Ok(cur)
    }

    /// Several SQL and Cypher statements as one transaction (`humemdb._batch`).
    fn batch<'py>(
        slf: Bound<'py, Self>,
        statements: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        slf.py()
            .import("humemdb._batch")?
            .call_method1("batch", (slf, statements))
    }

    /// Run SQL statements separated by semicolons, without parameters.
    fn executescript(slf: Py<Self>, py: Python<'_>, sql_script: &str) -> PyResult<Cursor> {
        slf.get().run(py, |t| match t {
            Target::Db(db) => db.execute_batch(sql_script),
            Target::Tx(tx) => tx.execute_batch(sql_script),
        })?;
        let mut cur = Cursor::new(slf);
        cur.engine = Some("sqlite");
        Ok(cur)
    }

    /// Import a CSV, JSON Lines, or JSON array file into a table, documents, graph nodes, or graph
    /// relationships: all rows or none (#751). The file is read by this call, never by a statement.
    #[pyo3(signature = (path, *, table=None, documents=None, node=None, relationship=None, key=None, source=None, target=None, source_key=None, target_key=None, format=None, on_conflict="fail"))]
    #[allow(clippy::too_many_arguments)]
    fn import_file(
        &self,
        py: Python<'_>,
        path: PathBuf,
        table: Option<String>,
        documents: Option<String>,
        node: Option<String>,
        relationship: Option<String>,
        key: Option<String>,
        source: Option<String>,
        target: Option<String>,
        source_key: Option<String>,
        target_key: Option<String>,
        format: Option<String>,
        on_conflict: &str,
    ) -> PyResult<ImportResult> {
        let options = humemdb::ImportArgs {
            table,
            documents,
            node,
            relationship,
            key,
            source,
            target,
            source_key,
            target_key,
            format,
            on_conflict: Some(on_conflict.to_owned()),
        }
        .options()
        .map_err(ProgrammingError::new_err)?;
        let done = self.run(py, |t| match t {
            Target::Tx(tx) => tx.import_file(&path, &options),
            Target::Db(db) => db.import_file(&path, &options),
        })?;
        Ok(ImportResult(done))
    }

    /// Import the rows of an object with `__arrow_c_stream__`, as `import_file` imports a file:
    /// all rows or none (#943). The rows are read in Rust, a batch of the stream at a time.
    #[pyo3(signature = (data, *, table=None, documents=None, node=None, relationship=None, key=None, source=None, target=None, source_key=None, target_key=None, on_conflict="fail"))]
    #[allow(clippy::too_many_arguments)]
    fn import_arrow(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        table: Option<String>,
        documents: Option<String>,
        node: Option<String>,
        relationship: Option<String>,
        key: Option<String>,
        source: Option<String>,
        target: Option<String>,
        source_key: Option<String>,
        target_key: Option<String>,
        on_conflict: &str,
    ) -> PyResult<ImportResult> {
        let options = humemdb::ImportArgs {
            table,
            documents,
            node,
            relationship,
            key,
            source,
            target,
            source_key,
            target_key,
            format: None,
            on_conflict: Some(on_conflict.to_owned()),
        }
        .options()
        .map_err(ProgrammingError::new_err)?;
        self.check_fork()?;
        let mut rows = arrow_in::rows(data)?;
        let done = self.run(py, |t| match t {
            Target::Tx(tx) => {
                let _importing = Importing::of(self);
                tx.import_rows(&mut rows, &options)
            }
            Target::Db(db) => db.import_rows(&mut rows, &options),
        });
        // a Ctrl-C that came while the stream's Python code ran is its error, as text
        if done.is_err() && rows.interrupted() {
            return Err(PyKeyboardInterrupt::new_err(()));
        }
        Ok(ImportResult(done?))
    }

    /// The graph mapping now in force, as one `CREATE PROPERTY GRAPH` statement: what inference
    /// made of the tables, with the graph that `CREATE PROPERTY GRAPH` stored on top. Run the text
    /// back to pin it.
    fn property_graph(&self, py: Python<'_>) -> PyResult<String> {
        self.run(py, |t| match t {
            Target::Db(db) => db.property_graph(),
            Target::Tx(tx) => tx.property_graph(),
        })
    }

    /// Commit the transaction that `execute("BEGIN")` opened. With none open there is nothing to
    /// commit: each statement committed when it ran. Inside a `with` block it is an error, since
    /// the block commits when it ends.
    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        self.end_manual(py, true)
    }

    /// Undo the transaction that `execute("BEGIN")` opened. With none open it raises
    /// `ProgrammingError`. Inside a `with` block it is an error too: raise an exception in the
    /// block to roll it back.
    fn rollback(&self, py: Python<'_>) -> PyResult<()> {
        self.end_manual(py, false)
    }

    /// Close the handle, rolling back an open block. A block that is still waiting for the
    /// writer does not open: it raises `ProgrammingError`. The database closes with its last
    /// handle.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.check_fork()?;
        py.detach(|| {
            let mut st = lock(&self.state);
            let tx = st.tx.take();
            st.manual = false;
            let opened = st.opened.take();
            drop(st);
            drop(tx);
            drop(opened);
        });
        Ok(())
    }

    /// The engine that runs the read `sql` when the DuckDB copy is asked for, "duckdb" or "sqlite", and why. For the
    /// tests of a wheel (#839), which fail when a wheel built with DuckDB never runs a read on it. Not part of the API.
    fn _engine_on_copy(&self, py: Python<'_>, sql: &str) -> PyResult<(&'static str, String)> {
        self.run(py, |target| match target {
            Target::Db(db) => db.engine_on_copy(sql),
            Target::Tx(_) => Ok(("sqlite", "inside a transaction block".into())),
        })
    }

    /// Whether a transaction block is open on this connection.
    #[getter]
    fn in_transaction(&self, py: Python<'_>) -> bool {
        // `False` in a block whose transaction SQLite rolled back by itself (#175)
        // asked by the stream of an import in a block, whose lock is held
        if self.importing() {
            return true;
        }
        py.detach(|| {
            lock(&self.state)
                .tx
                .as_ref()
                .is_some_and(OwnedTransaction::is_open)
        })
    }

    /// A context manager that runs its block in one transaction: committed when the block ends,
    /// rolled back when it raises.
    /// With `read_only=True`, the block sees one state of the database, takes no write lock, and
    /// refuses writes.
    #[pyo3(signature = (*, read_only=false))]
    fn transaction(slf: Py<Self>, read_only: bool) -> Transaction {
        Transaction {
            conn: slf,
            read_only,
        }
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.get().begin_block(py, false, false)?;
        Ok(slf)
    }

    #[pyo3(signature = (exc_type=None, _exc=None, _tb=None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        _exc: Option<&Bound<'_, PyAny>>,
        _tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        self.end_block(py, exc_type.is_none_or(|t| t.is_none()))?;
        Ok(false)
    }

    /// Run one Cypher statement with parameters by name; its records. `vectors="numpy"` reads a
    /// vector property as a float32 NumPy array, `"list"` (the default) as a list of floats.
    #[pyo3(signature = (query, parameters=None, *, vectors="list", **kwparameters))]
    fn cypher(
        &self,
        py: Python<'_>,
        query: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        vectors: &str,
        kwparameters: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<CypherResult> {
        self.run_cypher(py, query, parameters, vectors, kwparameters, false)
    }

    /// `cypher()` for a statement that can never write: one that would raises
    /// `ProgrammingError` and does not run. Added in 0.9.0.
    #[pyo3(signature = (query, parameters=None, *, vectors="list", **kwparameters))]
    fn read_cypher(
        &self,
        py: Python<'_>,
        query: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        vectors: &str,
        kwparameters: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<CypherResult> {
        self.run_cypher(py, query, parameters, vectors, kwparameters, true)
    }

    /// Whether the file keeps and verifies a checksum on each page (a file that HumemDB creates
    /// does). False for a database in memory and for a file made before checksums.
    #[getter]
    fn checksums(&self, py: Python<'_>) -> PyResult<bool> {
        self.run(py, |t| match t {
            Target::Db(db) => db.checksums(),
            Target::Tx(_) => Err(run_outside("checksums()")),
        })
    }

    /// Give a file that has no page checksums one on every page: `VACUUM` rewrites the file, so
    /// it needs room for a second copy. Run it with no other statement running on this database.
    fn enable_checksums(&self, py: Python<'_>) -> PyResult<()> {
        self.run(py, |t| match t {
            Target::Db(db) => db.enable_checksums(),
            Target::Tx(_) => Err(run_outside("enable_checksums()")),
        })
    }

    /// The indexes that would serve a SQL or Cypher statement, as rows with `action` (`create
    /// index`, or `rewrite`), `statement` (SQL to run with `execute` or `query`), and `why`.
    /// The statement is not run and nothing is created. No rows: nothing to suggest.
    #[pyo3(signature = (statement, parameters=None, **kwparameters))]
    fn advise(
        &self,
        py: Python<'_>,
        statement: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        kwparameters: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<CypherResult> {
        let mut pairs = named_parameters(parameters, kwparameters)?;
        let params = borrowed_parameters(&mut pairs)?;
        let rows = self.run(py, |t| match t {
            Target::Db(db) => db.advise(statement, &params),
            Target::Tx(tx) => tx.advise(statement, &params),
        })?;
        Ok(CypherResult::from_rows(rows, false))
    }

    /// What a Cypher statement would do, without running it: a dict with `access` (`read`,
    /// `write`, or `schema`), `parameters`, `columns` (each a dict with `name` and `type`),
    /// `steps` (each a dict with `kind`, `tables`, `sql`, and `parameters`), `notices`,
    /// among them the `ON DELETE` actions of tables outside the graph that a delete may start,
    /// and `searches`, one line per full-text index searched, with its tokenizer.
    /// Nothing is written, and the values of the parameters are used for their types only.
    #[pyo3(signature = (query, parameters=None, **kwparameters))]
    fn explain<'py>(
        &self,
        py: Python<'py>,
        query: &str,
        parameters: Option<&Bound<'py, PyAny>>,
        kwparameters: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let mut pairs = named_parameters(parameters, kwparameters)?;
        let params = borrowed_parameters(&mut pairs)?;
        let found = self.run(py, |t| match t {
            Target::Db(db) => db.explain(query, &params),
            Target::Tx(tx) => tx.explain(query, &params),
        })?;
        let out = PyDict::new(py);
        out.set_item("access", &found.access)?;
        out.set_item("parameters", &found.parameters)?;
        let columns = PyList::empty(py);
        for (name, ty) in &found.columns {
            let column = PyDict::new(py);
            column.set_item("name", name)?;
            column.set_item("type", ty)?;
            columns.append(column)?;
        }
        out.set_item("columns", columns)?;
        let steps = PyList::empty(py);
        for s in &found.steps {
            let step = PyDict::new(py);
            step.set_item("kind", &s.kind)?;
            step.set_item("tables", &s.tables)?;
            step.set_item("sql", s.sql.as_deref())?;
            step.set_item("parameters", &s.parameters)?;
            steps.append(step)?;
        }
        out.set_item("steps", steps)?;
        out.set_item("notices", &found.notices)?;
        out.set_item("searches", &found.searches)?;
        Ok(out)
    }
}

/// The context manager of `conn.transaction()`.
#[pyclass(frozen, module = "humemdb")]
struct Transaction {
    conn: Py<Connection>,
    read_only: bool,
}

#[pymethods]
impl Transaction {
    fn __enter__(&self, py: Python<'_>) -> PyResult<Py<Connection>> {
        self.conn.get().begin_block(py, false, self.read_only)?;
        Ok(self.conn.clone_ref(py))
    }

    #[pyo3(signature = (exc_type=None, _exc=None, _tb=None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        _exc: Option<&Bound<'_, PyAny>>,
        _tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let commit = exc_type.is_none_or(|t| t.is_none());
        self.conn.get().end_block(py, commit)?;
        Ok(false)
    }
}

/// A PEP 249 cursor. Its rows are read in full when it executes, with the interpreter lock
/// released, and become tuples as they are fetched.
#[pyclass(module = "humemdb")]
struct Cursor {
    conn: Py<Connection>,
    /// How many rows `fetchmany()` returns by default.
    #[pyo3(get, set)]
    arraysize: usize,
    columns: Arc<[String]>,
    /// The text of the statement that made `columns`: Arrow asks the engine for the declared
    /// types of its columns when it needs them, which is rare and costs more than a lookup
    /// (#161). A `str` held, not copied.
    sql: Option<Py<PyString>>,
    rows: Rows,
    next: usize,
    rowcount: i64,
    lastrowid: Option<i64>,
    /// The engine that ran the statement whose result the cursor holds; `None` when none ran.
    /// Kept apart from `rows`, which an Arrow export takes.
    engine: Option<&'static str>,
    closed: bool,
    /// An `execute()` or `executemany()` is reading its parameters, which can run the caller's
    /// own code (a generator). The cursor is not borrowed meanwhile, so that a call on it from
    /// there is answered with a `ProgrammingError` and not "Already borrowed".
    reading: bool,
}

/// Marks a cursor as reading its parameters until it goes out of scope.
struct Reading<'a, 'py>(&'a Bound<'py, Cursor>);

impl<'a, 'py> Reading<'a, 'py> {
    fn enter(cursor: &'a Bound<'py, Cursor>) -> PyResult<Self> {
        let mut c = cursor.try_borrow_mut()?;
        c.open()?;
        c.reading = true;
        Ok(Reading(cursor))
    }
}

impl Drop for Reading<'_, '_> {
    fn drop(&mut self) {
        if let Ok(mut c) = self.0.try_borrow_mut() {
            c.reading = false;
        }
    }
}

impl Cursor {
    fn new(conn: Py<Connection>) -> Cursor {
        Cursor {
            conn,
            arraysize: 1,
            columns: Arc::default(),
            sql: None,
            rows: Rows::default(),
            next: 0,
            rowcount: -1,
            lastrowid: None,
            engine: None,
            closed: false,
            reading: false,
        }
    }

    fn open(&self) -> PyResult<()> {
        if self.reading {
            return Err(advised::<ProgrammingError>(
                "this cursor is reading the parameters of its own execute() or executemany() call, \
                 so it cannot run another statement or fetch from inside them: ",
                "use a second cursor \
                 (`conn.cursor()`) in the generator",
            ));
        }
        self.check_closed()
    }

    fn check_closed(&self) -> PyResult<()> {
        if self.closed {
            return Err(ProgrammingError::new_err(
                "cannot operate on a closed cursor",
            ));
        }
        Ok(())
    }

    fn run(
        &mut self,
        py: Python<'_>,
        sql: &Bound<'_, PyString>,
        params: Vec<Value>,
        read: bool,
    ) -> PyResult<()> {
        self.check_closed()?;
        // the checks below read the first word, before the engine sees the text
        let text = humemdb::without_mark(sql.to_str()?);
        if only_blanks_and_comments(text) {
            // as `sqlite3`: nothing to run, no rows, and the cursor forgets its last result; a
            // closed connection and a connection inherited by a fork are refused as ever
            self.conn.get().run(py, |_| Ok(()))?;
            self.columns = Arc::default();
            self.sql = None;
            self.rows = Rows::default();
            self.next = 0;
            self.rowcount = -1;
            self.engine = None;
            return Ok(());
        }
        // a read takes no BEGIN, COMMIT, or ROLLBACK: the engine refuses them
        if !read
            && params.is_empty()
            && let Some(ctl) = control_of(text)
            && self.conn.get().control(py, ctl)?
        {
            self.columns = Arc::default();
            self.sql = None;
            self.rows = Rows::default();
            self.next = 0;
            self.rowcount = -1;
            self.engine = Some("sqlite");
            return Ok(());
        }
        let rows = self.conn.get().run(py, |t| match read {
            true => t.read(text, &params),
            false => t.query(text, &params),
        })?;
        self.rowcount = rows.changes.map_or(-1, |n| n as i64);
        if rows.last_insert_rowid.is_some() {
            self.lastrowid = rows.last_insert_rowid;
        }
        self.sql = (!rows.columns.is_empty()).then(|| sql.clone().unbind());
        self.columns = rows.columns.clone();
        self.engine = Some(rows.engine());
        self.rows = rows;
        self.next = 0;
        Ok(())
    }

    /// `sql` run for each item of `seq` in one transaction: the rows changed and the last rowid.
    fn many(
        py: Python<'_>,
        conn: &Connection,
        sql: &str,
        seq: &Bound<'_, PyAny>,
    ) -> PyResult<(Option<u64>, Option<i64>)> {
        let mut rows = seq.try_iter()?;
        let (first, more) = many_chunk(&mut rows)?;
        if more {
            conn.run_many_chunked(py, sql, first, &mut rows)
        } else {
            // the whole call fits in one chunk: drained before the transaction starts
            conn.run_many_whole(py, sql, &first)
        }
    }

    fn store_many(&mut self, changes: Option<u64>, last: Option<i64>) {
        self.engine = Some("sqlite");
        self.rowcount = changes.map_or(-1, |n| n as i64);
        if last.is_some() {
            self.lastrowid = last;
        }
        self.columns = Arc::default();
        self.sql = None;
        self.rows = Rows::default();
        self.next = 0;
    }

    fn take<'py>(&mut self, py: Python<'py>, n: usize) -> PyResult<Bound<'py, PyList>> {
        self.open()?;
        let end = self.rows.len().min(self.next.saturating_add(n));
        // many rows: the collector would walk the new tuples again and again, as for a Cypher
        // result (`GcPause`); a few rows are not worth the two calls
        let _gc = (end.saturating_sub(self.next) > 16).then(|| GcPause::new(py));
        let out = PyList::empty(py);
        for i in self.next..end {
            out.append(sql_row(py, self.rows.row(i))?)?;
        }
        self.next = end;
        Ok(out)
    }
}

#[pymethods]
impl Cursor {
    #[pyo3(signature = (sql, parameters=None))]
    fn execute<'py>(
        slf: &Bound<'py, Self>,
        sql: &Bound<'py, PyString>,
        parameters: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, Self>> {
        let py = slf.py();
        let params = {
            let _reading = Reading::enter(slf)?;
            sql_params(parameters)?
        };
        slf.try_borrow_mut()?.run(py, sql, params, false)?;
        Ok(slf.clone())
    }

    fn executemany<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        seq_of_parameters: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, Self>> {
        let py = slf.py();
        let (changes, last) = {
            let _reading = Reading::enter(slf)?;
            let owner = slf.borrow().conn.clone_ref(py);
            Cursor::many(py, owner.get(), sql, seq_of_parameters)?
        };
        slf.try_borrow_mut()?.store_many(changes, last);
        Ok(slf.clone())
    }

    /// The first row, without a fetch: what `$step` of a batch reads.
    fn _first<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        self.rows.get(0).map(|row| sql_row(py, row)).transpose()
    }

    fn fetchone<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        self.open()?;
        let Some(row) = self.rows.get(self.next) else {
            return Ok(None);
        };
        let row = sql_row(py, row)?;
        self.next += 1;
        Ok(Some(row))
    }

    #[pyo3(signature = (size=None))]
    fn fetchmany<'py>(
        &mut self,
        py: Python<'py>,
        size: Option<i64>,
    ) -> PyResult<Bound<'py, PyList>> {
        // as `sqlite3` of Python 3.13 and later: a negative size is a ValueError (3.11 and 3.12
        // return every row), and 0 returns no rows
        let n = match size {
            None => self.arraysize,
            Some(n) => usize::try_from(n)
                .map_err(|_| PyValueError::new_err("fetchmany() size must not be negative"))?,
        };
        self.take(py, n)
    }

    fn fetchall<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        self.take(py, usize::MAX)
    }

    /// PEP 249: one 7-item tuple per column, with the name first; `None` for a statement
    /// without columns.
    #[getter]
    fn description<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        if self.columns.is_empty() {
            return Ok(None);
        }
        let none = || py.None();
        let cols = self
            .columns
            .iter()
            .map(|c| {
                let name = PyString::new(py, c).into_any().unbind();
                PyTuple::new(py, [name, none(), none(), none(), none(), none(), none()])
            })
            .collect::<PyResult<Vec<_>>>()?;
        PyTuple::new(py, cols).map(Some)
    }

    /// The rows the last `INSERT`, `UPDATE`, `DELETE`, or `REPLACE` changed (summed over
    /// `executemany`), else -1.
    #[getter]
    fn rowcount(&self) -> i64 {
        self.rowcount
    }

    /// Whether a limit of `humemdb.limits` cut rows from the end of the last result.
    #[getter]
    fn truncated(&self) -> bool {
        self.rows.truncated
    }

    /// The rowid of the last row inserted through this cursor, or `None`.
    #[getter]
    fn lastrowid(&self) -> Option<i64> {
        self.lastrowid
    }

    /// Which engine ran the last statement: `"sqlite"` or `"duckdb"`; `None` before the first. A
    /// write says `"sqlite"`, as does a read that was tried on DuckDB and answered by SQLite.
    #[getter]
    fn engine(&self) -> Option<&'static str> {
        self.engine
    }

    #[getter]
    fn connection(&self, py: Python<'_>) -> Py<Connection> {
        self.conn.clone_ref(py)
    }

    fn close(&mut self) {
        self.closed = true;
        self.rows = Rows::default();
    }

    /// PEP 249; does nothing.
    fn setinputsizes(&self, _sizes: &Bound<'_, PyAny>) {}

    /// PEP 249; does nothing.
    #[pyo3(signature = (_size, _column=None))]
    fn setoutputsize(&self, _size: &Bound<'_, PyAny>, _column: Option<&Bound<'_, PyAny>>) {}

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        self.fetchone(py)
    }

    /// The Arrow PyCapsule interface: the rows not fetched yet as an Arrow C stream, typed by
    /// their stored values and the columns' declared types. The cursor is then exhausted, as
    /// after `fetchall()`. A requested schema is not applied: the stream comes in its own.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &mut self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        self.open()?;
        // the fallible call comes first: when it fails the cursor keeps its rows
        let declared = match &self.sql {
            Some(sql) if !self.columns.is_empty() => {
                let sql = sql.to_str(py)?;
                self.conn.get().run(py, |t| t.declared_types(sql))?
            }
            _ => Vec::new(),
        };
        let rows = &self.rows;
        let from = self.next.min(rows.len());
        let columns = &self.columns;
        let table = py
            .detach(|| arrow::sql(columns, &declared, rows, from))
            .map_err(|e| arrow_error(py, e))?;
        let capsule = arrow::capsule(py, table)?;
        // Consume only after successful conversion. Preserve the truncation flag.
        let truncated = self.rows.truncated;
        self.rows = Default::default();
        self.rows.truncated = truncated;
        self.next = 0;
        Ok(capsule)
    }
}

fn arrow_error(py: Python<'_>, e: arrow_schema::ArrowError) -> PyErr {
    match e {
        arrow_schema::ArrowError::ComputeError(message) => error(
            py,
            humemdb::Error::ResultTooLarge(humemdb::Message::with_fix(
                format!("{message}: "),
                "select fewer rows or smaller values",
            )),
        ),
        _ => InternalError::new_err(e.to_string()),
    }
}

/// One record of a Cypher result: a tuple of values with a key for each.
#[pyclass(frozen, module = "humemdb")]
struct Record {
    keys: Arc<[String]>,
    values: Py<PyTuple>,
}

impl Record {
    fn index(&self, key: &Bound<'_, PyAny>) -> PyResult<Option<usize>> {
        if let Ok(s) = key.cast::<PyString>() {
            let s = s.to_str()?;
            return Ok(self.keys.iter().position(|k| k == s));
        }
        if let Ok(i) = key.extract::<isize>() {
            let n = self.keys.len() as isize;
            let i = if i < 0 { i + n } else { i };
            return Ok((0..n).contains(&i).then_some(i as usize));
        }
        Err(PyTypeError::new_err(
            "a record is read by key (str) or by index (int)",
        ))
    }
}

#[pymethods]
impl Record {
    fn __getitem__<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        match self.index(key)? {
            Some(i) => self.values.bind(py).get_item(i),
            None if key.is_instance_of::<PyString>() => {
                Err(PyKeyError::new_err(key.clone().unbind()))
            }
            None => Err(PyIndexError::new_err("record index out of range")),
        }
    }

    /// The value of `key`, or `default` when the record has no such key.
    #[pyo3(signature = (key, default=None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'py, PyAny>,
        default: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        match self.index(key)? {
            Some(i) => self.values.bind(py).get_item(i),
            None => Ok(default.unwrap_or_else(|| py.None().into_bound(py))),
        }
    }

    fn keys(&self) -> Vec<String> {
        self.keys.to_vec()
    }

    fn values<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, self.values.bind(py).iter())
    }

    fn items<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let items = self
            .keys
            .iter()
            .zip(self.values.bind(py).iter())
            .map(|(k, v)| PyTuple::new(py, [PyString::new(py, k).into_any(), v]))
            .collect::<PyResult<Vec<_>>>()?;
        PyList::new(py, items)
    }

    /// The record as a dict of key to value.
    fn data<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let out = PyDict::new(py);
        for (k, v) in self.keys.iter().zip(self.values.bind(py).iter()) {
            out.set_item(k, v)?;
        }
        Ok(out)
    }

    fn __len__(&self) -> usize {
        self.keys.len()
    }

    fn __iter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(self.values.bind(py).as_any().try_iter()?.into_any())
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let mut out = String::from("<Record");
        for (k, v) in self.keys.iter().zip(self.values.bind(py).iter()) {
            out.push_str(&format!(" {k}={}", v.repr()?));
        }
        out.push('>');
        Ok(out)
    }
}

/// The parameters of a call, by name: the mapping, then the keyword arguments. The names stay the
/// Python strings that hold them, which the dict may drop while the statement runs without the
/// interpreter lock, so [`borrowed_parameters`] lends their text.
fn named_parameters<'py>(
    parameters: Option<&Bound<'py, PyAny>>,
    kwparameters: Option<&Bound<'py, PyDict>>,
) -> PyResult<Vec<(Bound<'py, PyString>, Value)>> {
    let parameters = match parameters {
        None => None,
        Some(p) => match p.cast::<PyDict>() {
            Ok(d) => Some(d.clone()),
            Err(_) => {
                let given = p.cast::<PyMapping>().map_err(|_| {
                    advised::<ProgrammingError>(
                        "parameters are given by name, for the $name placeholders: ",
                        "write name=\"Ada\", or a dict such as {\"name\": \"Ada\"}",
                    )
                })?;
                let d = PyDict::new(p.py());
                d.update(given)?;
                Some(d)
            }
        },
    };
    let parameters = parameters.as_ref();
    let n = parameters.map_or(0, |d| d.len()) + kwparameters.map_or(0, |d| d.len());
    let mut pairs = Vec::with_capacity(n);
    for d in [parameters, kwparameters].into_iter().flatten() {
        for (k, v) in d.iter() {
            let k = k
                .cast_into::<PyString>()
                .map_err(|_| ProgrammingError::new_err("parameter names are strings"))?;
            pairs.push((k, value(&v)?));
        }
    }
    Ok(pairs)
}

/// The parameters as the engine takes them: the text of each name borrowed from `pairs`, which
/// must outlive the call, and the values moved out of it.
fn borrowed_parameters<'a>(
    pairs: &'a mut [(Bound<'_, PyString>, Value)],
) -> PyResult<Vec<(&'a str, Value)>> {
    pairs
        .iter_mut()
        .map(|(k, v)| Ok((k.to_str()?, std::mem::replace(v, Value::Null))))
        .collect()
}

/// Resolve a local extension without sending the path to the server.
#[pyfunction]
fn _import_format(py: Python<'_>, path: PathBuf) -> PyResult<&'static str> {
    humemdb::Format::from_path(&path)
        .map(humemdb::Format::as_str)
        .map_err(|e| error(py, e))
}

/// What `Connection.import_file` or `import_arrow` did: the rows it read, the table that took
/// them, and the
/// columns it declares for their columns.
#[pyclass(frozen, module = "humemdb", name = "ImportResult")]
struct ImportResult(humemdb::Imported);

#[pymethods]
impl ImportResult {
    #[staticmethod]
    fn _from_server(
        name: String,
        created: bool,
        rows: u64,
        skipped: u64,
        columns: Vec<(String, String)>,
        statement: Option<String>,
    ) -> Self {
        Self(humemdb::Imported {
            name,
            created,
            rows,
            skipped,
            columns,
            statement,
        })
    }

    /// Rows the file or the stream held.
    #[getter]
    fn rows(&self) -> u64 {
        self.0.rows
    }
    /// The table that holds the rows (the label or type for a graph import).
    #[getter]
    fn name(&self) -> &str {
        &self.0.name
    }
    /// Whether the import made the table.
    #[getter]
    fn created(&self) -> bool {
        self.0.created
    }
    /// Rows that `on_conflict="ignore"` skipped.
    #[getter]
    fn skipped(&self) -> u64 {
        self.0.skipped
    }
    /// The columns of the file: name and declared SQL type.
    #[getter]
    fn columns(&self) -> Vec<(String, String)> {
        self.0.columns.clone()
    }
    /// The statement that made the table, or `None` when it existed.
    #[getter]
    fn statement(&self) -> Option<&str> {
        self.0.statement.as_deref()
    }

    fn __repr__(&self) -> String {
        format!(
            "ImportResult(name={:?}, rows={}, created={}, skipped={}, columns={:?})",
            self.0.name,
            self.0.rows,
            if self.0.created { "True" } else { "False" },
            self.0.skipped,
            self.0.columns
        )
    }
}

/// What a Cypher write changed, as Neo4j counts it: the nodes and relationships created and
/// deleted, and the properties set. `Result.counters` holds one for a write, and `None` for a
/// read.
#[pyclass(frozen, eq, module = "humemdb", name = "Counters")]
#[derive(Clone, Copy, PartialEq, Eq)]
struct PyCounters {
    #[pyo3(get)]
    nodes_created: u64,
    #[pyo3(get)]
    nodes_deleted: u64,
    #[pyo3(get)]
    relationships_created: u64,
    #[pyo3(get)]
    relationships_deleted: u64,
    #[pyo3(get)]
    properties_set: u64,
}

#[pymethods]
impl PyCounters {
    /// Whether the statement changed anything.
    #[getter]
    fn contains_updates(&self) -> bool {
        *self != PyCounters::from(humemdb::Counters::default())
    }

    fn __repr__(&self) -> String {
        format!(
            "Counters(nodes_created={}, nodes_deleted={}, relationships_created={}, \
             relationships_deleted={}, properties_set={})",
            self.nodes_created,
            self.nodes_deleted,
            self.relationships_created,
            self.relationships_deleted,
            self.properties_set
        )
    }
}

impl From<humemdb::Counters> for PyCounters {
    fn from(c: humemdb::Counters) -> PyCounters {
        PyCounters {
            nodes_created: c.nodes_created,
            nodes_deleted: c.nodes_deleted,
            relationships_created: c.relationships_created,
            relationships_deleted: c.relationships_deleted,
            properties_set: c.properties_set,
        }
    }
}

/// The records of a Cypher statement, read in full. The values stay in Rust until they are read:
/// as records (built once, on first use) or as Arrow.
#[pyclass(frozen, module = "humemdb", name = "Result")]
struct CypherResult {
    rows: Rows,
    /// Whether a vector column is handed over as a float32 NumPy array (`vectors="numpy"`).
    numpy: bool,
    records: PyOnceLock<Vec<Py<Record>>>,
}

impl CypherResult {
    fn from_rows(rows: Rows, numpy: bool) -> CypherResult {
        CypherResult {
            rows,
            numpy,
            records: PyOnceLock::new(),
        }
    }

    fn records<'a>(&'a self, py: Python<'_>) -> PyResult<&'a Vec<Py<Record>>> {
        self.records.get_or_try_init(py, || self.build(py))
    }

    /// How the text of column `i` reads, and how the text items of a list in it read.
    fn hint_at(&self, i: usize) -> (Hint, Hint) {
        match self.rows.types().get(i) {
            Some(Type::List(item)) => (Hint::Text, hint(item)),
            Some(t) => (hint(t), Hint::Text),
            None => (Hint::Text, Hint::Text),
        }
    }

    /// Cell `i` of a row as a Python object: a vector column is a float32 NumPy array under
    /// `vectors="numpy"` (null stays `None`), anything else as [`to_py_cell`] makes it (#539).
    fn cell<'py>(
        &self,
        py: Python<'py>,
        i: usize,
        v: CellRef<'_>,
        keys: &mut Keys,
    ) -> PyResult<Bound<'py, PyAny>> {
        let (h, each) = self.hint_at(i);
        let out = to_py_cell(py, v, h, each, keys)?;
        let vector = matches!(self.rows.types().get(i), Some(Type::Vector));
        if self.numpy && vector && out.is_instance_of::<PyList>() {
            let kwargs = PyDict::new(py);
            kwargs.set_item("dtype", "float32")?;
            return PyModule::import(py, "numpy")?
                .getattr("array")?
                .call((out,), Some(&kwargs));
        }
        Ok(out)
    }

    /// The Python strings of the column names, made once for a call of `data()`: the records
    /// carry no such strings, since a `Record` that held them cost every lookup three interned
    /// strings and a shared allocation that its caller never read (#161).
    fn key_objects(&self, py: Python<'_>) -> Arc<Vec<Py<PyString>>> {
        Arc::new(
            self.rows
                .columns
                .iter()
                .map(|k| PyString::intern(py, k).unbind())
                .collect(),
        )
    }

    /// The record of row `at`, its values made with `strings` for the keys of maps.
    fn record(&self, py: Python<'_>, at: usize, strings: &mut Keys) -> PyResult<Py<Record>> {
        let items = self
            .rows
            .row(at)
            .iter()
            .enumerate()
            .map(|(i, v)| self.cell(py, i, v, strings))
            .collect::<PyResult<Vec<_>>>()?;
        Py::new(
            py,
            Record {
                keys: self.rows.columns.clone(),
                values: PyTuple::new(py, items)?.unbind(),
            },
        )
    }

    /// Whether a column can hold a list, a map, a node or a relationship, which Python makes as
    /// a tracked container each. For those the collector's work is the same whether it runs while
    /// they are built or once after, and a run over a heap built all at once costs more cycles
    /// (it reads cold memory) than the runs between (#347).
    fn makes_containers(&self) -> bool {
        self.rows.types().iter().any(|t| {
            !matches!(
                t,
                Type::Null
                    | Type::Boolean
                    | Type::Integer
                    | Type::Float
                    | Type::String
                    | Type::Bytes
                    | Type::Date
                    | Type::DateTime
                    | Type::LocalDateTime
            )
        })
    }

    fn build(&self, py: Python<'_>) -> PyResult<Vec<Py<Record>>> {
        let _gc = (!self.makes_containers()).then(|| GcPause::new(py));
        let mut records = Vec::with_capacity(self.rows.len());
        let mut strings = Keys::default();
        for at in 0..self.rows.len() {
            records.push(self.record(py, at, &mut strings)?);
        }
        Ok(records)
    }
}

#[pymethods]
impl CypherResult {
    /// Which engine answered: `"sqlite"` or `"duckdb"`.
    #[getter]
    fn engine(&self) -> &'static str {
        self.rows.engine()
    }

    fn keys(&self) -> Vec<String> {
        self.rows.columns.to_vec()
    }

    /// Every record as a dict. When the records were not built yet, the dicts are built from the
    /// rows directly, with no `Record` and no tuple made on the way (#161); the values are new
    /// objects each time, and a later read of the records makes its own.
    fn data<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let out = PyList::empty(py);
        let key_objects = self.key_objects(py);
        // the records exist: their values are the ones to use, under the strings of this call
        if let Some(records) = self.records.get(py) {
            for r in records {
                let dict = PyDict::new(py);
                for (k, v) in key_objects.iter().zip(r.get().values.bind(py).iter()) {
                    dict.set_item(k.bind(py), v)?;
                }
                out.append(dict)?;
            }
            return Ok(out);
        }
        let _gc = (!self.makes_containers()).then(|| GcPause::new(py));
        let mut strings = Keys::default();
        for row in self.rows.iter() {
            let dict = PyDict::new(py);
            for (i, v) in row.iter().enumerate() {
                dict.set_item(key_objects[i].bind(py), self.cell(py, i, v, &mut strings)?)?;
            }
            out.append(dict)?;
        }
        Ok(out)
    }

    /// The one record, or `None` when there is none. With more than one it warns and returns
    /// the first; with `strict=True`, anything but exactly one record raises.
    #[pyo3(signature = (strict=false))]
    fn single(&self, py: Python<'_>, strict: bool) -> PyResult<Option<Py<Record>>> {
        let records = self.records(py)?;
        let n = records.len();
        if strict && n != 1 {
            return Err(ProgrammingError::new_err(format!(
                "expected exactly one record, got {n}"
            )));
        }
        if n > 1 {
            let message = CString::new(format!(
                "expected one record, got {n}: single() returns the first"
            ))
            .expect("no NUL");
            PyErr::warn(py, py.get_type::<PyUserWarning>().as_any(), &message, 1)?;
        }
        Ok(records.first().map(|r| r.clone_ref(py)))
    }

    /// The records, as a new list.
    #[getter(records)]
    fn records_list(&self, py: Python<'_>) -> PyResult<Vec<Py<Record>>> {
        Ok(self.records(py)?.iter().map(|r| r.clone_ref(py)).collect())
    }

    /// The labels, relationship types, and properties the statement named that the mapping
    /// does not have (they match nothing).
    #[getter]
    fn notices(&self) -> Vec<String> {
        self.rows.notices.clone()
    }

    /// Whether a limit of `humemdb.limits` cut rows from the end of the result.
    #[getter]
    fn truncated(&self) -> bool {
        self.rows.truncated
    }

    /// Whether the column holds stored vectors, for `batch`: its lists are the same as any others.
    fn _is_vector(&self, column: &str) -> bool {
        let i = self.rows.columns.iter().position(|c| c == column);
        i.is_some_and(|i| matches!(self.rows.types().get(i), Some(Type::Vector)))
    }

    /// What a write changed: a `Counters`. `None` for a statement that is not a write.
    #[getter]
    fn counters(&self) -> Option<PyCounters> {
        self.rows.counters.map(PyCounters::from)
    }

    fn __len__(&self) -> usize {
        self.rows.len()
    }

    fn __iter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let list = PyList::new(py, self.records(py)?.iter().map(|r| r.clone_ref(py)))?;
        Ok(list.as_any().try_iter()?.into_any())
    }

    /// The Arrow PyCapsule interface: every record as an Arrow C stream, typed from the compiled
    /// program. It can be read again. A requested schema is not applied.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let rows = &self.rows;
        let table = py
            .detach(|| arrow::cypher(&rows.columns, rows.types(), rows))
            .map_err(|e| arrow_error(py, e))?;
        arrow::capsule(py, table)
    }
}

/// What holds over a fork, so that a forked child never meets a lock that a thread it does not have was holding.
///
/// The handlers are `pthread_atfork`'s, not `os.register_at_fork`'s: they run inside `fork()`, after every `before`
/// handler of Python and before every `after_in_*` one, so no Python code and no garbage collection runs on the
/// forking thread while the locks are held. They also run for a `fork()` that C code makes (`subprocess` with a
/// `preexec_fn`), and not for `vfork` or `posix_spawn`.
///
/// The forking thread may hold the interpreter lock while it waits here, so whoever holds one of these locks must
/// never wait for the interpreter. The order is the registry's map, then HumemDB's process-wide locks, then SQLite's
/// static mutexes; nothing else holds two of them at once.
#[cfg(unix)]
mod fork {
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::ffi::c_int;
    use std::path::PathBuf;
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

    use super::{Entry, FORKS, Registry, lock};

    /// The map of a [`Registry`], locked.
    type Files<'a> = MutexGuard<'a, BTreeMap<PathBuf, Arc<Entry>>>;

    /// SQLite's own global mutexes (its static ids: main, memory, prng, the page cache's, and the
    /// VFS's). A thread of the parent that is inside the engine at the fork holds some of them, and
    /// the child, which does not have that thread, would wait for them for ever in its first
    /// `connect()`.
    const SQLITE_STATIC_MUTEXES: [c_int; 9] = [2, 3, 4, 5, 6, 7, 11, 12, 13];

    /// What the forking thread holds from [`prepare`] to the end of the fork, on both sides.
    struct Held {
        files: Files<'static>,
        library: humemdb::ForkLocks,
        sqlite: Vec<*mut rusqlite::ffi::sqlite3_mutex>,
    }

    thread_local! {
        static HELD: RefCell<Option<Held>> = const { RefCell::new(None) };
    }

    /// Take all of SQLite's static mutexes, or none: a mutex that is busy sends back the ones taken
    /// so far, so that two threads that want them in another order cannot wait for each other. After
    /// 2 s without success the fork goes on without them.
    fn hold_sqlite_mutexes() -> Vec<*mut rusqlite::ffi::sqlite3_mutex> {
        use rusqlite::ffi;
        // before the first open SQLite has not started: asking for a mutex would start it, too early
        if !humemdb::sqlite_started() {
            return Vec::new();
        }
        for _ in 0..2000 {
            let mut taken = Vec::new();
            let mut all = true;
            for id in SQLITE_STATIC_MUTEXES {
                // SAFETY: a static mutex id is valid for the life of the process; a null result (a
                // SQLite built without mutexes) means there is nothing to hold
                let m = unsafe { ffi::sqlite3_mutex_alloc(id) };
                if m.is_null() {
                    continue;
                }
                // SAFETY: `m` is a mutex of SQLite's, not held by this thread
                if unsafe { ffi::sqlite3_mutex_try(m) } == ffi::SQLITE_OK {
                    taken.push(m);
                } else {
                    all = false;
                    break;
                }
            }
            if all {
                return taken;
            }
            for m in taken.into_iter().rev() {
                // SAFETY: taken just above by this thread
                unsafe { ffi::sqlite3_mutex_leave(m) };
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        Vec::new()
    }

    /// Let go of what [`prepare`] took, SQLite's mutexes first. The registry's map is returned still locked.
    fn release(held: Held) -> Files<'static> {
        // the library's locks go at the end of this function, after SQLite's
        let Held {
            files,
            library: _library,
            sqlite,
        } = held;
        for m in sqlite.into_iter().rev() {
            // SAFETY: taken by this thread in `hold_sqlite_mutexes`; the child's only thread is the
            // one that forked
            unsafe { rusqlite::ffi::sqlite3_mutex_leave(m) };
        }
        files
    }

    /// Before the fork: lock the registry's map, HumemDB's process-wide locks, and SQLite's static mutexes.
    extern "C" fn prepare() {
        // `try_with`: a fork while the thread ends finds its storage gone, and goes on without the locks
        let _ = HELD.try_with(|h| {
            let files = lock(&Registry::current().files);
            // after the map: a database that closes while the map is locked takes them
            let library = humemdb::lock_for_fork();
            let sqlite = hold_sqlite_mutexes();
            *h.borrow_mut() = Some(Held {
                files,
                library,
                sqlite,
            });
        });
    }

    /// In the parent after the fork: unlock them.
    extern "C" fn parent() {
        let _ = HELD.try_with(|h| h.borrow_mut().take().map(release));
    }

    /// In the child after the fork: unlock them, bump [`FORKS`], and start a [`Registry`] of its own that
    /// remembers the files that were open, so that `connect` refuses them. No Python here: the interpreter is
    /// not ready until `fork()` has returned. It allocates, which glibc, musl, and macOS allow in this handler.
    extern "C" fn child() {
        FORKS.fetch_add(1, Ordering::Relaxed);
        let held = HELD
            .try_with(|h| h.borrow_mut().take())
            .ok()
            .flatten()
            .map(release);
        let parent = Registry::current();
        let mut inherited = parent.inherited.clone();
        // a fork from a thread whose storage is already gone holds no lock: the map is read if it is free
        let unheld = match held {
            Some(_) => None,
            None => parent.files.try_lock().ok(),
        };
        if let Some(files) = held.as_ref().or(unheld.as_ref()) {
            for (name, entry) in files.iter() {
                if let Ok(held) = entry.held.try_lock() {
                    for (file, tag) in held.iter() {
                        if tag.strong_count() > 0 {
                            inherited.push((name.clone(), *file));
                        }
                    }
                }
                if entry.opened.try_lock().is_err() {
                    // another thread was opening it at the fork: it counts as open, by name only
                    inherited.push((name.clone(), None));
                }
            }
        }
        std::mem::forget(unheld);
        // the guard belongs to the parent's registry, which the child never locks again
        std::mem::forget(held);
        parent.child.get_or_init(|| {
            Box::new(Registry {
                files: Mutex::new(BTreeMap::new()),
                inherited,
                child: OnceLock::new(),
            })
        });
    }

    /// Register the handlers, once in the life of the process however often the module is made.
    pub(super) fn register() -> std::io::Result<()> {
        unsafe extern "C" {
            fn pthread_atfork(
                prepare: Option<extern "C" fn()>,
                parent: Option<extern "C" fn()>,
                child: Option<extern "C" fn()>,
            ) -> c_int;
        }
        static REGISTERED: OnceLock<c_int> = OnceLock::new();
        // SAFETY: the three are plain functions with the C ABI in a module that the interpreter never unloads
        let rc = *REGISTERED
            .get_or_init(|| unsafe { pthread_atfork(Some(prepare), Some(parent), Some(child)) });
        if rc == 0 {
            Ok(())
        } else {
            Err(std::io::Error::from_raw_os_error(rc))
        }
    }
}

#[pymodule]
fn _humemdb(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    m.add("apilevel", "2.0")?;
    // threads may share the module and connections; a connection runs one statement at a time
    m.add("threadsafety", 2)?;
    m.add("paramstyle", "qmark")?;
    m.add("sqlite_version", rusqlite::version())?;
    m.add_function(wrap_pyfunction!(connect, m)?)?;
    m.add_function(wrap_pyfunction!(limits, m)?)?;
    m.add_function(wrap_pyfunction!(fts_text, m)?)?;
    m.add_function(wrap_pyfunction!(serve, m)?)?;
    m.add_function(wrap_pyfunction!(_import_format, m)?)?;
    m.add_function(wrap_pyfunction!(repair_checksums, m)?)?;
    m.add_class::<Connection>()?;
    m.add_class::<Cursor>()?;
    m.add_class::<Transaction>()?;
    m.add_class::<Record>()?;
    m.add_class::<CypherResult>()?;
    m.add_class::<Limits>()?;
    m.add_class::<PyCounters>()?;
    m.add_class::<ImportResult>()?;
    for (name, ty) in [
        ("Warning", py.get_type::<Warning>()),
        ("Error", py.get_type::<Error>()),
        ("InterfaceError", py.get_type::<InterfaceError>()),
        ("DatabaseError", py.get_type::<DatabaseError>()),
        ("DataError", py.get_type::<DataError>()),
        ("OperationalError", py.get_type::<OperationalError>()),
        ("IntegrityError", py.get_type::<IntegrityError>()),
        ("InternalError", py.get_type::<InternalError>()),
        ("ProgrammingError", py.get_type::<ProgrammingError>()),
        ("NotSupportedError", py.get_type::<NotSupportedError>()),
    ] {
        m.add(name, ty)?;
    }
    // what an exception that the binding raises itself says, and every one before its own
    let base = py.get_type::<Error>();
    base.setattr("fix", py.None())?;
    base.setattr("neo4j_code", py.None())?;
    base.setattr("code", "internal")?;
    py.get_type::<InterfaceError>().setattr("code", "misuse")?;
    py.get_type::<ProgrammingError>()
        .setattr("code", "misuse")?;
    py.get_type::<DataError>().setattr("code", "data")?;
    // every one-time set up runs now, so that no `fork()` can fall inside one of them (#866)
    #[cfg(unix)]
    {
        humemdb::init_for_fork();
        DATE.import(py, "datetime", "date")?;
        DATETIME.import(py, "datetime", "datetime")?;
        fork::register()?;
    }
    Ok(())
}
