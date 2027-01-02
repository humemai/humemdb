//! The index in SQLite: its tables and triggers, and what [`register`] adds to a connection.

mod functions;
mod index;
mod search;
#[cfg(test)]
mod work;
mod write;

pub use functions::floats;
pub use index::{ForkLock, lock_for_fork};
pub use search::compared_all;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use humemdb_vector_form::{GraphSettings, VectorType};
use parking_lot::{Mutex, ReentrantMutex};
use rusqlite::{Connection, Error, OptionalExtension, Result, ffi};

use crate::graph::CodeBits;
use index::{Open, Shared};

/// The function that the triggers call, once for each row of theirs that changed.
const ROW: &str = "humemdb_vector_row";

/// The prepared statements that a connection keeps: those of a few indexes.
const STATEMENTS: usize = 64;

/// The tables of an index: the end of the name, and the columns.
const TABLES: [(&str, &str); 8] = [
    ("meta", "(k TEXT PRIMARY KEY, v)"),
    (
        "code",
        "(slot INTEGER PRIMARY KEY, id INTEGER NOT NULL, code BLOB NOT NULL)",
    ),
    ("link", "(slot INTEGER PRIMARY KEY, links BLOB NOT NULL)"),
    (
        "same",
        "(n INTEGER PRIMARY KEY, slot INTEGER NOT NULL, id INTEGER NOT NULL)",
    ),
    ("hash", "(slot INTEGER PRIMARY KEY, hash INTEGER NOT NULL)"),
    (
        "log",
        "(seq INTEGER PRIMARY KEY, token INTEGER NOT NULL, slots BLOB, gone INTEGER, members BLOB)",
    ),
    ("first", "(id INTEGER PRIMARY KEY, v BLOB NOT NULL)"),
    ("wait", "(id INTEGER PRIMARY KEY, writes INTEGER NOT NULL)"),
];

/// The log of the formats before this one, which had no `members`: a drop removes it too, so that the index can be made again.
const OLD_LOG: (&str, &str) = (
    "log",
    "(seq INTEGER PRIMARY KEY, token INTEGER NOT NULL, slots BLOB, gone INTEGER)",
);

/// The distance of an index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Metric {
    /// `1 - cos`; 1 where either vector is all zeros
    Cosine,
    /// Euclidean
    L2,
}

impl Metric {
    fn name(self) -> &'static str {
        match self {
            Metric::Cosine => "cosine",
            Metric::L2 => "l2",
        }
    }
}

/// The vectors of an index: how many numbers each has, which the first vector tells where this does not, and their type. A count
/// alone stands for vectors of float32.
#[derive(Clone, Copy, Debug, Default)]
pub struct Vectors {
    pub dimensions: Option<usize>,
    pub vector_type: VectorType,
}

impl From<Option<usize>> for Vectors {
    fn from(dimensions: Option<usize>) -> Self {
        Self {
            dimensions,
            vector_type: VectorType::Float32,
        }
    }
}

impl From<usize> for Vectors {
    fn from(dimensions: usize) -> Self {
        Some(dimensions).into()
    }
}

/// How a search with a filter is answered: up to this many rows that the filter selects, the code of each is compared; more are searched
/// through the graph, which has to walk past the rows that the filter leaves out. In an index of more than a million rows the number is
/// larger, see `compared`. A search without a filter walks the graph as soon as
/// there is one.
pub const COMPARE_UP_TO: usize = 40_000;

/// The length of the search list where [`Tuning::search_list_size`] is `None`, but for a `k` above a third of it.
pub const SEARCH_LIST_SIZE: usize = 200;

/// The numbers of a search. Only `compare_up_to`, `search_list_size`, and `oversampling` are settings for users; the rest are for tests and measurements.
#[derive(Clone, Copy, Debug)]
pub struct Tuning {
    /// as [`COMPARE_UP_TO`]
    pub compare_up_to: usize,
    /// the length of a search's list: the candidates that the walk of the graph holds and gives back. `None`: [`SEARCH_LIST_SIZE`],
    /// or `3 * k` where that is more. `Some(n)`: `n`, or `k` where that is more. Both give way to the rows that `oversampling` rescores
    pub search_list_size: Option<usize>,
    /// minimum consecutive candidates that leave the top k unchanged before rescoring may stop
    pub miss_floor: usize,
    /// `None`: rows are rescored in the order of their codes until `miss_floor` stops it. `Some(n)`: `n * k` rows are rescored,
    /// with no early stop, and the walk is made long enough to return them. `Some(0)`: no rescoring, the codes pick the `k` rows,
    /// as `Some(1)` does
    pub oversampling: Option<usize>,
    /// the threads that build a graph over rows that are there; 0: as many as the machine has, at most 8
    pub build_threads: usize,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            compare_up_to: COMPARE_UP_TO,
            search_list_size: None,
            miss_floor: 20,
            oversampling: None,
            build_threads: 0,
        }
    }
}

/// What one connection holds of the indexes it has used.
struct Session {
    tuning: Tuning,
    used: Mutex<HashMap<String, Used>>,
    /// The names of the indexes with rows that wait for the end of this connection's transaction, and whether a search has compared
    /// many of them: then the next write puts them into the graph. Never locked while SQL runs.
    waiting: Mutex<BTreeMap<String, bool>>,
    kept: Mutex<Option<Kept>>,
}

/// A handle on the connection that keeps its prepared statements from one call to the next.
type Kept = Arc<ReentrantMutex<Connection>>;

struct Used {
    shared: Arc<Shared>,
    /// what this connection's open transaction has laid over the memory copy
    open: Option<Open>,
}

impl Session {
    fn new(tuning: Tuning) -> Self {
        Self {
            tuning,
            used: Mutex::default(),
            waiting: Mutex::default(),
            kept: Mutex::default(),
        }
    }

    /// Keeps a handle on `db` for as long as the caller, a table of this connection, lives: the end of the table must call
    /// [`Session::let_go`], since SQLite closes no connection that has statements.
    ///
    /// # Safety
    ///
    /// `db` is the connection that this session is of.
    unsafe fn keep(&self, db: *mut ffi::sqlite3) -> Result<()> {
        let mut kept = self.kept.lock();
        if kept.is_none() {
            // SAFETY: the caller's word
            let conn = unsafe { Connection::from_handle(db) }?;
            conn.set_prepared_statement_cache_capacity(STATEMENTS);
            *kept = Some(Arc::new(ReentrantMutex::new(conn)));
        }
        Ok(())
    }

    fn let_go(&self) {
        let kept = self.kept.lock().take();
        drop(kept);
    }

    /// Calls `f` with the kept handle, or with `other` where there is none.
    fn with<T>(&self, other: &Connection, f: impl FnOnce(&Connection) -> T) -> T {
        let kept = self.kept.lock().clone();
        match kept {
            Some(kept) => f(&kept.lock()),
            None => f(other),
        }
    }

    /// Notes that rows of the index `name` wait for the end of the transaction, which `conn` is told of. True where they should wait no
    /// longer.
    fn wait(&self, conn: &Connection, name: &str) -> Result<bool> {
        // first: a statement that fails here is no part of any transaction, and nothing would take the name away
        let listens = !self.waiting.lock().is_empty();
        if !listens {
            write::listen(conn)?;
        }
        let mut waiting = self.waiting.lock();
        match waiting.get_mut(name) {
            Some(hurry) => Ok(std::mem::take(hurry)),
            None => {
                waiting.insert(name.to_owned(), false);
                Ok(false)
            }
        }
    }

    /// What the connection held for a transaction that wrote is of no use once it has ended, and may be a whole graph. It must not
    /// wait: an interrupt, a full disk, or an I/O error rolls the transaction back within a statement of the write that holds the
    /// lock. What is held then is checked against the database before its next use, as always.
    fn end_of_transaction(&self) {
        self.waiting.lock().clear();
        if let Some(mut used) = self.used.try_lock() {
            for u in used.values_mut() {
                u.open = None;
            }
        }
    }
}

fn fail(message: impl std::fmt::Display) -> Error {
    Error::UserFunctionError(format!("vector index: {message}").into())
}

/// Adds to `conn` the function that the triggers of an index call, `humemdb_vector_search`, and the functions over vectors.
/// `compare_up_to` is usually [`COMPARE_UP_TO`].
pub fn register(conn: &Connection, compare_up_to: usize) -> Result<()> {
    register_tuned(
        conn,
        Tuning {
            compare_up_to,
            ..Tuning::default()
        },
    )
}

/// [`register`] with other numbers, for tests and measurements.
pub fn register_tuned(conn: &Connection, tuning: Tuning) -> Result<()> {
    add(conn, Arc::new(Session::new(tuning)))
}

fn add(conn: &Connection, session: Arc<Session>) -> Result<()> {
    write::register(conn, session.clone())?;
    functions::register(conn)?;
    search::register(conn, session)
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(fail(format!(
            "an index name is letters, digits, and '_', not '{name}'"
        )));
    }
    Ok(())
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Runs `f` under a savepoint, so that it is done as a whole or not at all, inside a transaction or outside one.
fn whole(conn: &Connection, f: impl FnOnce() -> Result<()>) -> Result<()> {
    // while another statement runs, an interrupt stays in force and the rollback below would be interrupted too, which would leave
    // a half-made index
    if conn.is_busy() {
        return Err(fail("finish the other statements of this connection first"));
    }
    conn.execute_batch("SAVEPOINT humemdb_vector")?;
    let done = f().and_then(|()| conn.execute_batch("RELEASE humemdb_vector"));
    if done.is_err() {
        // a RELEASE that fails, on a busy file for one, leaves the savepoint open; the first error is the one to report
        let _ = conn.execute_batch("ROLLBACK TO humemdb_vector; RELEASE humemdb_vector");
    }
    done
}

/// Indexes `column` of `table`, whose values are `vectors`, as blobs, or NULL. The other indexes of the column have the same type. Rows that the table holds already are taken in, on up to eight threads, within this
/// call and its transaction: a kill, a rollback, or `sqlite3_interrupt` leaves no index. A progress handler is not called while the
/// graph is built. [`register`] comes first.
pub fn create_index(
    conn: &Connection,
    name: &str,
    table: &str,
    column: &str,
    vectors: impl Into<Vectors>,
    metric: Metric,
) -> Result<()> {
    let graph = GraphSettings::default();
    create_index_with(conn, name, table, column, vectors, metric, graph)
}

/// Like [`create_index`], with other settings of the graph. Fewer bits for each number of its codes, fewer links, and a shorter
/// build list take less memory or time at the cost of potentially lower recall.
pub fn create_index_with(
    conn: &Connection,
    name: &str,
    table: &str,
    column: &str,
    vectors: impl Into<Vectors>,
    metric: Metric,
    graph: GraphSettings,
) -> Result<()> {
    make(
        conn,
        name,
        table,
        None,
        column,
        vectors.into(),
        metric,
        graph,
    )
}

/// The integers that stand for the rows of a table whose key is not an `INTEGER PRIMARY KEY`.
#[derive(Clone, Copy, Debug)]
pub struct Keys<'a> {
    /// a table with an `INTEGER PRIMARY KEY`, the row's integer, and the row's own key in a column named `key`
    pub table: &'a str,
    /// the column of the indexed table that `key` holds the values of
    pub column: &'a str,
}

/// [`create_index`] for a table whose rows are known by the integers of `keys`, which are the row ids of a search too. The index
/// follows the key table: whoever writes a row of `table` takes its entry out of the key table, and puts the row's key there again
/// with a new integer.
pub fn create_index_over_keys(
    conn: &Connection,
    name: &str,
    table: &str,
    keys: Keys<'_>,
    column: &str,
    vectors: impl Into<Vectors>,
    metric: Metric,
) -> Result<()> {
    create_index_over_keys_with(
        conn,
        name,
        table,
        keys,
        column,
        vectors,
        metric,
        GraphSettings::default(),
    )
}

/// Like [`create_index_over_keys`], with other settings of the graph.
#[allow(clippy::too_many_arguments)]
pub fn create_index_over_keys_with(
    conn: &Connection,
    name: &str,
    table: &str,
    keys: Keys<'_>,
    column: &str,
    vectors: impl Into<Vectors>,
    metric: Metric,
    graph: GraphSettings,
) -> Result<()> {
    make(
        conn,
        name,
        table,
        Some(keys),
        column,
        vectors.into(),
        metric,
        graph,
    )
}

/// The `INTEGER PRIMARY KEY` of a table: `VACUUM` may renumber the rows of a table without one, and no trigger sees it.
fn integer_key(conn: &Connection, table: &str) -> Result<String> {
    conn.query_row(
        "SELECT c.name FROM temp.pragma_table_list AS t, temp.pragma_table_info(t.name, 'main') AS c \
         WHERE t.schema = 'main' AND t.name = ?1 COLLATE NOCASE AND t.type = 'table' AND t.wr = 0 \
         AND c.pk = 1 AND upper(c.type) = 'INTEGER' \
         AND (SELECT count(*) FROM temp.pragma_table_info(t.name, 'main') WHERE pk > 0) = 1 \
         AND NOT EXISTS (SELECT 1 FROM temp.pragma_index_list(t.name, 'main') WHERE origin = 'pk')",
        [table],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| {
        fail(format!(
            "'{table}' is not a table with an INTEGER PRIMARY KEY column"
        ))
    })
}

/// The column as the table writes it.
fn column_of(conn: &Connection, table: &str, column: &str) -> Result<String> {
    conn.query_row(
        "SELECT name FROM temp.pragma_table_xinfo(?1, 'main') WHERE name = ?2 COLLATE NOCASE",
        [table, column],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| fail(format!("'{table}' has no column '{column}'")))
}

/// Whether the table computes the column (`GENERATED ALWAYS AS`).
fn computed(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    conn.query_row(
        "SELECT hidden IN (2, 3) FROM temp.pragma_table_xinfo(?1, 'main') WHERE name = ?2",
        [table, column],
        |r| r.get(0),
    )
}

#[allow(clippy::too_many_arguments)]
fn make(
    conn: &Connection,
    name: &str,
    table: &str,
    keys: Option<Keys<'_>>,
    column: &str,
    vectors: Vectors,
    metric: Metric,
    graph: GraphSettings,
) -> Result<()> {
    let dimensions = vectors.dimensions;
    check_name(name)?;
    if dimensions.is_some_and(|d| !vectors.vector_type.takes(d)) {
        let t = vectors.vector_type;
        return Err(fail(format!(
            "a {} vector has a multiple of {} dimensions",
            t.name(),
            t.per_byte()
        )));
    }
    if !graph.is_valid() {
        let (degrees, lists) = (GraphSettings::MAX_DEGREES, GraphSettings::BUILD_LIST_SIZES);
        return Err(fail(format!(
            "quantization_bits is 1, 2, 4, 8, 16, or 32, max_degree from {} to {}, and build_list_size from {} to {}, not {}, {}, and {}",
            degrees.start(),
            degrees.end(),
            lists.start(),
            lists.end(),
            graph.quantization_bits,
            graph.max_degree,
            graph.build_list_size
        )));
    }
    let Some(bits) = CodeBits::from_width(graph.quantization_bits) else {
        return Err(fail(format!(
            "quantization_bits = {} needs a little-endian machine",
            graph.quantization_bits
        )));
    };
    index::fits_codes(bits, dimensions.unwrap_or(0))?;
    write::refuse_shadows(conn)?;
    if dimensions == Some(0) {
        return Err(fail("a vector has at least one dimension"));
    }
    // the table that the triggers are on
    let followed = keys.map_or(table, |k| k.table);
    let key = integer_key(conn, followed)?;
    let column = column_of(conn, table, column)?;
    let watched = match keys {
        Some(k) => column_of(conn, k.table, "key")?,
        None => column.clone(),
    };
    let p = index::prefix(name);
    let (t, c, k) = (quoted(followed), quoted(&watched), quoted(&key));
    let call = |row: &str, only: &str| {
        format!(
            "INSERT INTO {p}_meta(k, v) SELECT 'row', {row}.{k}{only}; SELECT {ROW}('{name}'){only};"
        )
    };
    // the row under the old key, where the key is another one now
    let moved = call("OLD", &format!(" WHERE OLD.{k} IS NOT NEW.{k}"));
    // An update of other columns leaves the index alone, also in a program that does not have its functions. The key has these
    // names too, and an update names no computed column.
    let of = if computed(conn, followed, &watched)? {
        String::new()
    } else {
        format!(" OF {k}, {c}, rowid, _rowid_, oid")
    };
    whole(conn, || {
        for (table, columns) in TABLES {
            conn.execute_batch(&format!("CREATE TABLE main.{p}_{table}{columns}"))?;
        }
        conn.execute_batch(&format!(
            "CREATE INDEX main.{p}_hashed ON {p}_hash(hash);
             CREATE INDEX main.{p}_sames ON {p}_same(slot, id);
             CREATE INDEX main.{p}_column ON {vectors}({vector}) WHERE 0;
             CREATE TRIGGER main.{p}_insert AFTER INSERT ON {t} BEGIN {new} END;
             CREATE TRIGGER main.{p}_update AFTER UPDATE{of} ON {t} WHEN OLD.{k} IS NOT NEW.{k} OR OLD.{c} IS NOT NEW.{c} BEGIN {moved} {new} END;
             CREATE TRIGGER main.{p}_delete AFTER DELETE ON {t} BEGIN {old} END;",
            new = call("NEW", ""),
            old = call("OLD", ""),
            vectors = quoted(table),
            vector = quoted(&column),
        ))?;
        let mut put = conn.prepare(&format!("INSERT INTO main.{p}_meta(k, v) VALUES(?1, ?2)"))?;
        put.execute(("table", table))?;
        put.execute(("column", &column))?;
        put.execute(("key", &key))?;
        if let Some(k) = keys {
            put.execute(("keys", k.table))?;
            put.execute(("keyed", column_of(conn, table, k.column)?))?;
        }
        if let Some(d) = dimensions {
            put.execute(("dimensions", d as i64))?;
        }
        put.execute(("metric", metric.name()))?;
        put.execute(("type", vectors.vector_type.name()))?;
        put.execute(("format", index::format_of(graph.quantization_bits)))?;
        let default = GraphSettings::default();
        if graph.quantization_bits != default.quantization_bits {
            put.execute(("bits", graph.quantization_bits))?;
        }
        if graph.max_degree != default.max_degree {
            put.execute(("max_degree", graph.max_degree))?;
        }
        if graph.build_list_size != default.build_list_size {
            put.execute(("build_list_size", graph.build_list_size))?;
        }
        // which index this is, for the copies in memory: one that is made anew has another
        let incarnation: i64 = conn.query_row("SELECT random() | 1", [], |r| r.get(0))?;
        put.execute(("incarnation", incarnation))?;
        keep_triggers(conn, &p)?;
        // no row: the table as a whole
        put.execute(("row", None::<i64>))?;
        conn.query_row(&format!("SELECT {ROW}(?1)"), [name], |_| Ok(()))
    })
}

/// Says that the table of an index is called `to` now: `ALTER TABLE` renames it in the triggers only.
pub fn table_renamed(conn: &Connection, name: &str, to: &str) -> Result<()> {
    check_name(name)?;
    let p = index::prefix(name);
    conn.execute(
        &format!("UPDATE main.{p}_meta SET v = ?1 WHERE k = 'table'"),
        [to],
    )?;
    keep_triggers(conn, &p)
}

/// Says that the column `from` of the table of an index, its vector or its key, is called `to` now.
pub fn column_renamed(conn: &Connection, name: &str, from: &str, to: &str) -> Result<()> {
    check_name(name)?;
    let p = index::prefix(name);
    // over a key table, `key` is a column of that table
    conn.execute(
        &format!(
            "UPDATE main.{p}_meta SET v = ?2 WHERE v = ?1 COLLATE NOCASE AND (k IN ('column', 'keyed') \
             OR k = 'key' AND NOT EXISTS (SELECT 1 FROM main.{p}_meta WHERE k = 'keys'))"
        ),
        [from, to],
    )?;
    keep_triggers(conn, &p)
}

/// Writes down the triggers of an index as they are: by them [`Meta`](index::Meta) sees that the index follows its table.
fn keep_triggers(conn: &Connection, p: &str) -> Result<()> {
    conn.execute(
        &format!(
            "INSERT OR REPLACE INTO main.{p}_meta(k, v) SELECT 'trigger:' || name, sql FROM main.sqlite_schema \
             WHERE type = 'trigger' AND name IN ('{p}_insert', '{p}_update', '{p}_delete')"
        ),
        [],
    )
    .map(drop)
}

/// Whether the database has an index of this name. A table that only has the name of an index's own is none.
pub fn has_index(conn: &Connection, name: &str) -> Result<bool> {
    check_name(name)?;
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = ?1 AND sql = 'CREATE TABLE ' || name || ?2)",
        [&format!("{}_meta", index::prefix(name)), TABLES[0].1],
        |r| r.get(0),
    )
}

/// The type of the vectors of an index; that of an index that is not there is `Float32`.
pub fn vector_type(conn: &Connection, name: &str) -> Result<VectorType> {
    if !has_index(conn, name)? {
        return Ok(VectorType::Float32);
    }
    let t: Option<String> = conn
        .query_row(
            &format!(
                "SELECT v FROM main.{}_meta WHERE k = 'type'",
                index::prefix(name)
            ),
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(t.and_then(|t| VectorType::named(&t)).unwrap_or_default())
}

/// The settings of an index's graph. For catalog inspection, a missing or unrecognized setting is its default. Graph reads and
/// writes validate the format separately.
pub fn graph_settings(conn: &Connection, name: &str) -> Result<GraphSettings> {
    let mut graph = GraphSettings::default();
    if !has_index(conn, name)? {
        return Ok(graph);
    }
    let sql = format!(
        "SELECT v FROM main.{}_meta WHERE k = ?1",
        index::prefix(name)
    );
    let mut q = conn.prepare(&sql)?;
    let mut held = |k: &str| {
        q.query_row([k], |r| Ok(r.get::<_, u16>(0).ok()))
            .optional()
            .map(Option::flatten)
    };
    if let Some(bits) = held("bits")?
        .and_then(|b| u8::try_from(b).ok())
        .filter(|b| GraphSettings::QUANTIZATION_BITS.contains(b))
    {
        graph.quantization_bits = bits;
    }
    if let Some(n) = held("max_degree")?.filter(|n| GraphSettings::MAX_DEGREES.contains(n)) {
        graph.max_degree = n;
    }
    if let Some(n) =
        held("build_list_size")?.filter(|n| GraphSettings::BUILD_LIST_SIZES.contains(n))
    {
        graph.build_list_size = n;
    }
    Ok(graph)
}

/// Removes an index, its triggers, and its tables. An error where there is no such index: nothing is dropped by its name alone.
pub fn drop_index(conn: &Connection, name: &str) -> Result<()> {
    // with no record of the caller's own, the table must also say that it is an index's
    let marked = || {
        let meta = format!("{}_meta", index::prefix(name));
        conn.query_row(
            &format!("SELECT EXISTS (SELECT 1 FROM main.{meta} WHERE k = 'incarnation')"),
            [],
            |r| r.get(0),
        )
    };
    if !(has_index(conn, name)? && marked()?) {
        return Err(fail(format!("no index '{name}'")));
    }
    drop_remains(conn, name)
}

/// [`drop_index`] for a caller that has its own record of the index, which may have lost some of its tables: removes what is there.
/// Only a table that is exactly as [`create_index`] makes it is the index's own; any other under its name stays.
pub fn drop_remains(conn: &Connection, name: &str) -> Result<()> {
    check_name(name)?;
    let p = index::prefix(name);
    let ours = |kind: &str, object: &str, test: &str, text: &str| -> Result<bool> {
        conn.query_row(
            &format!(
                "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = ?1 AND name = ?2 AND {test})"
            ),
            [kind, object, text],
            |r| r.get(0),
        )
    };
    whole(conn, || {
        // SQLite rewrites the text of a trigger, and of the index, when what they are on is renamed
        for event in ["insert", "update", "delete"] {
            let trigger = format!("{p}_{event}");
            if ours("trigger", &trigger, "instr(sql, ?3)", &format!(" {ROW}("))? {
                conn.execute_batch(&format!("DROP TRIGGER main.{trigger}"))?;
            }
        }
        let column = format!("{p}_column");
        if ours("index", &column, "sql GLOB ?3", "CREATE INDEX * WHERE 0")? {
            conn.execute_batch(&format!("DROP INDEX main.{column}"))?;
        }
        for (table, columns) in TABLES.into_iter().chain([OLD_LOG]) {
            let table = format!("{p}_{table}");
            if ours(
                "table",
                &table,
                "sql = ?3",
                &format!("CREATE TABLE {table}{columns}"),
            )? {
                conn.execute_batch(&format!("DROP TABLE main.{table}"))?;
            }
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use super::*;

    /// A file of its own with 300 rows under an index `i`, and the session of its connection.
    fn indexed(name: &str, journal: &str) -> (PathBuf, Connection, Arc<Session>) {
        let path =
            std::env::temp_dir().join(format!("humemdb-vector-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let conn = Connection::open(&path).unwrap();
        conn.query_row(&format!("PRAGMA journal_mode = {journal}"), [], |_| Ok(()))
            .unwrap();
        let session = Arc::new(Session::new(Tuning::default()));
        add(&conn, session.clone()).unwrap();
        conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
            .unwrap();
        for id in 1..=300 {
            insert(&conn, id);
        }
        create_index(&conn, "i", "t", "v", 2, Metric::L2).unwrap();
        (path, conn, session)
    }

    fn insert(conn: &Connection, id: i64) {
        let v: Vec<u8> = [(id % 20) as f32, (id / 20) as f32]
            .iter()
            .flat_map(|x| x.to_le_bytes())
            .collect();
        conn.execute("INSERT INTO t(id, v) VALUES(?1, ?2)", (id, v))
            .unwrap();
    }

    #[test]
    fn what_a_transaction_laid_over_the_graph_goes_when_it_ends() {
        let (path, conn, session) = indexed("held", "WAL");
        let held = || {
            let used = session.used.lock();
            used.values().filter(|u| u.open.is_some()).count()
        };
        assert_eq!(held(), 0, "after create_index");
        for (id, end) in [(301, "COMMIT"), (302, "ROLLBACK")] {
            conn.execute_batch("BEGIN").unwrap();
            insert(&conn, id);
            assert_eq!(held(), 0, "the row waits");
            *session.waiting.lock().get_mut("i").unwrap() = true;
            insert(&conn, id + 10);
            assert_eq!(held(), 1);
            conn.execute_batch(end).unwrap();
            assert_eq!(held(), 0, "after {end}");
            assert!(session.waiting.lock().is_empty());
        }
        drop(conn);
        std::fs::remove_file(path).unwrap();
    }

    /// The shared copy is read with the metric of what is read, not of the transaction of the connection that asks for it.
    #[test]
    fn an_index_made_anew_and_rolled_back_leaves_the_copy_its_metric_and_center() {
        let (path, conn, session) = indexed("anew", "WAL");
        drop((conn, session));
        let conn = Connection::open(&path).unwrap();
        let session = Arc::new(Session::new(Tuning::default()));
        add(&conn, session.clone()).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        drop_index(&conn, "i").unwrap();
        create_index(&conn, "i", "t", "v", 2, Metric::Cosine).unwrap();
        conn.execute_batch("ROLLBACK").unwrap();
        let mut held = session.used.lock();
        let meta = index::Meta::read(&conn, "i").unwrap();
        index::used(&conn, &meta, &mut held).unwrap();
        drop(held);
        let shared = session.used.lock()["humemdb_vector_i"].shared.clone();
        let cosine = shared.store.read().coder.as_ref().map(|c| c.cosine());
        assert_eq!(cosine, Some(false));
        let center: Option<Vec<u8>> = shared
            .store
            .read()
            .coder
            .as_ref()
            .map(|c| c.center().iter().flat_map(|x| x.to_le_bytes()).collect());
        let kept: Vec<u8> = conn
            .query_row(
                "SELECT v FROM humemdb_vector_i_meta WHERE k = 'center'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(center, Some(kept));
        drop(conn);
        std::fs::remove_file(path).unwrap();
    }

    /// A child of a fork gets a shared copy of its own, with a reader connection of its own.
    #[cfg(unix)]
    #[test]
    fn a_child_of_a_fork_gets_its_own_copy() {
        // a lock that another test's thread holds at the fork is never let go in the child: fork in a process that runs no other
        if std::env::var_os("HUMEMDB_VECTOR_FORK").is_none() {
            let alone = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "--test-threads=1"])
                .arg("sqlite::tests::a_child_of_a_fork_gets_its_own_copy")
                .env("HUMEMDB_VECTOR_FORK", "1")
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&alone.stdout);
            assert!(
                alone.status.success() && said.contains("1 passed"),
                "{said}"
            );
            return;
        }
        let (path, conn, session) = indexed("fork", "WAL");
        insert(&conn, 301);
        let parents = session.used.lock()["humemdb_vector_i"].shared.clone();
        // SAFETY: the child opens its own connection and leaves with `_exit`
        let child = unsafe { libc::fork() };
        if child == 0 {
            // a panic must not get to the harness, which would end the child as one that passed
            let same = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let own = Connection::open(&path).unwrap();
                let session = Arc::new(Session::new(Tuning::default()));
                add(&own, session.clone()).unwrap();
                insert(&own, 302);
                Arc::ptr_eq(&session.used.lock()["humemdb_vector_i"].shared, &parents)
            }));
            // SAFETY: ends the child without running what the parent's process would run at its end
            unsafe { libc::_exit(same.map_or(2, i32::from)) };
        }
        assert!(child > 0);
        let mut status = -1;
        let end = std::time::Instant::now() + Duration::from_secs(60);
        // SAFETY: `status` is written by the call
        while unsafe { libc::waitpid(child, &mut status, libc::WNOHANG) } == 0 {
            if std::time::Instant::now() > end {
                // SAFETY: the child of this test
                unsafe { libc::kill(child, libc::SIGKILL) };
                panic!("the child did not end");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(status, 0, "the child used its parent's copy");
        drop((parents, conn));
        std::fs::remove_file(path).unwrap();
    }

    /// Without a write-ahead log a reader's transaction holds off every commit.
    #[test]
    fn a_commit_does_not_wait_for_a_walk_through_the_copy() {
        let (path, conn, session) = indexed("commit", "DELETE");
        insert(&conn, 301);
        let shared = session.used.lock()["humemdb_vector_i"].shared.clone();
        // a walk holds the copy while another thread brings it up to date
        let walk = shared.store.read_arc();
        let other = shared.clone();
        let catching = std::thread::spawn(move || other.catch_up("humemdb_vector_i"));
        std::thread::sleep(Duration::from_millis(500));
        let writer = Connection::open(&path).unwrap();
        writer.busy_timeout(Duration::ZERO).unwrap();
        writer.execute_batch("CREATE TABLE x(a)").unwrap();
        drop(walk);
        catching.join().unwrap();
        drop((writer, conn));
        std::fs::remove_file(path).unwrap();
    }
}
