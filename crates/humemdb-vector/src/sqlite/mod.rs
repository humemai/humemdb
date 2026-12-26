//! The index in SQLite: its tables and triggers, and what [`register`] adds to a connection.

mod index;
mod search;

pub use search::compared_all;

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use parking_lot::Mutex;
use rusqlite::functions::FunctionFlags;
use rusqlite::{Connection, Error, OptionalExtension, Result};

use index::{Open, Shared};

/// The row function that the triggers call.
const ROW: &str = "humemdb_vector_row";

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

/// The two numbers of a search. For tests and measurements, not a setting for users.
#[derive(Clone, Copy, Debug)]
pub struct Tuning {
    /// up to this many rows every search compares all of them
    pub exact_up_to: usize,
    /// the length of the graph's search list; every row in it is ranked again from its vector
    pub effort: usize,
    /// the threads that build a graph over rows that are there; 0: as many as the machine has, at most 8
    pub build_threads: usize,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            exact_up_to: 100_000,
            effort: 200,
            build_threads: 0,
        }
    }
}

/// What one connection holds of the indexes it has used.
struct Session {
    tuning: Tuning,
    used: Mutex<HashMap<String, Used>>,
}

struct Used {
    shared: Arc<Shared>,
    /// what this connection's open transaction has laid over the memory copy
    open: Option<Open>,
}

fn fail(message: impl std::fmt::Display) -> Error {
    Error::UserFunctionError(format!("vector index: {message}").into())
}

/// Adds to `conn` the function that the triggers of an index call, and `humemdb_vector_search`. The database must be a file, not in memory.
pub fn register(conn: &Connection) -> Result<()> {
    register_tuned(conn, Tuning::default())
}

/// [`register`] with other numbers, for tests and measurements.
pub fn register_tuned(conn: &Connection, tuning: Tuning) -> Result<()> {
    let session = Arc::new(Session {
        tuning,
        used: Mutex::default(),
    });
    // a schema that is not trusted may still call it: it only brings an index up to what its table holds
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS;
    let s = AssertUnwindSafe(session.clone());
    conn.create_scalar_function(ROW, 2, flags, move |ctx| {
        let s = &s;
        let name: String = ctx.get(0)?;
        let id: Option<i64> = ctx.get(1)?;
        // SAFETY: the connection is used only inside this call, on the thread that runs the statement
        let conn = unsafe { ctx.get_connection() }?;
        index::write_row(&conn, s, &name, id)?;
        Ok(rusqlite::types::Null)
    })?;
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

/// Indexes `column` of `table`, whose vectors are blobs of `dimensions` `f32` numbers in little-endian order, or NULL. Rows that the
/// table holds already are taken in, on up to eight threads, within this call and its transaction: a kill, a rollback, or
/// `sqlite3_interrupt` leaves no index. A progress handler is not called while the graph is built. [`register`] comes first.
pub fn create_index(
    conn: &Connection,
    name: &str,
    table: &str,
    column: &str,
    dimensions: usize,
    metric: Metric,
) -> Result<()> {
    check_name(name)?;
    if dimensions == 0 {
        return Err(fail("a vector has at least one dimension"));
    }
    // VACUUM may renumber the rows of a table without such a key, and no trigger sees it
    let key: Option<String> = conn
        .query_row(
            "SELECT c.name FROM pragma_table_list AS t, pragma_table_info(t.name, 'main') AS c \
             WHERE t.schema = 'main' AND t.name = ?1 COLLATE NOCASE AND t.type = 'table' AND t.wr = 0 \
             AND c.pk = 1 AND upper(c.type) = 'INTEGER' \
             AND (SELECT count(*) FROM pragma_table_info(t.name, 'main') WHERE pk > 0) = 1",
            [table],
            |r| r.get(0),
        )
        .optional()?;
    let Some(key) = key else {
        return Err(fail(format!(
            "'{table}' is not a table with an INTEGER PRIMARY KEY column"
        )));
    };
    let found: Option<String> = conn
        .query_row(
            "SELECT name FROM pragma_table_xinfo(?1, 'main') WHERE name = ?2 COLLATE NOCASE",
            [table, column],
            |r| r.get(0),
        )
        .optional()?;
    let Some(column) = found else {
        return Err(fail(format!("'{table}' has no column '{column}'")));
    };
    let p = index::prefix(name);
    let (t, c, k) = (quoted(table), quoted(&column), quoted(&key));
    let call = |row: &str| format!("SELECT {ROW}('{name}', {row}.{k});");
    // the row under the old key, where the key is another one now
    let moved = format!("SELECT {ROW}('{name}', OLD.{k}) WHERE OLD.{k} IS NOT NEW.{k};");
    whole(conn, || {
        conn.execute_batch(&format!(
            "CREATE TABLE {p}_meta(k TEXT PRIMARY KEY, v);
             CREATE TABLE {p}_code(slot INTEGER PRIMARY KEY, id INTEGER NOT NULL, code BLOB NOT NULL);
             CREATE TABLE {p}_link(slot INTEGER PRIMARY KEY, links BLOB NOT NULL);
             CREATE TABLE {p}_log(seq INTEGER PRIMARY KEY, token INTEGER NOT NULL, slots BLOB, id INTEGER);
             CREATE TABLE {p}_first(n INTEGER PRIMARY KEY, v BLOB NOT NULL);
             CREATE TRIGGER {p}_insert AFTER INSERT ON {t} BEGIN {new} END;
             CREATE TRIGGER {p}_update AFTER UPDATE ON {t} WHEN OLD.{k} IS NOT NEW.{k} OR OLD.{c} IS NOT NEW.{c} BEGIN {moved} {new} END;
             CREATE TRIGGER {p}_delete AFTER DELETE ON {t} BEGIN {old} END;",
            new = call("NEW"),
            old = call("OLD"),
        ))?;
        let mut put = conn.prepare(&format!("INSERT INTO {p}_meta(k, v) VALUES(?1, ?2)"))?;
        put.execute(("table", table))?;
        put.execute(("column", &column))?;
        put.execute(("key", &key))?;
        put.execute(("dimensions", dimensions as i64))?;
        put.execute(("metric", metric.name()))?;
        conn.execute(
            &format!("INSERT INTO {p}_meta(k, v) VALUES('incarnation', random() | 1)"),
            [],
        )?;
        // no row: look at the table as a whole
        conn.query_row(&format!("SELECT {ROW}(?1, NULL)"), [name], |_| Ok(()))
    })
}

/// Removes an index, its triggers, and its tables.
pub fn drop_index(conn: &Connection, name: &str) -> Result<()> {
    check_name(name)?;
    let p = index::prefix(name);
    whole(conn, || {
        conn.execute_batch(&format!(
            "DROP TRIGGER IF EXISTS {p}_insert; DROP TRIGGER IF EXISTS {p}_update; DROP TRIGGER IF EXISTS {p}_delete;
             DROP TABLE IF EXISTS {p}_meta; DROP TABLE IF EXISTS {p}_code; DROP TABLE IF EXISTS {p}_link;
             DROP TABLE IF EXISTS {p}_log; DROP TABLE IF EXISTS {p}_first;"
        ))
    })
}
