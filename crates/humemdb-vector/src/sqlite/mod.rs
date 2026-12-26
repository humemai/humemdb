//! The index in SQLite: its tables and triggers, and what [`register`] adds to a connection.

mod functions;
mod index;
mod search;
mod write;

pub use functions::floats;
pub use index::{ForkLock, lock_for_fork};
pub use search::compared_all;

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use rusqlite::{Connection, Error, OptionalExtension, Result};

use index::{Open, Shared};

/// The table that the triggers write to, one row for each row of theirs that changed. A table and not a function, so that the
/// connection hears of its commit and its rollback.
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

/// The usual limit of [`compares_all`].
pub const COMPARE_UP_TO: usize = 100_000;

/// The one rule of how a search is answered, for a whole table and for the rows that a filter selects: up to `limit` rows, each of
/// them is compared, which is exact; more are searched through the graph.
pub fn compares_all(rows: usize, limit: usize) -> bool {
    rows <= limit
}

/// The two numbers of a search. For tests and measurements, not a setting for users.
#[derive(Clone, Copy, Debug)]
pub struct Tuning {
    /// the limit of [`compares_all`]
    pub exact_up_to: usize,
    /// the length of the graph's search list; every row in it is ranked again from its vector
    pub effort: usize,
    /// the threads that build a graph over rows that are there; 0: as many as the machine has, at most 8
    pub build_threads: usize,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            exact_up_to: COMPARE_UP_TO,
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

impl Session {
    /// What the connection held for a transaction that wrote is of no use once it has ended, and may be a whole graph. It must not
    /// wait: an interrupt, a full disk, or an I/O error rolls the transaction back within a statement of the write that holds the
    /// lock. What is held then is checked against the database before its next use, as always.
    fn end_of_transaction(&self) {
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

/// Adds to `conn` the table that the triggers of an index write to, `humemdb_vector_search`, and the functions over vectors.
/// `compare_up_to` is the limit of [`compares_all`], usually [`COMPARE_UP_TO`].
pub fn register(conn: &Connection, compare_up_to: usize) -> Result<()> {
    register_tuned(
        conn,
        Tuning {
            exact_up_to: compare_up_to,
            ..Tuning::default()
        },
    )
}

/// [`register`] with other numbers, for tests and measurements.
pub fn register_tuned(conn: &Connection, tuning: Tuning) -> Result<()> {
    let session = Arc::new(Session {
        tuning,
        used: Mutex::default(),
    });
    add(conn, session)
}

fn add(conn: &Connection, session: Arc<Session>) -> Result<()> {
    write::register(conn, ROW, session.clone())?;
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

/// Indexes `column` of `table`, whose vectors are blobs of `dimensions` `f32` numbers in little-endian order, or NULL. Without
/// `dimensions` the first vector gives them. Rows that the table holds already are taken in, on up to eight threads, within this
/// call and its transaction: a kill, a rollback, or `sqlite3_interrupt` leaves no index. A progress handler is not called while the
/// graph is built. [`register`] comes first.
pub fn create_index(
    conn: &Connection,
    name: &str,
    table: &str,
    column: &str,
    dimensions: impl Into<Option<usize>>,
    metric: Metric,
) -> Result<()> {
    make(conn, name, table, None, column, dimensions.into(), metric)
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
    dimensions: impl Into<Option<usize>>,
    metric: Metric,
) -> Result<()> {
    make(
        conn,
        name,
        table,
        Some(keys),
        column,
        dimensions.into(),
        metric,
    )
}

/// The `INTEGER PRIMARY KEY` of a table: `VACUUM` may renumber the rows of a table without one, and no trigger sees it.
fn integer_key(conn: &Connection, table: &str) -> Result<String> {
    conn.query_row(
        "SELECT c.name FROM pragma_table_list AS t, pragma_table_info(t.name, 'main') AS c \
         WHERE t.schema = 'main' AND t.name = ?1 COLLATE NOCASE AND t.type = 'table' AND t.wr = 0 \
         AND c.pk = 1 AND upper(c.type) = 'INTEGER' \
         AND (SELECT count(*) FROM pragma_table_info(t.name, 'main') WHERE pk > 0) = 1 \
         AND NOT EXISTS (SELECT 1 FROM pragma_index_list(t.name, 'main') WHERE origin = 'pk')",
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
        "SELECT name FROM pragma_table_xinfo(?1, 'main') WHERE name = ?2 COLLATE NOCASE",
        [table, column],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| fail(format!("'{table}' has no column '{column}'")))
}

/// Whether the table computes the column (`GENERATED ALWAYS AS`).
fn computed(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    conn.query_row(
        "SELECT hidden IN (2, 3) FROM pragma_table_xinfo(?1, 'main') WHERE name = ?2",
        [table, column],
        |r| r.get(0),
    )
}

fn make(
    conn: &Connection,
    name: &str,
    table: &str,
    keys: Option<Keys<'_>>,
    column: &str,
    dimensions: Option<usize>,
    metric: Metric,
) -> Result<()> {
    check_name(name)?;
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
    // which index the triggers are of: those of an attached database must not write into an index of `main`
    let incarnation: i64 = conn.query_row("SELECT random() | 1", [], |r| r.get(0))?;
    let into = format!("INSERT INTO {ROW}(name, id, incarnation)");
    let call = |row: &str| format!("{into} VALUES('{name}', {row}.{k}, {incarnation});");
    // the row under the old key, where the key is another one now
    let moved =
        format!("{into} SELECT '{name}', OLD.{k}, {incarnation} WHERE OLD.{k} IS NOT NEW.{k};");
    // An update of other columns leaves the index alone, also in a program that does not have its functions. The key has these
    // names too, and an update names no computed column.
    let of = if computed(conn, followed, &watched)? {
        String::new()
    } else {
        format!(" OF {k}, {c}, rowid, _rowid_, oid")
    };
    whole(conn, || {
        conn.execute_batch(&format!(
            "CREATE TABLE main.{p}_meta(k TEXT PRIMARY KEY, v);
             CREATE TABLE main.{p}_code(slot INTEGER PRIMARY KEY, id INTEGER NOT NULL, code BLOB NOT NULL);
             CREATE TABLE main.{p}_link(slot INTEGER PRIMARY KEY, links BLOB NOT NULL);
             CREATE TABLE main.{p}_log(seq INTEGER PRIMARY KEY, token INTEGER NOT NULL, slots BLOB, gone INTEGER);
             CREATE TABLE main.{p}_first(id INTEGER PRIMARY KEY, v BLOB NOT NULL);
             CREATE INDEX main.{p}_column ON {vectors}({vector}) WHERE 0;
             CREATE TRIGGER main.{p}_insert AFTER INSERT ON {t} BEGIN {new} END;
             CREATE TRIGGER main.{p}_update AFTER UPDATE{of} ON {t} WHEN OLD.{k} IS NOT NEW.{k} OR OLD.{c} IS NOT NEW.{c} BEGIN {moved} {new} END;
             CREATE TRIGGER main.{p}_delete AFTER DELETE ON {t} BEGIN {old} END;",
            new = call("NEW"),
            old = call("OLD"),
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
        put.execute(("format", index::FORMAT))?;
        put.execute(("incarnation", incarnation))?;
        keep_triggers(conn, &p)?;
        conn.execute(
            &format!("INSERT INTO {ROW}(name, whole) VALUES(?1, 1)"),
            [name],
        )?;
        Ok(())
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

/// Whether the database has an index of this name.
pub fn has_index(conn: &Connection, name: &str) -> Result<bool> {
    check_name(name)?;
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = ?1 COLLATE NOCASE)",
        [format!("{}_meta", index::prefix(name))],
        |r| r.get(0),
    )
}

/// The bytes of the pages with the vectors that a search of each index reads where it compares all rows, for a page cache that holds
/// them: a vector that does not fit in what is left of a page starts another one. It reads the size of an index, not its rows, and
/// does not count long values in the other columns.
pub fn compared_bytes(conn: &Connection, limit: usize) -> Result<u64> {
    let metas: Vec<String> = conn
        .prepare("SELECT name FROM main.sqlite_schema WHERE type = 'table' AND name GLOB 'humemdb_vector_*_meta'")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_>>()?;
    let page: i64 = conn.query_row("PRAGMA main.page_size", [], |r| r.get(0))?;
    let page = page as u64;
    let mut bytes = 0;
    for meta in metas {
        let code = quoted(&format!("{}_code", &meta[..meta.len() - "_meta".len()]));
        let sizes = conn.query_row(
            &format!(
                "SELECT coalesce((SELECT v FROM main.{} WHERE k = 'dimensions'), 0), \
                     coalesce((SELECT max(slot) + 1 FROM main.{code}), 0)",
                quoted(&meta)
            ),
            [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        );
        match sizes {
            Ok((dimensions, rows)) => {
                // with the row's header and a few small columns
                let row = dimensions.max(0) as u64 * 4 + 64;
                let row = if row > page {
                    row.next_multiple_of(page)
                } else {
                    page / (page / row)
                };
                bytes += row * (rows.max(0) as u64).min(limit as u64);
            }
            // another connection dropped it after the names were read
            Err(e) if e.to_string().contains("no such table") => {}
            Err(e) => return Err(e),
        }
    }
    Ok(bytes)
}

/// Removes an index, its triggers, and its tables. An error where there is no such index: nothing is dropped by its name alone.
pub fn drop_index(conn: &Connection, name: &str) -> Result<()> {
    check_name(name)?;
    let p = index::prefix(name);
    whole(conn, || {
        let ours = conn
            .query_row(
                &format!("SELECT 1 FROM main.{p}_meta WHERE k = 'incarnation'"),
                [],
                |_| Ok(()),
            )
            .optional();
        match ours {
            Ok(Some(())) => {}
            Ok(None) => return Err(fail(format!("no index '{name}'"))),
            // no such table or column; anything else, a locked file for one, is SQLite's own error
            Err(e) if e.to_string().contains("no such") => {
                return Err(fail(format!("no index '{name}' ({e})")));
            }
            Err(e) => return Err(e),
        }
        conn.execute_batch(&format!(
            "DROP TRIGGER IF EXISTS main.{p}_insert; DROP TRIGGER IF EXISTS main.{p}_update; DROP TRIGGER IF EXISTS main.{p}_delete;
             DROP INDEX IF EXISTS main.{p}_column;
             DROP TABLE IF EXISTS main.{p}_meta; DROP TABLE IF EXISTS main.{p}_code; DROP TABLE IF EXISTS main.{p}_link;
             DROP TABLE IF EXISTS main.{p}_log; DROP TABLE IF EXISTS main.{p}_first;"
        ))
    })
}

/// What is left of an index whose `_meta` table is gone, so that [`drop_index`] cannot tell it: the
/// tables that have the columns of an index's own and the empty index of the column. Anything else
/// under those names stays. For a caller that has its own record of the index; the triggers on the
/// indexed table are that record's to name.
pub fn drop_remains(conn: &Connection, name: &str) -> Result<()> {
    check_name(name)?;
    let p = index::prefix(name);
    whole(conn, || {
        for (table, columns) in [
            ("code", "slot,id,code"),
            ("link", "slot,links"),
            ("log", "seq,token,slots,gone"),
            ("first", "id,v"),
        ] {
            let ours: bool = conn.query_row(
                "SELECT ifnull(group_concat(name, ','), '') = ?2 \
                 FROM (SELECT name FROM pragma_table_info(?1, 'main') ORDER BY cid)",
                [format!("{p}_{table}"), columns.to_owned()],
                |r| r.get(0),
            )?;
            if ours {
                conn.execute_batch(&format!("DROP TABLE main.{p}_{table}"))?;
            }
        }
        let ours: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema \
             WHERE type = 'index' AND name = ?1 AND sql LIKE '% WHERE 0')",
            [format!("{p}_column")],
            |r| r.get(0),
        )?;
        if ours {
            conn.execute_batch(&format!("DROP INDEX main.{p}_column"))?;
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
        let session = Arc::new(Session {
            tuning: Tuning::default(),
            used: Mutex::default(),
        });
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
            assert_eq!(held(), 1);
            conn.execute_batch(end).unwrap();
            assert_eq!(held(), 0, "after {end}");
        }
        drop(conn);
        std::fs::remove_file(path).unwrap();
    }

    /// The shared copy is read with the metric of what is read, not of the transaction of the connection that asks for it.
    #[test]
    fn an_index_made_anew_and_rolled_back_leaves_the_copy_its_metric() {
        let (path, conn, session) = indexed("anew", "WAL");
        drop((conn, session));
        let conn = Connection::open(&path).unwrap();
        let session = Arc::new(Session {
            tuning: Tuning::default(),
            used: Mutex::default(),
        });
        add(&conn, session.clone()).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        drop_index(&conn, "i").unwrap();
        create_index(&conn, "i", "t", "v", 2, Metric::Cosine).unwrap();
        conn.execute_batch("ROLLBACK").unwrap();
        let shared = session.used.lock()["humemdb_vector_i"].shared.clone();
        let cosine = shared.store.read().coder.as_ref().map(|c| c.cosine());
        assert_eq!(cosine, Some(false));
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
                let session = Arc::new(Session {
                    tuning: Tuning::default(),
                    used: Mutex::default(),
                });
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
