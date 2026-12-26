//! The index in SQLite: its tables and triggers, and what [`register`] adds to a connection.

mod index;
mod search;
mod write;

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

/// Adds to `conn` the table that the triggers of an index write to, and `humemdb_vector_search`. The database must be a file, not in memory.
pub fn register(conn: &Connection) -> Result<()> {
    register_tuned(conn, Tuning::default())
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
             AND (SELECT count(*) FROM pragma_table_info(t.name, 'main') WHERE pk > 0) = 1 \
             AND NOT EXISTS (SELECT 1 FROM pragma_index_list(t.name, 'main') WHERE origin = 'pk')",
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
    // which index the triggers are of: those of an attached database must not write into an index of `main`
    let incarnation: i64 = conn.query_row("SELECT random() | 1", [], |r| r.get(0))?;
    let into = format!("INSERT INTO {ROW}(name, id, incarnation)");
    let call = |row: &str| format!("{into} VALUES('{name}', {row}.{k}, {incarnation});");
    // the row under the old key, where the key is another one now
    let moved =
        format!("{into} SELECT '{name}', OLD.{k}, {incarnation} WHERE OLD.{k} IS NOT NEW.{k};");
    whole(conn, || {
        conn.execute_batch(&format!(
            "CREATE TABLE main.{p}_meta(k TEXT PRIMARY KEY, v);
             CREATE TABLE main.{p}_code(slot INTEGER PRIMARY KEY, id INTEGER NOT NULL, code BLOB NOT NULL);
             CREATE TABLE main.{p}_link(slot INTEGER PRIMARY KEY, links BLOB NOT NULL);
             CREATE TABLE main.{p}_log(seq INTEGER PRIMARY KEY, token INTEGER NOT NULL, slots BLOB, gone INTEGER);
             CREATE TABLE main.{p}_first(id INTEGER PRIMARY KEY, v BLOB NOT NULL);
             CREATE INDEX main.{p}_column ON {t}({c}) WHERE 0;
             CREATE TRIGGER main.{p}_insert AFTER INSERT ON {t} BEGIN {new} END;
             CREATE TRIGGER main.{p}_update AFTER UPDATE ON {t} WHEN OLD.{k} IS NOT NEW.{k} OR OLD.{c} IS NOT NEW.{c} BEGIN {moved} {new} END;
             CREATE TRIGGER main.{p}_delete AFTER DELETE ON {t} BEGIN {old} END;",
            new = call("NEW"),
            old = call("OLD"),
        ))?;
        let mut put = conn.prepare(&format!("INSERT INTO main.{p}_meta(k, v) VALUES(?1, ?2)"))?;
        put.execute(("table", table))?;
        put.execute(("column", &column))?;
        put.execute(("key", &key))?;
        put.execute(("dimensions", dimensions as i64))?;
        put.execute(("metric", metric.name()))?;
        put.execute(("format", index::FORMAT))?;
        put.execute(("incarnation", incarnation))?;
        conn.execute(
            &format!(
                "INSERT INTO main.{p}_meta(k, v) SELECT 'trigger:' || name, sql FROM main.sqlite_schema \
                 WHERE type = 'trigger' AND name IN ('{p}_insert', '{p}_update', '{p}_delete')"
            ),
            [],
        )?;
        conn.execute(
            &format!("INSERT INTO {ROW}(name, whole) VALUES(?1, 1)"),
            [name],
        )?;
        Ok(())
    })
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
