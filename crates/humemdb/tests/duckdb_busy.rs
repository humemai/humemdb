//! The writes of the DuckDB copy take their turn behind the handle's own writes (#991).
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Options, Progress, Value};
use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::{Duration, Instant};

/// Stops the writer when the test ends, also by a failed assertion: the scope waits for the thread.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// A catch-up writes the copy's token to SQLite. With write blocks back to back, it gets its turn after the block that
/// runs, not only when it happens to ask in the moment between two of them.
#[test]
fn a_forced_read_takes_its_turn_behind_a_writer_that_never_stops() {
    let dir = std::env::temp_dir().join(format!("humemdb-busy-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)")
        .unwrap();
    let count = "SELECT count(*) FROM t";
    db.query_on(count, &[], Engine::DuckDb).unwrap();

    let stop = AtomicBool::new(false);
    let written = AtomicUsize::new(0);
    std::thread::scope(|s| {
        s.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                db.transaction(|t| {
                    t.execute("INSERT INTO t (a) VALUES (1)", &[])?;
                    // the block holds SQLite's write lock for longer than a busy handler sleeps
                    std::thread::sleep(Duration::from_millis(200));
                    Ok(())
                })
                .unwrap();
                written.fetch_add(1, Ordering::Relaxed);
            }
        });
        let (send, got) = std::sync::mpsc::channel();
        let (db, written, stopped) = (&db, &written, &stop);
        s.spawn(move || {
            for _ in 0..3 {
                let before = written.load(Ordering::Relaxed);
                while written.load(Ordering::Relaxed) == before && !stopped.load(Ordering::Relaxed)
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                let read = db.query_on(count, &[], Engine::DuckDb);
                if send.send((before, read)).is_err() {
                    break;
                }
            }
        });
        let _stop = Stop(&stop);
        for _ in 0..3 {
            let read = got.recv_timeout(Duration::from_secs(30));
            let (before, read) = read.expect("the read did not end while the writer wrote");
            let read = read.unwrap();
            assert_eq!(read.engine, Engine::DuckDb, "{}", read.reason);
            let Value::Integer(n) = read.rows.to_values()[0][0] else {
                panic!("no count");
            };
            assert!(n as usize >= before, "{n} rows after {before} blocks");
        }
    });
    let _ = std::fs::remove_dir_all(dir);
}

const COUNT: &str = "SELECT count(*) FROM t";
const INSERT: &str = "INSERT INTO t (a) VALUES (1)";

/// A database whose copy is built and has one row to catch up.
fn behind(name: &str, options: Options) -> (Database, PathBuf) {
    let dir = std::env::temp_dir().join(format!("humemdb-busy-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open_with(dir.join("a.db"), options).unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)")
        .unwrap();
    db.query_on(COUNT, &[], Engine::DuckDb).unwrap();
    db.execute(INSERT, &[]).unwrap();
    (db, dir)
}

/// A forced read that could not have the writer: SQLite's committed rows, after one busy timeout and not two.
fn gives_up(db: &Database) {
    let asked = Instant::now();
    let read = db.query_on(COUNT, &[], Engine::DuckDb).unwrap();
    let took = asked.elapsed();
    assert_eq!(read.engine, Engine::Sqlite, "{}", read.reason);
    assert!(
        read.reason.contains("database is locked"),
        "{}",
        read.reason
    );
    assert_eq!(read.rows.to_values()[0][0], Value::Integer(1));
    assert!(took < Duration::from_secs(8), "{took:?}");
}

#[test]
fn a_forced_read_gives_up_once_behind_a_block_that_does_not_end() {
    let (db, dir) = behind("block", Options::default());
    let block = db.begin().unwrap();
    block.execute(INSERT, &[]).unwrap();
    std::thread::scope(|s| {
        s.spawn(|| gives_up(&db));
    });
    block.commit().unwrap();
    let read = db.query_on(COUNT, &[], Engine::DuckDb).unwrap();
    assert_eq!(read.engine, Engine::DuckDb, "{}", read.reason);
    assert_eq!(read.rows.to_values()[0][0], Value::Integer(2));
    let _ = std::fs::remove_dir_all(dir);
}

thread_local! {
    /// The progress check holds the statement of this thread until this is sent to.
    static HOLD: RefCell<Option<(Sender<()>, Receiver<()>)>> = const { RefCell::new(None) };
    /// The progress check stops the statements and the reads of this thread.
    static STOP: Cell<bool> = const { Cell::new(false) };
}

#[test]
fn a_forced_read_does_not_wait_for_one_long_statement() {
    let mut options = Options::default();
    options.progress = Some(Progress {
        every: 1000,
        check: Arc::new(|| {
            if let Some((held, release)) = HOLD.take() {
                held.send(()).unwrap();
                // also ends when the test fails; the limit is for a read that waits for the statement
                let _ = release.recv_timeout(Duration::from_secs(30));
            }
            STOP.get()
        }),
    });
    let (db, dir) = behind("statement", options);
    let (held, is_held) = channel();
    let (release, released) = channel();
    std::thread::scope(|s| {
        let long = s.spawn(|| {
            HOLD.set(Some((held, released)));
            db.execute(
                "INSERT INTO t (a) WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000) \
                 SELECT x FROM c",
                &[],
            )
        });
        is_held.recv().unwrap();
        gives_up(&db);
        // a stop ends the wait for the writer at once
        STOP.set(true);
        let asked = Instant::now();
        let stopped = db.query_on(COUNT, &[], Engine::DuckDb);
        STOP.set(false);
        let took = asked.elapsed();
        assert!(stopped.is_err(), "{:?}", stopped.map(|r| r.reason));
        assert!(took < Duration::from_secs(3), "{took:?}");
        release.send(()).unwrap();
        long.join().unwrap().unwrap();
    });
    let _ = std::fs::remove_dir_all(dir);
}
