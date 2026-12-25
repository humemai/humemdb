//! The writes of the DuckDB copy take their turn behind the handle's own writes (#991).
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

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
