//! A read that may end after a few rows, such as "the newest 10", gets a short time on SQLite before it goes to the
//! DuckDB copy (#947): the plan says only the most it can touch.
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Options, Progress, Routed, Value};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const ROWS: i64 = 300_000;

fn made(name: &str) -> (Database, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("humemdb-quick-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("q.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, ts INTEGER, y INTEGER, x REAL); \
         CREATE TABLE knows (src INTEGER REFERENCES t(id), dst INTEGER REFERENCES t(id));",
    )
    .unwrap();
    db.execute(
        &format!(
            "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < {ROWS}) \
             INSERT INTO t SELECT n, n, n % 50, n * 0.5 FROM c"
        ),
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX t_ts ON t (ts)", &[]).unwrap();
    // the copy is there and fresh, and the choice has seen no read
    let forced = db
        .query_on("SELECT count(*) FROM t", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(forced.engine, Engine::DuckDb, "{}", forced.reason);
    (db, dir)
}

/// Whether a read runs on `engine` within 20 s: a busy machine takes one past its time, and those that follow it too while
/// another test builds its copy.
fn some_read_on(engine: Engine, read: impl Fn() -> Routed) -> Routed {
    let start = std::time::Instant::now();
    loop {
        let last = read();
        if last.engine == engine {
            return last;
        }
        assert!(
            start.elapsed().as_secs() < 20,
            "no read ran on {engine:?}: {}",
            last.reason
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[test]
fn a_read_that_ends_after_a_few_rows_stays_on_sqlite() {
    let (db, dir) = made("few");
    for sql in [
        "SELECT * FROM t ORDER BY ts DESC LIMIT 10",
        "SELECT * FROM t ORDER BY id DESC LIMIT 10",
        "SELECT id, x FROM t LIMIT 10",
        "SELECT max(ts) FROM t",
        "SELECT * FROM t WHERE ts >= 299991",
        "SELECT y, count(*), avg(x) FROM t WHERE ts >= 299950 GROUP BY y ORDER BY y",
    ] {
        let want = db.query_on(sql, &[], Engine::Sqlite).unwrap().rows;
        // the second one starts from what the first one left
        for _ in 0..2 {
            let got = some_read_on(Engine::Sqlite, || db.query_routed(sql, &[]).unwrap());
            assert!(got.reason.contains("there first"), "{sql}: {}", got.reason);
            assert_eq!(got.rows.to_values(), want.to_values(), "{sql}");
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_same_text_goes_to_the_copy_when_its_range_is_wide() {
    let (db, dir) = made("wide");
    let sql = "SELECT y, count(*), sum(ts) FROM t WHERE ts >= ? GROUP BY y ORDER BY y";
    let read = |from: i64| db.query_routed(sql, &[Value::Integer(from)]).unwrap();
    for _ in 0..2 {
        let narrow = some_read_on(Engine::Sqlite, || read(ROWS - 20));
        assert_eq!(narrow.rows.to_values().len(), 21);
        let wide = some_read_on(Engine::DuckDb, || read(1));
        let want = db
            .query_on(sql, &[Value::Integer(1)], Engine::Sqlite)
            .unwrap();
        assert_eq!(wide.rows.to_values(), want.rows.to_values());
    }
    // a group over the whole table with a limit reads all of it
    let limited = "SELECT y, sum(ts) FROM t GROUP BY y ORDER BY 2 DESC LIMIT 3";
    some_read_on(Engine::DuckDb, || db.query_routed(limited, &[]).unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_cypher_read_of_a_short_range_stays_on_sqlite() {
    let (db, dir) = made("cypher");
    let read = || {
        let rows = db
            .cypher(
                "MATCH (a:t) WHERE a.ts >= $from RETURN a.y AS y, count(*) AS n ORDER BY y",
                &[("from", Value::Integer(ROWS - 4))],
            )
            .unwrap();
        assert_eq!(rows.to_values().len(), 5);
        db.route_long_paths()
    };
    // the first read is chosen, and one that ended within SQLite's time leaves the next with nothing to choose
    let before = db.route_long_paths();
    let mut chosen = read();
    assert!(chosen > before, "the read never came to the choice");
    let known = (0..30).any(|_| {
        let was = std::mem::replace(&mut chosen, read());
        chosen == was
    });
    assert!(known, "every read was chosen anew");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_stop_of_the_caller_in_that_time_is_an_error() {
    let (db, dir) = made("stop");
    drop(db);
    let stop = Arc::new(AtomicBool::new(false));
    let asked = stop.clone();
    let mut options = Options::default();
    options.progress = Some(Progress {
        every: 100,
        check: Arc::new(move || asked.load(Ordering::Relaxed)),
    });
    let db = Database::open_with(dir.join("q.db"), options).unwrap();
    let sql = "SELECT y, sum(ts) FROM t WHERE ts >= 1 GROUP BY y";
    some_read_on(Engine::DuckDb, || db.query_routed(sql, &[]).unwrap());
    stop.store(true, Ordering::Relaxed);
    let err = db.query_routed(sql, &[]).unwrap_err().to_string();
    assert!(err.contains("interrupted"), "{err}");
    stop.store(false, Ordering::Relaxed);
    assert_eq!(db.query(sql, &[]).unwrap().to_values().len(), 50);
    let _ = std::fs::remove_dir_all(dir);
}

/// SQLite leaves `temp.sqlite_sequence` behind, which is no temporary table of the caller (#951).
#[test]
fn a_dropped_temporary_table_with_autoincrement_leaves_the_copy_in_use() {
    let (db, dir) = made("sequence");
    db.execute_batch(
        "CREATE TEMP TABLE s (id INTEGER PRIMARY KEY AUTOINCREMENT); INSERT INTO s DEFAULT VALUES; \
         DROP TABLE temp.s",
    )
    .unwrap();
    let got = db
        .query_on("SELECT count(*) FROM t", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    // the temporary counter answers as before, under both names and on every thread, and never from the copy
    for sql in [
        "SELECT count(*) FROM sqlite_sequence",
        "SELECT count(*) FROM temp.sqlite_sequence",
    ] {
        let read = || {
            let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
            assert_eq!(got.engine, Engine::Sqlite, "{sql}: {}", got.reason);
            db.query(sql, &[]).unwrap().to_values()[0][0].clone()
        };
        assert_eq!(read(), Value::Integer(0), "{sql}");
        std::thread::scope(|s| {
            assert_eq!(s.spawn(read).join().unwrap(), Value::Integer(0), "{sql}");
        });
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A file with `rows` rows in `t`: the plan's price of a scan of 30,000 is 13.5 ms.
fn made_small(name: &str, rows: i64) -> (Database, std::path::PathBuf) {
    let (db, dir) = made(name);
    db.execute("DELETE FROM t WHERE id > ?", &[Value::Integer(rows)])
        .unwrap();
    let forced = db
        .query_on("SELECT count(*) FROM t", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(forced.engine, Engine::DuckDb, "{}", forced.reason);
    db.set_route_window(std::time::Duration::from_secs(3600));
    (db, dir)
}

#[test]
fn a_small_read_that_sqlite_ends_sooner_stays_there_after_one_run_on_duckdb() {
    let (db, dir) = made_small("small", 12_000);
    // the plan prices both scans, and each row as one that is grouped. SQLite makes one scan, whose filter drops every row,
    // so it takes a small part of the 9.9 ms below in a debug build on a slow machine too
    let sql = "SELECT y, count(*) FROM t WHERE x < 0.0 AND y IN (SELECT y FROM t) GROUP BY y";
    db.query_routed(sql, &[]).unwrap();
    // DuckDB's time is set, not measured: 9.9 ms, below the price and more than SQLite takes
    let got = some_read_on(Engine::Sqlite, || {
        db.set_route_observed(sql, None, Some(9.9e6));
        db.query_routed(sql, &[]).unwrap()
    });
    assert!(got.reason.contains("there first"), "{}", got.reason);
    // when the judgement is over, DuckDB runs it once more
    db.set_route_window(std::time::Duration::ZERO);
    let again = db.query_routed(sql, &[]).unwrap();
    assert_eq!(again.engine, Engine::DuckDb, "{}", again.reason);
    assert_ne!(db.route_observed(sql).1, Some(9.9e6));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_small_read_that_duckdb_ends_sooner_goes_there_after_its_try() {
    let (db, dir) = made_small("small-lost", 30_000);
    let sql = "SELECT y, count(*), avg(x), min(ts), max(ts) FROM t GROUP BY y";
    db.query_routed(sql, &[]).unwrap();
    // SQLite has 1.6 ms for 30,000 rows into 50 groups
    db.set_route_observed(sql, None, Some(1.6e6));
    for _ in 0..5 {
        let got = db.query_routed(sql, &[]).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_small_read_between_writes_tells_what_duckdb_takes_at_most() {
    let (db, dir) = made_small("small-writes", 30_000);
    let sql = "SELECT y, count(*) FROM t WHERE x < 0.0 GROUP BY y";
    // the copy has a change to catch up at each read, so no read tells what DuckDB alone takes
    let mut longest = 0f64;
    for i in 0..60 {
        db.execute(
            "INSERT INTO t VALUES (?, 1, 1, 1.0)",
            &[Value::Integer(ROWS + i)],
        )
        .unwrap();
        let start = std::time::Instant::now();
        let got = db.query_routed(sql, &[]).unwrap();
        let took = start.elapsed().as_nanos() as f64;
        if got.engine != Engine::DuckDb {
            continue;
        }
        longest = longest.max(took);
        if took < 10e6 {
            // this read told it, or an earlier one whose own part was below the 10 ms that the whole call was not
            let seen = db.route_observed(sql).1;
            assert!(
                seen.is_some_and(|ns| ns <= longest),
                "{seen:?}, longest {longest}"
            );
            break;
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}
