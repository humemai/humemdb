//! A time limit, a row limit, and a size limit for one call (#998).

use std::time::{Duration, Instant};

use humemdb::{Database, Error, Limits, Options, Value};

fn folder(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("humemdb-limits-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn rows(n: usize) -> Limits {
    let mut limits = Limits::default();
    limits.rows = Some(n);
    limits
}

fn time(ms: u64) -> Limits {
    let mut limits = Limits::default();
    limits.time = Some(Duration::from_millis(ms));
    limits
}

/// Runs without end.
const FOREVER: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) \
                       SELECT count(*) FROM n";

fn people(db: &Database) -> i64 {
    match db
        .query("SELECT count(*) FROM person", &[])
        .unwrap()
        .to_values()[0][0]
    {
        Value::Integer(n) => n,
        ref other => panic!("{other:?}"),
    }
}

fn filled(db: Database) -> Database {
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT); \
         INSERT INTO person VALUES (1, 'Ada'), (2, 'Alan'), (3, 'Grace')",
    )
    .unwrap();
    db
}

#[test]
fn a_row_limit_cuts_a_read_and_says_so() {
    let db = filled(Database::open_in_memory().unwrap());
    let sql = "SELECT name FROM person ORDER BY id";
    let cypher = "MATCH (p:person) RETURN p.name ORDER BY p.id";
    for (n, truncated) in [(0, true), (2, true), (3, false), (4, false)] {
        for result in [
            rows(n).run(|| db.query(sql, &[])),
            rows(n).run(|| db.read(sql, &[])),
            rows(n).run(|| db.cypher(cypher, &[])),
            rows(n).run(|| db.read_cypher(cypher, &[])),
        ] {
            let result = result.unwrap();
            assert_eq!(
                (result.len(), result.truncated),
                (n.min(3), truncated),
                "{n}"
            );
        }
    }
    // a read stops at the limit, so one without end ends
    let endless = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT i FROM n";
    assert_eq!(rows(2).run(|| db.query(endless, &[])).unwrap().len(), 2);
    // the tighter of two holds, and the outer comes back
    rows(2).run(|| {
        assert_eq!(rows(5).run(|| db.query(sql, &[])).unwrap().len(), 2);
        assert_eq!(rows(1).run(|| db.query(sql, &[])).unwrap().len(), 1);
        assert_eq!(db.query(sql, &[]).unwrap().len(), 2);
    });
    let all = db.query(sql, &[]).unwrap();
    assert_eq!((all.len(), all.truncated), (3, false));
}

#[test]
fn scopes_may_be_dropped_in_any_order() {
    let db = filled(Database::open_in_memory().unwrap());
    let outer = time(0).enter();
    let inner = rows(1).enter();
    drop(outer);
    assert_eq!(db.query("SELECT * FROM person", &[]).unwrap().len(), 1);
    drop(inner);
    assert_eq!(db.query("SELECT * FROM person", &[]).unwrap().len(), 3);
}

#[test]
fn a_block_takes_no_statement_after_its_time() {
    let db = filled(Database::open_in_memory().unwrap());
    time(100).run(|| {
        db.transaction(|tx| {
            assert!(matches!(tx.query(FOREVER, &[]), Err(Error::Timeout(_))));
            let cypher = tx.cypher("MATCH (p:person) RETURN p.name", &[]);
            assert!(matches!(cypher, Err(Error::Timeout(_))), "{cypher:?}");
            Ok(())
        })
        .ok();
    });
}

#[test]
fn a_size_limit_keeps_the_rows_that_fit() {
    let db = filled(Database::open_in_memory().unwrap());
    let sql = "SELECT id, name FROM person ORDER BY id";
    // 8 for the id and the length of the name: 11, 12, and 13
    for (bytes, kept) in [(10, 0), (11, 1), (23, 2), (35, 2), (36, 3)] {
        let mut limits = Limits::default();
        limits.bytes = Some(bytes);
        let result = limits.run(|| db.query(sql, &[])).unwrap();
        assert_eq!(
            (result.len(), result.truncated),
            (kept, kept < 3),
            "{bytes}"
        );
        if kept > 0 {
            let last = &result.to_values()[kept - 1];
            assert_eq!(last[0], Value::Integer(kept as i64));
        }
    }
}

#[test]
fn a_write_runs_to_its_end_and_only_its_rows_are_cut() {
    let db = filled(Database::open_in_memory().unwrap());
    let result = rows(1)
        .run(|| {
            db.query(
                "INSERT INTO person(name) VALUES ('a'), ('b'), ('c') RETURNING id",
                &[],
            )
        })
        .unwrap();
    assert_eq!((result.len(), result.truncated), (1, true));
    assert_eq!(people(&db), 6);
    let result = rows(1)
        .run(|| db.cypher("MATCH (p:person) SET p.name = 'x' RETURN p.id", &[]))
        .unwrap();
    assert_eq!((result.len(), result.truncated), (1, true));
    assert_eq!(result.counters.unwrap().properties_set, 6);
}

#[test]
fn a_time_limit_stops_a_statement_and_the_handle_goes_on() {
    let dir = folder("time");
    for db in [
        filled(Database::open_in_memory().unwrap()),
        filled(Database::open(dir.join("a.db")).unwrap()),
    ] {
        let started = Instant::now();
        let stopped = time(100).run(|| db.query(FOREVER, &[])).unwrap_err();
        assert!(matches!(stopped, Error::Timeout(_)), "{stopped:?}");
        assert_eq!(stopped.code(), "timeout");
        assert!(stopped.fix().is_some());
        assert!(started.elapsed() < Duration::from_secs(30));
        // a write is rolled back whole
        let insert = "INSERT INTO person(name) WITH RECURSIVE n(i) AS \
                      (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT 'x' FROM n";
        let stopped = time(100).run(|| db.execute(insert, &[])).unwrap_err();
        assert!(matches!(stopped, Error::Timeout(_)), "{stopped:?}");
        assert_eq!(people(&db), 3);
        // and in a block, with the block's transaction
        let block = time(100).run(|| {
            db.transaction(|tx| {
                tx.execute("DELETE FROM person", &[])?;
                tx.execute(insert, &[])
            })
        });
        assert!(matches!(block, Err(Error::Timeout(_))), "{block:?}");
        assert_eq!(people(&db), 3);
        // a stop of the call is not the caller's check, which says "interrupted"
        db.execute("INSERT INTO person(name) VALUES ('after')", &[])
            .unwrap();
        assert_eq!(people(&db), 4);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_time_limit_ends_the_wait_for_a_connection() {
    let dir = folder("wait");
    let mut options = Options::default();
    options.readers = 1;
    options.duckdb = false;
    let db = filled(Database::open_with(dir.join("a.db"), options).unwrap());
    let timed_out = |what: &str, call: &(dyn Fn() -> humemdb::Result<()> + Sync)| {
        let started = Instant::now();
        let out = time(100).run(call);
        assert!(matches!(out, Err(Error::Timeout(_))), "{what}: {out:?}");
        assert!(started.elapsed() < Duration::from_secs(4));
    };
    // the writer, held by a block of another thread
    let block = db.begin().unwrap();
    std::thread::scope(|s| {
        s.spawn(|| {
            timed_out("writer", &|| {
                db.execute("DELETE FROM person", &[]).map(drop)
            })
        });
    });
    drop(block);
    // the one reader, held by a long read of another thread
    std::thread::scope(|s| {
        let long = s.spawn(|| time(1500).run(|| db.read(FOREVER, &[])));
        std::thread::sleep(Duration::from_millis(300));
        timed_out("reader", &|| db.read("SELECT 1 FROM person", &[]).map(drop));
        assert!(matches!(long.join().unwrap(), Err(Error::Timeout(_))));
    });
    // and another process's write lock, for which SQLite waits
    let other = Database::open(dir.join("a.db")).unwrap();
    let block = other.begin().unwrap();
    timed_out("other process", &|| {
        db.execute("DELETE FROM person", &[]).map(drop)
    });
    drop(block);
    assert_eq!(people(&db), 3);
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(feature = "analytics")]
#[test]
fn the_limits_hold_on_the_duckdb_copy() {
    use humemdb::Engine;
    let dir = folder("duck");
    let mut options = Options::default();
    options.duckdb_memory = Some(500_000_000);
    let db = Database::open_with(dir.join("a.db"), options).unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, g INTEGER); \
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000) \
         INSERT INTO t SELECT i, i % 7 FROM n",
    )
    .unwrap();
    let grouped = "SELECT g, count(*) FROM t GROUP BY g ORDER BY g";
    let cut = rows(3)
        .run(|| db.query_on(grouped, &[], Engine::DuckDb))
        .unwrap();
    assert_eq!((cut.rows.len(), cut.rows.truncated), (3, true));
    let slow = "SELECT count(*) FROM t a, t b, t c WHERE (a.id + b.id + c.id) % 1000003 = 7";
    let started = Instant::now();
    let stopped = time(300)
        .run(|| db.query_on(slow, &[], Engine::DuckDb))
        .map(drop);
    assert!(matches!(stopped, Err(Error::Timeout(_))), "{stopped:?}");
    assert!(started.elapsed() < Duration::from_secs(60));
    let after = db.query_on(grouped, &[], Engine::DuckDb).unwrap();
    assert_eq!(after.rows.len(), 7);
    let _ = std::fs::remove_dir_all(dir);
}

/// A time that is up before a write starts ends the block's transaction, and a later statement
/// does not run: nothing of the block is committed. An expired time also stops a plain query.
#[test]
fn a_write_that_the_time_stops_before_it_starts_ends_the_block() {
    let db = humemdb::Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x)", &[]).unwrap();
    let up = || {
        let mut limits = humemdb::Limits::default();
        limits.time = Some(std::time::Duration::ZERO);
        limits
    };
    let block: humemdb::Result<()> = db.transaction(|tx| {
        tx.execute("INSERT INTO t VALUES (1)", &[])?;
        let late = up().run(|| tx.execute("INSERT INTO t VALUES (2)", &[]));
        assert_eq!(late.unwrap_err().code(), "timeout");
        Ok(())
    });
    assert_eq!(block.unwrap_err().code(), "rolled_back");
    assert_eq!(db.query("SELECT * FROM t", &[]).unwrap().len(), 0);
    let late = up().run(|| db.query("SELECT * FROM t", &[]));
    assert_eq!(late.unwrap_err().code(), "timeout");
}
