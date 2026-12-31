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
fn a_size_limit_counts_the_whole_row() {
    let db = Database::open_in_memory().unwrap();
    let mut limits = Limits::default();
    limits.bytes = Some(1_000);
    // each value fits alone, and two rows of two values fit
    let sql = "SELECT zeroblob(240), printf('%.240c', 'x') UNION ALL SELECT zeroblob(240), 'y'";
    let both = limits.run(|| db.query(sql, &[])).unwrap();
    assert_eq!((both.len(), both.truncated), (2, false));
    let wide = "SELECT zeroblob(400), printf('%.400c', 'x'), zeroblob(400)";
    let wide = limits.run(|| db.query(wide, &[])).unwrap();
    assert_eq!((wide.len(), wide.truncated), (0, true));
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
    // a block that no thread holds between its calls, as the server's: its own thread waits too
    let block = db.begin().unwrap();
    block.leave_thread();
    timed_out("writer left by its thread", &|| {
        db.execute("DELETE FROM person", &[]).map(drop)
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

/// A write that commits reports success however late it is, and one that reports `timeout` has
/// stored nothing.
///
/// The caller's check is asked at every instruction, so also after a commit, and SQLite's one
/// connection looks at the clock at every 1000th call. Where such a call sees the new rows
/// through another connection, which is after the commit, the check outlasts the time.
#[test]
fn an_autocommit_write_that_committed_is_not_reported_as_timed_out() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let dir = folder("committed");
    let path = dir.join("a.db");
    drop(filled(Database::open(&path).unwrap()));
    let seen = std::sync::Arc::new(std::sync::Mutex::new((
        rusqlite::Connection::open(&path).unwrap(),
        i64::MAX,
    )));
    let late_looks = std::sync::Arc::new(AtomicU64::new(0));
    let (watch, looks, calls) = (seen.clone(), late_looks.clone(), AtomicU64::new(0));
    let mut options = Options::default();
    options.duckdb = false;
    // one connection, so that its calls can be counted
    options.readers = 0;
    options.progress = Some(humemdb::Progress {
        every: 1,
        check: std::sync::Arc::new(move || {
            if !(calls.fetch_add(1, Ordering::Relaxed) + 1).is_multiple_of(1000) {
                return false;
            }
            let watch = watch.lock().unwrap();
            let count: rusqlite::Result<i64> =
                watch
                    .0
                    .query_row("SELECT count(*) FROM person", [], |r| r.get(0));
            if count.is_ok_and(|n| n > watch.1) {
                looks.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(1100));
            }
            false
        }),
    });
    let db = Database::open_with(&path, options).unwrap();
    let before = || {
        // the lock is not held over a call of the database, whose check takes it
        seen.lock().unwrap().1 = i64::MAX;
        let n = people(&db);
        seen.lock().unwrap().1 = n;
        n
    };
    // the writes differ in length, so that over them a look falls on the call after a commit
    for i in 0..100_000 {
        if late_looks.load(Ordering::Relaxed) == 3 {
            break;
        }
        let n = before();
        let added = 1 + i % 7;
        let insert = format!(
            "INSERT INTO person(name) WITH RECURSIVE n(i) AS \
             (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {added}) SELECT 'x' FROM n"
        );
        let out = time(1000).run(|| db.execute(&insert, &[]));
        seen.lock().unwrap().1 = i64::MAX;
        let stored = people(&db) - n;
        match out {
            Ok(_) => assert_eq!(stored, added, "write {i}"),
            Err(e) => assert_eq!((e.code(), stored), ("timeout", 0), "write {i}"),
        }
        db.execute("DELETE FROM person WHERE id > 3", &[]).unwrap();
    }
    assert!(
        late_looks.load(Ordering::Relaxed) > 0,
        "no look after a commit"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Any statement that can write takes the block with it, whatever word it starts with; one that
/// only reads does not.
#[test]
fn a_read_after_a_committed_write_of_the_same_scope_ends_at_the_time_limit() {
    let dir = folder("write-then-read");
    let db = filled(Database::open(dir.join("memory.db")).unwrap());
    let started = Instant::now();
    let scope = time(300).enter();
    db.query("INSERT INTO person VALUES (4, 'Edsger')", &[])
        .unwrap();
    let read = db.query(FOREVER, &[]);
    assert!(matches!(read, Err(Error::Timeout(_))), "{read:?}");
    assert!(started.elapsed() < Duration::from_secs(20));
    drop(scope);
    assert_eq!(people(&db), 4);
}

#[test]
fn a_write_behind_with_that_the_time_stops_ends_the_block() {
    let db = filled(Database::open_in_memory().unwrap());
    let writes = [
        "WITH x(n) AS (SELECT 'x') INSERT INTO person(name) SELECT n FROM x",
        "SELECT 1; DELETE FROM person",
    ];
    for sql in writes {
        let block: humemdb::Result<()> = db.transaction(|tx| {
            tx.execute("INSERT INTO person(name) VALUES ('kept?')", &[])?;
            let late = time(0).run(|| tx.execute_batch(sql));
            assert_eq!(late.unwrap_err().code(), "timeout");
            Ok(())
        });
        assert_eq!(block.unwrap_err().code(), "rolled_back", "{sql}");
        assert_eq!(people(&db), 3);
    }
    let block: humemdb::Result<()> = db.transaction(|tx| {
        let late = time(0).run(|| tx.cypher("WITH 1 AS one CREATE (:person {name: 'x'})", &[]));
        assert_eq!(late.unwrap_err().code(), "timeout");
        Ok(())
    });
    assert_eq!(block.unwrap_err().code(), "rolled_back");
    db.transaction(|tx| {
        tx.execute("INSERT INTO person(name) VALUES ('kept')", &[])?;
        let late = time(0).run(|| tx.query("WITH x AS (SELECT 1) SELECT * FROM x", &[]));
        assert_eq!(late.unwrap_err().code(), "timeout");
        Ok(())
    })
    .unwrap();
    assert_eq!(people(&db), 4);
}

/// The first pass of an import, which runs no SQL, looks at the time too: the bad last line is
/// not reached. The block keeps what it had.
#[test]
fn the_first_pass_of_an_import_ends_at_the_time_limit() {
    let dir = folder("import");
    let file = dir.join("rows.jsonl");
    let mut text = "{\"name\": \"x\"}\n".repeat(5000);
    text.push_str("not json\n");
    std::fs::write(&file, text).unwrap();
    let db = filled(Database::open_in_memory().unwrap());
    db.transaction(|tx| {
        let options = humemdb::ImportOptions {
            kind: humemdb::ImportKind::Table {
                name: "person".into(),
                key: None,
            },
            format: None,
            on_conflict: humemdb::OnConflict::default(),
        };
        let late = time(0).run(|| tx.import_file(&file, &options));
        assert_eq!(late.unwrap_err().code(), "timeout");
        tx.execute("INSERT INTO person(name) VALUES ('after')", &[])
    })
    .unwrap();
    assert_eq!(people(&db), 4);
    let _ = std::fs::remove_dir_all(dir);
}

/// The index of vectors is brought up to date inside the commit. A time that is up there fails
/// the commit with nothing kept, or lets it finish; the index serves the rows either way.
#[test]
fn a_time_that_is_up_at_the_commit_leaves_no_half_of_a_vector_index() {
    let dir = folder("vector");
    let mut options = Options::default();
    options.duckdb = false;
    let db = Database::open_with(dir.join("a.db"), options).unwrap();
    db.execute(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE VECTOR INDEX doc_near ON doc(embedding) WITH (metric = 'cosine', dimensions = 32)",
        &[],
    )
    .unwrap();
    let blob = |seed: u64| {
        let mut x = seed * 2_654_435_761 + 1;
        let bytes: Vec<u8> = (0..32)
            .flat_map(|_| {
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                ((x >> 40) as f32 / (1u32 << 24) as f32 - 0.5).to_le_bytes()
            })
            .collect();
        Value::Blob(bytes)
    };
    let count = || match db
        .query("SELECT count(*) FROM doc", &[])
        .unwrap()
        .to_values()[0][0]
    {
        Value::Integer(n) => n,
        ref other => panic!("{other:?}"),
    };
    let add = |from: i64, late: bool| {
        let tx = db.begin().unwrap();
        for id in from..from + 600 {
            tx.execute(
                "INSERT INTO doc VALUES (?, ?)",
                &[Value::Integer(id), blob(id as u64)],
            )
            .unwrap();
        }
        if late {
            time(0).run(|| tx.commit())
        } else {
            tx.commit()
        }
    };
    let nearest = |id: i64| {
        let sql = "SELECT id FROM doc ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 1";
        db.query(sql, &[blob(id as u64)]).unwrap().to_values()[0][0].clone()
    };
    add(0, false).unwrap();
    let out = add(600, true);
    println!("the late commit: {out:?}");
    match out {
        Ok(()) => assert_eq!(count(), 1200),
        Err(e) => {
            assert_eq!(e.code(), "timeout", "{e}");
            assert_eq!(count(), 600);
        }
    }
    add(1200, false).unwrap();
    assert_eq!(nearest(1500), Value::Integer(1500));
    assert_eq!(nearest(5), Value::Integer(5));
    let _ = std::fs::remove_dir_all(dir);
}
