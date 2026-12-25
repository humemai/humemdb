//! The analytical copy (#22, feature `analytics`): after any sequence of writes, `analytical_internal`
//! answers what SQLite answers; the copy is derived, so deleting it, damaging it, or never catching
//! it up before a crash leaves it catchable and never wrong.
#![cfg(feature = "analytics")]

use humemdb::{Database, Error, Value};
use std::path::{Path, PathBuf};

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("humemdb-analytics-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn sidecar(file: &Path) -> PathBuf {
    let mut name = file.as_os_str().to_owned();
    name.push("-duckdb");
    PathBuf::from(name)
}

/// A small deterministic generator, so a failure repeats.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> i64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n) as i64
    }
}

const SCHEMA: &str = "
    CREATE TABLE memories (id INTEGER PRIMARY KEY, agent TEXT, kind TEXT, importance REAL, hits INTEGER, created DATE);
    CREATE TABLE notes (agent TEXT, score INTEGER, body);
    CREATE TABLE tags (id INTEGER PRIMARY KEY, slug TEXT UNIQUE, weight INTEGER);
";

/// The same aggregates, in the dialect both engines read.
const QUERIES: [&str; 8] = [
    "SELECT count(*), sum(hits), min(importance), max(importance), max(created) FROM memories",
    "SELECT agent, kind, count(*), sum(hits), avg(importance) FROM memories GROUP BY agent, kind ORDER BY agent, kind",
    "SELECT agent, count(*) FROM memories WHERE importance > 0.5 GROUP BY agent HAVING count(*) > 1 ORDER BY 2 DESC, 1",
    "SELECT count(*), sum(score), max(agent) FROM notes",
    "SELECT agent, sum(score), count(body) FROM notes GROUP BY agent ORDER BY agent",
    "SELECT count(*), sum(weight), min(slug) FROM tags",
    "SELECT m.agent, count(*), sum(t.weight) FROM memories m JOIN tags t ON t.id = m.hits GROUP BY m.agent ORDER BY m.agent",
    "SELECT kind, count(DISTINCT agent) FROM memories GROUP BY kind ORDER BY kind",
];

fn plain(v: Value) -> Value {
    match v {
        Value::Date(s) | Value::DateTime(s) => Value::Text(s),
        other => other,
    }
}

fn same(a: &[Vec<Value>], b: &[Vec<Value>], what: &str) {
    assert_eq!(a.len(), b.len(), "{what}: row counts\n{a:?}\n{b:?}");
    for (ra, rb) in a.iter().zip(b) {
        assert_eq!(ra.len(), rb.len(), "{what}");
        for (x, y) in ra.iter().zip(rb) {
            match (plain(x.clone()), plain(y.clone())) {
                (Value::Real(p), Value::Real(q)) => {
                    assert!(
                        (p - q).abs() <= 1e-9 * p.abs().max(1.0),
                        "{what}: {p} vs {q}"
                    )
                }
                (Value::Integer(p), Value::Real(q)) | (Value::Real(q), Value::Integer(p)) => {
                    assert!((p as f64 - q).abs() < 1e-9, "{what}: {p} vs {q}")
                }
                (p, q) => assert_eq!(p, q, "{what}\n{a:?}\n{b:?}"),
            }
        }
    }
}

/// Every query, on SQLite and on the copy.
fn agree(db: &Database, round: usize) {
    for q in QUERIES {
        let lite = db.query(q, &[]).unwrap().to_values();
        let duck = db.analytical_internal(q, &[]).unwrap().to_values();
        same(&lite, &duck, &format!("round {round}: {q}"));
    }
}

fn change(g: &mut Lcg, db: &Database) {
    let agents = ["ada", "bo", "cy", "di"];
    let kinds = ["fact", "plan", "chat"];
    let sql = match g.next(10) {
        0..=2 => format!(
            "INSERT INTO memories (agent, kind, importance, hits, created) VALUES ('{}', '{}', {}.{}, {}, '2026-0{}-1{}')",
            agents[g.next(4) as usize],
            kinds[g.next(3) as usize],
            g.next(2),
            g.next(10),
            g.next(6),
            1 + g.next(9),
            g.next(9)
        ),
        3 => format!(
            "UPDATE memories SET importance = importance / 2, hits = hits + 1 WHERE id % {} = 0",
            2 + g.next(4)
        ),
        4 => format!(
            "DELETE FROM memories WHERE id % {} = {}",
            5 + g.next(4),
            g.next(3)
        ),
        5 => format!(
            "INSERT INTO notes VALUES ('{}', {}, {})",
            agents[g.next(4) as usize],
            g.next(100),
            if g.next(2) == 0 {
                "NULL".into()
            } else {
                format!("'text {}'", g.next(9))
            }
        ),
        6 => format!(
            "UPDATE notes SET score = score + 1 WHERE rowid % {} = 0",
            2 + g.next(3)
        ),
        7 => format!("DELETE FROM notes WHERE score < {}", g.next(30)),
        // a replacement that removes a row with another id: the old row must go from the copy
        8 => format!(
            "INSERT OR REPLACE INTO tags (slug, weight) VALUES ('s{}', {})",
            g.next(6),
            g.next(50)
        ),
        _ => format!("UPDATE tags SET id = id + 100 WHERE id = {}", 1 + g.next(5)),
    };
    db.execute(&sql, &[]).unwrap();
}

#[test]
fn random_changes_across_transactions_answer_as_sqlite_does() {
    let dir = scratch("random");
    let path = dir.join("a.db");
    let db = Database::open(&path).unwrap();
    // a second handle on the file stands for another program's writes
    let other = Database::open(&path).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute_batch("INSERT INTO tags (slug, weight) VALUES ('s0', 1), ('s1', 2), ('s2', 3)")
        .unwrap();
    agree(&db, 0);
    let mut g = Lcg(7);
    for round in 1..=40 {
        // one to five statements in a transaction, a quarter of the transactions rolled back
        let writer = if round % 3 == 0 { &other } else { &db };
        let undo = g.next(4) == 0;
        let n = 1 + g.next(5);
        let done: Result<(), Error> = writer.transaction(|t| {
            for _ in 0..n {
                match g.next(10) {
                    0..=3 => t.execute(
                        "INSERT INTO memories (agent, kind, importance, hits, created) VALUES (?1, 'fact', 0.25, 3, '2026-02-03')",
                        &[Value::Text(format!("u{}", g.next(5)))],
                    )?,
                    4 => t.execute("UPDATE memories SET hits = hits + 2 WHERE id % 3 = 0", &[])?,
                    5 => t.execute("DELETE FROM memories WHERE id % 4 = 1", &[])?,
                    6 => t.execute("INSERT INTO notes VALUES ('ada', ?1, 'x')", &[Value::Integer(g.next(50))])?,
                    7 => t.execute("DELETE FROM notes WHERE score > 40", &[])?,
                    8 => t.execute("INSERT OR REPLACE INTO tags (slug, weight) VALUES ('s1', ?1)", &[Value::Integer(g.next(9))])?,
                    _ => t.execute("UPDATE tags SET id = id + 7 WHERE id = 2", &[])?,
                };
            }
            if undo {
                Err(Error::Misuse("rolled back on purpose".into()))
            } else {
                Ok(())
            }
        });
        assert_eq!(done.is_err(), undo);
        if round % 4 == 0 {
            change(&mut g, writer);
        }
        // not after every round: several rounds of writes are one catch-up
        if round % 2 == 0 || round < 6 {
            agree(&db, round);
        }
    }
    agree(&db, 99);
    // the entries the copy took are gone from the log, but the last one, which keeps the position (#823)
    let left = db
        .query("SELECT count(*) FROM humemdb_analytics_log WHERE seq < (SELECT max(seq) FROM humemdb_analytics_log)", &[])
        .unwrap()
        .to_values();
    assert_eq!(left[0][0], Value::Integer(0));
    drop((db, other));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_copy_is_rebuilt_when_deleted_damaged_or_left_half_built() {
    let dir = scratch("rebuild");
    let path = dir.join("r.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute_batch(
        "INSERT INTO memories (agent, kind, importance, hits, created) VALUES ('ada', 'fact', 0.9, 1, '2026-01-02'), ('bo', 'plan', 0.1, 2, '2026-01-03')",
    )
    .unwrap();
    agree(&db, 0);
    let copy = sidecar(&path);
    assert!(copy.exists());

    // deleted while this handle has it open
    std::fs::remove_file(&copy).unwrap();
    db.execute("INSERT INTO notes VALUES ('ada', 5, 'a')", &[])
        .unwrap();
    agree(&db, 1);
    assert!(copy.exists());

    // a copy of this code that did not finish (the format row is not there yet) is its own to delete
    drop(db);
    let db = Database::open(&path).unwrap();
    db.execute("DELETE FROM memories WHERE agent = 'bo'", &[])
        .unwrap();
    agree(&db, 2);

    // a copy from before the file's tables changed
    db.execute_batch("ALTER TABLE notes ADD COLUMN tag TEXT; UPDATE notes SET tag = 'new'")
        .unwrap();
    let columns = db.analytical_internal("SELECT * FROM notes", &[]).unwrap();
    assert_eq!(columns.columns.len(), 4, "{:?}", columns.columns);
    agree(&db, 3);

    // a copy that belongs to another file with the same name: the copy of a restored older file
    let other = dir.join("old.db");
    let old = Database::open(&other).unwrap();
    old.execute_batch(SCHEMA).unwrap();
    agree(&old, 4);
    drop(old);
    drop(db);
    std::fs::copy(sidecar(&other), &copy).unwrap();
    let db = Database::open(&path).unwrap();
    agree(&db, 5);
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_crash_between_the_commit_and_the_catch_up_leaves_a_copy_that_catches_up() {
    // the child writes and dies with `abort`, as SIGKILL would end it; the parent then asks
    if let Ok(path) = std::env::var("HUMEMDB_ANALYTICS_CHILD") {
        let db = Database::open(&path).unwrap();
        db.execute_batch("INSERT INTO memories (agent, kind, importance, hits, created) VALUES ('cy', 'chat', 0.7, 4, '2026-03-04');
                          UPDATE memories SET importance = 0.1 WHERE agent = 'ada';
                          DELETE FROM memories WHERE agent = 'bo'")
            .unwrap();
        db.execute("INSERT INTO tags (slug, weight) VALUES ('late', 9)", &[])
            .unwrap();
        std::process::abort();
    }
    let dir = scratch("crash");
    let path = dir.join("c.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute_batch(
        "INSERT INTO memories (agent, kind, importance, hits, created) VALUES ('ada', 'fact', 0.9, 1, '2026-01-02'), ('bo', 'plan', 0.1, 2, '2026-01-03')",
    )
    .unwrap();
    agree(&db, 0);
    drop(db);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_crash_between_the_commit_and_the_catch_up_leaves_a_copy_that_catches_up",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("HUMEMDB_ANALYTICS_CHILD", &path)
        .status()
        .unwrap();
    assert!(!status.success(), "the child was meant to abort");
    let db = Database::open(&path).unwrap();
    let pending = db
        .query("SELECT count(*) FROM humemdb_analytics_log", &[])
        .unwrap()
        .to_values();
    assert_eq!(
        pending[0][0],
        Value::Integer(4),
        "the log holds what the child wrote"
    );
    agree(&db, 1);
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_failed_catch_up_changes_nothing_and_the_next_call_succeeds() {
    let dir = scratch("failed");
    let path = dir.join("f.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER); INSERT INTO t VALUES (1, 10), (2, 20)",
    )
    .unwrap();
    let q = "SELECT count(*), sum(n) FROM t";
    assert_eq!(
        db.analytical_internal(q, &[]).unwrap().to_values()[0],
        [Value::Integer(2), Value::Integer(30)]
    );
    // an INTEGER column that holds text cannot be copied: the call says so, and the copy stays as it was
    db.execute_batch("INSERT INTO t VALUES (3, 5); UPDATE t SET n = 'many' WHERE id = 1")
        .unwrap();
    let err = db.analytical_internal(q, &[]).unwrap_err().to_string();
    assert!(err.contains("t.n") && err.contains("declared"), "{err}");
    let err = db.analytical_internal(q, &[]).unwrap_err().to_string();
    assert!(err.contains("t.n"), "{err}");
    db.execute("UPDATE t SET n = 1 WHERE id = 1", &[]).unwrap();
    let sqlite = db.query(q, &[]).unwrap().to_values();
    same(
        &sqlite,
        &db.analytical_internal(q, &[]).unwrap().to_values(),
        "after the fix",
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_entry_point_is_read_only_and_needs_a_file() {
    let dir = scratch("refuse");
    let db = Database::open(dir.join("x.db")).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER)").unwrap();
    for sql in [
        "INSERT INTO t VALUES (1)",
        "DROP TABLE t",
        "ATTACH 'x' AS y",
        "COPY t TO 'out.csv'",
    ] {
        assert!(
            matches!(db.analytical_internal(sql, &[]), Err(Error::Misuse(_))),
            "{sql}"
        );
    }
    let rows = db
        .analytical_internal(
            "SELECT ? + 1 AS n, 'a' || ?",
            &[Value::Integer(1), Value::Text("b".into())],
        )
        .unwrap();
    assert_eq!(rows.columns[0], "n");
    assert_eq!(
        rows.to_values()[0],
        [Value::Integer(2), Value::Text("ab".into())]
    );
    let mem = Database::open_in_memory().unwrap();
    assert!(matches!(
        mem.analytical_internal("SELECT 1", &[]),
        Err(Error::Misuse(_))
    ));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn types_come_back_as_sqlite_values() {
    let dir = scratch("types");
    let db = Database::open(dir.join("v.db")).unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE, r REAL, b BLOB, s TEXT, x);
                      INSERT INTO t VALUES (1, '2024-02-29', 1.5, x'00ff', 'a', 7), (2, NULL, NULL, NULL, NULL, 'q')").unwrap();
    let v = db
        .analytical_internal("SELECT d, r, b, s, x, d + 1 FROM t ORDER BY id", &[])
        .unwrap()
        .to_values();
    assert_eq!(
        v[0],
        [
            Value::Date("2024-02-29".into()),
            Value::Real(1.5),
            Value::Blob(vec![0, 255]),
            Value::Text("a".into()),
            Value::Text("7".into()),
            Value::Date("2024-03-01".into())
        ]
    );
    assert_eq!(v[1][0], Value::Null);
    let _ = std::fs::remove_dir_all(dir);
}

fn bytes(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap()
}

#[test]
fn a_file_that_is_not_the_copy_is_never_changed_or_deleted() {
    let dir = scratch("foreign");
    let path = dir.join("o.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1)")
        .unwrap();
    let copy = sidecar(&path);

    // bytes of no database, a SQLite database, and a DuckDB database that is not a copy
    let sqlite = dir.join("other.db");
    {
        let other = Database::open(&sqlite).unwrap();
        other.execute_batch("CREATE TABLE z (a)").unwrap();
    }
    let duck = dir.join("plain.duckdb");
    {
        let d = duckdb::Connection::open(&duck).unwrap();
        d.execute_batch("CREATE TABLE mine (a INTEGER); INSERT INTO mine VALUES (7); CHECKPOINT")
            .unwrap();
    }
    for (what, source) in [
        ("garbage", None),
        ("sqlite", Some(sqlite)),
        ("duckdb", Some(duck)),
    ] {
        match source {
            None => std::fs::write(&copy, b"not a database at all, just bytes").unwrap(),
            Some(from) => drop(std::fs::copy(from, &copy).unwrap()),
        }
        let before = bytes(&copy);
        let err = db
            .analytical_internal("SELECT count(*) FROM t", &[])
            .unwrap_err();
        assert!(matches!(err, Error::Open(_)), "{what}: {err}");
        assert!(err.to_string().contains("o.db-duckdb"), "{what}: {err}");
        assert_eq!(bytes(&copy), before, "{what}: the file changed");
        std::fs::remove_file(&copy).unwrap();
    }
    // a file where the build stages its copy is not deleted either
    std::fs::write(dir.join("o.db-duckdb.building"), b"someone's file").unwrap();
    let err = db
        .analytical_internal("SELECT count(*) FROM t", &[])
        .unwrap_err();
    assert!(err.to_string().contains(".building"), "{err}");
    assert_eq!(bytes(&dir.join("o.db-duckdb.building")), b"someone's file");
    std::fs::remove_file(dir.join("o.db-duckdb.building")).unwrap();
    assert_eq!(
        db.analytical_internal("SELECT count(*) FROM t", &[])
            .unwrap()
            .to_values()[0][0],
        Value::Integer(1)
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_build_waits_for_nobody_and_touches_nothing_while_another_process_holds_the_lock() {
    let dir = scratch("lock");
    let path = dir.join("l.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1)")
        .unwrap();
    // another process, as far as the lock file can tell
    let held = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(dir.join("l.db-duckdb.lock"))
        .unwrap();
    held.lock().unwrap();
    std::fs::write(dir.join("l.db-duckdb.building"), b"its staging file").unwrap();
    let err = db
        .analytical_internal("SELECT count(*) FROM t", &[])
        .unwrap_err();
    assert!(matches!(err, Error::Busy(_)), "{err}");
    assert_eq!(
        bytes(&dir.join("l.db-duckdb.building")),
        b"its staging file"
    );
    assert!(!sidecar(&path).exists());
    drop(held);
    std::fs::remove_file(dir.join("l.db-duckdb.building")).unwrap();
    assert_eq!(
        db.analytical_internal("SELECT count(*) FROM t", &[])
            .unwrap()
            .to_values()[0][0],
        Value::Integer(1)
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn one_read_only_statement_and_nothing_else() {
    let dir = scratch("batch");
    let db = Database::open(dir.join("b.db")).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1)")
        .unwrap();
    let meta = |db: &Database| {
        db.analytical_internal("SELECT k, v FROM humemdb_analytics.meta ORDER BY k", &[])
            .unwrap()
            .to_values()
    };
    let before = meta(&db);
    for sql in [
        "SELECT 1; SELECT 2",
        "SELECT 1; DELETE FROM hdb.t",
        "SELECT 1; UPDATE humemdb_analytics.meta SET v = 'x'; SELECT 2",
        "WITH x AS (SELECT 1 AS a) INSERT INTO humemdb_analytics.meta SELECT 'k', 'v'",
        "SELECT 1 FROM t; COMMIT; DROP TABLE hdb.t",
    ] {
        assert!(db.analytical_internal(sql, &[]).is_err(), "{sql}");
        assert_eq!(meta(&db), before, "{sql}");
    }
    // a trailing semicolon and a comment are still one statement
    assert_eq!(
        db.analytical_internal("SELECT count(*) FROM t; -- done", &[])
            .unwrap()
            .to_values()[0][0],
        Value::Integer(1)
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_real_rowid_is_the_key_whatever_a_column_is_called() {
    let dir = scratch("rowid");
    let db = Database::open(dir.join("k.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE a (rowid TEXT, v INTEGER);
         CREATE TABLE b (rowid TEXT, oid TEXT, v INTEGER);
         CREATE TABLE m (v TEXT);
         INSERT INTO a VALUES ('x', 1), ('y', 2);
         INSERT INTO b VALUES ('x', 'p', 1), ('y', 'q', 2);
         INSERT INTO m (rowid, v) VALUES (-9223372036854775808, 'min'), (1, 'one'), (9223372036854775807, 'max');",
    )
    .unwrap();
    let queries = [
        "SELECT count(*), sum(v) FROM a",
        "SELECT count(*), sum(v) FROM b",
        "SELECT count(*), min(v), max(v) FROM m",
    ];
    let check = |db: &Database, round: usize| {
        for q in queries {
            same(
                &db.query(q, &[]).unwrap().to_values(),
                &db.analytical_internal(q, &[]).unwrap().to_values(),
                &format!("{round}: {q}"),
            );
        }
    };
    check(&db, 0);
    db.execute_batch(
        "INSERT INTO a VALUES ('z', 4); UPDATE a SET v = v * 10 WHERE rowid = 'x'; DELETE FROM a WHERE v = 2;
         INSERT INTO b VALUES ('z', 'r', 4); UPDATE b SET v = 0 WHERE oid = 'p'; DELETE FROM b WHERE v = 2;
         UPDATE m SET v = 'MIN' WHERE v = 'min'; DELETE FROM m WHERE v = 'max'",
    )
    .unwrap();
    check(&db, 1);
    assert_eq!(
        db.analytical_internal("SELECT v FROM m ORDER BY v", &[])
            .unwrap()
            .to_values(),
        vec![
            vec![Value::Text("MIN".into())],
            vec![Value::Text("one".into())]
        ]
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_temp_table_of_the_same_name_does_not_take_the_triggers_or_the_reads() {
    let dir = scratch("temp");
    let db = Database::open(dir.join("m.db")).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1); CREATE TEMP TABLE t (a INTEGER); INSERT INTO temp.t VALUES (5), (6), (7)").unwrap();
    let q = "SELECT count(*), sum(a) FROM t";
    assert_eq!(
        db.analytical_internal(q, &[]).unwrap().to_values()[0],
        [Value::Integer(1), Value::Integer(1)]
    );
    db.execute("INSERT INTO main.t VALUES (10)", &[]).unwrap();
    assert_eq!(
        db.analytical_internal(q, &[]).unwrap().to_values()[0],
        [Value::Integer(2), Value::Integer(11)]
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_copys_own_names_do_not_collide_with_a_users() {
    let dir = scratch("names");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE meta (_rid INTEGER, _rid_ INTEGER, v TEXT);
         CREATE TABLE hdb (a INTEGER);
         CREATE TABLE other (x INTEGER);
         INSERT INTO meta VALUES (5, 6, 'a'), (7, 8, 'b'); INSERT INTO hdb VALUES (1); INSERT INTO other VALUES (2);",
    )
    .unwrap();
    let all = db
        .analytical_internal("SELECT * FROM meta ORDER BY v", &[])
        .unwrap();
    assert_eq!(&*all.columns, ["_rid", "_rid_", "v"].map(String::from));
    assert_eq!(
        all.to_values()[1],
        [
            Value::Integer(7),
            Value::Integer(8),
            Value::Text("b".into())
        ]
    );
    db.execute("DELETE FROM meta WHERE v = 'a'", &[]).unwrap();
    assert_eq!(
        db.analytical_internal("SELECT count(*), sum(_rid) FROM meta", &[])
            .unwrap()
            .to_values()[0],
        [Value::Integer(1), Value::Integer(7)]
    );
    assert_eq!(
        db.analytical_internal("SELECT sum(a) FROM hdb", &[])
            .unwrap()
            .to_values()[0][0],
        Value::Integer(1)
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn generated_columns_are_in_the_copy() {
    let dir = scratch("generated");
    let db = Database::open(dir.join("g.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE g (a INTEGER, b INTEGER GENERATED ALWAYS AS (a + 1) STORED, c INTEGER AS (a * 2));
         INSERT INTO g (a) VALUES (1), (2), (3);",
    )
    .unwrap();
    let q = "SELECT sum(a), sum(b), sum(c) FROM g";
    same(
        &db.query(q, &[]).unwrap().to_values(),
        &db.analytical_internal(q, &[]).unwrap().to_values(),
        "first",
    );
    db.execute_batch("UPDATE g SET a = a + 10 WHERE a = 2; DELETE FROM g WHERE a = 1")
        .unwrap();
    same(
        &db.query(q, &[]).unwrap().to_values(),
        &db.analytical_internal(q, &[]).unwrap().to_values(),
        "after",
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn one_statement_is_counted_by_duckdbs_parser() {
    let dir = scratch("dollar");
    let db = Database::open(dir.join("d.db")).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER)").unwrap();
    // a dollar-quoted string holds a semicolon: one statement for DuckDB
    assert_eq!(
        db.analytical_internal("SELECT $$a;b$$ AS s", &[])
            .unwrap()
            .to_values()[0][0],
        Value::Text("a;b".into())
    );
    // a syntax error is DuckDB's, and an empty text is no statement
    assert!(matches!(
        db.analytical_internal("SELECT FROM WHERE", &[]),
        Err(Error::Statement { .. })
    ));
    assert!(db.analytical_internal("SELECT 1;SELECT 2", &[]).is_err());
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_call_inside_a_transaction_block_is_refused_whatever_the_pool() {
    let dir = scratch("txblock");
    let db = Database::open(dir.join("x.db")).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1)")
        .unwrap();
    // warm: the copy is current at the committed snapshot
    db.analytical_internal("SELECT count(*) FROM t", &[])
        .unwrap();
    let err = db
        .transaction(|tx| {
            tx.execute("INSERT INTO t VALUES (2)", &[])?;
            db.analytical_internal("SELECT count(*) FROM t", &[])
                .map(|_| ())
        })
        .unwrap_err();
    assert!(matches!(err, Error::Misuse(_)), "{err}");
    assert_eq!(
        db.analytical_internal("SELECT count(*) FROM t", &[])
            .unwrap()
            .to_values()[0][0],
        Value::Integer(1),
        "the block rolled back"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn log_entries_the_copy_has_taken_are_trimmed_even_without_a_new_change() {
    let dir = scratch("trim");
    let db = Database::open(dir.join("t.db")).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1), (2)")
        .unwrap();
    let log = |db: &Database| {
        db.query("SELECT count(*) FROM humemdb_analytics_log", &[])
            .unwrap()
            .to_values()[0][0]
            .clone()
    };
    db.analytical_internal("SELECT count(*) FROM t", &[])
        .unwrap();
    assert_eq!(log(&db), Value::Integer(0));
    // what a failed trim leaves: entries below the watermark, and no new change
    for seq in [1, 2, 3] {
        db.execute(
            "INSERT INTO humemdb_analytics_log (seq, tbl, rid) VALUES (?1, 't', 1)",
            &[Value::Integer(seq)],
        )
        .unwrap();
    }
    assert_eq!(log(&db), Value::Integer(3));
    db.analytical_internal("SELECT count(*) FROM t", &[])
        .unwrap();
    // only the entry at the watermark stays: it keeps the position from going back (#823)
    assert_eq!(log(&db), Value::Integer(1));
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn an_integer_that_a_double_cannot_hold_is_refused_not_rounded() {
    let dir = scratch("numeric");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE n (id INTEGER PRIMARY KEY, x NUMERIC); \
         INSERT INTO n VALUES (1, 9007199254740992), (2, 5)",
    )
    .unwrap();
    assert_eq!(
        db.analytical_internal("SELECT count(*) FROM n", &[])
            .unwrap()
            .to_values()[0][0],
        Value::Integer(2)
    );
    db.execute("INSERT INTO n VALUES (3, 9007199254740993)", &[])
        .unwrap();
    let err = db
        .analytical_internal("SELECT count(*) FROM n", &[])
        .unwrap_err()
        .to_string();
    assert!(err.contains("n.x") && err.contains("exactly"), "{err}");
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_log_beside_a_staging_file_that_is_not_there_is_not_deleted() {
    let dir = scratch("stagewal");
    let db = Database::open(dir.join("s.db")).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1)")
        .unwrap();
    let wal = dir.join("s.db-duckdb.building.wal");
    std::fs::write(&wal, b"someone's file").unwrap();
    let err = db
        .analytical_internal("SELECT count(*) FROM t", &[])
        .unwrap_err();
    assert!(err.to_string().contains(".building.wal"), "{err}");
    assert_eq!(bytes(&wal), b"someone's file");
    std::fs::remove_file(&wal).unwrap();
    assert_eq!(
        db.analytical_internal("SELECT count(*) FROM t", &[])
            .unwrap()
            .to_values()[0][0],
        Value::Integer(1)
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_foreign_duckdb_file_with_a_log_is_not_replayed_by_the_refusal() {
    let dir = scratch("foreignwal");
    let path = dir.join("w.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1)")
        .unwrap();
    let copy = sidecar(&path);
    // a DuckDB file that is not a copy, with a log that has not been checkpointed into it
    let source = dir.join("src.duckdb");
    let src = duckdb::Connection::open(&source).unwrap();
    src.execute_batch(
        "SET checkpoint_threshold = '1TB'; PRAGMA disable_checkpoint_on_shutdown; \
         CREATE TABLE mine (a INTEGER); INSERT INTO mine VALUES (7)",
    )
    .unwrap();
    let wal = |p: &Path| {
        let mut name = p.as_os_str().to_owned();
        name.push(".wal");
        PathBuf::from(name)
    };
    std::fs::copy(&source, &copy).unwrap();
    std::fs::copy(wal(&source), wal(&copy)).unwrap();
    drop(src);
    let (main_before, wal_before) = (bytes(&copy), bytes(&wal(&copy)));
    assert!(!wal_before.is_empty());
    let err = db
        .analytical_internal("SELECT count(*) FROM t", &[])
        .unwrap_err();
    assert!(matches!(err, Error::Open(_)), "{err}");
    assert_eq!(bytes(&copy), main_before, "the file changed");
    assert_eq!(bytes(&wal(&copy)), wal_before, "the log changed");
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

fn capture_objects(db: &Database) -> i64 {
    match db
        .query(
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'humemdb\\_analytics\\_%' ESCAPE '\\'",
            &[],
        )
        .unwrap()
        .to_values()[0][0]
    {
        Value::Integer(n) => n,
        ref v => panic!("{v:?}"),
    }
}

// Giving the capture up (#783): the triggers, the log and the state go in one transaction, the copy's file with them, and
// the copy is set up again, with a new epoch, by the next call that needs it. Writes by this handle, by another handle
// that still believes the copy is ready, and by another process in between never give an old answer.
#[test]
fn a_capture_given_up_is_set_up_again_and_no_handle_answers_from_the_old_copy() {
    if let Ok(path) = std::env::var("HUMEMDB_GIVE_UP_CHILD") {
        let db = Database::open(&path).unwrap();
        db.execute_batch("INSERT INTO tags (slug, weight) VALUES ('child', 99); DELETE FROM notes WHERE score < 90; UPDATE memories SET hits = hits + 7")
            .unwrap();
        return;
    }
    let dir = scratch("give-up");
    let path = dir.join("g.db");
    let db = Database::open(&path).unwrap();
    // a handle that holds the copy open and believes it ready
    let other = Database::open(&path).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let mut g = Lcg(11);
    for _ in 0..30 {
        change(&mut g, &db);
    }
    agree(&db, 0);
    agree(&other, 0);
    assert!(capture_objects(&db) > 0);
    let epoch = |d: &Database| {
        d.query(
            "SELECT v FROM humemdb_analytics_state WHERE k = 'epoch'",
            &[],
        )
        .unwrap()
        .to_values()[0][0]
            .clone()
    };
    let before = epoch(&db);

    db.give_up_copy_capture().unwrap();
    assert_eq!(capture_objects(&db), 0, "triggers, log and state are gone");
    assert!(!sidecar(&path).exists(), "the copy's file goes with them");
    // no trigger runs: a write finds no log to write to
    db.execute("INSERT INTO tags (slug, weight) VALUES ('quiet', 5)", &[])
        .unwrap();
    assert_eq!(
        capture_objects(&other),
        0,
        "the other handle sees it at once"
    );

    // writes by this handle, by the other handle and by another process, none of them logged
    for _ in 0..20 {
        change(&mut g, &db);
        change(&mut g, &other);
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_capture_given_up_is_set_up_again_and_no_handle_answers_from_the_old_copy",
            "--exact",
            "--test-threads=1",
        ])
        .env("HUMEMDB_GIVE_UP_CHILD", &path)
        .status()
        .unwrap();
    assert!(status.success(), "the child process failed: {status}");
    assert_eq!(capture_objects(&db), 0, "a write sets nothing up");

    // the handle that believed the copy ready asks first: forced, it sets the capture up again and is right
    agree(&other, 1);
    assert!(capture_objects(&db) > 0);
    assert_ne!(
        epoch(&db),
        before,
        "a new epoch: the old copy can never be caught up from the new log"
    );
    agree(&db, 2);
    // and from there on writes are caught up, from both handles
    for _ in 0..20 {
        change(&mut g, &other);
        change(&mut g, &db);
    }
    agree(&db, 3);
    agree(&other, 3);

    // a second time, with the copy open in both handles and a process that opens the file after the give-up
    other.give_up_copy_capture().unwrap();
    assert_eq!(capture_objects(&db), 0);
    agree(&db, 4);
    assert!(capture_objects(&db) > 0);
    drop((db, other));
    let _ = std::fs::remove_dir_all(dir);
}

/// #823: the position of the log is the counter of `humemdb_analytics_log` in `sqlite_sequence`, which any program may
/// reset (`DELETE FROM sqlite_sequence` is a common way to restart AUTOINCREMENT). A copy that trusts the counter alone
/// then skips the changes written after the reset, or applies none of them when the new position equals its watermark.
#[test]
fn a_reset_of_sqlite_sequence_never_leaves_the_copy_behind() {
    let q = "SELECT count(*), sum(n), max(n) FROM t";
    let mut bad = Vec::new();
    for (reset_name, reset) in [
        ("DELETE FROM sqlite_sequence", "DELETE FROM sqlite_sequence"),
        (
            "UPDATE sqlite_sequence SET seq = 0",
            "UPDATE sqlite_sequence SET seq = 0",
        ),
    ] {
        // after the reset: fewer writes than the old watermark, as many as it, more than it
        for (label, writes) in [("fewer", 1usize), ("equal", 3), ("more", 5)] {
            let dir = scratch(&format!("reset-{}-{label}", reset_name.len()));
            let db = Database::open(dir.join("s.db")).unwrap();
            db.execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER);
                 INSERT INTO t VALUES (1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (6, 1)",
            )
            .unwrap();
            db.analytical_internal(q, &[]).unwrap();
            // three changes, caught up: the watermark is the position of the log, 3
            db.execute_batch("UPDATE t SET n = 10 WHERE id = 1; UPDATE t SET n = 10 WHERE id = 2; UPDATE t SET n = 10 WHERE id = 3")
                .unwrap();
            same(
                &db.query(q, &[]).unwrap().to_values(),
                &db.analytical_internal(q, &[]).unwrap().to_values(),
                "before the reset",
            );
            db.execute(reset, &[]).unwrap();
            // "equal" writes as many changes as the old watermark, 3
            for k in 0..writes {
                db.execute(
                    "UPDATE t SET n = ?1 WHERE id = ?2",
                    &[
                        Value::Integer(100 + k as i64),
                        Value::Integer(4 + (k as i64 % 3)),
                    ],
                )
                .unwrap();
            }
            let want = db.query(q, &[]).unwrap().to_values();
            let got = db.analytical_internal(q, &[]).unwrap().to_values();
            if want != got {
                bad.push(format!(
                    "{reset_name}, {label}: SQLite {want:?}, copy {got:?}"
                ));
            }
            drop(db);
            let _ = std::fs::remove_dir_all(dir);
        }
    }
    assert!(
        bad.is_empty(),
        "the copy kept wrong rows:\n{}",
        bad.join("\n")
    );
}

#[test]
fn random_changes_with_the_log_position_reset_between_reads_answer_as_sqlite_does() {
    let dir = scratch("random-reset");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute_batch("INSERT INTO tags (slug, weight) VALUES ('s0', 1), ('s1', 2), ('s2', 3)")
        .unwrap();
    agree(&db, 0);
    let mut g = Lcg(11);
    for round in 1..=40 {
        // (no `tags` ids moved here: two moves can meet on one id, which is not what this test is about)
        for _ in 0..=g.next(3) {
            let sql = match g.next(5) {
                0 | 1 => {
                    "INSERT INTO memories (agent, kind, importance, hits, created) VALUES ('ada', 'fact', 0.5, 3, '2026-02-03')"
                }
                2 => {
                    "UPDATE memories SET hits = hits + 2, importance = importance / 2 WHERE id % 3 = 0"
                }
                3 => "DELETE FROM memories WHERE id % 5 = 0",
                _ => "INSERT INTO notes VALUES ('bo', 7, 'x')",
            };
            db.execute(sql, &[]).unwrap();
        }
        if round % 4 == 1 {
            db.execute("DELETE FROM sqlite_sequence", &[]).unwrap();
        } else if round % 4 == 3 {
            db.execute("UPDATE sqlite_sequence SET seq = 0", &[])
                .unwrap();
        }
        agree(&db, round);
    }
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// #823 (suspected there, not shown): DuckDB's file lock does not conflict inside one process, so two handles on one file can
/// both hold the copy read-write. Writes and reads through both handles never answer wrongly; if this ever fails, the second
/// open has to be refused with a message that says what to do.
#[test]
fn two_handles_on_one_file_holding_the_copy_never_answer_wrong() {
    let dir = scratch("two-handles");
    let path = dir.join("h.db");
    let a = Database::open(&path).unwrap();
    let b = Database::open(&path).unwrap();
    a.execute_batch(SCHEMA).unwrap();
    a.execute_batch("INSERT INTO tags (slug, weight) VALUES ('s0', 1), ('s1', 2), ('s2', 3)")
        .unwrap();
    let mut g = Lcg(5);
    for round in 1..=12 {
        let (writer, reader) = if round % 2 == 0 { (&a, &b) } else { (&b, &a) };
        change(&mut g, writer);
        for q in QUERIES {
            let lite = reader.query(q, &[]).unwrap().to_values();
            match reader.analytical_internal(q, &[]) {
                Ok(duck) => same(&lite, &duck.to_values(), &format!("round {round}: {q}")),
                Err(e) => panic!("round {round}: {q}: the second handle's copy was refused: {e}"),
            }
        }
    }
    drop((a, b));
    let _ = std::fs::remove_dir_all(dir);
}

/// Characters that a path, a URL, or a SQL text could read as something else (#856).
const ODD: &[&str] = &[
    "a b", "a#b", "a%b", "a%20b", "a'b", "a\"b", "a;b", "a&b=c", "a*b", "a[1]b", "a{b}", "a:b",
    "a\nb", "é",
];

/// Writes, a build of the copy, a catch-up, a reopen, and a rebuild give SQLite's answer, and the folder
/// holds no file with a name that is not the database's.
fn the_copy_works_at(dir: &Path, name: &str) {
    let file = dir.join(name);
    let sum = |db: &Database| {
        db.analytical_internal("SELECT count(*), max(x) FROM t", &[])
            .unwrap_or_else(|e| panic!("{file:?}: {e}"))
            .to_values()
    };
    let lite = |db: &Database| {
        db.query("SELECT count(*), max(x) FROM t", &[])
            .unwrap()
            .to_values()
    };
    let db = Database::open(&file).unwrap();
    db.execute("CREATE TABLE t (x INTEGER)", &[]).unwrap();
    db.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
    assert_eq!(sum(&db), lite(&db), "{file:?}: build");
    db.execute("INSERT INTO t VALUES (2)", &[]).unwrap();
    assert_eq!(sum(&db), lite(&db), "{file:?}: catch-up");
    drop(db);
    let db = Database::open(&file).unwrap();
    db.execute("ALTER TABLE t ADD COLUMN y INTEGER", &[])
        .unwrap();
    db.execute("INSERT INTO t VALUES (3, 4)", &[]).unwrap();
    assert_eq!(sum(&db), lite(&db), "{file:?}: rebuild");
    drop(db);
    for entry in std::fs::read_dir(dir).unwrap() {
        let found = entry.unwrap().file_name().into_string().unwrap();
        assert!(found.starts_with(name), "{file:?}: left {found:?}");
    }
}

#[test]
fn a_path_with_odd_characters_gets_a_copy() {
    let base = scratch("odd-paths");
    for (i, odd) in ODD.iter().enumerate() {
        // Windows refuses these in a name
        if cfg!(windows) && odd.contains(['"', '*', ':', '\n']) {
            continue;
        }
        let dir = base.join(format!("{i}-{odd}"));
        std::fs::create_dir_all(&dir).unwrap();
        the_copy_works_at(&dir, &format!("{odd}.db"));
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// A copy set up in a folder that is then renamed to one that gets no copy: the log and triggers go at the open.
#[cfg(not(windows))]
#[test]
fn a_database_moved_to_where_it_gets_no_copy_keeps_no_change_log() {
    let base = scratch("moved-capture");
    let capture =
        "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'humemdb!_analytics%' ESCAPE '!'";
    std::fs::create_dir_all(base.join("d")).unwrap();
    let db = Database::open(base.join("d/a.db")).unwrap();
    db.execute("CREATE TABLE t (x INTEGER)", &[]).unwrap();
    db.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
    db.analytical_internal("SELECT sum(x) FROM t", &[]).unwrap();
    assert_ne!(
        db.query(capture, &[]).unwrap().to_values(),
        vec![vec![Value::Integer(0)]]
    );
    drop(db);
    std::fs::rename(base.join("d"), base.join("q?d")).unwrap();
    let db = Database::open(base.join("q?d/a.db")).unwrap();
    assert_eq!(
        db.query(capture, &[]).unwrap().to_values(),
        vec![vec![Value::Integer(0)]]
    );
    db.execute("INSERT INTO t VALUES (2)", &[]).unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&base);
}

/// DuckDB puts the suffix of its log before the first `?` of a path, so beside a database in a folder with a `?` it
/// would look for a folder that does not exist. It reads a `\` as a separator between folders, also where it is part of
/// a name, so it would open another file.
#[cfg(not(windows))]
#[test]
fn a_database_that_duckdb_would_misread_stays_on_sqlite() {
    let base = scratch("misread-paths");
    for (folder, name, mark) in [
        ("q?d", "a.db", "`?`"),
        ("q\\d", "a.db", "`\\`"),
        ("d", "a\\b.db", "`\\`"),
    ] {
        let dir = base.join(folder);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join(name)).unwrap();
        db.execute("CREATE TABLE t (x INTEGER)", &[]).unwrap();
        db.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
        let why = db
            .analytical_internal("SELECT sum(x) FROM t", &[])
            .unwrap_err()
            .to_string();
        assert!(why.contains(mark) && why.contains(folder), "{why}");
        let routed = db.query_routed("SELECT sum(x) FROM t", &[]).unwrap();
        assert!(routed.reason.contains(mark), "{}", routed.reason);
        drop(db);
        let found: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.contains("duckdb"))
            .collect();
        assert!(found.is_empty(), "{found:?}");
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// The copy holds the database's rows, so no one may read it who cannot read the database. DuckDB creates its files
/// with what the umask leaves, so the case runs in a process of its own with the umask set.
#[cfg(unix)]
mod permissions {
    use super::*;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    const UMASK: &str = "HUMEMDB_TEST_UMASK";

    /// Run the test `name` of this binary again under `umask`, and say whether this process is that run.
    fn under(umask: &str, name: &str) -> bool {
        if std::env::var(UMASK).as_deref() == Ok(umask) {
            return true;
        }
        let status = std::process::Command::new("sh")
            .args(["-c", "umask \"$0\"; exec \"$@\"", umask])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", &format!("permissions::{name}"), "--nocapture"])
            .env(UMASK, umask)
            .status()
            .unwrap();
        assert!(status.success(), "{name} under umask {umask}");
        false
    }

    fn chmod(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    /// The files beside `file` that can hold rows, with their modes.
    fn copy_files(file: &Path) -> Vec<(String, u32)> {
        let prefix = format!("{}-duckdb", file.file_name().unwrap().to_str().unwrap());
        std::fs::read_dir(file.parent().unwrap())
            .unwrap()
            .map(Result::unwrap)
            .filter_map(|e| {
                let name = e.file_name().into_string().unwrap();
                (name.starts_with(&prefix) && !name.ends_with(".lock"))
                    .then(|| (name, e.metadata().unwrap().mode() & 0o777))
            })
            .collect()
    }

    fn table(file: &Path) -> Database {
        let db = Database::open(file).unwrap();
        db.execute("CREATE TABLE t (x INTEGER)", &[]).unwrap();
        db.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
        db
    }

    fn captured(db: &Database) -> bool {
        db.query(
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'humemdb!_analytics%' ESCAPE '!'",
            &[],
        )
        .unwrap()
        .to_values()
            != vec![vec![Value::Integer(0)]]
    }

    const SUM: &str = "SELECT sum(x) FROM t";

    /// A build and a catch-up, which leaves a log beside the copy.
    fn build_and_catch_up(db: &Database) -> Result<(), Error> {
        db.analytical_internal(SUM, &[])?;
        db.execute("INSERT INTO t VALUES (2)", &[]).unwrap();
        db.analytical_internal(SUM, &[])?;
        Ok(())
    }

    #[test]
    fn no_file_of_the_copy_is_readable_by_more_users_than_the_database() {
        if !under(
            "022",
            "no_file_of_the_copy_is_readable_by_more_users_than_the_database",
        ) {
            return;
        }
        for mode in [0o600, 0o640, 0o660] {
            let dir = scratch(&format!("mode-{mode:o}"));
            let file = dir.join("a.db");
            let db = table(&file);
            chmod(&file, mode);
            let built = build_and_catch_up(&db);
            for (name, m) in copy_files(&file) {
                assert_eq!(m & !mode & 0o044, 0, "{mode:o}: {name} has mode {m:o}");
            }
            let why = built.unwrap_err().to_string();
            assert!(why.contains("permissions"), "{why}");
            let routed = db.query_routed(SUM, &[]).unwrap();
            assert!(routed.reason.contains("permissions"), "{}", routed.reason);
            assert!(!captured(&db));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn a_database_narrowed_later_loses_its_copy_at_the_next_use() {
        if !under(
            "022",
            "a_database_narrowed_later_loses_its_copy_at_the_next_use",
        ) {
            return;
        }
        for forced in [true, false] {
            let dir = scratch(&format!("mode-later-{forced}"));
            let file = dir.join("a.db");
            let db = table(&file);
            build_and_catch_up(&db).unwrap();
            assert!(!copy_files(&file).is_empty() && captured(&db));
            chmod(&file, 0o600);
            if forced {
                db.analytical_internal(SUM, &[]).unwrap_err();
            } else {
                let routed = db.query_routed(SUM, &[]).unwrap();
                assert!(routed.reason.contains("permissions"), "{}", routed.reason);
                // a routed read leaves the removal to the background thread
                while db.copy_is_building() {
                    std::thread::yield_now();
                }
            }
            assert_eq!(copy_files(&file), vec![], "forced: {forced}");
            assert!(!captured(&db));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A process with a wider umask uses no copy, and leaves another's private one as it is.
    #[test]
    fn a_private_copy_of_another_process_stays() {
        if !under("022", "a_private_copy_of_another_process_stays") {
            return;
        }
        let dir = scratch("mode-other");
        let file = dir.join("a.db");
        let db = table(&file);
        build_and_catch_up(&db).unwrap();
        drop(db);
        chmod(&file, 0o600);
        chmod(&sidecar(&file), 0o600);
        let db = Database::open(&file).unwrap();
        db.analytical_internal(SUM, &[]).unwrap_err();
        assert!(sidecar(&file).exists() && captured(&db));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A file at the copy's path that is not HumemDB's stays, and does not keep the others.
    #[test]
    fn a_foreign_file_does_not_keep_the_temporary_files() {
        if !under("022", "a_foreign_file_does_not_keep_the_temporary_files") {
            return;
        }
        let dir = scratch("mode-foreign");
        let file = dir.join("a.db");
        let db = table(&file);
        chmod(&file, 0o600);
        let copy = sidecar(&file);
        std::fs::write(&copy, "someone's notes").unwrap();
        let temp = dir.join("a.db-duckdb.tmp");
        std::fs::create_dir(&temp).unwrap();
        std::fs::write(temp.join("duckdb_temp_storage-0.tmp"), "rows").unwrap();
        db.analytical_internal(SUM, &[]).unwrap_err();
        assert!(copy.exists() && !temp.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_process_whose_new_files_are_private_keeps_a_copy_of_a_private_database() {
        if !under(
            "077",
            "a_process_whose_new_files_are_private_keeps_a_copy_of_a_private_database",
        ) {
            return;
        }
        let dir = scratch("mode-077");
        let file = dir.join("a.db");
        let db = table(&file);
        chmod(&file, 0o600);
        build_and_catch_up(&db).unwrap();
        // a copy that another process left wider is built again, in a new file
        let copy = sidecar(&file);
        let routed = db.query_routed(SUM, &[]).unwrap();
        assert!(!routed.reason.contains("more users"), "{}", routed.reason);
        chmod(&copy, 0o644);
        // routed reads look once a second
        std::thread::sleep(std::time::Duration::from_millis(1100));
        // a routed read stays off it, and leaves its removal to the background thread
        let routed = db.query_routed(SUM, &[]).unwrap();
        assert!(routed.reason.contains("more users"), "{}", routed.reason);
        while db.copy_is_building() {
            std::thread::yield_now();
        }
        build_and_catch_up(&db).unwrap();
        chmod(&copy, 0o644);
        let before = std::fs::File::open(&copy).unwrap();
        build_and_catch_up(&db).unwrap();
        let files = copy_files(&file);
        assert!(
            !files.is_empty() && files.iter().all(|(_, m)| m & 0o077 == 0),
            "{files:?}"
        );
        assert_ne!(
            before.metadata().unwrap().ino(),
            std::fs::metadata(&copy).unwrap().ino()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
