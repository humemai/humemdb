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
    // the entries the copy took are gone from the log
    let left = db
        .query("SELECT count(*) FROM humemdb_analytics_log", &[])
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

    // damaged: another program's bytes in its place, and a build that never finished
    drop(db);
    std::fs::write(&copy, b"not a database at all, just bytes").unwrap();
    std::fs::write(dir.join("r.db-duckdb.new"), b"half").unwrap();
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
