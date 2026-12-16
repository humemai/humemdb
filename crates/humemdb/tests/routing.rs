//! Routing a read to the analytical copy (#22, feature `analytics`): `Database::query_on` runs a
//! statement on DuckDB only when the answer is SQLite's, which these tests check by running every
//! statement on both engines; a statement whose meaning differs, or a copy that cannot answer, runs on
//! SQLite and says why.
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};
use std::path::PathBuf;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("humemdb-routing-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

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
    CREATE TABLE codes (code TEXT, n INTEGER);
    CREATE TABLE codes2 (code TEXT);
    INSERT INTO codes2 VALUES ('5'), ('05'), (' 5');
    INSERT INTO codes VALUES ('5', 5), ('05', 5), ('x', 7), (NULL, NULL), ('10', 1);
";

/// Statements that DuckDB answers as SQLite does, with an order where the order matters.
const ELIGIBLE: [&str; 14] = [
    "SELECT count(*), sum(importance), min(importance), max(importance) FROM memories",
    "SELECT agent, kind, count(*) AS c, sum(importance), avg(importance) FROM memories GROUP BY agent, kind ORDER BY agent, kind",
    "SELECT agent, count(*) FROM memories WHERE importance > 5 GROUP BY agent HAVING count(*) > 1 ORDER BY 2 DESC, 1",
    // NULL sorts first ascending and last descending in SQLite
    "SELECT kind, hits FROM memories ORDER BY kind, hits, id",
    "SELECT kind, hits FROM memories ORDER BY kind DESC, hits DESC, id",
    "SELECT DISTINCT agent FROM memories ORDER BY agent LIMIT 3 OFFSET 1",
    "SELECT agent, hits > 2, importance IS NULL FROM memories ORDER BY id LIMIT 20",
    "SELECT count(*), max(agent) FROM notes WHERE score >= 10",
    "SELECT agent, avg(score) FROM notes GROUP BY agent ORDER BY agent",
    "SELECT m.agent, count(*) FROM memories m JOIN notes n ON n.agent = m.agent GROUP BY m.agent ORDER BY m.agent",
    "SELECT agent FROM memories WHERE hits > (SELECT avg(hits) FROM memories) ORDER BY id LIMIT 10",
    "SELECT hits + 1, hits * 2, -hits, importance * 2 FROM memories ORDER BY id LIMIT 10",
    "SELECT agent || '-' || kind FROM memories WHERE kind IS NOT NULL ORDER BY id LIMIT 10",
    "SELECT count(*) FROM memories WHERE agent IN ('ada', 'bo') OR kind = 'plan' ORDER BY 1",
];

fn fill(db: &Database, g: &mut Lcg, rows: usize) {
    let agents = ["ada", "bo", "cy", "di"];
    let kinds = ["fact", "plan", "chat"];
    for _ in 0..rows {
        let kind = if g.next(5) == 0 {
            Value::Null
        } else {
            Value::from(kinds[g.next(3) as usize])
        };
        let importance = if g.next(6) == 0 {
            Value::Null
        } else {
            Value::Real(g.next(100) as f64 / 8.0)
        };
        db.execute(
            "INSERT INTO memories (agent, kind, importance, hits, created) VALUES (?1, ?2, ?3, ?4, ?5)",
            &[
                Value::from(agents[g.next(4) as usize]),
                kind,
                importance,
                if g.next(7) == 0 { Value::Null } else { Value::Integer(g.next(6)) },
                Value::from(format!("2026-0{}-1{}", 1 + g.next(9), g.next(9))),
            ],
        )
        .unwrap();
        if g.next(3) == 0 {
            db.execute(
                "INSERT INTO notes VALUES (?1, ?2, 'b')",
                &[
                    Value::from(agents[g.next(4) as usize]),
                    Value::Integer(g.next(30)),
                ],
            )
            .unwrap();
        }
    }
}

fn plain(v: &Value) -> &Value {
    v
}

/// The same answer: the same columns, the same rows, a real within rounding of the other.
fn same(sql: &str, a: &humemdb::Rows, b: &humemdb::Rows) {
    assert_eq!(a.columns, b.columns, "{sql}: column names");
    let (x, y) = (a.to_values(), b.to_values());
    assert_eq!(x.len(), y.len(), "{sql}: row counts");
    for (ra, rb) in x.iter().zip(&y) {
        for (p, q) in ra.iter().zip(rb) {
            match (plain(p), plain(q)) {
                (Value::Real(p), Value::Real(q)) => {
                    assert!(
                        (p - q).abs() <= 1e-9 * p.abs().max(1.0),
                        "{sql}: {p} vs {q}"
                    )
                }
                (p, q) => assert_eq!(p, q, "{sql}\n{x:?}\n{y:?}"),
            }
        }
    }
}

#[test]
fn a_routed_read_answers_as_sqlite_does_and_names_its_engine() {
    let dir = scratch("same");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let mut g = Lcg(11);
    for round in 0..6 {
        fill(&db, &mut g, 40);
        if round % 2 == 1 {
            db.execute("UPDATE memories SET hits = hits + 1 WHERE id % 5 = 0", &[])
                .unwrap();
            db.execute("DELETE FROM memories WHERE id % 7 = 3", &[])
                .unwrap();
        }
        for sql in ELIGIBLE {
            let want = db.query_on(sql, &[], Engine::Sqlite).unwrap();
            assert_eq!(want.engine, Engine::Sqlite);
            let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
            assert_eq!(
                got.engine,
                Engine::DuckDb,
                "round {round}: {sql}: {}",
                got.reason
            );
            same(sql, &want.rows, &got.rows);
        }
        // a parameter
        let sql = "SELECT agent, count(*) FROM memories WHERE hits > ? AND agent <> ? GROUP BY agent ORDER BY agent";
        let params = [Value::Integer(2), Value::from("bo")];
        let want = db.query_on(sql, &params, Engine::Sqlite).unwrap();
        let got = db.query_on(sql, &params, Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb);
        same(sql, &want.rows, &got.rows);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_statement_whose_meaning_differs_runs_on_sqlite_with_the_reason() {
    let dir = scratch("differs");
    let db = Database::open(dir.join("d.db")).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    fill(&db, &mut Lcg(3), 30);
    for (sql, why) in [
        ("SELECT 5 / 2", "/"),
        (
            "SELECT hits % 2, count(*) FROM memories GROUP BY 1 ORDER BY 1",
            "%",
        ),
        ("SELECT max(1, 2)", "several arguments"),
        ("SELECT count(*) FROM memories WHERE kind LIKE 'F%'", "like"),
        (
            "SELECT upper(agent) FROM memories ORDER BY id LIMIT 3",
            "upper",
        ),
        ("SELECT total(hits) FROM memories", "total"),
        ("SELECT * FROM memories ORDER BY id LIMIT 3 OFFSET 2", "`*`"),
        ("SELECT rowid FROM notes LIMIT 2", "rowid"),
        ("SELECT count(body) FROM notes", "body"),
        (
            "SELECT agent, hits FROM memories ORDER BY id LIMIT 2, 3",
            "LIMIT",
        ),
    ] {
        let want = db.query(sql, &[]).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}");
        let reason = got.reason;
        assert!(
            reason.to_lowercase().contains(&why.to_lowercase()),
            "{sql}: {reason}"
        );
        same(sql, &want, &got.rows);
    }
    // the first of these is the answer that the copy would have got wrong
    let got = db.query_on("SELECT 5 / 2", &[], Engine::DuckDb).unwrap();
    assert_eq!(got.rows.to_values(), vec![vec![Value::Integer(2)]]);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_declared_collation_keeps_every_read_on_sqlite() {
    let dir = scratch("collate");
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE tagged (id INTEGER PRIMARY KEY, tag TEXT COLLATE NOCASE);
         INSERT INTO tagged (tag) VALUES ('work'), ('Work'), ('home')",
    )
    .unwrap();
    let sql = "SELECT count(*) FROM tagged WHERE tag = 'work'";
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains("collation"));
    assert_eq!(got.rows.to_values(), vec![vec![Value::Integer(2)]]);
    // the schema changes: without the collation the copy answers again (a new schema version)
    db.execute_batch("DROP TABLE tagged; CREATE TABLE tagged (id INTEGER PRIMARY KEY, tag TEXT); INSERT INTO tagged (tag) VALUES ('work'), ('Work')")
        .unwrap();
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::DuckDb);
    assert_eq!(got.rows.to_values(), vec![vec![Value::Integer(1)]]);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_number_against_a_text_column_is_never_a_different_answer() {
    let dir = scratch("affinity");
    let db = Database::open(dir.join("t.db")).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    // no text that is not a number: DuckDB converts and compares as numbers, SQLite as text
    let sql = "SELECT count(*) FROM codes2 WHERE code = 5";
    assert_eq!(
        db.query(sql, &[]).unwrap().to_values(),
        vec![vec![Value::Integer(1)]]
    );
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains("compares a number"));
    assert_eq!(got.rows.to_values(), vec![vec![Value::Integer(1)]]);
    for sql in [
        "SELECT count(*) FROM codes WHERE code = 5",
        "SELECT count(*) FROM codes WHERE code > 3",
        "SELECT count(*) FROM codes WHERE n = '5'",
        "SELECT count(*) FROM codes WHERE n = 'x'",
        "SELECT code, n FROM codes WHERE code <= 5 ORDER BY code, n",
        "SELECT code FROM codes ORDER BY code",
        "SELECT count(*) FROM codes WHERE code = n",
    ] {
        let want = db.query(sql, &[]).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        // whichever engine ran it, the answer is SQLite's
        same(sql, &want, &got.rows);
        eprintln!("{sql}: {:?} {:?}", got.engine, got.reason);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_copy_cannot_answer_so_sqlite_does() {
    let dir = scratch("fallback");
    // a database in memory has no copy
    let mem = Database::open_in_memory().unwrap();
    mem.execute_batch(SCHEMA).unwrap();
    let got = mem
        .query_on("SELECT count(*) FROM codes", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains("memory"));
    assert_eq!(got.rows.to_values(), vec![vec![Value::Integer(5)]]);

    let path = dir.join("f.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let sql = "SELECT count(*) FROM codes";
    assert_eq!(
        db.query_on(sql, &[], Engine::DuckDb).unwrap().engine,
        Engine::DuckDb
    );
    // a write is seen by the next routed read
    db.execute("INSERT INTO codes VALUES ('z', 9)", &[])
        .unwrap();
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(
        (got.engine, got.rows.to_values()),
        (Engine::DuckDb, vec![vec![Value::Integer(6)]])
    );

    // a temp table is only on the connection that made it: the read stays on SQLite, which sees it
    db.execute_batch("CREATE TEMP TABLE scratch (v INTEGER); INSERT INTO scratch VALUES (1), (2)")
        .unwrap();
    let got = db
        .query_on("SELECT count(*) FROM scratch", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains("temp"));
    assert_eq!(got.rows.to_values(), vec![vec![Value::Integer(2)]]);
    db.execute_batch("DROP TABLE scratch").unwrap();
    assert_eq!(
        db.query_on(sql, &[], Engine::DuckDb).unwrap().engine,
        Engine::DuckDb
    );

    // a file at the copy's path that is not the copy's: SQLite answers, the file stays, and removing it
    // brings the copy back
    let copy = dir.join("f.db-duckdb");
    drop(db);
    std::fs::remove_file(&copy).unwrap();
    std::fs::write(&copy, b"not a database").unwrap();
    let db = Database::open(&path).unwrap();
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains("f.db-duckdb"));
    assert_eq!(got.rows.to_values(), vec![vec![Value::Integer(6)]]);
    assert_eq!(std::fs::read(&copy).unwrap(), b"not a database");
    std::fs::remove_file(&copy).unwrap();
    assert_eq!(
        db.query_on(sql, &[], Engine::DuckDb).unwrap().engine,
        Engine::DuckDb
    );

    // an error is SQLite's
    assert!(
        db.query_on("SELECT nope FROM codes", &[], Engine::DuckDb)
            .is_err()
    );
    assert!(
        db.query_on("SELECT count(*) FROM missing", &[], Engine::DuckDb)
            .is_err()
    );
    // a transaction block holds the thread: the copy has only committed data, so SQLite answers, as
    // `query` does from that thread (the last commit)
    db.transaction(|t| {
        t.execute("INSERT INTO codes VALUES ('q', 1)", &[])?;
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite);
        assert!(got.reason.contains("transaction block"));
        assert_eq!(got.rows.to_values(), vec![vec![Value::Integer(6)]]);
        Ok(())
    })
    .unwrap();
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(
        (got.engine, got.rows.to_values()),
        (Engine::DuckDb, vec![vec![Value::Integer(7)]])
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Run on both engines: the answers are equal, and the routed one ran on SQLite with a reason that
/// names `why`.
#[test]
fn a_comparison_with_no_right_operand_is_sqlite_s_error_not_a_panic() {
    let dir = scratch("trailing");
    let db = Database::open(dir.join("t.db")).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    fill(&db, &mut Lcg(5), 40);
    for sql in [
        "SELECT 1 =",
        "SELECT 1 <>",
        "SELECT count(*) FROM memories WHERE hits >=",
        "SELECT agent FROM memories WHERE importance <",
    ] {
        assert!(db.query(sql, &[]).is_err(), "{sql}: SQLite rejects it");
    }
}

fn stays_on_sqlite(db: &Database, sql: &str, params: &[Value], why: &str) -> humemdb::Rows {
    let want = db.query(sql, params).unwrap();
    let got = db.query_on(sql, params, Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{sql}");
    let reason = got.reason;
    assert!(
        reason.to_lowercase().contains(&why.to_lowercase()),
        "{sql}: {reason}"
    );
    same(sql, &want, &got.rows);
    want
}

#[test]
fn a_nan_parameter_stays_on_sqlite() {
    let dir = scratch("nan");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    fill(&db, &mut Lcg(5), 30);
    // SQLite binds NaN as NULL, so nothing is less than it; DuckDB orders NaN above every number
    let want = stays_on_sqlite(
        &db,
        "SELECT count(*) FROM memories WHERE importance < ?",
        &[Value::Real(f64::NAN)],
        "NaN",
    );
    assert_eq!(want.to_values(), vec![vec![Value::Integer(0)]]);
    let _ = std::fs::remove_dir_all(dir);
}

/// A value with its type and, for a real, its bits: `-0.0` and `0.0`, or two doubles one unit apart,
/// are different answers.
fn exact(rows: &humemdb::Rows) -> Vec<Vec<String>> {
    rows.to_values()
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Real(f) => format!("Real({:#018x})", f.to_bits()),
                    other => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

/// Run on both engines and require the same value, type and bits. Returns the engine that ran the
/// forced read and the reason it gave.
fn same_exactly(db: &Database, sql: &str, params: &[Value]) -> (Engine, String) {
    let want = db.query_on(sql, params, Engine::Sqlite).unwrap();
    let got = db.query_on(sql, params, Engine::DuckDb).unwrap();
    assert_eq!(got.rows.columns, want.rows.columns, "{sql}: names");
    assert_eq!(
        exact(&got.rows),
        exact(&want.rows),
        "{sql} ({:?})",
        got.engine
    );
    (got.engine, got.reason.into_owned())
}

#[test]
fn a_decimal_literal_goes_to_duckdb_as_a_double_with_sqlite_s_value_and_type() {
    let dir = scratch("decimal");
    let db = Database::open(dir.join("d.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE m (hits INTEGER); INSERT INTO m VALUES (1), (3), (3), (9007199254740993), (9007199254741001), (-9007199254740993)",
    )
    .unwrap();
    // routed, and the same double: SQLite adds doubles (0.30000000000000004 = 0.3 is false), as does the copy
    for (sql, rows) in [
        ("SELECT 0.1 + 0.2 = 0.3", vec![vec![Value::Integer(0)]]),
        ("SELECT 0.5 + 0.25 = 0.75", vec![vec![Value::Integer(1)]]),
        (
            "SELECT count(*) FROM m WHERE hits > 0.5",
            vec![vec![Value::Integer(5)]],
        ),
        (
            "SELECT count(*) FROM m WHERE hits < -0.5",
            vec![vec![Value::Integer(1)]],
        ),
        (
            "SELECT count(*) FROM m WHERE hits BETWEEN 0.5 AND 3.5",
            vec![vec![Value::Integer(3)]],
        ),
        (
            "SELECT count(*) FROM m WHERE hits IN (3.0, 1.0)",
            vec![vec![Value::Integer(3)]],
        ),
    ] {
        let want = db.query_on(sql, &[], Engine::Sqlite).unwrap();
        assert_eq!(want.rows.to_values(), rows, "{sql}");
        let (engine, why) = same_exactly(&db, sql, &[]);
        assert_eq!(engine, Engine::DuckDb, "{sql}: {why}");
    }
    // the type of a literal alone, the value of a literal that no binary double holds
    for sql in [
        "SELECT 0.1, 1.0, .5, 5., 1e2, 1.5E3, 0.0, -0.0, 0e0, 123456789012345.0, 0.000001, 1e-22, 100000000000000e-22, 1000000000000000000000.0e-20",
        "SELECT 0.1 * 3, 0.7 + 0.1, 1.1 * 1.1, 2.675 * 100",
        "SELECT 0.1 + 0.7 = 0.8",
        "SELECT hits + 0.1, hits * 0.5, -hits - 0.25 FROM m ORDER BY hits",
        "SELECT max(hits) + 0.5, avg(hits) * 0.1 FROM m",
        "SELECT hits FROM m WHERE hits = 3.0 ORDER BY hits",
    ] {
        let (engine, why) = same_exactly(&db, sql, &[]);
        assert_eq!(engine, Engine::DuckDb, "{sql}: {why}");
    }
    // arithmetic on a decimal beside a comparison with an INTEGER stays on SQLite (the value may pass 2^53)
    for sql in [
        "SELECT count(*) FROM m WHERE hits * 0.1 = 0.3",
        "SELECT count(*) FROM m WHERE hits > 0.5 + 0.5",
    ] {
        stays_on_sqlite(&db, sql, &[], "2^53");
    }
    // an integer beyond 2^53 against a decimal below 2^53: no loss on either side
    for sql in [
        "SELECT hits FROM m WHERE hits > 9007199254740.5 ORDER BY hits",
        "SELECT hits FROM m WHERE hits = 9007199254740.5 ORDER BY hits",
        "SELECT hits FROM m WHERE hits < -9007199254740.5 ORDER BY hits",
        "SELECT hits FROM m WHERE hits <= 3.0 ORDER BY hits",
    ] {
        let (engine, why) = same_exactly(&db, sql, &[]);
        assert_eq!(engine, Engine::DuckDb, "{sql}: {why}");
    }
    // not routed: more than 15 digits, a power of ten beyond 22, a magnitude of 2^53 or more. DuckDB
    // would compare 9007199254740993 with 9007199254740992.0 as doubles, SQLite exactly
    let want = stays_on_sqlite(
        &db,
        "SELECT count(*) FROM m WHERE hits = 9007199254740993.0",
        &[],
        "decimal literal",
    );
    assert_eq!(want.to_values(), vec![vec![Value::Integer(0)]]);
    for sql in [
        "SELECT count(*) FROM m WHERE hits = 9007199254740992.0",
        "SELECT count(*) FROM m WHERE hits > 9007199254740992.0",
        "SELECT count(*) FROM m WHERE hits = 9.00719925474100e15",
        "SELECT count(*) FROM m WHERE hits = 9007199254741000.0",
        "SELECT 0.1234567890123456",
        "SELECT 4503599627370496.5",
        "SELECT 1e23",
        "SELECT 1e-23",
        "SELECT 1e22",
    ] {
        stays_on_sqlite(&db, sql, &[], "decimal literal");
    }
    // 1e400 is infinity in SQLite: not routed
    let got = db.query_on("SELECT 1e400", &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
    assert_eq!(got.rows.to_values(), vec![vec![Value::Real(f64::INFINITY)]]);
    let _ = std::fs::remove_dir_all(dir);
}

/// Many literals of every length and power: the double that DuckDB reads is the one SQLite reads.
#[test]
fn many_decimal_literals_are_read_as_the_same_double_by_both_engines() {
    let dir = scratch("decimal-fuzz");
    let db = Database::open(dir.join("f.db")).unwrap();
    db.execute_batch("CREATE TABLE m (hits INTEGER); INSERT INTO m VALUES (1)")
        .unwrap();
    let mut g = Lcg(11);
    let (mut routed, mut kept) = (0, 0);
    for _ in 0..20 {
        let mut cols = Vec::new();
        for _ in 0..100 {
            let digits = 1 + g.next(17) as usize;
            let mut d: String = (0..digits)
                .map(|_| char::from(b'0' + g.next(10) as u8))
                .collect();
            if g.next(4) == 0 {
                d = d.replace('0', "9");
            }
            let at = g.next(digits as u64 + 1) as usize;
            let mut lit = format!("{}.{}", &d[..at], &d[at..]);
            if lit.starts_with('.') && lit.len() == 1 {
                lit = "0.0".into();
            }
            if g.next(3) == 0 {
                lit = format!("{lit}e{}", g.next(41) - 20);
            }
            cols.push(lit);
        }
        let sql = format!("SELECT {}", cols.join(", "));
        let want = db.query_on(&sql, &[], Engine::Sqlite).unwrap();
        let got = db.query_on(&sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(exact(&got.rows), exact(&want.rows), "{sql}");
        // one literal that stays on SQLite keeps the whole statement there: ask each alone as well
        for lit in &cols {
            let sql = format!("SELECT {lit}, {lit} + 0.1, {lit} * 3 - {lit}");
            let want = db.query_on(&sql, &[], Engine::Sqlite).unwrap();
            let got = db.query_on(&sql, &[], Engine::DuckDb).unwrap();
            assert_eq!(exact(&got.rows), exact(&want.rows), "{sql}");
            if got.engine == Engine::DuckDb {
                routed += 1;
            } else {
                kept += 1;
            }
        }
    }
    // both groups are exercised
    assert!(routed > 150 && kept > 150, "routed {routed}, kept {kept}");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_date_column_and_a_blob_in_a_text_column_stay_on_sqlite() {
    let dir = scratch("faithful");
    let db = Database::open(dir.join("f.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE d (created DATE); INSERT INTO d VALUES ('2026-1-2'), ('2026-01-02');
         CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('a'), (x'61');",
    )
    .unwrap();
    // two groups in SQLite; the copy's date parser would read both as 2026-01-02
    let want = stays_on_sqlite(
        &db,
        "SELECT created, count(*) FROM d GROUP BY created ORDER BY created",
        &[],
        "created",
    );
    assert_eq!(want.to_values().len(), 2);
    // 'a' and x'61' are two values in SQLite; as text in the copy they would be one
    let want = stays_on_sqlite(&db, "SELECT count(DISTINCT v) FROM t", &[], "copy");
    assert_eq!(want.to_values(), vec![vec![Value::Integer(2)]]);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_collation_is_seen_with_case_sensitive_like_on() {
    let dir = scratch("csl");
    let mut o = humemdb::Options::default();
    o.readers = 0; // the facts are read on the writer, which holds the pragma
    let db = Database::open_with(dir.join("c.db"), o).unwrap();
    db.execute_batch(
        "CREATE TABLE tagged (id INTEGER PRIMARY KEY, tag TEXT COLLATE NOCASE);
         INSERT INTO tagged (tag) VALUES ('work'), ('Work'), ('home')",
    )
    .unwrap();
    db.execute_batch("PRAGMA case_sensitive_like = ON").unwrap();
    let want = stays_on_sqlite(
        &db,
        "SELECT count(*) FROM tagged WHERE tag = 'work'",
        &[],
        "collation",
    );
    assert_eq!(want.to_values(), vec![vec![Value::Integer(2)]]);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn compounds_quoted_functions_integer_sums_and_text_against_numbers_stay_on_sqlite() {
    let dir = scratch("round2");
    let db = Database::open(dir.join("r.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE h (hits INTEGER); INSERT INTO h VALUES (5), (6);
         CREATE TABLE big (v INTEGER); INSERT INTO big VALUES (9223372036854775807), (1);",
    )
    .unwrap();
    // SQLite keeps integer 1 and text '1' apart; DuckDB coerces to one row
    let want = stays_on_sqlite(&db, "SELECT 1 UNION SELECT '1'", &[], "union");
    assert_eq!(want.to_values().len(), 2);
    stays_on_sqlite(&db, "SELECT hits FROM h EXCEPT SELECT '5'", &[], "except");
    // a quoted name is a function call all the same: scalar 2 in SQLite, a list in DuckDB
    let want = stays_on_sqlite(&db, "SELECT \"max\"(1, 2)", &[], "quoted function");
    assert_eq!(want.to_values(), vec![vec![Value::Integer(2)]]);
    // SQLite raises on the overflow, DuckDB widens: the routed read must raise too
    assert!(db.query("SELECT sum(v) FROM big", &[]).is_err());
    let got = db.query_on("SELECT sum(v) FROM big", &[], Engine::DuckDb);
    assert!(got.is_err(), "{got:?}");
    // '5.5' against an integer column: SQLite no rows, a cast copy would find 6
    let want = stays_on_sqlite(
        &db,
        "SELECT count(*) FROM h WHERE hits = '5.5'",
        &[],
        "text",
    );
    assert_eq!(want.to_values(), vec![vec![Value::Integer(0)]]);
    stays_on_sqlite(
        &db,
        "SELECT count(*) FROM h WHERE hits IN ('5.5')",
        &[],
        "text",
    );
    stays_on_sqlite(
        &db,
        "SELECT count(*) FROM h WHERE hits = ?",
        &[Value::from("5.5")],
        "text",
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_copy_of_the_old_format_is_rebuilt() {
    let dir = scratch("format");
    let path = dir.join("o.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch("CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('a')")
        .unwrap();
    let sql = "SELECT count(DISTINCT v) FROM t";
    assert_eq!(
        db.query_on(sql, &[], Engine::DuckDb).unwrap().engine,
        Engine::DuckDb
    );
    db.execute("INSERT INTO t VALUES (x'61')", &[]).unwrap();
    let high = db
        .query(
            "SELECT seq FROM sqlite_sequence WHERE name = 'humemdb_analytics_log'",
            &[],
        )
        .unwrap()
        .to_values()[0][0]
        .clone();
    let Value::Integer(high) = high else {
        panic!("{high:?}")
    };
    drop(db);
    // what a copy built before the conversion was strict looks like: x'61' held as the text 'a',
    // the watermark past its log entry, the format of that time
    let copy = dir.join("o.db-duckdb");
    {
        let d = duckdb::Connection::open(&copy).unwrap();
        d.execute_batch(&format!(
            "INSERT INTO hdb.t SELECT 99, 'a'; \
             UPDATE humemdb_analytics.meta SET v = '{high}' WHERE k = 'watermark'; \
             UPDATE humemdb_analytics.meta SET v = '2' WHERE k = 'format'; CHECKPOINT"
        ))
        .unwrap();
    }
    let db = Database::open(&path).unwrap();
    let want = db.query(sql, &[]).unwrap();
    assert_eq!(want.to_values(), vec![vec![Value::Integer(2)]]);
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.rows.to_values(), want.to_values());
    assert_eq!(got.engine, Engine::Sqlite);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_case_is_never_routed_because_the_branches_get_one_type_in_duckdb() {
    let dir = scratch("case");
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch("CREATE TABLE m (hits INTEGER); INSERT INTO m VALUES (1)")
        .unwrap();
    // SQLite keeps the text '05'; DuckDB would return the integer 5
    let want = stays_on_sqlite(
        &db,
        "SELECT CASE WHEN 1 THEN '05' ELSE 5 END FROM m",
        &[],
        "case",
    );
    assert_eq!(want.to_values(), vec![vec![Value::from("05")]]);
    stays_on_sqlite(
        &db,
        "SELECT count(*) FROM m WHERE CASE WHEN hits > 0 THEN 1 ELSE 0 END = 1",
        &[],
        "case",
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_real_parameter_against_an_integer_column_stays_on_sqlite_for_every_operator() {
    let dir = scratch("realparam");
    let db = Database::open(dir.join("r.db")).unwrap();
    db.execute_batch("CREATE TABLE m (hits INTEGER); INSERT INTO m VALUES (9007199254740993)")
        .unwrap();
    let p = [Value::Real(9007199254740992.0)];
    // SQLite compares the integer and the real exactly: 9007199254740993 > 9007199254740992.0
    for (op, count) in [
        ("=", 0),
        ("<>", 1),
        (">", 1),
        (">=", 1),
        ("<", 0),
        ("<=", 0),
    ] {
        let sql = format!("SELECT count(*) FROM m WHERE hits {op} ?");
        let want = stays_on_sqlite(&db, &sql, &p, "REAL parameter");
        assert_eq!(want.to_values(), vec![vec![Value::Integer(count)]], "{op}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// What SQLite answers or raises, and what the forced read on DuckDB answers or raises: the same.
fn same_answer_or_error(db: &Database, sql: &str) -> (Engine, Result<Vec<Vec<String>>, String>) {
    let want = db.query_on(sql, &[], Engine::Sqlite);
    let got = db.query_on(sql, &[], Engine::DuckDb);
    match (&want, &got) {
        (Ok(w), Ok(g)) => {
            assert_eq!(exact(&g.rows), exact(&w.rows), "{sql}");
            assert_eq!(g.rows.columns, w.rows.columns, "{sql}: names");
        }
        (Err(w), Err(g)) => assert_eq!(g.to_string(), w.to_string(), "{sql}"),
        _ => panic!("{sql}: SQLite {want:?}, forced DuckDB {got:?}"),
    }
    (
        got.as_ref().map_or(Engine::Sqlite, |g| g.engine),
        want.map(|w| exact(&w.rows)).map_err(|e| e.to_string()),
    )
}

#[test]
fn an_integer_sum_goes_to_duckdb_and_raises_wherever_sqlite_raises() {
    let dir = scratch("intsum");
    let db = Database::open(dir.join("s.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE m (id INTEGER PRIMARY KEY, agent TEXT, hits INTEGER, w REAL);
         INSERT INTO m VALUES (1, 'a', 5, 1.5), (2, 'a', -7, 2.5), (3, 'b', 9007199254740993, 0.5), (4, 'b', NULL, NULL), (5, 'c', NULL, 1.0);",
    )
    .unwrap();
    // routed: the value and its type (an integer, NULL for no value) are SQLite's
    for sql in [
        "SELECT sum(hits) FROM m",
        "SELECT agent, sum(hits) FROM m GROUP BY agent ORDER BY agent",
        "SELECT agent, sum(m.hits) FROM m GROUP BY agent HAVING sum(hits) > 0 ORDER BY sum(hits) DESC, agent",
        "SELECT sum(hits), sum(w), count(hits) FROM m WHERE hits > 0",
        "SELECT sum(hits) FROM m WHERE id > 99",
        "SELECT sum(hits) FROM m WHERE hits IS NULL",
        "SELECT sum(hits) + 1, sum(hits) * 2 FROM m",
        "SELECT agent FROM m GROUP BY agent HAVING sum(hits) >= 5 ORDER BY agent",
    ] {
        let (engine, out) = same_answer_or_error(&db, sql);
        assert!(out.is_ok(), "{sql}: {out:?}");
        assert_eq!(engine, Engine::DuckDb, "{sql}");
    }
    // the edge of 64 bits: the largest total that fits, and the smallest
    for (rows, fits) in [
        ("(9223372036854775807), (0)", true),
        ("(9223372036854775807), (-1)", true),
        ("(-9223372036854775807), (-1)", true),
        ("(-9223372036854775807), (-2)", false),
        ("(9223372036854775807), (1)", false),
        ("(9223372036854775807), (9223372036854775807)", false),
        ("(-9223372036854775807), (-9223372036854775807)", false),
        // the total fits but a running total does not: SQLite raises when it adds in this order
        ("(9223372036854775807), (1), (-1)", false),
        ("(-9223372036854775807), (-2), (2)", false),
        // the same values in an order whose running totals fit
        ("(9223372036854775807), (-5), (1)", true),
        ("(1), (-5), (9223372036854775807)", true),
        ("(9223372036854775807), (-9223372036854775807)", true),
    ] {
        db.execute_batch(&format!(
            "DROP TABLE IF EXISTS big; CREATE TABLE big (hits INTEGER); INSERT INTO big VALUES {rows}"
        ))
        .unwrap();
        for sql in [
            "SELECT sum(hits) FROM big",
            "SELECT sum(hits) + 0 FROM big",
            "SELECT count(*) FROM big HAVING sum(hits) IS NOT NULL",
        ] {
            let (engine, out) = same_answer_or_error(&db, sql);
            if sql.starts_with("SELECT sum(hits) FROM") {
                assert_eq!(out.is_ok(), fits, "{rows}: {sql}: {out:?}");
            }
            // a statement that raises ran on SQLite, which raised: the answer or error is SQLite's
            if out.is_err() {
                assert_eq!(engine, Engine::Sqlite, "{rows}: {sql}");
            }
        }
        // a total that fits and was never near the edge is answered by the copy
    }
    // the largest total that fits is answered by DuckDB itself
    db.execute_batch("DROP TABLE big; CREATE TABLE big (hits INTEGER); INSERT INTO big VALUES (4611686018427387904), (-4611686018427387904), (3), (1000)")
        .unwrap();
    let (engine, out) = same_answer_or_error(&db, "SELECT sum(hits) FROM big");
    assert_eq!(
        (engine, out),
        (Engine::DuckDb, Ok(vec![vec!["Integer(1003)".into()]]))
    );
    // positives that alone leave 64 bits: SQLite's answer depends on its order, so the copy does not
    // answer and SQLite runs the read (here its running totals fit, and it answers 3)
    db.execute_batch("DELETE FROM big; INSERT INTO big VALUES (9223372036854775807), (-9223372036854775807), (3)")
        .unwrap();
    let (engine, out) = same_answer_or_error(&db, "SELECT sum(hits) FROM big");
    assert_eq!(
        (engine, out),
        (Engine::Sqlite, Ok(vec![vec!["Integer(3)".into()]]))
    );
    // a column that is not INTEGER or REAL, and `sum` of an expression, stay on SQLite
    db.execute_batch("CREATE TABLE loose (x, n NUMERIC); INSERT INTO loose VALUES (1, 2)")
        .unwrap();
    stays_on_sqlite(&db, "SELECT sum(x) FROM loose", &[], "sum");
    stays_on_sqlite(&db, "SELECT sum(hits + 1) FROM m", &[], "sum");
    stays_on_sqlite(&db, "SELECT sum(DISTINCT hits) FROM m", &[], "sum");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_real_parameter_below_2_to_the_53_goes_to_duckdb_beside_an_integer_column() {
    let dir = scratch("realparam-small");
    let db = Database::open(dir.join("r.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE m (hits INTEGER, w REAL);
         INSERT INTO m VALUES (9007199254740993, 1.5), (9007199254740992, 2.5), (-9007199254740993, 0.5), (3, 3.0)",
    )
    .unwrap();
    for p in [
        0.5,
        3.0,
        -3.0,
        9007199254740991.0,
        -9007199254740991.0,
        4503599627370496.5,
        0.0,
        -0.0,
    ] {
        for op in ["=", "<>", ">", ">=", "<", "<="] {
            for sql in [
                format!("SELECT count(*), sum(hits) FROM m WHERE hits {op} ?"),
                format!("SELECT count(*) FROM m WHERE ? {op} hits"),
                format!("SELECT count(*) FROM m WHERE w {op} ?"),
                "SELECT hits + ?, hits * ? FROM m ORDER BY hits".to_string(),
            ] {
                let params = vec![Value::Real(p); sql.matches('?').count()];
                let (engine, why) = same_exactly(&db, &sql, &params);
                assert_eq!(engine, Engine::DuckDb, "{sql} {p}: {why}");
            }
        }
    }
    // 2^53 and above stay on SQLite
    for p in [9007199254740992.0, -9007199254740992.0, 1e300] {
        stays_on_sqlite(
            &db,
            "SELECT count(*) FROM m WHERE hits > ?",
            &[Value::Real(p)],
            "REAL parameter",
        );
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// CodeRabbit round 1 on #645: forms whose rewrite or routing gave another answer, or panicked.
#[test]
fn the_rewrites_keep_a_statement_on_sqlite_where_the_copy_could_differ() {
    let dir = scratch("review645");
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE m (hits INTEGER, w REAL); INSERT INTO m VALUES (10000000000000001, 1.25), (1, 2.5);
         CREATE TABLE big (hits INTEGER); INSERT INTO big VALUES (9223372036854775807), (1);",
    )
    .unwrap();
    // an alias or subquery column of another type than the INTEGER column of that name
    for sql in [
        "SELECT sum(s.hits) FROM (SELECT w AS hits FROM m) s",
        "SELECT sum(hits) FROM (SELECT w AS hits FROM m)",
        "SELECT w AS hits, sum(hits) FROM m GROUP BY w ORDER BY w",
    ] {
        let want = db.query_on(sql, &[], Engine::Sqlite).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}: {}", got.reason);
        assert_eq!(exact(&got.rows), exact(&want.rows), "{sql}");
    }
    let want = db
        .query_on(
            "SELECT sum(s.hits) FROM (SELECT w AS hits FROM m) s",
            &[],
            Engine::Sqlite,
        )
        .unwrap();
    assert_eq!(want.rows.to_values(), vec![vec![Value::Real(3.75)]]);
    // a sum that nothing reads is not computed by DuckDB, so its overflow check would not run
    for sql in [
        "SELECT count(*) FROM (SELECT sum(hits) FROM big) s",
        "SELECT 1 WHERE EXISTS (SELECT sum(hits) FROM big)",
    ] {
        let (engine, out) = same_answer_or_error(&db, sql);
        assert_eq!(engine, Engine::Sqlite, "{sql}");
        assert!(out.is_err(), "{sql}: {out:?}");
    }
    // a sum with a decimal inside it is SQLite's syntax error, not a panic
    let (engine, out) = same_answer_or_error(&db, "SELECT sum(0.1 .hits) FROM m");
    assert_eq!((engine, out.is_err()), (Engine::Sqlite, true));
    // a REAL computed from two operands below 2^53 passes 2^53
    for sql in [
        "SELECT count(*) FROM m WHERE hits = 100000000.0 * 100000000.0",
        "SELECT count(*) FROM m WHERE hits = 1e8 * 1e8",
    ] {
        let (engine, why) = same_exactly(&db, sql, &[]);
        assert_eq!(engine, Engine::Sqlite, "{sql}: {why}");
    }
    let (engine, why) = same_exactly(
        &db,
        "SELECT count(*) FROM m WHERE hits = ? * ?",
        &[Value::Real(1e8), Value::Real(1e8)],
    );
    assert_eq!(engine, Engine::Sqlite, "{why}");
    // a REAL as text
    let (engine, why) = same_exactly(&db, "SELECT '' || 1e-5", &[]);
    assert_eq!(engine, Engine::Sqlite, "{why}");
    let (engine, why) = same_exactly(&db, "SELECT '' || ?", &[Value::Real(1e-5)]);
    assert_eq!(engine, Engine::Sqlite, "{why}");
    // a literal that SQLite reads with a capped exponent, and exponents at the edge of an i32
    let long = format!("SELECT 0.{}1e100000", "0".repeat(99999));
    let (engine, why) = same_exactly(&db, &long, &[]);
    assert_eq!(engine, Engine::Sqlite, "{why}");
    for sql in [
        "SELECT 1e-2147483648",
        "SELECT 1e2147483648",
        "SELECT 1e-2147483647",
    ] {
        let (engine, why) = same_exactly(&db, sql, &[]);
        assert_eq!(engine, Engine::Sqlite, "{sql}: {why}");
    }
    // what stays routed beside these: arithmetic with no INTEGER value to compare
    for sql in [
        "SELECT 0.1 + 0.2 = 0.3",
        "SELECT w * 0.5, w + 0.25 FROM m ORDER BY w",
        "SELECT hits + 0.5 FROM m ORDER BY hits",
    ] {
        let (engine, why) = same_exactly(&db, sql, &[]);
        assert_eq!(engine, Engine::DuckDb, "{sql}: {why}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

// ---- the automatic choice of `Database::query` (#616) ----
// The column is not called `v`: the copy's bookkeeping table has a text column of that name, and `sum` routes only over a
// column that is REAL in every table that has one by that name.

/// A file with `n` rows in `big` (no index but the key), the copy built by a forced read.
fn sized(name: &str, n: i64) -> (Database, PathBuf) {
    let dir = scratch(name);
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL);
         CREATE TABLE scratch (id INTEGER PRIMARY KEY, x INTEGER);",
    )
    .unwrap();
    db.execute(
        &format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {n}) \
             INSERT INTO big (grp, amount) SELECT x % 7, x * 0.5 FROM c"
        ),
        &[],
    )
    .unwrap();
    // builds the copy: an automatic read never waits for a build
    let built = db
        .query_on("SELECT count(*) FROM big", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(built.engine, Engine::DuckDb, "{}", built.reason);
    (db, dir)
}

const AGG: &str = "SELECT grp, count(*), sum(amount) FROM big GROUP BY grp ORDER BY grp";

#[test]
fn an_aggregate_over_a_large_table_goes_to_duckdb_a_lookup_stays() {
    let (db, dir) = sized("auto-basic", 200_000);
    let agg = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(agg.engine, Engine::DuckDb, "{}", agg.reason);
    same(
        AGG,
        &db.query_on(AGG, &[], Engine::Sqlite).unwrap().rows,
        &agg.rows,
    );
    // `query` gives the same rows, whichever engine it chose
    same(AGG, &db.query(AGG, &[]).unwrap(), &agg.rows);

    let point = "SELECT amount FROM big WHERE id = ?";
    let got = db.query_routed(point, &[Value::Integer(777)]).unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
    assert_eq!(got.rows.to_values(), vec![vec![Value::Real(388.5)]]);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_statement_outside_the_closed_list_stays_on_sqlite_even_when_large() {
    let (db, dir) = sized("auto-closed", 200_000);
    let sql = "SELECT grp, sum(amount) / 2 FROM big GROUP BY grp ORDER BY grp";
    let got = db.query_routed(sql, &[]).unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains('/'), "{}", got.reason);
    same(
        sql,
        &db.query_on(sql, &[], Engine::Sqlite).unwrap().rows,
        &got.rows,
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn pending_writes_over_the_break_even_keep_a_borderline_statement_on_sqlite() {
    // 60 000 rows: a scan saves about 27 ms, a catch-up of 100 000 changes waits about 3 s
    let (db, dir) = sized("auto-pending", 60_000);
    let sql = "SELECT grp, sum(amount) FROM big GROUP BY grp ORDER BY grp";
    let fresh = db.query_routed(sql, &[]).unwrap();
    assert_eq!(fresh.engine, Engine::DuckDb, "{}", fresh.reason);
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000) INSERT INTO scratch (x) SELECT x FROM c",
        &[],
    )
    .unwrap();
    let busy = db.query_routed(sql, &[]).unwrap();
    assert_eq!(busy.engine, Engine::Sqlite, "{}", busy.reason);
    assert!(busy.reason.contains("100000"), "{}", busy.reason);
    // the answer is the same, and a forced read catches the copy up, after which the rule agrees again
    same(sql, &fresh.rows, &busy.rows);
    db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(db.query_routed(sql, &[]).unwrap().engine, Engine::DuckDb);
    let _ = std::fs::remove_dir_all(dir);
}

/// A file with `n` rows in `big` and no copy: nothing has asked for one.
fn unbuilt(name: &str, n: i64) -> (Database, PathBuf) {
    let dir = scratch(name);
    let db = Database::open(dir.join("u.db")).unwrap();
    db.execute_batch("CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL)")
        .unwrap();
    db.execute(
        &format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {n}) \
             INSERT INTO big (grp, amount) SELECT x % 7, x * 0.5 FROM c"
        ),
        &[],
    )
    .unwrap();
    (db, dir)
}

fn until_duckdb(db: &Database, sql: &str) -> humemdb::Routed {
    for _ in 0..600 {
        let got = db.query_routed(sql, &[]).unwrap();
        if got.engine == Engine::DuckDb {
            return got;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    panic!("the copy never became ready for {sql}");
}

#[test]
fn a_read_that_wins_on_duckdb_with_no_copy_runs_on_sqlite_and_starts_one_build() {
    let (db, dir) = unbuilt("auto-build-one", 200_000);
    assert_eq!(db.copy_builds_started(), 0);
    let first = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(first.engine, Engine::Sqlite);
    assert!(first.reason.contains("copy building"), "{}", first.reason);
    // more reads while it builds run on SQLite and start nothing
    for _ in 0..5 {
        let more = db.query_routed(AGG, &[]).unwrap();
        if more.engine == Engine::Sqlite {
            assert!(more.reason.contains("copy building"), "{}", more.reason);
        }
    }
    until_duckdb(&db, AGG);
    assert_eq!(db.copy_builds_started(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn after_the_build_the_same_read_goes_to_duckdb_with_the_same_answer() {
    let (db, dir) = unbuilt("auto-build-then", 200_000);
    let before = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(before.engine, Engine::Sqlite);
    let after = until_duckdb(&db, AGG);
    same(AGG, &before.rows, &after.rows);
    same(
        AGG,
        &db.query_on(AGG, &[], Engine::Sqlite).unwrap().rows,
        &after.rows,
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_point_lookup_never_starts_a_build() {
    let (db, dir) = unbuilt("auto-build-point", 200_000);
    for i in 1..20 {
        let got = db
            .query_routed("SELECT amount FROM big WHERE id = ?", &[Value::Integer(i)])
            .unwrap();
        assert_eq!(got.engine, Engine::Sqlite);
        assert!(!got.reason.contains("copy building"), "{}", got.reason);
    }
    assert_eq!(db.copy_builds_started(), 0);
    assert!(!dir.join("u.db-duckdb").exists());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn closing_during_a_build_neither_hangs_nor_leaks() {
    let (db, dir) = unbuilt("auto-build-close", 600_000);
    let probe = db.copy_build_probe();
    let first = db.query_routed(AGG, &[]).unwrap();
    assert!(first.reason.contains("copy building"), "{}", first.reason);
    // the checkpoint: the worker has copied a page, so the guard is what stops it at the next one
    let mut copied = false;
    for _ in 0..2000 {
        if probe.page_starts() > 1 {
            copied = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(copied, "the build never copied a page");
    let t = std::time::Instant::now();
    drop(db);
    assert!(t.elapsed().as_secs() < 2, "the close waited for the build");
    let mut abandoned = false;
    for _ in 0..600 {
        if probe.abandoned() == 1 {
            abandoned = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(
        abandoned,
        "the build ran on after the last handle was dropped"
    );
    // the build stops at its next page and frees the file: it opens again and a forced read builds
    let mut ok = false;
    for _ in 0..300 {
        if let Ok(db) = Database::open(dir.join("u.db"))
            && let Ok(got) = db.query_on(AGG, &[], Engine::DuckDb)
            && got.engine == Engine::DuckDb
        {
            ok = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(ok, "the file could not be used again after the close");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_log_trim_of_a_routed_read_leaves_the_callers_change_counts() {
    let dir = scratch("trim-counts");
    let db = Database::open(dir.join("t.db")).unwrap();
    db.execute_batch("CREATE TABLE k (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL)")
        .unwrap();
    // the copy and its triggers exist; an update of the key logs two entries
    db.query_on("SELECT count(*) FROM k", &[], Engine::DuckDb)
        .unwrap();
    db.execute("INSERT INTO k VALUES (1, 1, 1.5), (2, 1, 2.5)", &[])
        .unwrap();
    db.execute("UPDATE k SET id = 10 WHERE id = 1", &[])
        .unwrap();
    let counts = || {
        db.query("SELECT changes(), total_changes()", &[])
            .unwrap()
            .to_values()
    };
    let before = counts();
    assert_eq!(before[0][0], Value::Integer(1));
    // a read that catches the copy up trims the log the update wrote to
    let got = db
        .query_on("SELECT count(*), sum(amount) FROM k", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    assert_eq!(counts(), before, "the trim changed the caller's counts");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_boolean_beside_concatenation_stays_on_sqlite_text_concatenation_stays_eligible() {
    let (db, dir) = sized("auto-concat", 20_000);
    for (sql, params) in [
        (
            "SELECT grp, (grp > 2) || '' FROM big GROUP BY grp ORDER BY grp",
            vec![],
        ),
        (
            "SELECT grp, '' || (grp > 2) FROM big GROUP BY grp ORDER BY grp",
            vec![],
        ),
        (
            "SELECT grp, (grp IS NULL) || 'x' FROM big GROUP BY grp ORDER BY grp",
            vec![],
        ),
        (
            "SELECT grp, ? || 'x' FROM big GROUP BY grp ORDER BY grp",
            vec![Value::Boolean(true)],
        ),
    ] {
        let want = db.query_on(sql, &params, Engine::Sqlite).unwrap();
        let got = db.query_on(sql, &params, Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}");
        assert!(got.reason.contains("||"), "{}", got.reason);
        same(sql, &want.rows, &got.rows);
    }
    let ok = db
        .query_on(
            "SELECT grp, (grp) || '-' || 'x' FROM big GROUP BY grp ORDER BY grp",
            &[],
            Engine::DuckDb,
        )
        .unwrap();
    assert_eq!(ok.engine, Engine::DuckDb, "{}", ok.reason);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_progress_check_keeps_automatic_reads_on_sqlite() {
    let dir = scratch("progress");
    let mut o = humemdb::Options::default();
    o.progress = Some(humemdb::Progress {
        every: 1000,
        check: std::sync::Arc::new(|| false),
    });
    let db = Database::open_with(dir.join("p.db"), o).unwrap();
    db.execute_batch("CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL)")
        .unwrap();
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 200000) \
         INSERT INTO big (grp, amount) SELECT x % 7, x * 0.5 FROM c",
        &[],
    )
    .unwrap();
    let built = db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    assert_eq!(built.engine, Engine::DuckDb, "{}", built.reason);
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains("progress"), "{}", got.reason);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_pool_without_readers_starts_no_background_build_a_forced_read_still_builds() {
    let dir = scratch("no-readers");
    let mut o = humemdb::Options::default();
    o.readers = 0;
    let db = Database::open_with(dir.join("n.db"), o).unwrap();
    db.execute_batch("CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL)")
        .unwrap();
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 200000) \
         INSERT INTO big (grp, amount) SELECT x % 7, x * 0.5 FROM c",
        &[],
    )
    .unwrap();
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains("no reader"), "{}", got.reason);
    assert_eq!(db.copy_builds_started(), 0);
    let forced = db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    assert_eq!(forced.engine, Engine::DuckDb, "{}", forced.reason);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn select_all_star_a_real_against_an_integer_column_and_a_whole_operand_stay_on_sqlite() {
    let dir = scratch("review-wrong-answers");
    let db = Database::open(dir.join("w.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (v);
         INSERT INTO t VALUES (1), (2);
         CREATE TABLE pairs (a INTEGER, b REAL);
         INSERT INTO pairs VALUES (9007199254740993, 9007199254740992.0), (1, 1.0);
         CREATE TABLE words (code TEXT, hits INTEGER);
         INSERT INTO words VALUES ('05', 4), ('5', 4), ('x', 1);",
    )
    .unwrap();
    for (sql, why) in [
        ("SELECT ALL * FROM t ORDER BY 1", "`*`"),
        ("SELECT count(*) FROM pairs WHERE a = b", "REAL column"),
        ("SELECT count(*) FROM pairs WHERE b <= a", "REAL column"),
        ("SELECT count(*) FROM words WHERE code = (5)", "comparison"),
        (
            "SELECT count(*) FROM words WHERE code = hits + 1",
            "comparison",
        ),
        (
            "SELECT count(*) FROM words WHERE hits + 1 = code",
            "comparison",
        ),
    ] {
        let want = db.query_on(sql, &[], Engine::Sqlite).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}");
        assert!(got.reason.contains(why), "{sql}: {}", got.reason);
        same(sql, &want.rows, &got.rows);
    }
    // what is still routed
    for sql in [
        "SELECT count(*) FROM words WHERE hits > (SELECT avg(hits) FROM words)",
        "SELECT count(*) FROM words WHERE code = 'x'",
        "SELECT count(*) FROM pairs WHERE a > 0",
    ] {
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_table_that_grew_without_a_copy_is_sized_again_and_starts_one_build() {
    let (db, dir) = unbuilt("auto-grown", 100);
    let small = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(small.engine, Engine::Sqlite);
    assert!(
        small.reason.contains("SQLite is enough"),
        "{}",
        small.reason
    );
    assert_eq!(db.copy_builds_started(), 0);
    // no DDL: the schema version stays, only the table grows
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 300000) \
         INSERT INTO big (grp, amount) SELECT x % 7, x * 0.5 FROM c",
        &[],
    )
    .unwrap();
    let grown = db.query_routed(AGG, &[]).unwrap();
    assert!(grown.reason.contains("copy building"), "{}", grown.reason);
    assert_eq!(db.copy_builds_started(), 1);
    until_duckdb(&db, AGG);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn an_estimate_is_kept_per_binding_when_a_partial_index_can_change_the_plan() {
    let dir = scratch("auto-binding");
    let db = Database::open(dir.join("b.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER, a INTEGER);
         CREATE INDEX ti ON t (a) WHERE x = 1;",
    )
    .unwrap();
    db.execute(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 200000) \
         INSERT INTO t (x, a) SELECT 1 + n % 2, n FROM c",
        &[],
    )
    .unwrap();
    let built = db
        .query_on("SELECT count(*) FROM t", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(built.engine, Engine::DuckDb, "{}", built.reason);
    let sql = "SELECT count(a) FROM t WHERE x = ?";
    // x = 1: SQLite scans the covering partial index; x = 2: a scan of the table
    let (one, two) = (Value::Integer(1), Value::Integer(2));
    let first = db.query_routed(sql, std::slice::from_ref(&one)).unwrap();
    let second = db.query_routed(sql, std::slice::from_ref(&two)).unwrap();
    let again = db.query_routed(sql, std::slice::from_ref(&one)).unwrap();
    assert_eq!(first.engine, Engine::Sqlite, "{}", first.reason);
    assert_eq!(second.engine, Engine::DuckDb, "{}", second.reason);
    assert_eq!(again.engine, Engine::Sqlite, "{}", again.reason);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_column_named_rowid_does_not_size_the_table() {
    let dir = scratch("auto-rowid");
    let db = Database::open(dir.join("r.db")).unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, rowid INTEGER, amount REAL)")
        .unwrap();
    // the user column `rowid` holds huge values; the table has 200 rows
    db.execute(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 200) \
         INSERT INTO t (rowid, amount) SELECT 50000000 + n, n * 0.5 FROM c",
        &[],
    )
    .unwrap();
    let built = db
        .query_on("SELECT count(*) FROM t", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(built.engine, Engine::DuckDb, "{}", built.reason);
    let got = db.query_routed("SELECT sum(amount) FROM t", &[]).unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
    assert!(got.reason.contains("about 200 rows"), "{}", got.reason);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_generated_column_named_like_a_rowid_alias_does_not_size_the_table() {
    let dir = scratch("auto-rowid-gen");
    let db = Database::open(dir.join("g.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, rowid INTEGER, amount REAL, \
         _rowid_ INTEGER GENERATED ALWAYS AS (50000000 + id) VIRTUAL)",
    )
    .unwrap();
    db.execute(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 200) \
         INSERT INTO t (rowid, amount) SELECT n, n * 0.5 FROM c",
        &[],
    )
    .unwrap();
    let built = db
        .query_on("SELECT count(*) FROM t", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(built.engine, Engine::DuckDb, "{}", built.reason);
    let got = db.query_routed("SELECT sum(amount) FROM t", &[]).unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
    assert!(got.reason.contains("about 200 rows"), "{}", got.reason);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_partial_index_over_two_lines_is_still_found() {
    let dir = scratch("auto-binding-nl");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER, a INTEGER);\n\
         CREATE INDEX ti ON t (a)\nWHERE x = 1;",
    )
    .unwrap();
    db.execute(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 200000) \
         INSERT INTO t (x, a) SELECT 1 + n % 2, n FROM c",
        &[],
    )
    .unwrap();
    db.query_on("SELECT count(*) FROM t", &[], Engine::DuckDb)
        .unwrap();
    let sql = "SELECT count(a) FROM t WHERE x = ?";
    let first = db.query_routed(sql, &[Value::Integer(1)]).unwrap();
    let second = db.query_routed(sql, &[Value::Integer(2)]).unwrap();
    assert_eq!(first.engine, Engine::Sqlite, "{}", first.reason);
    assert_eq!(second.engine, Engine::DuckDb, "{}", second.reason);
    let _ = std::fs::remove_dir_all(dir);
}
