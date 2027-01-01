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
    "SELECT count(*), avg(hits), min(importance), max(importance) FROM memories",
    "SELECT agent, kind, count(*) AS c, avg(hits), max(importance) FROM memories GROUP BY agent, kind ORDER BY agent, kind",
    "SELECT agent, count(*) FROM memories WHERE importance > 5 GROUP BY agent HAVING count(*) > 1 ORDER BY 2 DESC, 1",
    // NULL sorts first ascending and last descending in SQLite
    "SELECT kind, hits FROM memories ORDER BY kind, hits, id",
    "SELECT kind, hits FROM memories ORDER BY kind DESC, hits DESC, id",
    "SELECT DISTINCT agent FROM memories ORDER BY agent LIMIT 3",
    "SELECT agent, hits > 2, importance IS NULL FROM memories ORDER BY id LIMIT 20",
    "SELECT count(*), max(agent) FROM notes WHERE score >= 10",
    "SELECT agent, avg(score) FROM notes GROUP BY agent ORDER BY agent",
    "SELECT m.agent, count(*) FROM memories m JOIN notes n ON n.agent = m.agent GROUP BY m.agent ORDER BY m.agent",
    "SELECT agent FROM memories WHERE hits > (SELECT count(*) FROM notes) ORDER BY id LIMIT 10",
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
            // a group whose `avg` or `max` is a zero of a REAL sends its read back to SQLite (#1407)
            assert!(
                got.engine == Engine::DuckDb || got.reason.contains("a zero of a REAL"),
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
        (
            "SELECT hits % 2, count(*) FROM memories GROUP BY 1 ORDER BY 1",
            "%",
        ),
        ("SELECT max(1, 2)", "several arguments"),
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

/// `sql` runs on the copy and gives what SQLite gives.
fn on_the_copy(db: &Database, sql: &str) {
    let want = db.query_on(sql, &[], Engine::Sqlite).unwrap();
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
    same(sql, &want.rows, &got.rows);
}

const COLLATED: &str = "
    CREATE TABLE t (id INTEGER PRIMARY KEY, kind TEXT, v INTEGER, collateral INTEGER);
    CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT COLLATE NOCASE UNIQUE, pad TEXT Collate \"RTrim\",
                    plain TEXT COLLATE BINARY, n INTEGER,
                    same TEXT AS (email), folded TEXT COLLATE NOCASE AS (plain));
    INSERT INTO t (kind, v, collateral) VALUES ('a', 1, 2), ('A', 3, 4), ('a ', 5, 6);
    INSERT INTO u (email, pad, plain, n) VALUES
        ('x@y', 'a', 'a', 1), ('Z@y', 'a ', 'A', 2), ('b@y', 'B', 'a ', 3);
";

#[test]
fn a_collation_keeps_only_the_reads_that_name_its_column_on_sqlite() {
    let dir = scratch("collate");
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch(COLLATED).unwrap();
    db.execute_batch("CREATE VIEW seen AS SELECT email AS e, n FROM u")
        .unwrap();
    // another table, a name that only holds the word, and the other columns of the same table
    for sql in [
        "SELECT kind, count(*), sum(v) FROM t GROUP BY kind ORDER BY kind",
        "SELECT * FROM t ORDER BY id",
        "SELECT collateral FROM t ORDER BY collateral",
        "SELECT count(*) FROM u",
        "SELECT plain, n FROM u ORDER BY plain, n",
        "SELECT DISTINCT plain FROM u ORDER BY 1",
        "SELECT min(plain), max(plain) FROM u",
        // a generated column compares by its own collation, not by that of what it is made of
        "SELECT same FROM u ORDER BY same",
        "SELECT count(*) FROM u WHERE same = 'X@Y'",
        "SELECT count(*) FROM u a JOIN u b ON a.plain = b.plain",
        "SELECT count(*) FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.n = t.id)",
    ] {
        on_the_copy(&db, sql);
    }
    for sql in [
        "SELECT email FROM u ORDER BY id",
        "SELECT \"EMAIL\" FROM u ORDER BY id",
        "SELECT count(*) FROM u WHERE email = 'X@Y'",
        "SELECT count(*) FROM u WHERE pad = 'a'",
        "SELECT count(*) FROM u WHERE plain = email",
        "SELECT n FROM u ORDER BY email",
        "SELECT pad, count(*) FROM u GROUP BY pad ORDER BY 1",
        "SELECT count(DISTINCT pad) FROM u",
        "SELECT min(email), max(email) FROM u",
        "SELECT folded, count(*) FROM u GROUP BY folded ORDER BY 1",
        "SELECT * FROM u ORDER BY id",
        "SELECT u.* FROM u ORDER BY id",
        "SELECT n FROM (SELECT * FROM u) ORDER BY n",
        "SELECT x.e FROM (SELECT email AS e FROM u) x ORDER BY 1",
        "SELECT count(*) FROM t WHERE EXISTS (SELECT * FROM u)",
        "SELECT count(*) FROM t WHERE kind IN (SELECT email FROM u)",
        "SELECT count(*) FROM t WHERE kind IN (SELECT pad FROM u)",
        "SELECT count(*) FROM u a JOIN u b ON a.email = b.email",
        "SELECT plain AS email FROM u GROUP BY email ORDER BY 1",
    ] {
        stays_on_sqlite(&db, sql, &[], "a collation other than BINARY");
    }
    for (sql, why) in [
        ("SELECT count(*) FROM u a JOIN u b USING (email)", "USING"),
        ("SELECT count(*) FROM u a NATURAL JOIN u b", "NATURAL"),
        ("SELECT count(*) FROM seen", "no table of the schema"),
        ("SELECT e FROM seen ORDER BY n", "no table of the schema"),
        (
            "SELECT count(*) FROM t WHERE kind = 'A' COLLATE NOCASE",
            "`COLLATE`",
        ),
        ("SELECT kind COLLATE NOCASE FROM t ORDER BY id", "`COLLATE`"),
        (
            "SELECT id FROM t ORDER BY kind COLLATE NOCASE, id",
            "`COLLATE`",
        ),
        (
            "SELECT count(*) FROM t GROUP BY kind COLLATE RTRIM ORDER BY 1",
            "`COLLATE`",
        ),
        ("SELECT min(kind COLLATE NOCASE) FROM t", "`COLLATE`"),
    ] {
        stays_on_sqlite(&db, sql, &[], why);
    }
    // a `REPLACE` that the column's own collation takes for a conflict: the copy drops the replaced row
    db.execute_batch("INSERT OR REPLACE INTO u (email, pad, plain, n) VALUES ('X@Y', 'c', 'c', 4)")
        .unwrap();
    on_the_copy(&db, "SELECT id, plain, n FROM u ORDER BY id");
    db.execute_batch(
        "UPDATE u SET email = 'x@Y' WHERE email = 'x@y'; DELETE FROM u WHERE email = 'z@y'",
    )
    .unwrap();
    on_the_copy(&db, "SELECT id, plain, n FROM u ORDER BY id");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn an_index_with_its_own_collation_changes_no_answer() {
    let dir = scratch("collate-index");
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, kind TEXT, v INTEGER);
         CREATE TABLE k (name TEXT, PRIMARY KEY (name COLLATE NOCASE));
         CREATE INDEX t_kind ON t(kind COLLATE NOCASE, v);
         CREATE INDEX t_v ON t(v, kind COLLATE RTRIM);
         INSERT INTO t (kind, v) VALUES ('b', 1), ('A', 2), ('a', 3), ('a ', 4), ('B', 5), (NULL, 6);
         INSERT INTO k VALUES ('b'), ('A'), ('c ');",
    )
    .unwrap();
    for sql in [
        "SELECT kind FROM t ORDER BY kind",
        "SELECT kind, count(*), sum(v) FROM t GROUP BY kind ORDER BY kind",
        "SELECT DISTINCT kind FROM t ORDER BY 1",
        "SELECT count(DISTINCT kind), min(kind), max(kind) FROM t",
        "SELECT count(*) FROM t WHERE kind = 'a'",
        "SELECT v FROM t WHERE kind > 'A' ORDER BY v",
        "SELECT kind FROM t WHERE v > 1 ORDER BY kind LIMIT 3",
        "SELECT name FROM k ORDER BY name",
        "SELECT count(*) FROM k WHERE name = 'a'",
        "SELECT min(name), max(name) FROM k",
    ] {
        on_the_copy(&db, sql);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_collation_of_a_program_s_own_and_one_added_by_another_connection_are_seen() {
    let dir = scratch("collate-other");
    let file = dir.join("c.db");
    // a file as a program with a collation of its own leaves it: this one registers none, so the name is
    // written into the schema
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "CREATE TABLE theirs (word TEXT COLLATE NOCASE UNIQUE, n INTEGER);
             INSERT INTO theirs VALUES ('a', 1), ('b', 2);
             CREATE TABLE t (kind TEXT); INSERT INTO t VALUES ('a'), ('A');
             PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET sql = replace(sql, 'NOCASE', 'THEIRS') WHERE name = 'theirs';",
        )
        .unwrap();
    let other = rusqlite::Connection::open(&file).unwrap();
    let db = Database::open(&file).unwrap();
    on_the_copy(&db, "SELECT n FROM theirs ORDER BY n");
    let got = db
        .query_on("SELECT word FROM theirs ORDER BY n", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains("collation"), "{}", got.reason);
    let sql = "SELECT count(*) FROM t WHERE kind = 'a'";
    on_the_copy(&db, sql);
    // a catch-up counts the rows of a table with a unique index, which SQLite would do by that index
    db.execute("INSERT INTO t VALUES ('b')", &[]).unwrap();
    on_the_copy(&db, sql);
    // the schema changes under the handle: its facts are of one schema version
    other
        .execute_batch(
            "DROP TABLE t; CREATE TABLE t (kind TEXT COLLATE NOCASE); INSERT INTO t VALUES ('a'), ('A')",
        )
        .unwrap();
    let want = stays_on_sqlite(&db, sql, &[], "collation");
    assert_eq!(want.to_values(), vec![vec![Value::Integer(2)]]);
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

#[test]
fn a_decimal_literal_in_arithmetic_stays_on_sqlite() {
    let dir = scratch("decimal");
    let db = Database::open(dir.join("d.db")).unwrap();
    db.execute_batch("CREATE TABLE m (hits INTEGER); INSERT INTO m VALUES (1), (3), (3)")
        .unwrap();
    // SQLite adds doubles (0.30000000000000004 = 0.3 is false); DuckDB adds exact decimals, so the copy is
    // asked for each literal as a DOUBLE (#627) and gives the same answer
    let on_both = |sql: &str| {
        let want = db.query(sql, &[]).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
        same(sql, &want, &got.rows);
        want
    };
    let want = on_both("SELECT 0.1 + 0.2 = 0.3");
    assert_eq!(want.to_values(), vec![vec![Value::Integer(0)]]);
    on_both("SELECT 0.1 + 0.2");
    on_both("SELECT count(*) FROM m WHERE hits * 0.1 = 0.3");
    // a REAL expression beside an INTEGER column is not a lone literal: it stays on SQLite
    stays_on_sqlite(
        &db,
        "SELECT count(*) FROM m WHERE hits > 0.5 + 0.5",
        &[],
        "REAL",
    );
    // an integer beyond 2^53 against a decimal: SQLite 0 rows, DuckDB 1
    db.execute("INSERT INTO m VALUES (9007199254740993)", &[])
        .unwrap();
    let want = stays_on_sqlite(
        &db,
        "SELECT count(*) FROM m WHERE hits = 9007199254740993.0",
        &[],
        "decimal",
    );
    assert_eq!(want.to_values(), vec![vec![Value::Integer(0)]]);
    // beside a literal below 10^15 an integer beyond 2^53 compares alike as a DOUBLE and exactly
    on_both("SELECT count(*) FROM m WHERE hits > 0.5");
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
    let want = stays_on_sqlite(&db, "SELECT 1 UNION SELECT '1'", &[], "another type");
    assert_eq!(want.to_values().len(), 2);
    stays_on_sqlite(
        &db,
        "SELECT hits FROM h EXCEPT SELECT '5'",
        &[],
        "another type",
    );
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
fn a_case_whose_branches_differ_in_type_stays_on_sqlite() {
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
    on_the_copy(
        &db,
        "SELECT count(*) FROM m WHERE CASE WHEN hits > 0 THEN 1 ELSE 0 END = 1",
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
    // the tests of what a read does with a backlog keep the background catch-ups (#941) out of the way
    db.set_copy_keep_every(u64::MAX);
    // builds the copy: an automatic read never waits for a build
    let built = db
        .query_on("SELECT count(*) FROM big", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(built.engine, Engine::DuckDb, "{}", built.reason);
    (db, dir)
}

const AGG: &str = "SELECT grp, count(*), max(amount) FROM big GROUP BY grp ORDER BY grp";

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
    let sql = "SELECT grp, max(amount) % 2 FROM big GROUP BY grp ORDER BY grp";
    let got = db.query_routed(sql, &[]).unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    assert!(got.reason.contains('%'), "{}", got.reason);
    same(
        sql,
        &db.query_on(sql, &[], Engine::Sqlite).unwrap().rows,
        &got.rows,
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn pending_writes_over_the_break_even_keep_a_borderline_statement_on_sqlite() {
    // 60 000 rows: a scan saves about 27 ms, a catch-up of 10 000 changes waits about 50 ms (above about 22 000 changes a
    // rebuild is cheaper and starts instead, #710)
    let (db, dir) = sized("auto-pending", 60_000);
    db.set_route_observing(false);
    let sql = "SELECT grp, max(amount) FROM big GROUP BY grp ORDER BY grp";
    let fresh = db.query_routed(sql, &[]).unwrap();
    assert_eq!(fresh.engine, Engine::DuckDb, "{}", fresh.reason);
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 10000) INSERT INTO scratch (x) SELECT x FROM c",
        &[],
    )
    .unwrap();
    let busy = db.query_routed(sql, &[]).unwrap();
    assert_eq!(busy.engine, Engine::Sqlite, "{}", busy.reason);
    assert!(busy.reason.contains("10000"), "{}", busy.reason);
    // the answer is the same, and a forced read catches the copy up, after which the rule agrees again
    same(sql, &fresh.rows, &busy.rows);
    db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(db.query_routed(sql, &[]).unwrap().engine, Engine::DuckDb);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn reads_that_missed_the_copy_add_up_until_one_pays_the_catch_up() {
    // a scan saves about 27 ms, and a catch-up of 20 000 changes waits about 100 ms (#688, refit of its constants);
    // 50 000 would be past the share at which a rebuild is cheaper (#710) and start one
    let (db, dir) = sized("auto-missed", 60_000);
    db.set_route_observing(false);
    let sql = "SELECT grp, max(amount) FROM big GROUP BY grp ORDER BY grp";
    let fresh = db.query_routed(sql, &[]).unwrap();
    assert_eq!(fresh.engine, Engine::DuckDb, "{}", fresh.reason);
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 20000) INSERT INTO scratch (x) SELECT x FROM c",
        &[],
    )
    .unwrap();
    let first = db.query_routed(sql, &[]).unwrap();
    assert_eq!(first.engine, Engine::Sqlite, "{}", first.reason);
    let mut sqlite_reads = 1;
    let caught_up = loop {
        let got = db.query_routed(sql, &[]).unwrap();
        same(sql, &fresh.rows, &got.rows);
        if got.engine == Engine::DuckDb {
            break got;
        }
        if got.reason.contains("copy building") {
            // the catch-up runs in the background (slow on a loaded machine): its reads are not misses
            std::thread::sleep(std::time::Duration::from_millis(20));
            continue;
        }
        sqlite_reads += 1;
        assert!(sqlite_reads < 40, "never caught up: {}", got.reason);
    };
    assert!(
        caught_up.reason.contains("missed before") || caught_up.reason.contains("DuckDB pays"),
        "{}",
        caught_up.reason
    );
    assert!(
        (3..20).contains(&sqlite_reads),
        "{sqlite_reads} reads on SQLite"
    );
    // the sum started again: the copy is fresh, and the next read pays nothing
    assert_eq!(db.query_routed(sql, &[]).unwrap().engine, Engine::DuckDb);
    // a lookup never adds to the sum, so it never causes a catch-up
    db.execute("INSERT INTO scratch (x) VALUES (1)", &[])
        .unwrap();
    for i in 1..200 {
        let got = db
            .query_routed("SELECT amount FROM big WHERE id = ?", &[Value::Integer(i)])
            .unwrap();
        assert_eq!(got.engine, Engine::Sqlite);
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A big table with its copy built, and then `changes` rows of it changed.
fn behind(name: &str, changes: i64) -> (Database, PathBuf) {
    let (db, dir) = sized(name, 600_000);
    let fresh = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(fresh.engine, Engine::DuckDb, "{}", fresh.reason);
    db.execute(
        &format!("UPDATE big SET amount = amount + 1 WHERE id <= {changes}"),
        &[],
    )
    .unwrap();
    (db, dir)
}

fn sqlite_rows(db: &Database) -> humemdb::Rows {
    db.query_on(AGG, &[], Engine::Sqlite).unwrap().rows
}

/// Frames in SQLite's write-ahead log that are not in the database file yet. `NOOP` only counts them.
fn wal_backlog(db: &Database) -> i64 {
    let row = db
        .query("PRAGMA wal_checkpoint(NOOP)", &[])
        .unwrap()
        .to_values();
    match (&row[0][1], &row[0][2]) {
        (Value::Integer(log), Value::Integer(done)) => log - done,
        other => panic!("{other:?}"),
    }
}

// The build reads one snapshot of SQLite, and no checkpoint passes it, so the log of the commits made meanwhile
// stays. The build's thread copies it into the file when it ends its read; otherwise the next commit does all of it,
// and that one write takes as long as the whole backlog (#846).
#[test]
fn a_build_leaves_no_write_ahead_log_backlog_to_the_next_write() {
    // the first build: no log to trim after it, whose commit would checkpoint by the way
    let (db, dir) = unbuilt("build-backlog", 200_000);
    db.execute_batch("CREATE TABLE scratch (x BLOB)").unwrap();
    let probe = db.copy_build_probe();
    probe.hold_at_second_page();
    until_build_starts(&db, AGG);
    probe.wait_parked();
    // about 3,000 pages, three times SQLite's automatic checkpoint
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 3000) \
         INSERT INTO scratch (x) SELECT zeroblob(4000) FROM c",
        &[],
    )
    .unwrap();
    let held = wal_backlog(&db);
    assert!(held > 3000, "the build's snapshot holds the log: {held}");
    probe.release();
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let left = wal_backlog(&db);
    assert!(left < 100, "{left} frames left for the next write");
    let _ = std::fs::remove_dir_all(dir);
}

fn journal_size_limit(db: &Database) -> i64 {
    match db
        .query("PRAGMA journal_size_limit", &[])
        .unwrap()
        .to_values()[0][0]
    {
        Value::Integer(n) => n,
        ref other => panic!("{other:?}"),
    }
}

// The commit that restarts the log cuts its file back to the limit, which took the first write after a build as long
// as the file was large (#849). With the copy set up nothing is cut; once it is given up, the file goes back to 64 MiB
// in steps, one for each restart of the log.
/// The log of `db` grown to 400 MiB behind a build of the copy, which has ended.
fn grow_the_log(db: &Database, dir: &std::path::Path) {
    db.execute_batch("CREATE TABLE scratch (id INTEGER PRIMARY KEY, x BLOB)")
        .unwrap();
    let wal = || std::fs::metadata(dir.join("u.db-wal")).unwrap().len();
    let probe = db.copy_build_probe();
    probe.hold_at_second_page();
    until_build_starts(db, AGG);
    probe.wait_parked();
    // the build's snapshot holds the log, which grows past the limit
    while wal() < 400 << 20 {
        db.execute(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 4000) \
             INSERT OR REPLACE INTO scratch (id, x) SELECT x, zeroblob(4000) FROM c",
            &[],
        )
        .unwrap();
    }
    probe.release();
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// What `writes` writes through `db` cut off the log, each followed by a checkpoint so that the next one can start
/// the log anew.
fn log_cuts(db: &Database, dir: &std::path::Path, writes: usize) -> Vec<u64> {
    let wal = || std::fs::metadata(dir.join("u.db-wal")).unwrap().len();
    let mut cuts = Vec::new();
    let mut before = wal();
    for _ in 0..writes {
        db.execute("INSERT INTO big (grp, amount) VALUES (1, 1.0)", &[])
            .unwrap();
        let now = wal();
        if now < before {
            cuts.push(before - now);
        }
        before = now;
        db.query("PRAGMA wal_checkpoint(PASSIVE)", &[]).unwrap();
    }
    cuts
}

#[test]
fn the_log_file_is_kept_while_the_copy_is_set_up_and_then_cut_back_in_steps() {
    let (db, dir) = unbuilt("log-kept", 200_000);
    let wal = || std::fs::metadata(dir.join("u.db-wal")).unwrap().len();
    assert_eq!(journal_size_limit(&db), 67_108_864);
    grow_the_log(&db, &dir);
    let grown = wal();
    for _ in 0..3 {
        db.execute("INSERT INTO big (grp, amount) VALUES (1, 1.0)", &[])
            .unwrap();
        assert!(wal() >= grown, "cut from {grown} to {}", wal());
    }
    assert_eq!(journal_size_limit(&db), -1);
    // another schema's limit is not the log's: it does not count as the caller's own
    db.execute_batch("PRAGMA temp.journal_size_limit = 1048576")
        .unwrap();
    db.give_up_copy_capture().unwrap();
    // and each restart of the log then cuts a part of it
    let cuts = log_cuts(&db, &dir, 20);
    assert!(wal() <= 64 << 20, "{}", wal());
    assert!(cuts.len() >= 3, "{cuts:?}");
    assert!(cuts.iter().all(|&c| c <= 128 << 20), "{cuts:?}");
    assert_eq!(journal_size_limit(&db), 67_108_864);
    let _ = std::fs::remove_dir_all(dir);
}

// A handle that never kept the log measures the file too, whether it was opened before the log grew or after the
// give-up: else its first restart of the log cuts everything at once (#849).
#[test]
fn another_handle_cuts_a_grown_log_back_in_steps() {
    let (db, dir) = unbuilt("log-second", 200_000);
    let early = Database::open(dir.join("u.db")).unwrap();
    grow_the_log(&db, &dir);
    db.give_up_copy_capture().unwrap();
    let first = log_cuts(&early, &dir, 2);
    let late = Database::open(dir.join("u.db")).unwrap();
    let second = log_cuts(&late, &dir, 20);
    for cuts in [&first, &second] {
        assert!(!cuts.is_empty(), "{first:?} {second:?}");
        assert!(cuts.iter().all(|&c| c <= 128 << 20), "{first:?} {second:?}");
    }
    let left = std::fs::metadata(dir.join("u.db-wal")).unwrap().len();
    assert!(left <= 64 << 20, "{left}");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_journal_size_limit_that_the_caller_set_stays() {
    let (db, dir) = unbuilt("log-limit-own", 10);
    db.execute_batch("PRAGMA journal_size_limit = 1048576")
        .unwrap();
    db.analytical_internal("SELECT count(*) FROM big", &[])
        .unwrap();
    db.execute("INSERT INTO big (grp, amount) VALUES (1, 1.0)", &[])
        .unwrap();
    assert_eq!(journal_size_limit(&db), 1_048_576);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_copy_far_behind_is_rebuilt_in_the_background_and_writes_during_the_build_are_kept() {
    // the share at 600,000 rows is about 82,000 changes
    let (db, dir) = behind("far-behind", 100_000);
    let probe = db.copy_build_probe();
    probe.hold_at_second_page();
    let (first, _) = until_build_starts(&db, AGG);
    assert_eq!(first.engine, Engine::Sqlite);
    assert!(first.reason.contains("copy building"), "{}", first.reason);
    // parked at its second page: it copies pages, so it is a rebuild (a catch-up never reaches this check)
    probe.wait_parked();
    assert!(probe.page_starts() >= 2);
    // reads run on SQLite meanwhile, right, and none waits
    let during = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(during.engine, Engine::Sqlite);
    same(AGG, &sqlite_rows(&db), &during.rows);
    // commits while it is parked: an insert, an update, a delete
    db.execute("INSERT INTO big (grp, amount) VALUES (1, 1000000.5)", &[])
        .unwrap();
    db.execute("UPDATE big SET amount = -5 WHERE id = 500000", &[])
        .unwrap();
    db.execute("DELETE FROM big WHERE id = 500001", &[])
        .unwrap();
    probe.release();
    let after = until_duckdb(&db, AGG);
    assert_eq!(db.copy_builds_started(), 1);
    same(AGG, &sqlite_rows(&db), &after.rows);
    // and one more commit after the swap is taken as before
    db.execute("DELETE FROM big WHERE id = 500002", &[])
        .unwrap();
    let last = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &last.rows);
    assert_eq!(db.copy_builds_started(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

// Background work that nobody used is not started again at the next read (#748). An append-only trace with one read
// between the batches finds the copy stale at each read, and started a rebuild at each: 15 rebuilds of 0.5 to 2.6 s
// in 40 reads. Every start is paid for by the savings the reads missed (#861), and one after unused work twice over.
#[test]
fn a_rebuild_that_no_read_used_is_not_started_again_at_the_next_read() {
    let (db, dir) = behind("backoff-held", 100_000);
    db.set_route_observing(false);
    let (first, paid_first) = until_build_starts(&db, AGG);
    assert!(first.reason.contains("copy building"), "{}", first.reason);
    assert_eq!(db.copy_builds_started(), 1);
    // a forced read waits for the build and uses the copy: no automatic read has answered from it
    db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    // the writes go on: the copy is far behind again
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 100000", &[])
        .unwrap();
    let held = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(held.engine, Engine::Sqlite);
    assert!(held.reason.contains("held back"), "{}", held.reason);
    assert_eq!(
        db.copy_builds_started(),
        1,
        "a second build started at once"
    );
    same(AGG, &sqlite_rows(&db), &held.rows);
    // no copy answered a read since the last build, so the next one costs twice the price
    let (_, paid) = until_build_starts(&db, AGG);
    // `held` above added to the sum too: about twice as many reads as for the first build
    assert!(
        paid + 1 >= 2 * paid_first - 1,
        "{paid} more reads against {paid_first} for the first build"
    );
    until_duckdb(&db, AGG);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_catch_up_that_no_read_used_is_not_started_again_at_the_next_read() {
    let (db, dir) = behind("backoff-catch-up", BATCH);
    db.set_route_observing(false);
    // the first read adds its saving to the sum, the second starts the catch-up (as before)
    db.query_routed(AGG, &[]).unwrap();
    let second = db.query_routed(AGG, &[]).unwrap();
    assert!(second.reason.contains("catching up"), "{}", second.reason);
    assert_eq!(db.copy_builds_started(), 1);
    // a forced read waits for it and uses the copy: no automatic read has answered from it
    db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    db.execute(
        &format!("UPDATE big SET amount = amount + 1 WHERE id <= {BATCH}"),
        &[],
    )
    .unwrap();
    // the sum of two reads passed the price once, and does not pass it twice
    db.query_routed(AGG, &[]).unwrap();
    let held = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(held.engine, Engine::Sqlite);
    assert!(held.reason.contains("held back"), "{}", held.reason);
    assert_eq!(
        db.copy_builds_started(),
        1,
        "a second catch-up started at once"
    );
    same(AGG, &sqlite_rows(&db), &held.rows);
    let mut reads = 2;
    while db.copy_builds_started() == 1 {
        assert!(reads < 8, "no catch-up started after {reads} reads");
        let r = db.query_routed(AGG, &[]).unwrap();
        same(AGG, &sqlite_rows(&db), &r.rows);
        reads += 1;
    }
    until_duckdb(&db, AGG);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_rebuild_that_a_read_used_is_paid_for_once_again() {
    let (db, dir) = behind("backoff-repaid", 100_000);
    db.set_route_observing(false);
    let (_, paid_first) = until_build_starts(&db, AGG);
    // an automatic read is answered by the copy: the build was repaid
    until_duckdb(&db, AGG);
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 100000", &[])
        .unwrap();
    // the price once, as for the first build, not twice as after unused work
    let (_, paid) = until_build_starts(&db, AGG);
    assert_eq!(paid, paid_first);
    assert_eq!(db.copy_builds_started(), 2);
    until_duckdb(&db, AGG);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_copy_behind_by_less_than_the_share_is_caught_up_not_rebuilt() {
    let (db, dir) = behind("near-behind", 40_000);
    let probe = db.copy_build_probe();
    let mut got = db.query_routed(AGG, &[]).unwrap();
    for _ in 0..40 {
        if got.engine == Engine::DuckDb {
            break;
        }
        assert!(!got.reason.contains("copy building"), "{}", got.reason);
        got = db.query_routed(AGG, &[]).unwrap();
    }
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    same(AGG, &sqlite_rows(&db), &got.rows);
    assert_eq!(db.copy_builds_started(), 0);
    assert_eq!(probe.page_starts(), 0, "a page of a rebuild was copied");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_rebuild_that_fails_drops_the_log_and_the_next_forced_read_builds() {
    let (db, dir) = sized("far-fails", 600_000);
    db.execute_batch("CREATE TABLE tx (id INTEGER PRIMARY KEY, s TEXT)")
        .unwrap();
    // the new table is a schema change: a forced read builds the copy again
    db.query_on("SELECT count(*) FROM tx", &[], Engine::DuckDb)
        .unwrap();
    let fresh = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(fresh.engine, Engine::DuckDb, "{}", fresh.reason);
    // far behind, and a blob in a TEXT column, which the copy cannot keep: the build fails at its tables
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 100000", &[])
        .unwrap();
    db.execute("INSERT INTO tx (s) VALUES (x'6162')", &[])
        .unwrap();
    // a read that saves more than the rebuild costs waits for it at once: a read that only added to the sum would drop
    // the log, and the old copy with it
    db.set_route_observing(false);
    db.set_route_observed(AGG, Some(60e9), None);
    let builds = db.copy_builds_started();
    let mut why = String::new();
    for _ in 0..600 {
        why = db.query_routed(AGG, &[]).unwrap().reason.to_string();
        if why.contains("last build or catch-up of the copy failed") {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(
        why.contains("last build or catch-up of the copy failed"),
        "{why}"
    );
    db.set_route_observed(AGG, None, None);
    // the next read drops the log, which nothing can use, and the old copy with it (#867); every read after it still
    // names the failure, and none starts the same build again
    until_log_dropped(&db);
    says_failed_and_does_not_build(&db, builds + 1);
    assert!(!dir.join("a.db-duckdb").exists());
    // reads are right on SQLite
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::Sqlite);
    same(AGG, &sqlite_rows(&db), &got.rows);
    // the cause gone, a forced read builds, and answers as SQLite does
    db.execute("DELETE FROM tx", &[]).unwrap();
    let forced = db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    assert_eq!(forced.engine, Engine::DuckDb, "{}", forced.reason);
    same(AGG, &sqlite_rows(&db), &forced.rows);
    let _ = std::fs::remove_dir_all(dir);
}

/// The triggers on the database: the capture of the copy is the only thing that makes any in these tests.
fn triggers(db: &Database) -> i64 {
    let rows = db
        .query(
            "SELECT count(*) FROM sqlite_schema WHERE type = 'trigger'",
            &[],
        )
        .unwrap()
        .to_values();
    match rows[0][0] {
        Value::Integer(n) => n,
        ref other => panic!("{other:?}"),
    }
}

/// Reads until the triggers and the log are gone.
fn until_log_dropped(db: &Database) {
    for _ in 0..600 {
        db.query_routed(AGG, &[]).unwrap();
        while db.copy_is_building() {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        if triggers(db) == 0 {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("the log and its triggers are still there");
}

/// Forty reads, which would pay for a build many times over: each names the failure, and no build starts.
fn says_failed_and_does_not_build(db: &Database, builds: usize) {
    for read in 0..40 {
        let got = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
        assert!(
            got.reason
                .contains("last build or catch-up of the copy failed"),
            "read {read}: {}",
            got.reason
        );
    }
    assert_eq!(db.copy_builds_started(), builds);
    assert_eq!(triggers(db), 0);
}

// The build sets up the log and the triggers, which changes the schema version: its failure is remembered under the
// version after that setup, not the one before it (#867).
#[test]
fn a_first_build_that_fails_is_tried_once_for_each_schema_and_leaves_no_log() {
    let (db, dir) = unbuilt("first-fails", 600_000);
    db.execute_batch(
        "CREATE TABLE tx (id INTEGER PRIMARY KEY, s TEXT); INSERT INTO tx (s) VALUES (x'6162')",
    )
    .unwrap();
    until_build_starts(&db, AGG);
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(triggers(&db) > 0, "the failed build left no log to drop");
    until_log_dropped(&db);
    says_failed_and_does_not_build(&db, 1);
    // another handle on the file tries once of its own; its setup and drop are no new schema for the first one
    let other = Database::open(dir.join("u.db")).unwrap();
    until_build_starts(&other, AGG);
    while other.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    until_log_dropped(&other);
    for _ in 0..3 {
        says_failed_and_does_not_build(&db, 1);
        says_failed_and_does_not_build(&other, 1);
    }
    drop(other);
    // another schema: the build is tried again, fails again, and again only once
    db.execute_batch("CREATE TABLE other (x INTEGER)").unwrap();
    until_build_starts(&db, AGG);
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    until_log_dropped(&db);
    says_failed_and_does_not_build(&db, 2);
    // the cause gone, a forced read builds
    db.execute("DELETE FROM tx", &[]).unwrap();
    let forced = db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    assert_eq!(forced.engine, Engine::DuckDb, "{}", forced.reason);
    same(AGG, &sqlite_rows(&db), &forced.rows);
    let _ = std::fs::remove_dir_all(dir);
}

/// The build records its token in SQLite at its end (#723). Another connection that holds the write lock for longer
/// than the busy timeout ends that build, and a later read starts a new one, with no forced call.
#[test]
fn a_build_that_met_a_long_write_is_started_again_by_a_later_read() {
    let (db, dir) = behind("busy-build", 100_000);
    let probe = db.copy_build_probe();
    probe.hold_at_second_page();
    until_build_starts(&db, AGG);
    probe.wait_parked();
    let other = Database::open(dir.join("a.db")).unwrap();
    let (locked, is_locked) = std::sync::mpsc::channel::<()>();
    let (free, freed) = std::sync::mpsc::channel::<()>();
    let long_write = std::thread::spawn(move || {
        other
            .transaction(|t| {
                t.execute("INSERT INTO scratch (x) VALUES (1)", &[])?;
                locked.send(()).unwrap();
                // also ends when the test fails and drops its side
                let _ = freed.recv();
                Ok(())
            })
            .unwrap();
    });
    is_locked.recv().unwrap();
    probe.release();
    let mut why = String::new();
    for _ in 0..600 {
        let got = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
        why = got.reason.to_string();
        if db.copy_builds_started() >= 2
            || why.contains("last build or catch-up of the copy failed")
        {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(
        db.copy_builds_started() >= 2,
        "no build was started again: {why}"
    );
    // the build that only met the lock is not counted as work that no read used (#867): one start is, the running one
    assert_eq!(db.route_unrepaid(), 1);
    free.send(()).unwrap();
    long_write.join().unwrap();
    let after = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &after.rows);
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

/// Reads until the savings that the reads missed pay for a build of the copy, and one starts (#861). Gives the read that
/// started it and how many reads added to the sum, that one included (a read during the drop of a log adds nothing).
/// The clock is switched off: a slow read in a debug build would be worth more than the build, and wait for it.
fn until_build_starts(db: &Database, sql: &str) -> (humemdb::Routed, u32) {
    db.set_route_observing(false);
    let before = db.copy_builds_started();
    let mut paid = 0;
    for _ in 0..600 {
        let got = db.query_routed(sql, &[]).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
        if db.copy_builds_started() > before {
            return (got, paid + 1);
        }
        if got.reason.contains("held back") {
            paid += 1;
            assert!(paid < 40, "no build after {paid} reads: {}", got.reason);
        } else {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
    panic!("no build started for {sql}");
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
    let (first, _) = until_build_starts(&db, AGG);
    assert_eq!(first.engine, Engine::Sqlite);
    assert!(first.reason.contains("copy building"), "{}", first.reason);
    // more reads while it builds run on SQLite and start nothing
    for _ in 0..5 {
        let more = db.query_routed(AGG, &[]).unwrap();
        if more.engine == Engine::Sqlite {
            // the build adds its change log and triggers as it starts: a read at that moment sees the schema change
            let known = ["copy building", "the schema changed"];
            assert!(
                known.iter().any(|k| more.reason.contains(k)),
                "{}",
                more.reason
            );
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
        assert!(!got.reason.contains("If it were ready"), "{}", got.reason);
    }
    assert_eq!(db.copy_builds_started(), 0);
    assert!(!dir.join("u.db-duckdb").exists());
    let _ = std::fs::remove_dir_all(dir);
}

// The first build is paid for as a catch-up is (#861): one grouped read of a small table starts nothing, and the reads
// after it add up until they pass the price of the build. The clock is off, so the figures are the estimate's own: at
// 10,000 rows a read saves about 3.9 ms and a build costs about 84 ms.
#[test]
fn a_first_build_waits_until_the_missed_savings_pass_its_price() {
    let (db, dir) = unbuilt("auto-build-paid", 10_000);
    db.set_route_observing(false);
    let first = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(first.engine, Engine::Sqlite, "{}", first.reason);
    assert!(
        first
            .reason
            .contains("the savings that reads missed have not passed its price"),
        "{}",
        first.reason
    );
    assert_eq!(db.copy_builds_started(), 0);
    assert_eq!(capture_objects(&db), 0, "no triggers and no log");
    assert!(!dir.join("u.db-duckdb").exists());
    let mut reads = 1;
    while db.copy_builds_started() == 0 {
        assert!(reads < 40, "no build started after {reads} reads");
        let got = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
        same(AGG, &first.rows, &got.rows);
        reads += 1;
    }
    assert!(
        (15..=30).contains(&reads),
        "the build started at read {reads}"
    );
    let after = until_duckdb(&db, AGG);
    same(AGG, &first.rows, &after.rows);
    assert_eq!(db.copy_builds_started(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

// A handle starts with nothing missed and no unused work. Its read, which does not pay for a build, must leave the
// capture that another handle's build has set up.
#[test]
fn a_cheap_read_of_a_second_handle_leaves_a_running_build_alone() {
    let (db, dir) = unbuilt("two-handles", 200_000);
    let probe = db.copy_build_probe();
    probe.hold_at_second_page();
    until_build_starts(&db, AGG);
    probe.wait_parked();
    let other = Database::open(dir.join("u.db")).unwrap();
    other.set_route_observing(false);
    let got = other.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
    assert!(got.reason.contains("held back"), "{}", got.reason);
    while other.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(capture_objects(&db) > 0, "the capture of the running build");
    probe.release();
    let after = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &after.rows);
    assert_eq!(db.copy_builds_started(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

// A copy that only a rebuild can help is useless, and so is its log, also when reads used it. A handle that starts now
// has nothing missed and no unused work: its first read takes both away, and later reads that pay build the copy again.
#[test]
fn a_used_copy_far_behind_loses_its_log_at_the_first_read_of_a_new_handle() {
    let (db, dir) = behind("used-loses-log", 100_000);
    drop(db);
    let db = Database::open(dir.join("a.db")).unwrap();
    db.set_route_observing(false);
    let got = db.query_routed(AGG, &[]).unwrap();
    assert!(
        got.reason.contains("the build of the copy is held back"),
        "{}",
        got.reason
    );
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(capture_objects(&db), 0, "the triggers and the log are gone");
    assert!(!dir.join("a.db-duckdb").exists(), "so is the copy");
    assert_eq!(db.copy_builds_started(), 0);
    until_build_starts(&db, AGG);
    let after = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &after.rows);
    assert!(capture_objects(&db) > 0);
    let _ = std::fs::remove_dir_all(dir);
}

// 80 MB of free pages, and a build priced by what the copy holds: one table of 10,000 rows, whatever the file's size.
#[test]
fn free_pages_do_not_raise_the_price_of_a_build() {
    let (db, dir) = unbuilt("free-pages", 10_000);
    db.execute_batch("CREATE TABLE gone (x BLOB)").unwrap();
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 20000) \
         INSERT INTO gone (x) SELECT zeroblob(4000) FROM c",
        &[],
    )
    .unwrap();
    db.execute_batch("DROP TABLE gone").unwrap();
    let free = db.query("PRAGMA freelist_count", &[]).unwrap().to_values();
    assert!(
        matches!(free[0][0], Value::Integer(n) if n > 15_000),
        "{free:?}"
    );
    db.set_route_observing(false);
    let got = db.query_routed(AGG, &[]).unwrap();
    assert!(
        got.reason.contains("predicted build 92.87 ms"),
        "{}",
        got.reason
    );
    let _ = std::fs::remove_dir_all(dir);
}

// One slow read of a lookup (a busy machine, a cold page) took 2.3 ms in CI and started a build that nothing needed (#791).
// The clock is set by hand: every time the choice sees is given by the test (the machine's own is off), the reads run
// for their answers and their reasons only.
#[test]
fn one_slow_read_of_a_lookup_counts_for_nothing_but_several_in_a_row_do() {
    const Q: &str = "SELECT amount FROM big WHERE id = ?";
    let (db, dir) = unbuilt("auto-build-slow-once", 200_000);
    let ask = |i: i64| db.query_routed(Q, &[Value::Integer(i)]).unwrap();
    db.set_route_observing(false);
    // the lookup is judged once and remembered as staying on SQLite
    for i in 1..5 {
        ask(i);
    }
    // a slow read, fast reads, a slow one, fast reads: no two slow reads in a row, so nothing moves
    for round in 0..3 {
        db.observe_route_read(Q, 2.3e6);
        for i in 1..20 {
            db.observe_route_read(Q, 2e4);
            let got = ask(round * 20 + i);
            assert_eq!(got.engine, Engine::Sqlite);
            assert!(!got.reason.contains("If it were ready"), "{}", got.reason);
        }
    }
    assert_eq!(db.copy_builds_started(), 0);
    assert!(!dir.join("u.db-duckdb").exists());
    // the same slow time twice in a row is a statement that is really slow: the next read judges it again
    db.observe_route_read(Q, 2.3e6);
    db.observe_route_read(Q, 2.3e6);
    let got = ask(7);
    assert!(got.reason.contains("If it were ready"), "{}", got.reason);
    // it now adds to the sum that pays for a build, and alone does not pass the price (#861)
    assert!(got.reason.contains("held back"), "{}", got.reason);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn closing_during_a_build_neither_hangs_nor_leaks() {
    let (db, dir) = unbuilt("auto-build-close", 600_000);
    let probe = db.copy_build_probe();
    probe.hold_at_second_page();
    let (first, _) = until_build_starts(&db, AGG);
    assert!(first.reason.contains("copy building"), "{}", first.reason);
    // the worker parks at its second page start: a page is copied and the build is still running
    probe.wait_parked();
    drop(db);
    // the close returned while the build was parked, so it does not wait for it; released, its next check sees
    // that the last handle is gone and stops
    probe.release();
    probe.wait_abandoned();
    assert_eq!(probe.abandoned(), 1);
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
        .query_on("SELECT count(*), max(amount) FROM k", &[], Engine::DuckDb)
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

// humemdb#839: the Python binding sets `Options.progress` on every database, so that Ctrl-C stops a statement
#[test]
fn a_progress_check_leaves_the_choice_on_and_stops_a_read_on_duckdb() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = scratch("progress");
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let mut o = humemdb::Options::default();
    let asked = stop.clone();
    o.progress = Some(humemdb::Progress {
        every: 1000,
        check: std::sync::Arc::new(move || asked.load(Ordering::Relaxed)),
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
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);

    // a join of billions of pairs, which DuckDB works on for far longer than one look of the check
    let long = "SELECT count(*) FROM big a JOIN big b ON a.grp = b.grp WHERE a.amount < b.amount";
    stop.store(true, Ordering::Relaxed);
    for automatic in [false, true] {
        let started = std::time::Instant::now();
        let out = if automatic {
            db.query_routed(long, &[])
        } else {
            db.query_on(long, &[], Engine::DuckDb)
        };
        let error = out.map(|r| r.reason).unwrap_err().to_string();
        assert!(error.contains("interrupted"), "{error}");
        let took = started.elapsed();
        assert!(took < std::time::Duration::from_secs(5), "{took:?}");
    }
    // the copy answers again after a read of it was interrupted
    stop.store(false, Ordering::Relaxed);
    let again = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(again.engine, Engine::DuckDb, "{}", again.reason);
    let _ = std::fs::remove_dir_all(dir);
}

// `PyErr_CheckSignals` says yes once: wherever in a routed read that one yes falls, the read fails with it
#[test]
fn a_check_that_says_yes_only_once_stops_a_routed_read_wherever_it_falls() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let dir = scratch("progress-once");
    // the calls made on this thread, and the one of them that says yes (0: none)
    let calls = std::sync::Arc::new(AtomicU64::new(0));
    let at = std::sync::Arc::new(AtomicU64::new(0));
    let (n, k, me) = (calls.clone(), at.clone(), std::thread::current().id());
    let mut o = humemdb::Options::default();
    o.progress = Some(humemdb::Progress {
        every: 1,
        check: std::sync::Arc::new(move || {
            std::thread::current().id() == me
                && n.fetch_add(1, Ordering::Relaxed) + 1 == k.load(Ordering::Relaxed)
        }),
    });
    let db = Database::open_with(dir.join("o.db"), o).unwrap();
    db.execute_batch(
        "CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL);
         INSERT INTO big (grp, amount) VALUES (1, 0.5), (2, 1.0), (1, 1.5);",
    )
    .unwrap();
    db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    // every read takes the whole choice again
    db.set_route_window(std::time::Duration::ZERO);
    db.set_route_observing(false);
    let cypher = "MATCH (n:big) RETURN n.grp AS g, count(*) AS c ORDER BY g";
    let sweep = |name: &str, read: &dyn Fn() -> humemdb::Result<()>| {
        for yes in 1.. {
            calls.store(0, Ordering::Relaxed);
            at.store(yes, Ordering::Relaxed);
            let out = read();
            at.store(0, Ordering::Relaxed);
            if calls.load(Ordering::Relaxed) < yes {
                out.unwrap();
                assert!(yes > 1, "{name}: the check is never called");
                break;
            }
            let error = out.expect_err(&format!("{name}: yes at call {yes} was lost"));
            assert!(error.to_string().contains("interrupted"), "{name}: {error}");
        }
    };
    // the choice leaves these to SQLite, then takes DuckDB, then is told to take DuckDB
    for duckdb in [false, true] {
        let seen = if duckdb { (1e9, 1e3) } else { (1e3, 1e9) };
        db.set_route_observed(AGG, Some(seen.0), Some(seen.1));
        let engine = db.query_routed(AGG, &[]).unwrap().engine;
        assert_eq!(engine == Engine::DuckDb, duckdb, "{engine:?}");
        sweep("SQL", &|| db.query_routed(AGG, &[]).map(drop));
    }
    sweep("forced SQL", &|| {
        db.query_on(AGG, &[], Engine::DuckDb).map(drop)
    });
    sweep("Cypher", &|| db.cypher(cypher, &[]).map(drop));
    sweep("forced Cypher", &|| {
        db.cypher_on(cypher, &[], Engine::DuckDb).map(drop)
    });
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
    // every read says that no build can start, not only one that would pay for it
    for read in 1..6 {
        let got = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(got.engine, Engine::Sqlite);
        assert!(
            got.reason.contains("no reader"),
            "read {read}: {}",
            got.reason
        );
    }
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
        "SELECT count(*) FROM words WHERE hits > (SELECT count(*) FROM words)",
        "SELECT count(*) FROM words WHERE code = 'x'",
        "SELECT count(*) FROM pairs WHERE a > 0",
    ] {
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
    }
    let _ = std::fs::remove_dir_all(dir);
}

// A text whose judgement came out the same again is kept for twice as long (#748). A change of the schema takes the window
// back. The window is read at each lookup, so the test sets it from the time that really passed: a sleep that takes longer
// than asked for changes nothing.
#[test]
fn a_judgement_that_comes_out_the_same_again_is_kept_for_longer_and_a_schema_change_takes_it_back()
{
    use std::time::{Duration, Instant};
    let (db, dir) = unbuilt("window-span", 100);
    // only the estimate decides: a read that took longer than DuckDB's fixed cost (a busy machine, a debug build) keeps its
    // time (#748), and a text judged again with that time can go to the copy, which is not what this test is about
    db.set_route_observing(false);
    let read = |db: &Database| db.query_routed(AGG, &[]).unwrap().reason.to_string();
    let judged = |db: &Database, what: &str| {
        db.set_route_window(Duration::ZERO); // nothing is fresh: the text is judged now
        let reason = read(db);
        assert!(reason.contains("SQLite is enough"), "{what}: {reason}");
        assert!(!reason.contains("remembered"), "{what}: {reason}");
        Instant::now()
    };
    // one judgement: older than the window, so it is judged again
    let at = judged(&db, "first judgement");
    std::thread::sleep(Duration::from_millis(50));
    db.set_route_window(at.elapsed());
    let once = read(&db);
    assert!(
        !once.contains("remembered"),
        "older than the window: {once}"
    );
    // judged the same again: as old as the window, and kept, because its own window is at least twice as long
    let at = judged(&db, "judged the same again");
    std::thread::sleep(Duration::from_secs(1));
    db.set_route_window(at.elapsed());
    let twice = read(&db);
    assert!(
        twice.contains("remembered"),
        "inside the longer window: {twice}"
    );
    // a change of the schema: the window is the short one again
    db.execute_batch("CREATE INDEX big_amount ON big (amount)")
        .unwrap();
    let at = judged(&db, "after the schema change");
    std::thread::sleep(Duration::from_millis(50));
    db.set_route_window(at.elapsed());
    let again = read(&db);
    assert!(
        !again.contains("remembered"),
        "the window went back: {again}"
    );
    // and a judgement inside its window is kept
    db.set_route_window(Duration::from_secs(3600));
    let kept = read(&db);
    assert!(kept.contains("remembered"), "inside the window: {kept}");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_table_that_grew_without_a_copy_is_sized_again_and_starts_one_build() {
    let (db, dir) = unbuilt("auto-grown", 100);
    // the verdict of the small table must not be remembered while the table grows (#616 remembers one for a second)
    db.set_route_window(std::time::Duration::ZERO);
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
    let (grown, _) = until_build_starts(&db, AGG);
    assert!(grown.reason.contains("copy building"), "{}", grown.reason);
    assert_eq!(db.copy_builds_started(), 1);
    until_duckdb(&db, AGG);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn each_value_is_judged_for_itself_when_a_partial_index_can_change_the_plan() {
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
    let got = db.query_routed("SELECT max(amount) FROM t", &[]).unwrap();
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
    let got = db.query_routed("SELECT max(amount) FROM t", &[]).unwrap();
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

/// #648, #649: a name the statement defines (an alias) is no column of the schema, so the type of a
/// schema column of that name says nothing about it.
#[test]
fn a_name_the_statement_defines_takes_no_type_from_a_column_of_that_name() {
    let dir = scratch("scope");
    let db = Database::open(dir.join("s.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE m (hits INTEGER, w INTEGER, txt TEXT);
         INSERT INTO m VALUES (1, 5, '5'), (2, 15, '05'), (3, 25, 'x');
         CREATE TABLE big (hits INTEGER); INSERT INTO big VALUES (9223372036854775807), (1);
         CREATE VIEW v AS SELECT hits AS w FROM m;",
    )
    .unwrap();
    // the column itself is routed as before
    let plain = db
        .query_on("SELECT avg(w) FROM m", &[], Engine::DuckDb)
        .unwrap();
    assert_eq!(plain.engine, Engine::DuckDb);
    // #648, #857: a column of a subquery has the type of what it holds, so its sum is asked for by that type
    for sql in [
        "SELECT avg(w) FROM (SELECT hits AS w FROM m) s",
        "SELECT avg(w) FROM (SELECT hits w FROM m) s",
        "SELECT avg(w) FROM (SELECT hits AS \"w\" FROM m) s",
        "SELECT avg(w) FROM (SELECT w FROM (SELECT hits AS w FROM m) a) b",
    ] {
        let want = db.query(sql, &[]).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
        same(sql, &want, &got.rows);
    }
    for sql in [
        // the alias carries INTEGER values through a join, and the copy has no views
        "SELECT avg(w) FROM (SELECT hits AS w FROM m) a JOIN (SELECT 1 AS k) b",
        "SELECT avg(w) FROM v",
        // #649: the alias carries text, compared as a number
        "SELECT count(*) FROM (SELECT txt AS hits FROM m) s WHERE hits = 5",
        "SELECT count(*) FROM (SELECT txt hits FROM m) s WHERE 5 = hits",
        "SELECT count(*) FROM (SELECT txt AS w FROM m) s WHERE w > 1",
        // a table alias named like a column
        "SELECT count(*) FROM m AS hits WHERE hits.txt = 5",
        "SELECT count(*) FROM (SELECT txt AS 'hits' FROM m) s WHERE hits = 5",
        "SELECT count(*) FROM m AS hits WHERE hits.hits = '1.1'",
    ] {
        let want = db.query(sql, &[]).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}: {}", got.reason);
        same(sql, &want, &got.rows);
    }
    // past 2^63 SQLite raises on an integer sum: the routed read must raise too
    let over = "SELECT sum(w) FROM (SELECT hits AS w FROM big) s";
    assert!(db.query(over, &[]).is_err());
    assert!(db.query_on(over, &[], Engine::DuckDb).is_err());
    let _ = std::fs::remove_dir_all(dir);
}

/// An alias defined in the select list of the outermost SELECT and spelled like a numeric column: the
/// uses that mean the same in both engines stay eligible (checked here on data where the alias and the
/// column differ), the ones that do not stay on SQLite.
#[test]
fn an_alias_in_the_outer_select_list_keeps_the_common_forms_on_duckdb() {
    let dir = scratch("outer-alias");
    let db = Database::open(dir.join("o.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (agent TEXT, score INTEGER, hits INTEGER);
         INSERT INTO t VALUES ('a', 15, 10), ('a', 25, 1), ('b', 40, 7), ('b', 5, 2), ('c', 90, 3), ('c', 10, 1);",
    )
    .unwrap();
    for sql in [
        "SELECT agent, avg(score) AS score FROM t GROUP BY agent ORDER BY score DESC",
        "SELECT agent, avg(score) score FROM t GROUP BY agent ORDER BY score DESC, agent",
        "SELECT agent, avg(score) AS \"score\" FROM t GROUP BY agent ORDER BY score DESC",
        "SELECT agent, count(*) AS hits FROM t GROUP BY agent ORDER BY hits DESC, agent",
        "SELECT agent, count(*) AS hits FROM t WHERE hits > 1 GROUP BY agent ORDER BY hits DESC, agent",
        "SELECT agent, avg(score) AS score FROM t WHERE score > 1 GROUP BY agent ORDER BY score DESC, agent LIMIT 2",
        "SELECT agent, count(*) AS hits FROM t GROUP BY agent ORDER BY hits DESC, agent",
        "SELECT t.agent, count(*) AS hits FROM t JOIN t u ON u.hits = t.hits GROUP BY t.agent ORDER BY hits DESC, t.agent",
        "SELECT (SELECT avg(score) AS score FROM t) AS q, score FROM t",
        // the column of the name wins over the result name, in both engines: it is written with its table
        "SELECT count(*) AS hits FROM t GROUP BY hits ORDER BY 1",
        "SELECT agent AS hits FROM t WHERE hits = 5",
    ] {
        let want = db.query(sql, &[]).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
        same(sql, &want, &got.rows);
    }
    for sql in [
        "SELECT agent, count(*) AS hits FROM t GROUP BY agent HAVING hits > 1 ORDER BY agent",
        "SELECT agent, avg(score) AS score FROM t GROUP BY agent ORDER BY score + 1",
        "SELECT agent, avg(score) AS score FROM t GROUP BY agent ORDER BY -score, agent",
        "SELECT agent, count(*) AS hits FROM t WHERE hits > (SELECT avg(hits) FROM t) GROUP BY agent",
        // a number in a list beside a column that may be text
        "SELECT agent AS hits FROM t ORDER BY 5 IN (0, hits, 2), agent",
    ] {
        let want = db.query(sql, &[]).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}");
        same(sql, &want, &got.rows);
    }
    // the outer use of a subquery's alias has the type of what the subquery holds (#857)
    let sql = "SELECT avg(score) FROM (SELECT avg(score) AS score FROM t) s";
    let want = db.query(sql, &[]).unwrap();
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
    same(sql, &want, &got.rows);
    let _ = std::fs::remove_dir_all(dir);
}

// A read never waits for a catch-up that it does not repay itself (#748): the catch-up runs on the thread of the
// background build, the read is answered by SQLite, and the reads after it find a fresh copy. A scan of 600,000
// rows saves about 265 ms; a catch-up of 55,000 changes waits about 277 ms (below the share of about 82,000 at
// which a rebuild is cheaper instead).
const BATCH: i64 = 55_000;

#[test]
fn a_read_never_waits_for_a_catch_up_it_does_not_repay_and_the_catch_up_runs_in_the_background() {
    let (db, dir) = behind("bg-catch-up", BATCH);
    db.set_route_observing(false);
    let probe = db.copy_build_probe();
    probe.hold_at_catch_up();
    // the first read adds its saving to the sum and does not start anything
    let first = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(first.engine, Engine::Sqlite, "{}", first.reason);
    assert!(
        first.reason.contains("SQLite is enough"),
        "{}",
        first.reason
    );
    assert_eq!(db.copy_builds_started(), 0);
    // the second does: SQLite answers, and the catch-up starts on a thread of its own
    let second = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(second.engine, Engine::Sqlite, "{}", second.reason);
    assert!(second.reason.contains("catching up"), "{}", second.reason);
    assert_eq!(db.copy_builds_started(), 1);
    same(AGG, &sqlite_rows(&db), &second.rows);
    // parked before it takes the log: reads run on SQLite, none waits, none starts another
    probe.wait_parked();
    for _ in 0..3 {
        let during = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(during.engine, Engine::Sqlite);
        assert!(during.reason.contains("copy building"), "{}", during.reason);
        same(AGG, &sqlite_rows(&db), &during.rows);
    }
    // a write that commits while it is parked is in the next answer of DuckDB
    db.execute("INSERT INTO big (grp, amount) VALUES (1, 1000000.5)", &[])
        .unwrap();
    db.execute("UPDATE big SET amount = -5 WHERE id = 500000", &[])
        .unwrap();
    db.execute("DELETE FROM big WHERE id = 500001", &[])
        .unwrap();
    probe.release();
    let after = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &after.rows);
    assert_eq!(db.copy_builds_started(), 1);
    // it was a catch-up: no page of a rebuild was copied (the one check is its start)
    assert_eq!(probe.page_starts(), 1);
    // and a commit after it is taken as before
    db.execute("DELETE FROM big WHERE id = 500002", &[])
        .unwrap();
    let last = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &last.rows);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn closing_during_a_background_catch_up_neither_hangs_nor_leaks() {
    let (db, dir) = behind("bg-catch-up-close", BATCH);
    db.set_route_observing(false);
    let probe = db.copy_build_probe();
    probe.hold_at_catch_up();
    db.query_routed(AGG, &[]).unwrap();
    let second = db.query_routed(AGG, &[]).unwrap();
    assert!(second.reason.contains("catching up"), "{}", second.reason);
    probe.wait_parked();
    drop(db);
    // the close returned while the catch-up was parked; released, it sees that the last handle is gone and stops
    probe.release();
    probe.wait_abandoned();
    assert_eq!(probe.abandoned(), 1);
    // the thread frees the file when it drops its handle, a moment after it counted: the file opens again, and a forced
    // read catches the copy up
    let mut forced = None;
    for _ in 0..300 {
        if let Ok(db) = Database::open(dir.join("a.db"))
            && let Ok(got) = db.query_on(AGG, &[], Engine::DuckDb)
            && got.engine == Engine::DuckDb
        {
            same(AGG, &sqlite_rows(&db), &got.rows);
            forced = Some(got);
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(
        forced.is_some(),
        "the file could not be used again after the close"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_background_catch_up_that_fails_is_not_tried_again_and_a_forced_read_can() {
    let (db, dir) = sized("bg-catch-up-fails", 600_000);
    db.set_route_observing(false);
    db.execute_batch("CREATE TABLE tx (id INTEGER PRIMARY KEY, s TEXT)")
        .unwrap();
    // the new table is a schema change: a forced read builds the copy again
    db.query_on("SELECT count(*) FROM tx", &[], Engine::DuckDb)
        .unwrap();
    let fresh = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(fresh.engine, Engine::DuckDb, "{}", fresh.reason);
    // behind by less than the share, and a blob in a TEXT column, which the copy cannot keep: the catch-up fails
    db.execute(
        &format!("UPDATE big SET amount = amount + 1 WHERE id <= {BATCH}"),
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO tx (s) VALUES (x'6162')", &[])
        .unwrap();
    let mut why = String::new();
    for _ in 0..600 {
        let got = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
        why = got.reason.to_string();
        if why.contains("last build or catch-up of the copy failed") {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(
        why.contains("last build or catch-up of the copy failed"),
        "{why}"
    );
    assert_eq!(db.copy_builds_started(), 1, "it was tried again");
    for _ in 0..5 {
        let got = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(got.engine, Engine::Sqlite);
        same(AGG, &sqlite_rows(&db), &got.rows);
    }
    assert_eq!(db.copy_builds_started(), 1, "it was tried again");
    // the cause gone, a forced read catches up and answers as SQLite does
    db.execute("DELETE FROM tx", &[]).unwrap();
    let forced = db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    assert_eq!(forced.engine, Engine::DuckDb, "{}", forced.reason);
    same(AGG, &sqlite_rows(&db), &forced.rows);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn one_read_after_each_large_batch_never_waits_and_many_reads_reach_duckdb() {
    // one read per batch: the saving never repays the catch-up, so no read goes to DuckDB with a large catch-up
    // pending, and the background work that the sum starts keeps the copy usable
    let (db, dir) = behind("bg-trace-sparse", BATCH);
    db.set_route_observing(false);
    let mut waited = 0;
    for round in 0..6 {
        let got = db.query_routed(AGG, &[]).unwrap();
        same(AGG, &sqlite_rows(&db), &got.rows);
        if got.engine == Engine::DuckDb {
            // allowed only when nothing large was pending (a catch-up the background had already made)
            if !got.reason.contains("has 0 changes") {
                waited += 1;
            }
        }
        db.execute(
            &format!(
                "UPDATE big SET amount = amount + 1 WHERE id > {} AND id <= {}",
                round * 1000,
                round * 1000 + BATCH
            ),
            &[],
        )
        .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(300));
    }
    assert_eq!(waited, 0, "a read waited for a large catch-up");
    let _ = std::fs::remove_dir_all(dir);
    // many reads between batches: DuckDB takes over once the background catch-up has run
    let (db, dir) = behind("bg-trace-dense", BATCH);
    db.set_route_observing(false);
    let mut sqlite_before_start = 0;
    loop {
        let got = db.query_routed(AGG, &[]).unwrap();
        if got.reason.contains("catching up") {
            break;
        }
        assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
        sqlite_before_start += 1;
        assert!(sqlite_before_start < 5, "{}", got.reason);
    }
    let after = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &after.rows);
    assert!(
        after.reason.contains("0 changes to catch up"),
        "{}",
        after.reason
    );
    let _ = std::fs::remove_dir_all(dir);
}

// What the reads of a shape really took joins the estimate (#748). The times are set by the test hook, not by the clock.

#[test]
fn a_shape_that_cost_more_on_sqlite_than_predicted_waits_inline_from_its_second_run() {
    let (db, dir) = behind("obs-inline", BATCH);
    // the first run of a shape is left to SQLite once, and what SQLite took is kept
    let first = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(first.engine, Engine::Sqlite, "{}", first.reason);
    assert!(
        db.route_observed(AGG).0.is_some(),
        "SQLite's time was not kept"
    );
    // SQLite took 2 s: the read saves more than the catch-up of 55,000 changes (about 277 ms), so it waits for it
    db.set_route_observed(AGG, Some(2e9), None);
    let second = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(second.engine, Engine::DuckDb, "{}", second.reason);
    same(AGG, &sqlite_rows(&db), &second.rows);
    assert_eq!(
        db.copy_builds_started(),
        0,
        "no background catch-up was needed"
    );
    // DuckDB's own time is kept once it has run with nothing to catch up
    let third = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(third.engine, Engine::DuckDb, "{}", third.reason);
    assert!(
        db.route_observed(AGG).1.is_some(),
        "DuckDB's time was not kept"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_shape_that_is_slower_on_duckdb_than_on_sqlite_comes_back_to_sqlite_and_is_tried_again_later() {
    let (db, dir) = behind("obs-guard", BATCH);
    db.set_route_observing(false);
    // a debug build reads 600,000 rows for longer than the default window of a judgement
    db.set_route_window(std::time::Duration::from_secs(3600));
    db.query_routed(AGG, &[]).unwrap();
    // SQLite took 2 s and DuckDB took 5 s: the choice is SQLite, for as long as a judgement holds
    db.set_route_observed(AGG, Some(2e9), Some(5e9));
    for _ in 0..3 {
        let got = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
    }
    assert_eq!(db.route_observed(AGG).1, Some(5e9));
    // then the prediction decides again, not that figure
    db.set_route_window(std::time::Duration::ZERO);
    let again = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(again.engine, Engine::DuckDb, "{}", again.reason);
    same(AGG, &sqlite_rows(&db), &again.rows);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_read_that_saves_more_than_the_running_catch_up_waits_for_it_and_gets_duckdb() {
    let (db, dir) = behind("obs-join", BATCH);
    db.set_route_observing(false);
    let probe = db.copy_build_probe();
    probe.hold_at_catch_up();
    db.query_routed(AGG, &[]).unwrap();
    let second = db.query_routed(AGG, &[]).unwrap();
    assert!(second.reason.contains("catching up"), "{}", second.reason);
    probe.wait_parked();
    // a read that saves 5 s, far more than the catch-up of about 277 ms, joins it
    db.set_route_observed(AGG, Some(5e9), None);
    let reader = {
        let db = db.clone();
        std::thread::spawn(move || db.query_routed(AGG, &[]).unwrap())
    };
    std::thread::sleep(std::time::Duration::from_millis(300));
    // a read that saves less than the catch-up does not wait: it runs on SQLite meanwhile
    let other = "SELECT count(*) FROM big WHERE grp = 3";
    let quick = db.query_routed(other, &[]).unwrap();
    assert_eq!(quick.engine, Engine::Sqlite, "{}", quick.reason);
    probe.release();
    let joined = reader.join().unwrap();
    assert_eq!(joined.engine, Engine::DuckDb, "{}", joined.reason);
    same(AGG, &sqlite_rows(&db), &joined.rows);
    assert_eq!(db.copy_builds_started(), 1);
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

// When the copy is so far behind that only a rebuild helps it, and no read pays for the rebuild yet, the triggers and the
// log go at once (#748): nothing would read the entries, and every write would pay for them. A handle that still holds the
// file of an earlier copy open does not take the new copy's log away.
#[test]
fn a_log_that_only_a_rebuild_could_replace_is_dropped_while_no_rebuild_pays() {
    let (db, dir) = sized("useless-log", 600_000);
    let other = Database::open(dir.join("a.db")).unwrap();
    for d in [&db, &other] {
        d.set_route_observing(false);
    }
    assert_eq!(other.query_routed(AGG, &[]).unwrap().engine, Engine::DuckDb);
    let idle = |d: &Database| {
        while d.copy_is_building() {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    };
    // a third of the rows changed: a rebuild is cheaper than the log, and the last work of the copy was not used
    let third = "UPDATE big SET amount = amount + 1 WHERE id <= 200000";
    db.execute(third, &[]).unwrap();
    db.set_route_unrepaid(3);
    let started = db.copy_builds_started();
    let r = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(r.engine, Engine::Sqlite, "{}", r.reason);
    assert!(
        r.reason.contains("build of the copy is held back"),
        "{}",
        r.reason
    );
    same(AGG, &sqlite_rows(&db), &r.rows);
    idle(&db);
    assert_eq!(capture_objects(&db), 0, "the triggers and the log are gone");
    assert_eq!(
        db.copy_builds_started(),
        started,
        "dropping the log is not a build"
    );
    db.execute(third, &[]).unwrap();
    assert_eq!(capture_objects(&other), 0);

    // reads that pay for it bring the copy and a new log back, and they answer as SQLite does
    let got = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &got.rows);
    idle(&db);
    assert!(capture_objects(&db) > 0);

    // `other` still has the first copy open, which would need a rebuild; the copy of now does not, so its log stays
    other.set_route_unrepaid(3);
    let r = other.query_routed(AGG, &[]).unwrap();
    same(AGG, &sqlite_rows(&other), &r.rows);
    idle(&other);
    assert!(
        capture_objects(&db) > 0,
        "the new copy's log stays: {}",
        r.reason
    );
    db.execute("DELETE FROM big WHERE id BETWEEN 1 AND 50", &[])
        .unwrap();
    for d in [&db, &other] {
        let forced = d.query_on(AGG, &[], Engine::DuckDb).unwrap();
        assert_eq!(forced.engine, Engine::DuckDb, "{}", forced.reason);
        same(AGG, &sqlite_rows(d), &forced.rows);
    }
    let _ = std::fs::remove_dir_all(dir);
}

// A read that saves more than a rebuild costs waits for the rebuild and is answered by it, also when the last work of the
// copy went unused (#748): in the background the rebuild would be done too late, after SQLite's answer, and the next batch
// of writes would make it stale again.
#[test]
fn a_read_that_saves_more_than_the_rebuild_waits_for_it() {
    let (db, dir) = sized("paid-rebuild", 100_000);
    let half = "UPDATE big SET amount = amount + 1 WHERE id <= 50000";
    // the choice keeps times only for a text that it has judged
    db.query_routed(AGG, &[]).unwrap();
    for round in 0..3 {
        db.execute(half, &[]).unwrap();
        // SQLite took a minute for this text: far more than any rebuild of this table
        db.set_route_observed(AGG, Some(60e9), None);
        assert_eq!(db.route_observed(AGG).0, Some(60e9));
        // enough unused starts for a give-up, which a read that waits never gets
        db.set_route_unrepaid(5);
        let started = db.copy_builds_started();
        let r = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(r.engine, Engine::DuckDb, "round {round}: {}", r.reason);
        same(AGG, &sqlite_rows(&db), &r.rows);
        assert_eq!(db.copy_builds_started(), started + 1, "round {round}");
        assert!(capture_objects(&db) > 0);
    }
    // the rebuild was used, so the next one costs its price once: reads that save a little pay for it in a few
    db.execute(half, &[]).unwrap();
    db.set_route_observing(false);
    db.set_route_observed(AGG, None, None);
    let (_, paid) = until_build_starts(&db, AGG);
    assert!((2..=5).contains(&paid), "{paid} reads paid for the rebuild");
    let _ = std::fs::remove_dir_all(dir);
}

// The rebuild takes SQLite's write lock for a moment. A thread that holds it may itself wait for the read, so the read
// stops waiting after a while and SQLite answers (#748).
#[test]
fn a_read_does_not_wait_for_ever_for_a_rebuild_that_cannot_get_the_write_lock() {
    let (db, dir) = sized("paid-blocked", 100_000);
    db.query_routed(AGG, &[]).unwrap();
    // with no capture, the build must first set it up, which is a write
    db.give_up_copy_capture().unwrap();
    db.set_route_observed(AGG, Some(60e9), None);
    assert_eq!(db.route_observed(AGG).0, Some(60e9));
    let reader = db.clone();
    db.transaction(|tx| {
        tx.execute("INSERT INTO scratch (x) VALUES (1)", &[])?;
        let r = std::thread::spawn(move || reader.query_routed(AGG, &[]).unwrap())
            .join()
            .expect("the read ends while the write lock is held");
        assert_eq!(r.engine, Engine::Sqlite, "{}", r.reason);
        assert!(
            r.reason.contains("takes longer than predicted"),
            "{}",
            r.reason
        );
        Ok(())
    })
    .unwrap();
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let got = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &got.rows);
    let _ = std::fs::remove_dir_all(dir);
}

// The capture is given up after three starts that no read repaid (#783): the next start drops the triggers and the log
// instead of refreshing the copy, so that a write runs no trigger. A handle that held the copy open as ready never
// answers from it again, and a workload with many reads sets the copy up again.
#[test]
fn the_capture_is_given_up_after_unused_refreshes_and_set_up_again_by_many_reads() {
    let (db, dir) = sized("give-up", 600_000);
    let other = Database::open(dir.join("a.db")).unwrap();
    for d in [&db, &other] {
        d.set_route_observing(false);
    }
    // the other handle holds the copy open and has answered from it
    assert_eq!(other.query_routed(AGG, &[]).unwrap().engine, Engine::DuckDb);
    assert!(capture_objects(&db) > 0);
    // few enough changes that the log still serves a catch-up (with more, the log goes at the first read, #748)
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 60000", &[])
        .unwrap();
    // three starts have gone unused: the next one gives up
    db.set_route_unrepaid(3);
    let mut reads = 0;
    while db.copy_builds_started() == 0 {
        assert!(reads < 12, "no start after {reads} reads");
        let r = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(r.engine, Engine::Sqlite, "{}", r.reason);
        same(AGG, &sqlite_rows(&db), &r.rows);
        reads += 1;
    }
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(capture_objects(&db), 0, "the triggers and the log are gone");
    assert!(!dir.join("a.db-duckdb").exists(), "so is the copy's file");
    // writes run no trigger, from either handle, and neither answers from the old copy
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 100000", &[])
        .unwrap();
    other
        .execute("DELETE FROM big WHERE id > 599000", &[])
        .unwrap();
    assert_eq!(capture_objects(&other), 0);
    for d in [&db, &other] {
        let r = d.query_routed(AGG, &[]).unwrap();
        assert_eq!(r.engine, Engine::Sqlite, "{}", r.reason);
        same(AGG, &sqlite_rows(d), &r.rows);
    }
    // many reads missed the savings: the copy is built and the capture set up again, and answers as SQLite does
    let got = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &got.rows);
    assert!(capture_objects(&db) > 0);
    // a forced read from the other handle, after more writes, is right too
    db.execute("DELETE FROM big WHERE id BETWEEN 1 AND 50", &[])
        .unwrap();
    let forced = other.query_on(AGG, &[], Engine::DuckDb).unwrap();
    assert_eq!(forced.engine, Engine::DuckDb, "{}", forced.reason);
    same(AGG, &sqlite_rows(&other), &forced.rows);
    let _ = std::fs::remove_dir_all(dir);
}

/// #823: a catch-up that fails on a value of the data (text in an INTEGER column) wrote a new token to SQLite and
/// failed again at every read. It is remembered at the position of the log, as a failed build is at the schema
/// version: no read tries it again until the table changes.
#[test]
fn a_catch_up_that_failed_on_a_value_is_not_tried_again_until_the_table_changes() {
    let (db, dir) = sized("catchup-value", 600_000);
    let fresh = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(fresh.engine, Engine::DuckDb, "{}", fresh.reason);
    let token = |db: &Database| {
        db.query(
            "SELECT v FROM humemdb_analytics_state WHERE k = 'token'",
            &[],
        )
        .unwrap()
        .to_values()[0][0]
            .clone()
    };
    let before = token(&db);
    // the copy cannot hold text in an INTEGER column
    db.execute("UPDATE big SET grp = 'x' WHERE id = 5", &[])
        .unwrap();
    let first = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(first.engine, Engine::Sqlite, "{}", first.reason);
    let tried = token(&db);
    assert_ne!(
        tried, before,
        "the first read did not try the catch-up: the case does not test what it says"
    );
    for _ in 0..3 {
        let again = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(again.engine, Engine::Sqlite, "{}", again.reason);
        same(AGG, &sqlite_rows(&db), &again.rows);
    }
    assert_eq!(
        token(&db),
        tried,
        "a read tried the failed catch-up again and wrote a token"
    );
    // a write to another row is another try; that failure is remembered in place of the older one
    db.execute("UPDATE big SET amount = 0 WHERE id = 6", &[])
        .unwrap();
    db.query_routed(AGG, &[]).unwrap();
    let second = token(&db);
    assert_ne!(second, tried, "the write did not make the read try again");
    for _ in 0..3 {
        let again = db.query_routed(AGG, &[]).unwrap();
        assert_eq!(again.engine, Engine::Sqlite, "{}", again.reason);
    }
    assert_eq!(
        token(&db),
        second,
        "after another write, a read tried the failed catch-up again and wrote a token"
    );
    // the value fixed: the table changed, and the copy is tried again
    db.execute("UPDATE big SET grp = 1 WHERE id = 5", &[])
        .unwrap();
    let after = until_duckdb(&db, AGG);
    same(AGG, &sqlite_rows(&db), &after.rows);
    let _ = std::fs::remove_dir_all(dir);
}

// ---- the copy that reads use is kept current in the background (#941) ----

fn idle(db: &Database) {
    while db.copy_is_building() {
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}

/// `rows` new rows in `big` by one statement, then the end of the background work that the write started.
fn append(db: &Database, rows: u64) {
    db.execute(
        &format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {rows}) \
             INSERT INTO big (grp, amount) SELECT x % 7, x * 0.25 FROM c"
        ),
        &[],
    )
    .unwrap();
    idle(db);
}

/// A copy that a routed read has used, with a background catch-up after every `every` changed rows.
fn read_once(name: &str, every: u64) -> (Database, PathBuf) {
    let (db, dir) = sized(name, 60_000);
    db.set_route_observing(false);
    db.set_copy_keep_every(every);
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    (db, dir)
}

#[test]
fn a_copy_that_reads_use_is_caught_up_as_the_writes_come() {
    let (db, dir) = read_once("keep-up", 500);
    let start = db.copy_work();
    // 22 writes of 100 rows, through every way of writing: a catch-up after every fifth
    for i in 0..22 {
        match i % 3 {
            0 => append(&db, 100),
            1 => db
                .transaction(|tx| {
                    tx.execute("UPDATE big SET amount = amount + 1 WHERE id <= 100", &[])
                })
                .map(|_| idle(&db))
                .unwrap(),
            _ => {
                let tx = db.begin().unwrap();
                tx.execute(
                    "DELETE FROM big WHERE id IN (SELECT id FROM big ORDER BY id DESC LIMIT 100)",
                    &[],
                )
                .unwrap();
                tx.commit().unwrap();
                idle(&db);
            }
        }
    }
    let kept = db.copy_work();
    assert_eq!(kept.background_catch_ups - start.background_catch_ups, 4);
    assert_eq!(kept.background_changes - start.background_changes, 2000);
    assert_eq!(db.copy_builds_started(), 0, "a catch-up is not a build");
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    same(AGG, &sqlite_rows(&db), &got.rows);
    // the read applied only what came after the last catch-up
    assert_eq!(db.copy_work().read_changes - start.read_changes, 200);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_copy_that_no_read_uses_is_not_caught_up() {
    // the copy is built by a forced read: no routed read has used it
    let (db, dir) = sized("keep-up-unread", 60_000);
    db.set_copy_keep_every(100);
    for _ in 0..10 {
        append(&db, 500);
    }
    let w = db.copy_work();
    assert_eq!((w.background_catch_ups, w.background_changes), (0, 0));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn one_read_pays_for_a_bounded_number_of_background_catch_ups() {
    let (db, dir) = read_once("keep-up-bounded", 100);
    for _ in 0..80 {
        append(&db, 100);
    }
    assert_eq!(db.copy_work().background_catch_ups, 64);
    // the next read that the copy answers pays for more
    let got = db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    same(AGG, &sqlite_rows(&db), &got.rows);
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    append(&db, 100);
    assert_eq!(db.copy_work().background_catch_ups, 65);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_large_backlog_is_left_to_the_read_that_needs_it() {
    // 5000 changes are more than 20 times the 100 after which a background catch-up starts
    let (db, dir) = read_once("keep-up-large", 100);
    append(&db, 5000);
    append(&db, 100);
    let w = db.copy_work();
    assert_eq!((w.background_catch_ups, w.background_changes), (0, 0));
    let got = db.query_routed(AGG, &[]).unwrap();
    same(AGG, &sqlite_rows(&db), &got.rows);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_row_that_another_program_replaced_is_found_after_a_background_catch_up() {
    let dir = scratch("keep-up-replace");
    let file = dir.join("a.db");
    let db = Database::open(&file).unwrap();
    db.set_route_observing(false);
    db.set_copy_keep_every(100);
    db.execute_batch(
        "CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL, u INTEGER UNIQUE)",
    )
    .unwrap();
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 60000) \
         INSERT INTO big (grp, amount, u) SELECT x % 7, x * 0.5, x FROM c",
        &[],
    )
    .unwrap();
    db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    // with `recursive_triggers` off, the row that the REPLACE removes is in no log entry
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute("INSERT OR REPLACE INTO big VALUES (100000, 1, 1.0, 5)", [])
        .unwrap();
    for i in 0..100 {
        db.execute(
            "INSERT INTO big (grp, amount, u) VALUES (2, 1.0, ?)",
            &[Value::Integer(200_000 + i)],
        )
        .unwrap();
    }
    idle(&db);
    assert!(db.copy_work().background_catch_ups > 0);
    // the background catch-up counted, found the copy wrong, and the read does not answer from it
    let got = db.query_routed(AGG, &[]).unwrap();
    same(AGG, &sqlite_rows(&db), &got.rows);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_catch_up_that_failed_on_a_value_does_not_end_the_background_ones() {
    let (db, dir) = read_once("keep-up-after-failure", 500);
    // a text in an INTEGER column: the copy cannot hold it, and the catch-up of the next read fails
    db.execute("UPDATE big SET grp = 'x' WHERE id = 1", &[])
        .unwrap();
    let failed = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(failed.engine, Engine::Sqlite, "{}", failed.reason);
    db.execute("UPDATE big SET grp = 1 WHERE id = 1", &[])
        .unwrap();
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    let before = db.copy_work().background_catch_ups;
    for _ in 0..12 {
        append(&db, 100);
    }
    assert!(db.copy_work().background_catch_ups > before);
    let _ = std::fs::remove_dir_all(dir);
}

// `Options::duckdb` off (#984): no read gets a copy, forced or not, and nothing of one is left on the file.
#[test]
fn with_duckdb_off_every_read_runs_on_sqlite_and_no_copy_is_made() {
    let dir = scratch("duckdb-off");
    let file = dir.join("off.db");
    let db = Database::open_with(&file, humemdb::Options::default().with_duckdb(false)).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    fill(&db, &mut Lcg(984), 300);
    for sql in ELIGIBLE {
        let want = db.query_on(sql, &[], Engine::Sqlite).unwrap().rows;
        assert_eq!(db.query(sql, &[]).unwrap(), want, "{sql}");
        let forced = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(forced.engine, Engine::Sqlite, "{sql}");
        assert!(forced.reason.contains("DuckDB is off"), "{}", forced.reason);
        assert_eq!(forced.rows, want, "{sql}");
    }
    let cypher = "MATCH (m:memories) RETURN m.agent AS agent, count(*) AS c ORDER BY agent";
    let forced = db.cypher_on(cypher, &[], Engine::DuckDb).unwrap();
    assert_eq!(forced.engine, Engine::Sqlite);
    assert!(forced.reason.contains("DuckDB is off"), "{}", forced.reason);
    assert_eq!(forced.rows, db.cypher(cypher, &[]).unwrap());
    let refused = db.analytical_internal("SELECT 1", &[]).unwrap_err();
    assert!(refused.to_string().contains("DuckDB is off"), "{refused}");
    assert_eq!(capture_objects(&db), 0);
    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.contains("duckdb"))
        .collect();
    assert_eq!(names, Vec::<String>::new());
}

// The copy of an earlier handle, or of one that is open now, is never taken as fresh after a handle with DuckDB off
// has dropped its capture and written (#984).
#[test]
fn a_copy_whose_capture_an_open_with_duckdb_off_dropped_is_built_anew() {
    let dir = scratch("duckdb-off-copy");
    let file = dir.join("g.db");
    let off =
        || Database::open_with(&file, humemdb::Options::default().with_duckdb(false)).unwrap();
    let sql = "SELECT count(*), sum(n) FROM codes";
    let answers = |db: &Database, engine| {
        let routed = db.query_on(sql, &[], engine).unwrap();
        assert_eq!(routed.engine, engine, "{}", routed.reason);
        routed.rows
    };
    let insert = "INSERT INTO codes VALUES ('new', 100)";

    let on = Database::open(&file).unwrap();
    on.execute_batch(SCHEMA).unwrap();
    let before = answers(&on, Engine::DuckDb);
    assert!(capture_objects(&on) > 0);

    // while the handle with the copy is open
    let other = off();
    assert_eq!(
        capture_objects(&other),
        0,
        "the triggers and the log are gone"
    );
    other.execute(insert, &[]).unwrap();
    let want = answers(&on, Engine::Sqlite);
    assert_ne!(want, before);
    assert_eq!(on.query(sql, &[]).unwrap(), want);
    assert_eq!(answers(&on, Engine::DuckDb), want);
    drop((on, other));

    // after it was closed
    let other = off();
    assert_eq!(capture_objects(&other), 0);
    other.execute(insert, &[]).unwrap();
    assert_eq!(capture_objects(&other), 0);
    assert!(
        dir.join("g.db-duckdb").exists(),
        "DuckDB was not started to remove it"
    );
    drop(other);
    let on = Database::open(&file).unwrap();
    let want = answers(&on, Engine::Sqlite);
    assert_eq!(answers(&on, Engine::DuckDb), want);
}

#[test]
fn a_routed_read_does_not_wait_for_a_block_that_a_background_catch_up_met() {
    let (db, dir) = read_once("keep-up-block", 500);
    // the write starts a background catch-up, and the block takes the writer before it can write its token
    let probe = db.copy_build_probe();
    probe.hold_at_catch_up();
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 600", &[])
        .unwrap();
    probe.wait_parked();
    let block = db.begin().unwrap();
    block
        .execute("UPDATE big SET amount = amount + 1 WHERE id = 1", &[])
        .unwrap();
    probe.release();
    std::thread::scope(|s| {
        s.spawn(|| {
            let asked = std::time::Instant::now();
            let got = db.query_routed(AGG, &[]).unwrap();
            let took = asked.elapsed();
            assert!(
                took < std::time::Duration::from_secs(3),
                "{took:?}: {}",
                got.reason
            );
        });
    });
    block.commit().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_background_catch_up_that_could_not_write_is_tried_again_after_a_pause() {
    let (db, dir) = read_once("keep-up-busy", 500);
    let start = db.copy_work().background_catch_ups;
    let probe = db.copy_build_probe();
    probe.hold_at_catch_up();
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 600", &[])
        .unwrap();
    probe.wait_parked();
    let block = db.begin().unwrap();
    block
        .execute("UPDATE big SET amount = amount + 1 WHERE id = 1", &[])
        .unwrap();
    probe.release();
    // it gives up while the block holds the writer
    idle(&db);
    block.commit().unwrap();
    assert_eq!(db.copy_work().background_catch_ups, start);
    // writes right after it start none
    for _ in 0..3 {
        db.execute("UPDATE big SET amount = amount + 1 WHERE id = 1", &[])
            .unwrap();
        assert!(!db.copy_is_building());
    }
    std::thread::sleep(std::time::Duration::from_millis(1100));
    db.execute("UPDATE big SET amount = amount + 1 WHERE id = 1", &[])
        .unwrap();
    idle(&db);
    assert_eq!(db.copy_work().background_catch_ups, start + 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn rows_that_were_rolled_back_start_no_background_catch_up() {
    let (db, dir) = read_once("keep-up-rolled-back", 500);
    let start = db.copy_work().background_catch_ups;
    let block = db.begin().unwrap();
    block
        .execute("UPDATE big SET amount = amount + 1 WHERE id <= 600", &[])
        .unwrap();
    block.rollback().unwrap();
    append(&db, 1);
    assert_eq!(db.copy_work().background_catch_ups, start);
    // and what is really there still counts in full
    append(&db, 600);
    assert_eq!(db.copy_work().background_catch_ups, start + 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_background_catch_up_takes_the_row_counts_for_the_next_read() {
    let dir = scratch("keep-up-counts");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.set_route_observing(false);
    db.set_copy_keep_every(100);
    db.execute_batch(
        "CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL, u INTEGER UNIQUE)",
    )
    .unwrap();
    db.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 60000) \
         INSERT INTO big (grp, amount, u) SELECT x % 7, x * 0.5, x FROM c",
        &[],
    )
    .unwrap();
    db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    let first = db.copy_count_checks();
    db.execute(
        "INSERT INTO big (grp, amount) SELECT grp, amount FROM big LIMIT 200",
        &[],
    )
    .unwrap();
    idle(&db);
    let kept = db.copy_count_checks();
    assert!(kept > first, "{first} and {kept}");
    let got = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    assert_eq!(db.copy_count_checks(), kept);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_trim_of_a_background_catch_up_holds_no_read_back_and_waits_shortly() {
    let (db, dir) = read_once("keep-up-trim", 500);
    let logged = || {
        let n = db
            .query_on(
                "SELECT count(*) FROM humemdb_analytics_log",
                &[],
                Engine::Sqlite,
            )
            .unwrap()
            .rows
            .to_values();
        match n[0][0] {
            Value::Integer(n) => n,
            ref other => panic!("{other:?}"),
        }
    };
    let probe = db.copy_build_probe();
    probe.hold_at_trim();
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 600", &[])
        .unwrap();
    probe.wait_parked();
    // the copy is fresh, and the thread has the trim still to do
    let block = db.begin().unwrap();
    block
        .execute("UPDATE big SET amount = amount + 1 WHERE id = 1", &[])
        .unwrap();
    // no read waits for the trim, or for the writer that the block holds, whether the thread is at it or not
    let timed_read = || {
        std::thread::scope(|s| {
            s.spawn(|| {
                let asked = std::time::Instant::now();
                let got = db.query_routed(AGG, &[]).unwrap();
                let took = asked.elapsed();
                assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
                assert!(took < std::time::Duration::from_secs(2), "{took:?}");
            });
        });
    };
    timed_read();
    probe.release();
    timed_read();
    // far longer than the trim waits for the writer, far shorter than the busy timeout: it is left to the next one
    std::thread::sleep(std::time::Duration::from_millis(600));
    block.commit().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert!(logged() > 500, "{}", logged());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_close_waits_for_the_thread_that_is_still_trimming() {
    let (db, dir) = read_once("keep-up-close", 500);
    let probe = db.copy_build_probe();
    probe.hold_at_trim();
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 600", &[])
        .unwrap();
    probe.wait_parked();
    // enough for another catch-up: the same thread is to take it, not a second one
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 600", &[])
        .unwrap();
    let closing = std::thread::spawn(move || drop(db));
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(!closing.is_finished(), "the close left a thread behind");
    probe.release();
    closing.join().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_block_that_outlives_the_database_closes_it_and_waits_for_the_thread() {
    let (db, dir) = read_once("keep-up-close-block", 500);
    let probe = db.copy_build_probe();
    probe.hold_at_trim();
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 600", &[])
        .unwrap();
    probe.wait_parked();
    let block = db.begin().unwrap();
    drop(db);
    let closing = std::thread::spawn(move || block.commit().unwrap());
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(!closing.is_finished(), "the close left a thread behind");
    probe.release();
    closing.join().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_forced_read_that_caught_the_copy_up_leaves_nothing_for_a_background_catch_up() {
    let (db, dir) = read_once("keep-up-forced", u64::MAX);
    append(&db, 1000);
    let forced = db.query_on(AGG, &[], Engine::DuckDb).unwrap();
    assert_eq!(forced.engine, Engine::DuckDb, "{}", forced.reason);
    db.set_copy_keep_every(500);
    let start = db.copy_work().background_catch_ups;
    append(&db, 1);
    assert_eq!(db.copy_work().background_catch_ups, start);
    let _ = std::fs::remove_dir_all(dir);
}

// Plain reads of a whole table have nothing to filter, group, or sort: they start no copy and add nothing to what pays
// for one, however often they run. A copy that other reads paid for serves those that leave a column out, but they do not
// catch it up. A read of every column stays on SQLite, which is faster at it (#985).
#[test]
fn a_plain_read_of_a_table_starts_and_pays_for_no_work_on_the_copy() {
    let (db, dir) = unbuilt("plain-read", 200_000);
    db.set_route_observing(false);
    let plain = [
        "SELECT * FROM big",
        "SELECT grp, amount AS a FROM big",
        "SELECT big.*, big.id FROM main.big",
    ];
    let read = |sql: &str| {
        let got = db.query_routed(sql, &[]).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}: {}", got.reason);
        assert_eq!(got.rows.to_values().len(), 200_000, "{sql}");
    };
    for _ in 0..10 {
        plain.iter().for_each(|sql| read(sql));
    }
    assert_eq!(db.copy_builds_started(), 0);
    assert!(!dir.join("u.db-duckdb").exists());
    // an aggregate still pays for the copy, and the plain reads before it paid no part of the price
    let (_, paid) = until_build_starts(&db, AGG);
    let (fresh, other) = unbuilt("plain-read-control", 200_000);
    assert_eq!(paid, until_build_starts(&fresh, AGG).1);
    until_duckdb(&db, AGG);
    // the copy that the aggregate paid for serves a plain read of some columns, and none of all of them, also when SQLite
    // was slow at it
    let served = db.query_routed(plain[1], &[]).unwrap();
    assert_eq!(served.engine, Engine::DuckDb, "{}", served.reason);
    let columns = db.query("SELECT * FROM big LIMIT 1", &[]).unwrap();
    let every = format!("SELECT {} FROM big", columns.columns.join(", "));
    for sql in [plain[0], plain[2], &every] {
        read(sql);
        db.set_route_observed(sql, Some(5e9), None);
        read(sql);
    }
    // with changes waiting, a plain read leaves the copy as it is
    db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 1000", &[])
        .unwrap();
    for _ in 0..10 {
        plain.iter().for_each(|sql| read(sql));
    }
    assert_eq!(db.copy_builds_started(), 1);
    drop(fresh);
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(other);
}

/// `Rows::engine`, what the Python package's `engine` reads, is the engine that answered, not the one
/// that was tried (#1045).
#[test]
fn rows_say_which_engine_answered() {
    let (db, dir) = sized("rows-engine", 200_000);
    // SQL through `query`, routed and not
    assert_eq!(db.query(AGG, &[]).unwrap().engine(), "duckdb");
    let point = "SELECT amount FROM big WHERE id = ?";
    let got = db.query(point, &[Value::Integer(7)]).unwrap();
    assert_eq!(got.engine(), "sqlite");
    let write = db.query("INSERT INTO scratch (x) VALUES (?)", &[Value::Integer(1)]);
    assert_eq!(write.unwrap().engine(), "sqlite");
    db.transaction(|t| {
        assert_eq!(t.query(AGG, &[])?.engine(), "sqlite");
        Ok(())
    })
    .unwrap();

    // Cypher, routed and not
    let grouped = "MATCH (b:big) WHERE b.id > $from RETURN b.grp AS g, count(*) AS n ORDER BY g";
    let from = [("from", Value::Integer(0))];
    db.cypher_on(grouped, &from, Engine::DuckDb).unwrap();
    assert_eq!(db.cypher(grouped, &from).unwrap().engine(), "duckdb");
    let one = "MATCH (b:big {id: 7}) RETURN b.amount AS a";
    assert_eq!(db.cypher(one, &[]).unwrap().engine(), "sqlite");

    // tried on the copy and answered by SQLite: the copy's text with U+0001 is not what a Cypher
    // result reads
    db.execute_batch("ALTER TABLE big ADD COLUMN tag TEXT; UPDATE big SET tag = char(1) || 'x'")
        .unwrap();
    let tags = "MATCH (b:big) RETURN b.tag AS t, count(*) AS n";
    let got = db.cypher_on(tags, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
    assert!(got.reason.contains("read differently"), "{}", got.reason);
    assert_eq!(got.rows.engine(), "sqlite");
    assert_eq!(db.cypher(tags, &[]).unwrap().engine(), "sqlite");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn filter_may_use_the_copy_only_where_its_rows_are_sqlites() {
    let dir = scratch("filter");
    let db = Database::open(dir.join("f.db")).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    fill(&db, &mut Lcg(9), 60);
    let sql = "SELECT agent, count(*) FILTER (WHERE hits > 2), sum(hits) FILTER (WHERE kind = 'plan'), \
               avg(importance) FILTER (WHERE kind IS NULL) FROM memories GROUP BY agent ORDER BY agent";
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
    same(sql, &db.query(sql, &[]).unwrap(), &got.rows);
    for (sql, why) in [
        // SQLite reads a text by the number it starts with, DuckDB casts it to BOOLEAN
        (
            "SELECT count(*) FILTER (WHERE kind) FROM memories",
            "used as a condition",
        ),
        (
            "SELECT count(*) FILTER (WHERE hits > (SELECT min(score) FROM notes)) FROM memories",
            "a subquery inside `FILTER`",
        ),
        (
            "SELECT sum(CASE WHEN hits > 1 THEN importance ELSE 0 END) FILTER (WHERE id > 3) FROM memories",
            "with `FILTER`",
        ),
    ] {
        stays_on_sqlite(&db, sql, &[], why);
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// One tie among 5,000 rows is found wherever it is, also beside the edges of the 2,048 rows that DuckDB takes at a time,
/// and only the partition that has it gives up.
#[test]
fn a_window_finds_a_single_tie_in_a_large_partition() {
    let dir = scratch("window-tie");
    let db = Database::open(dir.join("w.db")).unwrap();
    let ties = [2, 1000, 2047, 2048, 2049, 4096, 4097, 5000];
    db.execute_batch("CREATE TABLE w (id INTEGER PRIMARY KEY, g INTEGER, o INTEGER, v REAL)")
        .unwrap();
    // partition 0 has no tie; in each of the others the row at one place has the key of the row before it
    for (g, at) in [0].iter().chain(&ties).enumerate() {
        db.execute(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 5000)
             INSERT INTO w (g, o, v) SELECT ?1, x - (x = ?2), x * 0.1 FROM c ORDER BY x * 7919 % 5003",
            &[Value::Integer(g as i64), Value::Integer(*at)],
        )
        .unwrap();
    }
    for call in [
        "row_number() OVER (PARTITION BY g ORDER BY o)",
        "lag(id) OVER (PARTITION BY g ORDER BY o)",
        "lead(id) OVER (PARTITION BY g ORDER BY o)",
        "lead(id) OVER (PARTITION BY g ORDER BY o DESC)",
        "lag(id, 2) OVER (PARTITION BY g ORDER BY o)",
        "sum(v) OVER (PARTITION BY g ORDER BY o ROWS UNBOUNDED PRECEDING)",
    ] {
        for g in 0..=ties.len() {
            let sql = format!("SELECT id, {call} FROM w WHERE g = {g} ORDER BY id");
            if g > 0 {
                stays_on_sqlite(&db, &sql, &[], "gave up");
                continue;
            }
            let want = db.query(&sql, &[]).unwrap();
            let got = db.query_on(&sql, &[], Engine::DuckDb).unwrap();
            assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
            same(&sql, &want, &got.rows);
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

const WINDOW_SCHEMA: &str = "
    CREATE TABLE w (id INTEGER PRIMARY KEY, g TEXT, k INTEGER, v REAL, n INTEGER, t TEXT, r REAL, s REAL);
    INSERT INTO w (g, k, v, n, t, r, s) VALUES ('a', 1, 0.1, 1, 'x', -1.0, 0.0), ('a', 2, 100.5, 2, 'y', 0.0, 1.0),
        ('a', NULL, 1.0, NULL, NULL, 1.0, 2.0), ('b', 1, -100.25, 3, 'X', 2.0, 3.0), ('b', 3, 0.2, 4, 'z', NULL, 1.0),
        (NULL, 1, 0.3, 5, 'w', 3.0, 1.0);
    CREATE TABLE tied (g INTEGER, o INTEGER, name TEXT);
    INSERT INTO tied VALUES (1, 1, 'p'), (1, 1, 'q'), (1, 2, 'r'), (2, 1, 's');
";

#[test]
fn window_functions_use_the_copy_where_their_answer_is_sqlites() {
    let dir = scratch("window");
    let db = Database::open(dir.join("w.db")).unwrap();
    db.execute_batch(WINDOW_SCHEMA).unwrap();
    for sql in [
        "SELECT id, row_number() OVER (PARTITION BY g ORDER BY k DESC, id) FROM w ORDER BY id",
        // NULL is below every value in both directions
        "SELECT id, rank() OVER (ORDER BY k), dense_rank() OVER (ORDER BY k DESC) FROM w ORDER BY id",
        "SELECT id, lag(v) OVER (PARTITION BY g ORDER BY id), lead(n, 2, 0) OVER (PARTITION BY g ORDER BY id) FROM w ORDER BY id",
        "SELECT id, lead(v) OVER (PARTITION BY g ORDER BY id DESC), lag(n, 0) OVER (ORDER BY id) FROM w ORDER BY id",
        "SELECT id, sum(v) OVER (PARTITION BY g ORDER BY k), avg(v) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) FROM w ORDER BY id",
        "SELECT id, sum(n) OVER (), min(t) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM w ORDER BY id",
        "SELECT id, count(*) FILTER (WHERE n > 1) OVER (PARTITION BY g), round(max(v) OVER (PARTITION BY g), 2) FROM w ORDER BY id",
        "SELECT g, sum(sum(v)) OVER (ORDER BY g), sum(count(*)) OVER (), rank() OVER (ORDER BY count(*) DESC) FROM w GROUP BY g ORDER BY g",
        "SELECT g, id FROM (SELECT g, id, row_number() OVER (PARTITION BY g ORDER BY k DESC, id) AS rn FROM w) q WHERE rn = 1 ORDER BY g",
        // ties in another partition than the ones that are read
        "SELECT name, row_number() OVER (PARTITION BY g ORDER BY o) FROM tied WHERE g = 2",
    ] {
        let want = db.query(sql, &[]).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
        same(sql, &want, &got.rows);
        // the router can size SQLite's plan of it, so it may also choose the copy by itself
        let reason = db.query_routed(sql, &[]).unwrap().reason;
        assert!(!reason.contains("cannot size"), "{sql}: {reason}");
    }
    // which of two tied rows comes first is the engine's choice, also where a `WHERE` drops both of them
    for sql in [
        "SELECT name, row_number() OVER (PARTITION BY g ORDER BY o) FROM tied ORDER BY name",
        "SELECT name, p FROM (SELECT name, lag(name) OVER (PARTITION BY g ORDER BY o) AS p FROM tied) q WHERE name = 'r'",
        "SELECT name, p FROM (SELECT name, lead(name) OVER (PARTITION BY g ORDER BY o DESC) AS p FROM tied) q WHERE name = 'r'",
        "SELECT name, p FROM (SELECT name, lag(name, 2) OVER (PARTITION BY g ORDER BY o) AS p FROM tied) q WHERE name = 'r'",
        "SELECT name, count(*) OVER (ORDER BY o ROWS UNBOUNDED PRECEDING) FROM tied ORDER BY name",
    ] {
        stays_on_sqlite(&db, sql, &[], "gave up: rows tie");
    }
    for (sql, why) in [
        (
            "SELECT sum(v) OVER (ORDER BY id ROWS 2 PRECEDING) FROM w",
            "does not start at UNBOUNDED PRECEDING",
        ),
        (
            "SELECT count(*) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM w",
            "does not start at UNBOUNDED PRECEDING",
        ),
        (
            "SELECT sum(v) OVER (ORDER BY k GROUPS UNBOUNDED PRECEDING) FROM w",
            "GROUPS",
        ),
        (
            "SELECT sum(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM w",
            "EXCLUDE",
        ),
        ("SELECT row_number() OVER () FROM w", "without ORDER BY"),
        (
            "SELECT lag(v) OVER (PARTITION BY g) FROM w",
            "without ORDER BY",
        ),
        (
            "SELECT count(*) OVER (ROWS UNBOUNDED PRECEDING) FROM w",
            "without ORDER BY",
        ),
        (
            "SELECT lag(v, 1, 0) OVER (ORDER BY id) FROM w",
            "another type",
        ),
        (
            "SELECT lag(n, 1, k) OVER (ORDER BY id) FROM w",
            "not written",
        ),
        (
            "SELECT lag(n, k) OVER (ORDER BY id) FROM w",
            "not a written integer",
        ),
        (
            "SELECT ntile(2) OVER (ORDER BY id) FROM w",
            "not on the list",
        ),
        (
            "SELECT first_value(v) OVER (ORDER BY id) FROM w",
            "not on the list",
        ),
        (
            "SELECT last_value(v) OVER (ORDER BY id) FROM w",
            "not on the list",
        ),
        (
            "SELECT percent_rank() OVER (ORDER BY id) FROM w",
            "not on the list",
        ),
        (
            "SELECT group_concat(t) OVER (ORDER BY id) FROM w",
            "not on the list",
        ),
        (
            "SELECT total(v) OVER (ORDER BY id) FROM w",
            "not on the list",
        ),
        (
            "SELECT sum(t) OVER () FROM w",
            "not known to be an INTEGER or a REAL",
        ),
        (
            "SELECT sum(coalesce(v, 0)) OVER () FROM w",
            "different types",
        ),
        (
            "SELECT rank() OVER (ORDER BY t COLLATE NOCASE) FROM w",
            "COLLATE",
        ),
        (
            "SELECT rank() OVER (ORDER BY 1) FROM w",
            "a constant inside OVER",
        ),
        ("SELECT rank() OVER (ORDER BY -1) FROM w", "signed number"),
        (
            "SELECT rank() OVER x FROM w WINDOW x AS (ORDER BY id)",
            "WINDOW",
        ),
        (
            "SELECT g, rank() OVER (ORDER BY sum(n)) FROM w GROUP BY g",
            "a sum of integers inside OVER",
        ),
        (
            "SELECT id, row_number() OVER (ORDER BY id) FROM w LIMIT 3",
            "`LIMIT` without ORDER BY",
        ),
        (
            "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY id) FROM w) q LIMIT 3",
            "`LIMIT` without ORDER BY",
        ),
        (
            "SELECT count(*), row_number() OVER (ORDER BY id) FROM w",
            "neither grouped nor inside an aggregate",
        ),
    ] {
        stays_on_sqlite(&db, sql, &[], why);
    }
    // -0.0 and 0.0, which the copy could hold apart where SQLite has one value
    for sql in [
        "SELECT id, count(*) OVER (PARTITION BY r * s), rank() OVER (ORDER BY r * s) FROM w ORDER BY id",
        "SELECT r * s, count(*) FROM w WHERE r * s <> 0 GROUP BY r * s ORDER BY 1",
    ] {
        let want = db.query(sql, &[]).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
        same(sql, &want, &got.rows);
    }
    // SQLite raises when a running sum of integers overflows
    db.execute_batch("UPDATE w SET n = 9223372036854775807 WHERE id < 3")
        .unwrap();
    let sql = "SELECT sum(n) OVER (ORDER BY id) FROM w";
    assert!(db.query(sql, &[]).is_err());
    assert!(db.query_on(sql, &[], Engine::DuckDb).is_err());
    let _ = std::fs::remove_dir_all(dir);
}

fn copy_answers(db: &Database, cases: &[(&str, &[Value])]) {
    for (sql, params) in cases {
        let want = db.query_on(sql, params, Engine::Sqlite).unwrap();
        let got = db.query_on(sql, params, Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
        same(sql, &want.rows, &got.rows);
    }
}

fn with_and_compound_database(tag: &str) -> (Database, PathBuf) {
    let dir = scratch(tag);
    let db = Database::open(dir.join("w.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE m (id INTEGER PRIMARY KEY, agent TEXT, n INTEGER, r REAL); \
         INSERT INTO m VALUES (1, 'a', 3, 0.5), (2, 'b', 1, -0.0), (3, 'a', NULL, 0.0), (4, NULL, 1, 1.0); \
         CREATE TABLE o (id INTEGER PRIMARY KEY, agent TEXT, n INTEGER); \
         INSERT INTO o VALUES (1, 'B', 1), (2, 'a', 9), (3, NULL, NULL);",
    )
    .unwrap();
    (db, dir)
}

/// Tables of `WITH` (#857): each name means what it means in SQLite, a table of the schema or an alias of its name
/// included, and the parameters keep their places.
#[test]
fn reads_with_tables_of_with_answer_on_the_copy() {
    let (db, dir) = with_and_compound_database("with");
    let one = [Value::Integer(1)];
    let three = [Value::Integer(1), Value::Integer(2), Value::Integer(10)];
    copy_answers(
        &db,
        &[
            (
                "WITH c AS (SELECT agent, count(*) AS n FROM m GROUP BY agent) SELECT * FROM c ORDER BY 1",
                &[],
            ),
            // the name of a table of the schema, read inside as the table and outside as the table of `WITH`
            (
                "WITH m AS (SELECT * FROM o) SELECT id, agent FROM m ORDER BY id",
                &[],
            ),
            (
                "WITH o AS (SELECT * FROM main.o WHERE id > 1) SELECT o.id FROM o ORDER BY 1",
                &[],
            ),
            (
                "WITH c AS (SELECT id FROM m) SELECT * FROM (WITH m AS (SELECT 9 AS i) SELECT c.id, m.i FROM c, m) ORDER BY 1",
                &[],
            ),
            // one reading another, read twice, with column names, with a hint
            (
                "WITH a(k, v) AS MATERIALIZED (SELECT agent, n FROM m), b AS NOT MATERIALIZED (SELECT k, count(v) AS c FROM a GROUP BY k) \
              SELECT x.k, y.c, (SELECT max(c) FROM b) FROM b AS x JOIN b AS y ON x.k = y.k ORDER BY 1",
                &[],
            ),
            (
                "WITH a AS (SELECT id FROM m WHERE id > ?) SELECT id + ? FROM a WHERE id < ? ORDER BY 1",
                &three,
            ),
            (
                "SELECT id, (WITH c AS (SELECT 7 AS x) SELECT x FROM c) FROM m ORDER BY 1",
                &[],
            ),
            (
                "SELECT id FROM m WHERE id > ? AND id IN (WITH c AS (SELECT id FROM o) SELECT id FROM c) ORDER BY 1",
                &one,
            ),
        ],
    );
    for (sql, why) in [
        (
            "WITH RECURSIVE c(x) AS (SELECT 1) SELECT x FROM c",
            "`WITH RECURSIVE`",
        ),
        (
            "WITH a AS (SELECT id FROM m), o AS (SELECT 1 AS id) SELECT id FROM a",
            "nothing reads",
        ),
        // SQLite reads the later `o` here, and DuckDB would read the table
        (
            "WITH a AS (SELECT id FROM o), o AS (SELECT 1 AS id) SELECT a.id FROM a, o ORDER BY 1",
            "a later one",
        ),
        (
            "SELECT id, (WITH c AS (SELECT m.id AS x) SELECT x FROM c) FROM m ORDER BY id",
            "no source declares",
        ),
        (
            "WITH c AS (SELECT m.id FROM m LEFT JOIN o ON o.id = m.id) SELECT id FROM m WHERE id IN (SELECT id FROM c)",
            "outer join in a subquery",
        ),
        (
            "WITH c AS (SELECT sum(n) AS s FROM m) SELECT s FROM c",
            "a sum of integers in a subquery",
        ),
    ] {
        stays_on_sqlite(&db, sql, &[], why);
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// Compound selects (#857): the columns have one type on both sides, rows are compared as SQLite compares them, and
/// the operators are read from left to right.
#[test]
fn compound_selects_answer_on_the_copy() {
    let (db, dir) = with_and_compound_database("compound");
    let params = [Value::Integer(1), Value::Integer(2), Value::Integer(3)];
    copy_answers(
        &db,
        &[
            (
                "SELECT agent FROM m UNION SELECT agent FROM o ORDER BY 1",
                &[],
            ),
            (
                "SELECT agent AS who, n FROM m UNION ALL SELECT agent, n FROM o ORDER BY who DESC, 2",
                &[],
            ),
            // an alias comes before the column of that name
            (
                "SELECT n AS k, id AS n FROM m UNION ALL SELECT id, n FROM o ORDER BY n, 1",
                &[],
            ),
            (
                "SELECT n AS k, n FROM m UNION ALL SELECT id, n FROM o ORDER BY k, 2",
                &[],
            ),
            // NULL equals NULL
            ("SELECT n FROM m INTERSECT SELECT n FROM o ORDER BY n", &[]),
            (
                "SELECT m.n AS v FROM m, o UNION SELECT m.n FROM m ORDER BY v",
                &[],
            ),
            (
                "SELECT n FROM m EXCEPT SELECT n FROM o ORDER BY n NULLS LAST",
                &[],
            ),
            // SQLite: ((1, 2) and then 2), where DuckDB without brackets would answer 1 and 2
            ("SELECT 1 UNION SELECT 2 INTERSECT SELECT 2", &[]),
            (
                "SELECT id FROM o UNION ALL SELECT id FROM m EXCEPT SELECT 2 INTERSECT SELECT id FROM m UNION SELECT 9 ORDER BY 1",
                &[],
            ),
            (
                "SELECT agent, count(*) AS c FROM m GROUP BY agent UNION ALL SELECT NULL, count(*) FROM m ORDER BY 2, 1 LIMIT 2",
                &[],
            ),
            (
                "SELECT id FROM m WHERE id > ? UNION SELECT id + ? FROM o ORDER BY 1 LIMIT ?",
                &params,
            ),
            (
                "WITH c AS (SELECT agent FROM m UNION SELECT agent FROM o) SELECT count(*), count(agent) FROM c",
                &[],
            ),
            (
                "SELECT count(*) FROM (SELECT n FROM m UNION SELECT n FROM o) AS u",
                &[],
            ),
        ],
    );
    for (sql, why) in [
        // `-0.0` equals `0.0`, and which of them stays follows from the order of SQLite's scan (#1407)
        (
            "SELECT r FROM m UNION SELECT r * -1 FROM m ORDER BY 1",
            "a zero of a REAL",
        ),
        ("SELECT n FROM m UNION SELECT r FROM m", "another type"),
        ("SELECT n FROM m UNION SELECT agent FROM m", "another type"),
        ("SELECT n FROM m UNION SELECT n = 1 FROM m", "another type"),
        (
            "SELECT n FROM m UNION SELECT n FROM o LIMIT 2",
            "`LIMIT` without ORDER BY",
        ),
        (
            "SELECT * FROM (SELECT n FROM m UNION SELECT n FROM o) LIMIT 2",
            "`LIMIT` without ORDER BY",
        ),
        (
            "WITH c AS (SELECT n FROM m UNION SELECT n FROM o) SELECT n FROM c LIMIT 2",
            "`LIMIT` without ORDER BY",
        ),
        (
            "SELECT n FROM m UNION SELECT n FROM o ORDER BY 1 LIMIT 2 OFFSET 1",
            "`OFFSET`",
        ),
        (
            "SELECT m.n FROM m UNION SELECT n FROM o ORDER BY m.n",
            "`ORDER BY` of a compound SELECT",
        ),
        (
            "SELECT n + 0 FROM m UNION SELECT n FROM o ORDER BY n + 0",
            "`ORDER BY` of a compound SELECT",
        ),
        (
            "SELECT sum(n) FROM m UNION SELECT sum(n) FROM o",
            "a sum of integers in a compound SELECT",
        ),
        (
            "SELECT id FROM m WHERE n IN (SELECT n FROM o UNION SELECT 1) ORDER BY 1",
            "in a subquery of an expression",
        ),
        (
            "WITH c AS (SELECT n FROM m UNION SELECT n FROM o) SELECT id FROM m WHERE EXISTS (SELECT 1 FROM c WHERE c.n = m.n)",
            "in a subquery of an expression",
        ),
        ("SELECT n FROM m UNION VALUES (1)", "`VALUES`"),
        // `o.n` is not found as `n` in the first part, so SQLite sorts by the `n` of the second, the other column
        (
            "SELECT o.n, o.id FROM m, o UNION SELECT id, n AS z FROM o ORDER BY n",
            "over a join",
        ),
        // SQLite sorts by `k`, the first column that holds `n`
        (
            "SELECT n AS k, n FROM m UNION ALL SELECT id, n FROM o ORDER BY n, 1, 2",
            "under another alias",
        ),
        (
            "SELECT (m.n) AS k, N FROM m UNION ALL SELECT id, n FROM o ORDER BY n LIMIT 1",
            "under another alias",
        ),
        (
            "SELECT n AS k, * FROM (SELECT n FROM m) UNION ALL SELECT id, n FROM o ORDER BY n",
            "under another alias",
        ),
    ] {
        stays_on_sqlite(&db, sql, &[], why);
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// DuckDB calls the second `id` of a subquery `id_1` (#1068): a name that this can give is not read from there, and
/// every other column still is.
#[test]
fn a_name_that_duckdb_may_give_to_another_column_stays_on_sqlite() {
    let (db, dir) = with_and_compound_database("renamed");
    copy_answers(
        &db,
        &[
            (
                "SELECT d.r FROM (SELECT m.id, o.id, m.r FROM m JOIN o ON o.id = m.id) AS d WHERE d.r <> 0 ORDER BY 1",
                &[],
            ),
            (
                "SELECT d.id_x, d.id2 FROM (SELECT 1 AS id, 2 AS id, 3 AS id_x, 4 AS id2) AS d",
                &[],
            ),
        ],
    );
    for sql in [
        "SELECT d.id_1 FROM (SELECT 1 AS id, 2 AS id, 3 AS id_1) AS d",
        "SELECT d.ID_1 FROM (SELECT 1 AS id, 2 AS Id, 3 AS Id_1) AS d",
        "SELECT d.id_2 FROM (SELECT 1 AS id, 2 AS id, 3 AS id, 4 AS id_2) AS d",
        "SELECT d.id_1_1 FROM (SELECT 1 AS id, 2 AS id, 3 AS id_1, 4 AS id_1_1) AS d",
    ] {
        stays_on_sqlite(&db, sql, &[], "DuckDB may give that name");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// `strftime` by month or day is the start of the text of a date (#857); its text is no number to `CAST`.
#[test]
fn strftime_by_month_answers_on_the_copy() {
    let dir = scratch("month");
    let db = Database::open(dir.join("m.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE d (at TEXT); INSERT INTO d VALUES ('1996-02-29'), ('1996-02-01 10:00'), (NULL);",
    )
    .unwrap();
    copy_answers(
        &db,
        &[(
            "SELECT strftime('%Y-%m', at) AS m, strftime('%Y-%m-%d', at), count(*) FROM d GROUP BY 1, 2 ORDER BY 1, 2",
            &[],
        )],
    );
    for (sql, why) in [
        (
            "SELECT strftime('%Y-%m-%d %H', at) FROM d",
            "format other than",
        ),
        (
            "SELECT CAST(strftime('%Y-%m', at) AS INTEGER) FROM d",
            "`CAST`",
        ),
    ] {
        stays_on_sqlite(&db, sql, &[], why);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn column_names_kept_for_a_read_follow_the_column_name_settings() {
    let dir = scratch("colnames");
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch("CREATE TABLE t (label TEXT); INSERT INTO t VALUES ('a')")
        .unwrap();
    let sql = "SELECT label FROM t";
    let names = || {
        let routed = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        routed.rows.columns.to_vec()
    };
    assert_eq!(names(), ["label"]);
    for (pragmas, want) in [
        (
            "PRAGMA short_column_names = OFF; PRAGMA full_column_names = ON",
            "t.label",
        ),
        (
            "PRAGMA short_column_names = ON; PRAGMA full_column_names = OFF",
            "label",
        ),
    ] {
        db.execute_batch(pragmas).unwrap();
        assert_eq!(names(), [want], "{pragmas}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn reads_stay_on_sqlite_while_unordered_selects_are_reversed() {
    let dir = scratch("reverse");
    let db = Database::open(dir.join("r.db")).unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1), (2), (3)")
        .unwrap();
    db.execute_batch("PRAGMA reverse_unordered_selects = ON")
        .unwrap();
    let want = stays_on_sqlite(&db, "SELECT id FROM t LIMIT 1", &[], "reverse_unordered");
    assert_eq!(want.to_values(), vec![vec![Value::Integer(3)]]);
    let _ = std::fs::remove_dir_all(dir);
}
