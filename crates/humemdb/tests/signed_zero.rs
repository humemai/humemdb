//! `0.0` and `-0.0` are equal, so which of them `min`, `max`, a grouping, a duplicate removal, or a sort
//! hands out follows from the order of an engine's scan. The copy decides it only when no `-0.0` can be there
//! (no row it has taken held one, and the read makes none): every read here runs on both engines and the
//! answers must have the same bits (#1407).
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};

/// Each row as text: a REAL by `{:?}`, which keeps the sign of a zero.
fn text(rows: &humemdb::Rows) -> Vec<String> {
    rows.to_values().iter().map(|r| format!("{r:?}")).collect()
}

const SQL: [&str; 20] = [
    // SQLite negates by `0 - x`, and a written number by itself
    "SELECT -r, - -r, CASE WHEN r = 0 THEN -r ELSE r END, -0.0, -(0.0), -(-0.0), -(+0.0), -(+r) FROM z WHERE id < 6 ORDER BY id",
    "SELECT min(r), max(r) FROM z",
    "SELECT g, min(r), max(r) FROM z GROUP BY g ORDER BY g",
    "SELECT min(DISTINCT r), max(-r) FROM z",
    "SELECT min(r * 1.0), max(r) FILTER (WHERE g = 1) FROM z",
    "SELECT id, min(r) OVER (PARTITION BY g ORDER BY id), max(r) OVER (PARTITION BY g) FROM z WHERE id < 6 ORDER BY id",
    "SELECT g FROM z GROUP BY g HAVING max(r) >= 0 ORDER BY g",
    "SELECT r, count(*) FROM z GROUP BY r ORDER BY r LIMIT 2",
    "SELECT count(*), r AS v FROM z WHERE r < 1 GROUP BY v",
    "SELECT r, count(*) FROM z WHERE r < 1 GROUP BY 1",
    "SELECT DISTINCT r FROM z ORDER BY r LIMIT 2",
    "SELECT DISTINCT r FROM z WHERE r < 1",
    "SELECT r FROM z WHERE r < 1 UNION SELECT r FROM z WHERE r < 1",
    "SELECT r FROM z WHERE r < 1 INTERSECT SELECT r FROM z WHERE r < 1",
    "SELECT r FROM z WHERE r < 1 EXCEPT SELECT r FROM z WHERE r > 9",
    "SELECT r FROM z ORDER BY r LIMIT 5",
    "SELECT r FROM z ORDER BY 1 LIMIT 5",
    "SELECT r AS v FROM z ORDER BY v LIMIT 5",
    "SELECT r FROM z ORDER BY (1) LIMIT 5",
    "WITH c AS (SELECT DISTINCT r FROM z WHERE r < 1) SELECT * FROM c",
];

const CYPHER: [&str; 3] = [
    "MATCH (n:z) RETURN min(n.r), max(n.r)",
    "MATCH (n:z) RETURN n.g AS g, min(n.r), max(n.r) ORDER BY g",
    "MATCH (n:z) WHERE n.r < 1 RETURN n.r, count(*)",
];

/// Enough rows for DuckDB to scan with several threads, with zeros of both signs among them; the first row
/// of the table has the sign `first`, and so has the row that SQLite meets first in most reads.
#[test]
fn a_zero_of_a_real_has_sqlites_sign_on_either_engine() {
    for (first, second) in [("0.0", "-0.0"), ("-0.0", "0.0")] {
        let dir = std::env::temp_dir().join(format!(
            "humemdb-signed-zero-{first}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("z.db")).unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE z(id INTEGER PRIMARY KEY, g INTEGER, r REAL);
             INSERT INTO z(g, r) VALUES (1, {first}), (1, {second}), (2, {second}), (2, {first});
             INSERT INTO z(g, r) WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 400000)
                 SELECT x % 5, CASE WHEN x % 1000 = 0 THEN iif(x % 2000 = 0, {first}, {second}) ELSE x % 7 + 1 END FROM c;
             INSERT INTO z(g, r) VALUES (1, {second});"
        ))
        .unwrap();
        for sql in SQL {
            let want = db.query_on(sql, &[], Engine::Sqlite).unwrap();
            let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
            assert_eq!(text(&got.rows), text(&want.rows), "{first}: {sql}");
            // the copy ran the statement and gave it up, so the comparison above is of the guard; the first
            // statement makes no choice, and `SELECT g` hands out no REAL: both stay on the copy
            match sql.starts_with("SELECT -r") || sql.starts_with("SELECT g FROM") {
                true => assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason),
                false => assert!(
                    got.reason.contains("a zero of a REAL"),
                    "{first}: {sql}: {}",
                    got.reason
                ),
            }
        }
        for query in CYPHER {
            let want = db.cypher_on(query, &[], Engine::Sqlite).unwrap();
            let got = db.cypher_on(query, &[], Engine::DuckDb).unwrap();
            assert_eq!(text(&got.rows), text(&want.rows), "{first}: {query}");
            // the statement is one that the copy takes, so the comparison above is of the guard
            assert!(
                got.reason.contains("a zero of a REAL"),
                "{first}: {query}: {}",
                got.reason
            );
        }
        // an extreme that is not zero stays on the copy
        let got = db
            .query_on(
                "SELECT min(r), max(r) FROM z WHERE r > 0",
                &[],
                Engine::DuckDb,
            )
            .unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
        // and so does a zero that no choice among equal values made
        let got = db
            .query_on("SELECT r FROM z WHERE id = 1", &[], Engine::DuckDb)
            .unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
        // `UNION ALL` keeps every row, and chooses none
        let sql = "SELECT r FROM z WHERE id = 1 UNION ALL SELECT r FROM z WHERE id = 2";
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::DuckDb, "{}", got.reason);
        // an automatic read and its repeat, which is remembered, answer as SQLite too
        let sql = SQL[1];
        let want = text(&db.query_on(sql, &[], Engine::Sqlite).unwrap().rows);
        for _ in 0..3 {
            assert_eq!(text(&db.query(sql, &[]).unwrap()), want, "{first}: {sql}");
        }
        let got = db
            .query_on(
                "SELECT min(r) FROM z WHERE g = ?",
                &[Value::Integer(1)],
                Engine::DuckDb,
            )
            .unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Runs `sql` on both engines, compares by bits, and gives back whether the copy answered or gave up on a zero.
fn gave_up(db: &Database, sql: &str, params: &[Value]) -> bool {
    let want = db.query_on(sql, params, Engine::Sqlite).unwrap();
    let got = db.query_on(sql, params, Engine::DuckDb).unwrap();
    assert_eq!(text(&got.rows), text(&want.rows), "{sql} {params:?}");
    // a repeat of a read that the copy gave up is sent to SQLite at once, while the data is the same
    let gave_up =
        got.reason.contains("a zero of a REAL") || got.reason.contains("the copy gave up");
    assert_eq!(
        gave_up,
        got.engine == Engine::Sqlite,
        "{sql}: {}",
        got.reason
    );
    gave_up
}

/// An empty directory, and in it a database whose `z` has many rows with zeros of the sign `0.0` alone.
fn plain_zeros(name: &str) -> (std::path::PathBuf, Database) {
    let dir = std::env::temp_dir().join(format!("humemdb-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("z.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE z(id INTEGER PRIMARY KEY, g INTEGER, r REAL);
         CREATE INDEX z_r ON z(r);
         INSERT INTO z(g, r) VALUES (1, 0.0), (1, 0.0), (2, 0.0), (2, 0.0);
         INSERT INTO z(g, r) WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 400000)
             SELECT x % 5, CASE WHEN x % 1000 = 0 THEN 0.0 ELSE x % 7 + 1 END FROM c;",
    )
    .unwrap();
    (dir, db)
}

/// Reads that compute no `-0.0`: the statements of [`SQL`] without `*` and a written `-0.0`, and more.
fn bare_reads() -> impl Iterator<Item = &'static str> {
    SQL.into_iter()
        .filter(|sql| !sql.starts_with("SELECT -r") && !sql.starts_with("SELECT min(r * 1.0)"))
        .chain([
            "SELECT g, min(r), avg(r), sum(r) FROM z GROUP BY g ORDER BY g",
            "SELECT id, r FROM z ORDER BY r, id LIMIT 5",
            "SELECT r + r, r - r, -r FROM z ORDER BY r, id LIMIT 5",
            "SELECT CAST(r AS REAL) FROM z ORDER BY r LIMIT 5",
        ])
}

#[test]
fn plain_zeros_stay_on_the_copy_until_a_minus_zero_arrives() {
    let (dir, db) = plain_zeros("plain-zero");
    for sql in bare_reads() {
        assert!(!gave_up(&db, sql, &[]), "{sql}");
    }
    for query in CYPHER {
        let want = db.cypher_on(query, &[], Engine::Sqlite).unwrap();
        let got = db.cypher_on(query, &[], Engine::DuckDb).unwrap();
        assert_eq!(text(&got.rows), text(&want.rows), "{query}");
        assert_eq!(got.engine, Engine::DuckDb, "{query}: {}", got.reason);
    }
    // what a statement computes or is given can be a `-0.0`, whatever the rows hold
    for sql in [
        "SELECT r * -1.0 FROM z ORDER BY r, id LIMIT 5",
        "SELECT max(r / -1.0) FROM z",
        "SELECT DISTINCT r * -1 AS v FROM z WHERE r < 1",
        "SELECT min(round(r - 0.4)) FROM z",
        "SELECT min(CASE WHEN id = 3 THEN -0.0 ELSE r END) FROM z",
        "SELECT r, -(+(0.0)) FROM z ORDER BY r, id LIMIT 2",
        "SELECT max(a) FROM (SELECT r * -1.0 AS a FROM z) AS s",
    ] {
        assert!(gave_up(&db, sql, &[]), "{sql}");
    }
    // a bound `-0.0` never reaches the copy: a read with a REAL parameter is SQLite's
    let sql = "SELECT min(coalesce(r, ?)) FROM z";
    let got = db
        .query_on(sql, &[Value::Real(-0.0)], Engine::DuckDb)
        .unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);

    // the `-0.0` comes by a catch-up, after the build, by an update of a row that the index also holds
    let before = db.copy_work();
    db.execute_batch("UPDATE z SET r = -0.0 WHERE id = 3")
        .unwrap();
    for sql in bare_reads() {
        let want = db.query_on(sql, &[], Engine::Sqlite).unwrap();
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(text(&got.rows), text(&want.rows), "{sql}");
    }
    assert!(gave_up(&db, "SELECT min(r), max(r) FROM z", &[]));
    // a read that chooses nothing hands out the sign as it is, on the copy
    assert!(!gave_up(&db, "SELECT r FROM z WHERE id = 3", &[]));
    let after = db.copy_work();
    assert!(after.read_changes > before.read_changes, "{after:?}");
    assert_eq!(after.build_ns, before.build_ns, "a catch-up, not a build");

    // the copy keeps the mark when the database is opened again, also when the row is gone
    db.execute_batch("DELETE FROM z WHERE id = 3").unwrap();
    assert!(gave_up(&db, "SELECT min(r), max(r) FROM z", &[]));
    drop(db);
    let db = Database::open(dir.join("z.db")).unwrap();
    assert!(gave_up(&db, "SELECT min(r), max(r) FROM z", &[]));
    assert_eq!(db.copy_work().build_ns, 0, "the copy was kept");
    // and a new build takes it from the rows as they are: an index holds no sign that its row has lost
    db.execute_batch(
        "UPDATE z SET r = -0.0 WHERE id = 4; UPDATE z SET r = 0.0 WHERE id = 4;
         ALTER TABLE z ADD COLUMN w INTEGER;",
    )
    .unwrap();
    for sql in bare_reads() {
        assert!(!gave_up(&db, sql, &[]), "{sql}");
    }
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// An `avg` of a sum that is barely below zero rounds to `-0.0`, with no `-0.0` among the rows.
#[test]
fn a_tiny_value_marks_the_copy_as_a_minus_zero_does() {
    let (dir, db) = plain_zeros("tiny-zero");
    let sql =
        "SELECT max(a), min(a) FROM (SELECT g, avg(r) AS a FROM z WHERE id < 5 GROUP BY g) AS s";
    assert!(!gave_up(&db, sql, &[]));
    // five `avg`s in one statement could divide a value that marks no copy down to zero: such a read is as one
    // that computes a `-0.0`
    let mut deep = "SELECT g, avg(r) AS a FROM z WHERE id < 5 GROUP BY g".to_string();
    for n in 0..4 {
        assert!(
            !gave_up(&db, &format!("SELECT max(a) FROM ({deep}) AS s"), &[]),
            "{n}"
        );
        deep = format!("SELECT g, avg(a) AS a FROM ({deep}) AS s{n} GROUP BY g");
    }
    assert!(gave_up(
        &db,
        &format!("SELECT max(a) FROM ({deep}) AS s"),
        &[]
    ));
    db.execute("UPDATE z SET r = ? WHERE id = 3", &[Value::Real(-5e-324)])
        .unwrap();
    assert!(gave_up(&db, sql, &[]));
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}
