//! `0.0` and `-0.0` are equal, so which of them `min`, `max`, a grouping, a duplicate removal, or a sort
//! hands out follows from the order of an engine's scan. The copy never decides it: every read here runs
//! on both engines and the answers must have the same bits (#1407).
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
