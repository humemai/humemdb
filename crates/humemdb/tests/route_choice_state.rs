//! What the automatic choice keeps between two calls (#616): the column names SQLite gives a text, and the prepared
//! statements that read the schema, the stats and the copy's state. None of it may outlive the schema it was read from,
//! and none of it may grow without a bound.
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};

fn two_handles(name: &str, rows: i64) -> (Database, Database, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("humemdb-choice-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("c.db");
    let a = Database::open(&path).unwrap();
    a.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, y INTEGER, x REAL)")
        .unwrap();
    a.execute(
        &format!(
            "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < {rows}) \
             INSERT INTO t SELECT n, n % 50, n * 0.5 FROM c"
        ),
        &[],
    )
    .unwrap();
    let b = Database::open(&path).unwrap();
    (a, b, dir)
}

/// The same text on the copy of `db` and on SQLite as a handle that has read nothing before answers it: the same names and
/// the same rows.
fn same(db: &Database, dir: &std::path::Path, sql: &str) -> Vec<String> {
    let copy = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(copy.engine, Engine::DuckDb, "{sql}: {}", copy.reason);
    let truth = Database::open(dir.join("c.db")).unwrap();
    let sqlite = truth.query_on(sql, &[], Engine::Sqlite).unwrap();
    assert_eq!(copy.rows.columns, sqlite.rows.columns, "{sql}");
    assert_eq!(copy.rows.to_values(), sqlite.rows.to_values(), "{sql}");
    copy.rows.columns.to_vec()
}

#[test]
fn a_column_renamed_by_another_handle_is_named_anew_on_the_next_read() {
    let (a, b, dir) = two_handles("rename", 2000);
    let sql = "SELECT * FROM t WHERE id <= 5 ORDER BY id";
    assert_eq!(same(&a, &dir, sql), vec!["id", "y", "x"]);
    // the names of `sql` are known to the first handle now
    assert_eq!(same(&a, &dir, sql), vec!["id", "y", "x"]);
    b.execute_batch("ALTER TABLE t RENAME COLUMN y TO z")
        .unwrap();
    assert_eq!(same(&a, &dir, sql), vec!["id", "z", "x"]);
    b.execute_batch("ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 3")
        .unwrap();
    assert_eq!(same(&a, &dir, sql), vec!["id", "z", "x", "w"]);
    b.execute_batch("ALTER TABLE t DROP COLUMN z").unwrap();
    assert_eq!(same(&a, &dir, sql), vec!["id", "x", "w"]);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_table_replaced_by_another_handle_is_judged_on_the_new_schema() {
    let (a, b, dir) = two_handles("replace", 2000);
    let sql = "SELECT y, count(*) AS n FROM t GROUP BY y ORDER BY y";
    for _ in 0..3 {
        let r = a.query_routed(sql, &[]).unwrap();
        assert_eq!(&r.rows.columns[..], ["y", "n"]);
    }
    b.execute_batch(
        "DROP TABLE t; CREATE TABLE t (id INTEGER PRIMARY KEY, y TEXT); \
         INSERT INTO t VALUES (1, 'a'), (2, 'a'), (3, 'b')",
    )
    .unwrap();
    let r = a.query_routed(sql, &[]).unwrap();
    assert_eq!(&r.rows.columns[..], ["y", "n"]);
    assert_eq!(
        r.rows.to_values(),
        vec![
            vec![Value::Text("a".into()), Value::Integer(2)],
            vec![Value::Text("b".into()), Value::Integer(1)]
        ]
    );
    // the copy follows the new table when asked for
    same(&a, &dir, sql);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn many_distinct_texts_each_get_their_own_names() {
    let (a, _b, dir) = two_handles("many", 500);
    // many texts in a row (the bound of the names kept is checked by a unit test in routing.rs)
    for i in 0..40 {
        let sql = format!("SELECT id + {i} AS v{i} FROM t WHERE id = 3");
        let r = a.query_on(&sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(r.engine, Engine::DuckDb, "{sql}: {}", r.reason);
        assert_eq!(&r.rows.columns[..], [format!("v{i}")]);
        assert_eq!(r.rows.to_values(), vec![vec![Value::Integer(3 + i)]]);
    }
    let _ = std::fs::remove_dir_all(dir);
}
