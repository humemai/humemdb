//! A column that cannot hold text (declared `INTEGER` or `REAL` in a `STRICT` table, or the
//! rowid) is compared and ordered without the test of its stored type that a column of a plain
//! table gets (#316, #432). The answers are the same.

use humemdb::{Database, Value};

const DATA: &str = "
INSERT INTO t VALUES (1, 5, 2.5, 3), (2, 2, 9.5, 8), (3, 7, 1.5, 1), (4, NULL, NULL, NULL);
";

fn database(strict: &str) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER, r REAL, m INTEGER) {strict}; {DATA}"
    ))
    .unwrap();
    db
}

fn sql(db: &Database, query: &str) -> String {
    db.explain(query, &[])
        .unwrap()
        .steps
        .iter()
        .map(|s| s.sql.as_deref().unwrap_or(""))
        .collect()
}

const ORDER: &str = "MATCH (x:t) RETURN x.id AS id ORDER BY x.n DESC, x.r, x.id";
const FILTER: &str = "MATCH (x:t) WHERE x.n > 3 AND NOT (x.r < 2.0) RETURN x.id AS id ORDER BY id";

fn ids(db: &Database, query: &str) -> Vec<Value> {
    db.cypher(query, &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect()
}

#[test]
fn a_strict_table_needs_no_test_of_the_stored_type() {
    let plain = database("");
    let strict = database("STRICT");
    for query in [ORDER, FILTER] {
        assert!(sql(&plain, query).contains("typeof"), "{query}");
        assert!(
            !sql(&strict, query).contains("typeof"),
            "{query}: {}",
            sql(&strict, query)
        );
        assert_eq!(ids(&plain, query), ids(&strict, query), "{query}");
    }
}

#[test]
fn the_rowid_needs_no_test_of_the_stored_type() {
    let plain = database("");
    let query = "MATCH (x:t) RETURN x.id AS id ORDER BY x.id DESC";
    assert!(
        !sql(&plain, query).contains("typeof"),
        "{}",
        sql(&plain, query)
    );
    assert_eq!(ids(&plain, query), [4, 3, 2, 1].map(Value::from).to_vec());
}

#[test]
fn a_number_carried_by_with_keeps_the_guard_only_when_it_may_hold_text() {
    let plain = database("");
    let strict = database("STRICT");
    let query = "MATCH (x:t) WITH x.n AS a WHERE a > 3 RETURN a ORDER BY a";
    assert!(sql(&plain, query).contains("typeof"));
    assert!(
        !sql(&strict, query).contains("typeof"),
        "{}",
        sql(&strict, query)
    );
    assert_eq!(ids(&plain, query), ids(&strict, query));
}

#[test]
fn a_strict_table_of_text_is_not_a_table_of_numbers() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE s(id INTEGER PRIMARY KEY, v ANY) STRICT; INSERT INTO s VALUES (1, 'abc'), (2, 4);")
        .unwrap();
    let query = "MATCH (x:s) WHERE x.v > 3 RETURN x.id AS id";
    assert_eq!(ids(&db, query), [Value::from(2)].to_vec());
}
