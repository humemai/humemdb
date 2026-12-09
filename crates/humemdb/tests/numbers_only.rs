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

/// The test of the stored type: one comparison, `v < ''`, true for a number (#432). Not a call of
/// `typeof()` with a list: that tripled the VM steps of a scan and a top-k sort.
const GUARD: &str = " < ''";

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
        assert!(sql(&plain, query).contains(GUARD), "{query}");
        assert!(
            !sql(&strict, query).contains(GUARD),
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
        !sql(&plain, query).contains(GUARD),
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
    assert!(sql(&plain, query).contains(GUARD));
    assert!(
        !sql(&strict, query).contains(GUARD),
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

#[test]
fn the_test_of_the_stored_type_is_one_comparison_not_a_call() {
    let plain = database("");
    for query in [ORDER, FILTER] {
        let text = sql(&plain, query);
        assert!(!text.contains("typeof"), "{query}: {text}");
        assert!(!text.contains(" IN ("), "{query}: {text}");
    }
    // the guard still does its job on a plain column that holds text (#316)
    plain
        .execute_batch("UPDATE t SET n = 'abc' WHERE id = 1")
        .unwrap();
    let kept = ids(
        &plain,
        "MATCH (x:t) WHERE x.n > 0 RETURN x.id AS id ORDER BY id",
    );
    assert!(!kept.contains(&Value::from(1)), "{kept:?}");
    let order = ids(&plain, "MATCH (x:t) RETURN x.id AS id ORDER BY x.n, x.id");
    assert_eq!(order[0], Value::from(1), "{order:?}");
}

#[test]
fn a_blob_sorts_after_the_numbers_as_a_null_does() {
    // a plain column can hold a blob: its rank is null, as before #432, not the rank of text
    let plain = database("");
    plain
        .execute_batch("UPDATE t SET n = x'01' WHERE id = 1; UPDATE t SET n = 'abc' WHERE id = 3")
        .unwrap();
    let order = ids(&plain, "MATCH (x:t) RETURN x.id AS id ORDER BY x.n");
    let expected: Vec<Value> = [3, 2, 1, 4].into_iter().map(Value::from).collect();
    assert_eq!(order, expected);
}

#[test]
fn a_where_tests_the_comparison_then_the_stored_type_without_a_case() {
    let plain = database("");
    let query = "MATCH (x:t) WHERE x.n > 3 RETURN x.id AS id ORDER BY id";
    let text = sql(&plain, query);
    assert!(!text.contains("CASE"), "{text}");
    assert!(
        text.contains("> 3) AND (") && text.contains(GUARD),
        "{text}"
    );
    // under NOT a null and a false differ, so the guard stays a CASE there, and a row that holds
    // text is in neither the answer of `n > 0` nor the answer of its negation
    plain
        .execute_batch("UPDATE t SET n = 'abc' WHERE id = 1")
        .unwrap();
    let not = "MATCH (x:t) WHERE NOT (x.n > 3) RETURN x.id AS id ORDER BY id";
    assert!(sql(&plain, not).contains("CASE"), "{}", sql(&plain, not));
    assert_eq!(ids(&plain, not), [2].map(Value::from).to_vec());
    assert_eq!(ids(&plain, query), [3].map(Value::from).to_vec());
}

#[test]
fn a_where_keeps_a_guard_lazy_when_its_comparison_can_raise() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER);
         INSERT INTO t VALUES (1, 0), (2, 2);",
    )
    .unwrap();
    // a user's CASE: the division must not run on the row where n is 0
    let user = "MATCH (x:t) WHERE CASE WHEN x.n <> 0 THEN 10 / x.n > 1 END RETURN x.id AS id";
    assert!(sql(&db, user).contains("CASE"), "{}", sql(&db, user));
    assert_eq!(ids(&db, user), [2].map(Value::from).to_vec());
    // the stored-type guard around a checked subtraction: text in the column reaches neither
    // the subtraction nor an error
    db.execute_batch("INSERT INTO t VALUES (3, 'abc')").unwrap();
    let minus = "MATCH (x:t) WHERE x.n - 1 > 0 RETURN x.id AS id ORDER BY id";
    assert_eq!(
        ids(&db, minus),
        [2].map(Value::from).to_vec(),
        "{}",
        sql(&db, minus)
    );
    assert!(sql(&db, minus).contains("CASE WHEN"), "{}", sql(&db, minus));
}
