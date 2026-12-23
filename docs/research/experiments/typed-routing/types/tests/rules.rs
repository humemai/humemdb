//! Cases that a review found: each must stay on SQLite, or must not count as typed.
use rusqlite::Connection;
use typed_routing::{Catalog, Value, typed, verdict};

fn catalog() -> Catalog {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, r REAL, s TEXT, age INTEGER);
         CREATE TABLE f (name TEXT);",
    )
    .unwrap();
    Catalog::read(&c).unwrap()
}

#[test]
fn what_stays_on_sqlite() {
    let catalog = catalog();
    let mixed = [Value::Text("5".into()), Value::Integer(1)];
    assert!(verdict("SELECT ? + 1 FROM e JOIN f ON f.name = ?", &mixed, &catalog).is_err());
    for sql in [
        "SELECT sum(\"r\") FROM e",
        "SELECT EXISTS(SELECT sum(\"i\") FROM e)",
        "SELECT sum(c) FROM (SELECT i = 1 AS c FROM e) q",
        "SELECT -age AS age FROM e GROUP BY age",
    ] {
        assert!(verdict(sql, &[], &catalog).is_err(), "{sql}");
    }
    assert!(verdict("SELECT sum(r) FROM e", &[], &catalog).is_ok());
}

#[test]
fn an_unknown_has_a_cause() {
    let catalog = catalog();
    for sql in [
        "SELECT s + 1 FROM e",
        "SELECT -s FROM e",
        "SELECT s ->> 'a' FROM e",
        "SELECT i FROM e UNION SELECT i FROM e ORDER BY json_extract(i, '$')",
    ] {
        assert!(
            !typed(sql, &[], &catalog).unwrap().unknowns.is_empty(),
            "{sql}"
        );
    }
}

#[test]
fn nested_compound_ctes_are_walked_once() {
    let mut sql = "SELECT 1".to_string();
    for _ in 0..45 {
        sql = format!("WITH c AS (SELECT * FROM ({sql}) UNION SELECT 1) SELECT * FROM c");
    }
    typed(&sql, &[], &catalog()).unwrap();
}

#[test]
fn a_recursive_cte_takes_the_types_of_its_first_arm() {
    let sql = "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 5) SELECT n FROM c";
    assert!(typed(sql, &[], &catalog()).unwrap().unknowns.is_empty());
}
