//! A node or a relationship that `coalesce()` or `CASE` picks, or that a function for lists and texts gets, is
//! refused or an error, never the node's key as if it were the answer (#1065).

use humemdb::{Database, Value};

fn graph() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id));
         INSERT INTO person VALUES (7, 'a'), (8, 'b'); INSERT INTO knows VALUES (1, 7, 8);
         CREATE PROPERTY GRAPH g VERTEX TABLES (person)
           EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id) DESTINATION KEY (dst) REFERENCES person (id));",
    )
    .unwrap();
    db
}

fn ask(db: &Database, x: &str) -> Result<Vec<Vec<Value>>, String> {
    let q = format!(
        "MATCH (p:person)-[r:knows]->(q:person) OPTIONAL MATCH (q)-[:knows]->(n) RETURN {x} AS x"
    );
    db.cypher(&q, &[])
        .map(|r| r.to_values())
        .map_err(|e| e.to_string())
}

#[test]
fn a_node_that_coalesce_or_case_picks_is_refused_wherever_it_stands() {
    let db = graph();
    for x in [
        "coalesce(p, 1)",
        "coalesce(n, 'none')",
        "coalesce(null, r, 1)",
        "coalesce(p, r)",
        "coalesce(n, p)",
        "coalesce(head([p]), 1)",
        "CASE WHEN true THEN p ELSE 1 END",
        "CASE WHEN true THEN 1 ELSE p END",
        "CASE WHEN true THEN p END",
        "[coalesce(p, 1)]",
        "{a: coalesce(n, p)}",
        "collect(coalesce(n, p))",
        "count(DISTINCT coalesce(n, p))",
        "coalesce(n, p).name",
        "coalesce(n, p) = p",
        "coalesce(p, 1) IN [7]",
        "toString(coalesce(p, 1))",
        "coalesce(coalesce(n, p), q) IS NULL",
    ] {
        let e = ask(&db, x).expect_err(x);
        assert!(e.contains("do not give a node here"), "{x}: {e}");
    }
    // whether it is there is known, and a branch that reads a property is the way to write the rest
    for (x, want) in [
        ("coalesce(n, p) IS NULL", Value::from(false)),
        ("coalesce(n, null) IS NULL", Value::from(true)),
        ("count(coalesce(n, p))", Value::from(1)),
        (
            "count(DISTINCT CASE WHEN p.id > 1 THEN p END)",
            Value::from(1),
        ),
        (
            "count(DISTINCT CASE WHEN p.id < 1 THEN p ELSE null END)",
            Value::from(0),
        ),
        ("coalesce(n.name, p.name)", Value::from("a")),
        (
            "CASE WHEN n IS NULL THEN p.name ELSE n.name END",
            Value::from("a"),
        ),
        ("CASE p WHEN q THEN 1 ELSE 2 END", Value::from(2)),
        ("size(coalesce([n], [p]))", Value::from(1)),
    ] {
        assert_eq!(ask(&db, x), Ok(vec![vec![want]]), "{x}");
    }
}

#[test]
fn a_function_for_lists_texts_or_numbers_does_not_take_a_node() {
    let db = graph();
    for f in ["size", "head", "last"] {
        for x in ["p", "r", "head([p])", "properties(p)", "{a: 1}"] {
            let e = ask(&db, &format!("{f}({x})")).expect_err(x);
            assert!(e.contains("Type mismatch"), "{f}({x}): {e}");
        }
    }
    for f in ["toInteger", "toFloat"] {
        for x in ["p", "r"] {
            let e = ask(&db, &format!("{f}({x})")).expect_err(x);
            assert!(e.contains("Invalid input"), "{f}({x}): {e}");
        }
    }
}
