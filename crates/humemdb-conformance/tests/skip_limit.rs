//! A `SKIP` or `LIMIT` computed from a parameter (#125), run on SQLite through the adapter. On
//! three `:Memory` nodes, Neo4j 2026.10.2 (the image of `fixtures/neo4j.json`) answered on
//! 2026-11-30: `LIMIT $n + 1` and `SKIP $n + 1` with `$n = -5` raise
//! `Neo.ClientError.Statement.ArgumentError`, and `LIMIT $n + 1` with `$n = 1` returns two rows.
//! SQLite would read the negative limit as no limit and return every row, so the compiler refuses
//! the expression with the fix: compute the value in the host and pass it as one parameter.
//! `LIMIT $limit` with `$limit = -4` raises `Neo.ClientError.Statement.ArgumentError` on the same
//! Neo4j (#126), and so does the runner's parameter check, with the TCK's detail in its message.

use humemdb_conformance::cypher::{Compiler, adapt};
use humemdb_conformance::{Expected, Outcome, Response, judge};
use rusqlite::Connection;
use serde_json::{Value, json};

fn db() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE memory (_key INTEGER PRIMARY KEY, id INTEGER);
         INSERT INTO memory VALUES (1, 1), (2, 2), (3, 3);",
    )
    .unwrap();
    db
}

fn answer(q: &str, params: Value) -> Response {
    let mapping = json!({
        "nodes": [{"table": "memory", "labels": ["Memory"], "key": ["_key"],
            "properties": [{"name": "id", "column": "id", "type": "integer"}]}],
        "relationships": [],
    });
    Compiler.answer(q, &params, &adapt(&mapping), &db())
}

#[test]
fn a_computed_skip_or_limit_is_refused_where_neo4j_raises() {
    let neo4j = Expected::Error {
        code: "Neo.ClientError.Statement.ArgumentError".into(),
        class: "ArgumentError".into(),
        message: "LIMIT: Invalid input. '-4' is not a valid value. Must be a non-negative integer."
            .into(),
    };
    for q in [
        "MATCH (n:Memory) RETURN n.id AS id LIMIT $n + 1",
        "MATCH (n:Memory) RETURN n.id AS id SKIP $n + 1",
        "MATCH (n:Memory) WITH n LIMIT $n + 1 RETURN n.id AS id",
    ] {
        let r = answer(q, json!({"n": -5}));
        let (outcome, why) = judge(&neo4j, &r, false);
        assert_eq!(outcome, Outcome::Refused, "{q}: {why}");
        let Response::Refused { feature, fix } = r else {
            unreachable!()
        };
        assert_eq!(feature, "read.order", "{q}");
        assert!(fix.contains("one parameter"), "{q}: {fix}");
    }
}

#[test]
fn a_negative_limit_parameter_raises_the_error_of_neo4j() {
    // #126 recorded the code only; the judge compares the class
    let neo4j = Expected::Error {
        code: "Neo.ClientError.Statement.ArgumentError".into(),
        class: "ArgumentError".into(),
        message: String::new(),
    };
    let r = answer(
        "MATCH (n:Memory) RETURN n LIMIT $limit",
        json!({"limit": -4}),
    );
    let (outcome, why) = judge(&neo4j, &r, false);
    assert_eq!(outcome, Outcome::SameError, "{why}");
    let Response::Error { message, .. } = r else {
        unreachable!()
    };
    assert!(message.starts_with("NegativeIntegerArgument"), "{message}");
}

#[test]
fn the_fix_passes_the_computed_value_as_one_parameter() {
    // Neo4j: `LIMIT $n + 1` with `$n = 1` returns the rows 1 and 2
    let r = answer(
        "MATCH (n:Memory) RETURN n.id AS id ORDER BY id LIMIT $limit",
        json!({"limit": 2}),
    );
    let neo4j = Expected::Rows {
        columns: vec!["id".into()],
        rows: vec![vec![json!(1)], vec![json!(2)]],
    };
    let (outcome, why) = judge(&neo4j, &r, true);
    assert_eq!(outcome, Outcome::SameAnswer, "{why}");
}
