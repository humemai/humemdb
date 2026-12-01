//! A column declared `COLLATE NOCASE` or `RTRIM` (#235): a Cypher statement compares, orders, and
//! groups its strings exactly, or is refused with a fix. The answers are those Neo4j 2026.10.2 gave,
//! as the issue records them.

use std::collections::BTreeMap;

use humemdb_conformance::{Case, Expected, Fixture, Outcome, Suite, cypher::Compiler, run};
use serde_json::{Value, json};

const SCHEMA: &str = "CREATE TABLE P(id INTEGER PRIMARY KEY, nc TEXT COLLATE NOCASE, rt TEXT COLLATE RTRIM, plain TEXT);";

const DATA: &str =
    "INSERT INTO P VALUES (1, 'alice', 'alice', 'alice'), (2, 'Alice', 'alice ', 'Alice'),
    (3, 'ALICE', 'Alice', 'ALICE'), (4, 'bob', 'bob  ', 'bob'), (5, 'Bob', 'bob', 'Bob'),
    (6, 'Carl', 'carl', 'Carl'), (7, NULL, NULL, NULL);";

#[test]
#[ignore = "#235: a COLLATE column answers wrong rows until it is fixed"]
fn a_collate_column_answers_as_neo4j_does_or_is_refused() {
    let property = |n: &str, t: &str| json!({"name": n, "column": n, "type": t});
    let fixture = Fixture {
        name: "collate".into(),
        schema: SCHEMA.into(),
        data: DATA.into(),
        mapping: json!({"nodes": [{"table": "P", "labels": ["P"], "key": ["id"], "properties": [
            property("id", "integer"), property("nc", "string"), property("rt", "string"),
            property("plain", "string")]}], "relationships": [], "needs": []}),
    };
    let answers: [(&str, Value); 9] = [
        (
            "MATCH (p:P) WHERE p.nc = $v RETURN p.id ORDER BY p.id",
            json!([[1]]),
        ),
        (
            "MATCH (p:P) WHERE p.nc IN $l RETURN p.id ORDER BY p.id",
            json!([[1], [4]]),
        ),
        (
            "MATCH (p:P) RETURN p.id ORDER BY p.nc, p.id",
            json!([[3], [2], [5], [6], [1], [4], [7]]),
        ),
        ("MATCH (p:P) RETURN count(DISTINCT p.nc) AS n", json!([[6]])),
        (
            "MATCH (p:P) RETURN p.nc AS v, count(*) AS n ORDER BY v, n",
            json!([
                ["ALICE", 1],
                ["Alice", 1],
                ["Bob", 1],
                ["Carl", 1],
                ["alice", 1],
                ["bob", 1],
                [null, 1]
            ]),
        ),
        (
            "MATCH (p:P) RETURN min(p.nc) AS a, max(p.nc) AS b",
            json!([["ALICE", "bob"]]),
        ),
        (
            "MATCH (a:P), (b:P) WHERE b.nc = a.plain RETURN a.id, b.id ORDER BY a.id, b.id",
            json!([[1, 1], [2, 2], [3, 3], [4, 4], [5, 5], [6, 6]]),
        ),
        (
            "MATCH (p:P) WHERE p.rt = $v RETURN p.id ORDER BY p.id",
            json!([[1]]),
        ),
        ("MATCH (p:P) RETURN count(DISTINCT p.rt) AS n", json!([[6]])),
    ];
    let cases = answers
        .into_iter()
        .enumerate()
        .map(|(i, (statement, rows))| {
            let returned = statement.split(" RETURN ").nth(1).unwrap();
            let columns = returned
                .split(" ORDER BY ")
                .next()
                .unwrap()
                .split(", ")
                .map(|c| c.rsplit(" AS ").next().unwrap().to_owned())
                .collect();
            let mut params = serde_json::Map::new();
            if statement.contains("$v") {
                params.insert("v".into(), json!("alice"));
            }
            if statement.contains("$l") {
                params.insert("l".into(), json!(["alice", "bob"]));
            }
            Case {
                id: format!("collate.{i}"),
                suite: "collate".into(),
                group: "collate".into(),
                fixture: "collate".into(),
                statement: statement.into(),
                setup: Vec::new(),
                params: Value::Object(params),
                ordered: statement.contains("ORDER BY"),
                scores: Vec::new(),
                expected: Expected::Rows {
                    columns,
                    rows: serde_json::from_value(rows).unwrap(),
                },
            }
        })
        .collect();
    let suite = Suite {
        name: "collate".into(),
        fixtures: BTreeMap::from([("collate".to_owned(), fixture)]),
        cases,
    };
    let wrong: Vec<String> = run(&suite, &mut Compiler)
        .unwrap()
        .into_iter()
        .filter(|r| r.outcome == Outcome::Wrong)
        .map(|r| format!("{}: {}", r.id, r.detail))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
