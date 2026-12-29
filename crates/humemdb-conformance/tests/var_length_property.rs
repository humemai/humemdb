//! Property tests of bounded variable-length paths through the adapter, on a graph with a cycle,
//! a self loop, and parallel relationships: the rows of `*m..n` equal the sum of the rows of
//! `*k..k` for k from m to n (a bug class of other translators, from the engine prior work note),
//! and for directed patterns they equal the number of trails a depth-first search counts in Rust.

use humemdb_conformance::Response;
use humemdb_conformance::cypher::{Compiler, adapt};
use rusqlite::Connection;
use serde_json::{Value, json};

/// Relationships as (id, from, to): a cycle 1-2-3, a self loop on 2, a second 1->2, a tail 3-4-5.
const EDGES: [(i64, i64, i64); 7] = [
    (1, 1, 2),
    (2, 2, 3),
    (3, 3, 1),
    (4, 2, 2),
    (5, 1, 2),
    (6, 3, 4),
    (7, 4, 5),
];
const NODES: i64 = 5;

#[test]
fn named_paths_on_composite_keys_match_the_short_expansion() {
    let suite = humemdb_conformance::Suite::load("paths").unwrap();
    let fixture = &suite.fixtures["comp"];
    let db = fixture.open().unwrap();
    let mut mapping = adapt(&fixture.mapping);
    humemdb_conformance::cypher::prepare(&mut mapping, &db).unwrap();
    // The fixture has six edges, so no trail can be longer than six. Replay the
    // coverage fuzzer's long ranges (#832) against the explicit expansion.
    for (bound, suffix) in [
        (63, "(b:Item) RETURN a.k0 AS a1, a.b.kci%1"),
        (64, "(b:Item) RETURN a.kb.k0"),
        (63, "(b:Item) RETURN a.k1 AS a1,-a.k2TCH  AS a2, b.k1"),
        (60, "(b:Item) RETURN a.k1 AS a1, a.k1TCH, b.kgi1"),
        (64, "(b) RETURN a.k1 AS a1, a.k2T0CH  AS a2, b.k+1"),
    ] {
        let query = |n| format!("MATCH path = (a:Item)-[:LINK*..{n}]->{suffix}");
        let rows = |q| {
            let Response::Rows { mut rows, .. } = Compiler.answer(q, &json!({}), &mapping, &db)
            else {
                panic!("{q}: expected rows")
            };
            rows.sort_by_cached_key(|row| serde_json::to_string(row).unwrap());
            rows
        };
        let short = query(6);
        let query = query(bound);
        let expected = rows(&short);
        assert!(!expected.is_empty());
        let before = humemdb_cypher::plan::selects_built();
        assert_eq!(rows(&query), expected, "{query}");
        assert_eq!(humemdb_cypher::plan::selects_built() - before, 1, "{query}");
    }
}

fn db() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person (_key INTEGER PRIMARY KEY);
         CREATE TABLE knows (_key INTEGER PRIMARY KEY, a INTEGER, b INTEGER);",
    )
    .unwrap();
    for n in 1..=NODES {
        db.execute("INSERT INTO person VALUES (?1)", [n]).unwrap();
    }
    for (id, a, b) in EDGES {
        db.execute("INSERT INTO knows VALUES (?1, ?2, ?3)", [id, a, b])
            .unwrap();
    }
    db
}

fn mapping() -> Value {
    json!({
        "nodes": [{"table": "person", "labels": ["Person"], "key": ["_key"], "properties": []}],
        "relationships": [{"type": "KNOWS", "kind": "junction", "table": "knows", "key": ["_key"],
            "from": {"table": "person", "columns": ["a"]},
            "to": {"table": "person", "columns": ["b"]}, "properties": []}],
    })
}

fn count(db: &Connection, arrow: (&str, &str), min: u32, max: u32) -> i64 {
    let q = format!(
        "MATCH (a:Person){}[:KNOWS*{min}..{max}]{}(b:Person) RETURN count(*) AS c",
        arrow.0, arrow.1
    );
    match Compiler.answer(&q, &json!({}), &adapt(&mapping()), db) {
        Response::Rows { rows, .. } => rows[0][0].as_i64().unwrap(),
        other => panic!("{q}: {other:?}"),
    }
}

/// Directed trails (no relationship twice) of exactly `len` hops, from every node.
fn trails(len: u32) -> i64 {
    fn walk(at: i64, left: u32, used: &mut Vec<i64>) -> i64 {
        if left == 0 {
            return 1;
        }
        let mut n = 0;
        for (id, a, b) in EDGES {
            if a == at && !used.contains(&id) {
                used.push(id);
                n += walk(b, left - 1, used);
                used.pop();
            }
        }
        n
    }
    (1..=NODES).map(|s| walk(s, len, &mut Vec::new())).sum()
}

#[test]
fn a_range_is_the_sum_of_its_lengths() {
    let db = db();
    for arrow in [("-", "->"), ("<-", "-"), ("-", "-")] {
        for min in 0..=3 {
            for max in min.max(1)..=4 {
                let sum: i64 = (min..=max).map(|k| count(&db, arrow, k, k)).sum();
                assert_eq!(count(&db, arrow, min, max), sum, "{arrow:?} *{min}..{max}");
            }
        }
    }
}

#[test]
fn directed_rows_are_the_trails_a_search_counts() {
    let db = db();
    for k in 0..=6 {
        assert_eq!(count(&db, ("-", "->"), k, k), trails(k), "*{k}..{k}");
        assert_eq!(count(&db, ("<-", "-"), k, k), trails(k), "<-*{k}..{k}");
    }
}
