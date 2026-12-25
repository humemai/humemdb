//! How much work a path length takes on a graph with a hub (#668): the rows of the search against
//! the paths it replaces, counted, not timed. The numbers print with `--nocapture`; the asserts
//! hold the shape (the search stays within `bound * nodes` rows, and stops early when the end is
//! found).

use std::collections::BTreeMap;

use humemdb_conformance::{
    Fixture,
    cypher::{adapt, prepare},
    register_functions,
};
use humemdb_cypher::{Dialect, Options, Step, compile_with_types};
use rusqlite::{Connection, StatementStatus};
use serde_json::json;

/// A hub (node 0) with `leaves` leaves, each joined to it both ways, and a chain of 20 nodes (from
/// 2001) that nothing else reaches.
fn hub(leaves: i64) -> (Connection, Fixture) {
    let mut data = String::from("INSERT INTO person VALUES (0, 'hub', 'x');\n");
    let mut id = 0;
    let mut rel = |a: i64, b: i64, data: &mut String| {
        id += 1;
        data.push_str(&format!("INSERT INTO knows VALUES ({id}, {a}, {b});\n"));
    };
    for i in 1..=leaves {
        data.push_str(&format!("INSERT INTO person VALUES ({i}, 'leaf', 'x');\n"));
    }
    for i in 2001..=2020 {
        data.push_str(&format!("INSERT INTO person VALUES ({i}, 'chain', 'x');\n"));
    }
    for i in 1..=leaves {
        rel(i, 0, &mut data);
        rel(0, i, &mut data);
    }
    for i in 2001..2020 {
        rel(i, i + 1, &mut data);
    }
    let fixture = Fixture {
        name: "hub".into(),
        schema: "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT NOT NULL, tag TEXT NOT NULL);
                 CREATE TABLE knows(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES person(id));
                 CREATE INDEX knows_a ON knows(a); CREATE INDEX knows_b ON knows(b);"
            .into(),
        data,
        mapping: json!({
            "nodes": [{"table": "person", "labels": ["Person"], "key": ["id"], "properties": [
                {"name": "id", "column": "id", "type": "integer"},
                {"name": "name", "column": "name", "type": "string"}]}],
            "relationships": [{"type": "KNOWS", "kind": "junction", "table": "knows", "key": ["id"],
                "from": {"table": "person", "columns": ["a"]}, "to": {"table": "person", "columns": ["b"]},
                "properties": [{"name": "id", "column": "id", "type": "integer"}]}],
            "needs": []
        }),
    };
    let db = fixture.open().unwrap();
    register_functions(&db).unwrap();
    (db, fixture)
}

fn sql_of(db: &Connection, fixture: &Fixture, statement: &str) -> String {
    let mut ad = adapt(&fixture.mapping);
    prepare(&mut ad, db).unwrap_or_else(|_| panic!("the mapping does not prepare"));
    let m = ad.mapping;
    let p = compile_with_types(
        statement,
        &m,
        Dialect::Sqlite,
        &Options::default(),
        &BTreeMap::new(),
    )
    .unwrap_or_else(|e| panic!("{statement}: {e}"));
    let Some(Step::Query { sql, .. }) = p.steps.last() else {
        panic!("no query step")
    };
    sql.clone()
}

/// The rows the statement returns and the virtual machine steps it took.
fn run(db: &Connection, sql: &str) -> (usize, i32) {
    let mut stmt = db.prepare(sql).unwrap();
    let mut rows = stmt.query([]).unwrap();
    let mut n = 0;
    while rows.next().unwrap().is_some() {
        n += 1;
    }
    drop(rows);
    (n, stmt.get_status(StatementStatus::VmStep))
}

/// The rows the recursion of a search statement builds before it stops: the same statement with its
/// final select replaced by a count (a statement that stops early is counted with the `LIMIT`
/// moved into the recursion's reader, so this is the full recursion).
fn recursion_rows(db: &Connection, sql: &str) -> i64 {
    let at = sql.rfind(") SELECT ").expect("a recursive statement");
    let prefix = &sql[..=at];
    // the statement is a subquery of a bigger one: the CTE starts at the last WITH RECURSIVE
    let start = prefix.rfind("WITH RECURSIVE").unwrap();
    let counted = format!(
        "{} SELECT count(*) FROM \"humemdb_reach\"",
        &prefix[start..]
    );
    db.query_row(&counted, [], |r| r.get(0)).unwrap()
}

#[test]
fn a_hub_costs_the_search_its_nodes_not_its_paths() {
    let (db, fx) = hub(1000);
    let mut table = Vec::new();
    // paths listed, from a leaf and from the hub, by bound
    for (from, hi) in [(1, 3), (1, 4), (0, 2), (0, 3)] {
        let q =
            format!("MATCH (a:Person {{id: {from}}})-[:KNOWS*1..{hi}]->(b:Person) RETURN count(*)");
        let (_, steps) = run(&db, &sql_of(&db, &fx, &q));
        let trails: i64 = db
            .query_row(&sql_of(&db, &fx, &q), [], |r| r.get(0))
            .unwrap();
        table.push(format!(
            "trails from {from} up to {hi}: {trails} paths, {steps} steps"
        ));
    }
    // min(length(path)) grouped by the end node: the search
    for (from, hi) in [(1, 3), (0, 3), (1, 8)] {
        let q = format!(
            "MATCH path = (a:Person {{id: {from}}})-[:KNOWS*1..{hi}]->(b:Person) RETURN b.id, min(length(path))"
        );
        let sql = sql_of(&db, &fx, &q);
        assert!(sql.contains("WITH RECURSIVE"), "{sql}");
        let rows = recursion_rows(&db, &sql);
        let (n, steps) = run(&db, &sql);
        table.push(format!("min length from {from} up to {hi}: {rows} rows of the search, {n} answers, {steps} steps"));
        assert!(
            rows <= i64::from(hi) * 1021,
            "the search stays within bound times nodes"
        );
    }
    // shortestPath: found early, and not found
    let found = "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person {id: 500})) RETURN length(path)";
    let none = "MATCH path = shortestPath((a:Person {id: 1})-[:KNOWS*..8]->(b:Person {id: 2001})) RETURN length(path)";
    let (sql_found, sql_none) = (sql_of(&db, &fx, found), sql_of(&db, &fx, none));
    let (n, found_steps) = run(&db, &sql_found);
    assert_eq!(n, 1);
    let full_steps = run(&db, &sql_found.replace(" LIMIT 1", "")).1;
    let (n, none_steps) = run(&db, &sql_none);
    assert_eq!(n, 0);
    let rows = recursion_rows(&db, &sql_none);
    table.push(format!(
        "shortestPath leaf to leaf: {found_steps} steps, the search without its stop: {full_steps} steps; no path: {rows} rows of the search, {none_steps} steps"
    ));
    for line in table {
        eprintln!("{line}");
    }
    // the search itself is one row for each node, so the stop saves what is left of the last level
    assert!(found_steps < full_steps, "the early stop saves work");
    assert!(rows <= 1021, "one row for each node, whatever the bound");
}

/// `n` nodes on a ring, each with three more relationships to nodes picked by a fixed formula, so
/// that there are very many cycles; and a node `n` that nothing joins.
fn tangle(n: i64) -> (Connection, Fixture, i64) {
    let (db, fixture) = hub(1);
    let mut data = String::from("DELETE FROM knows; DELETE FROM person;\n");
    for i in 0..=n {
        data.push_str(&format!("INSERT INTO person VALUES ({i}, 'p', 'x');\n"));
    }
    let mut id = 0;
    for i in 0..n {
        for to in [i + 1, i * 7 + 3, i * 13 + 5, i * 31 + 11] {
            id += 1;
            data.push_str(&format!(
                "INSERT INTO knows VALUES ({id}, {i}, {});\n",
                to % n
            ));
        }
    }
    db.execute_batch(&data).unwrap();
    (db, fixture, id)
}

#[test]
fn a_search_between_matched_nodes_takes_steps_by_the_relationships() {
    let mut unreached = Vec::new();
    for n in [2000, 8000] {
        let (db, fixture, edges) = tangle(n);
        for (arrow, ends) in [("->", 1), ("-", 2)] {
            let of = |to: i64| {
                let sql = sql_of(
                    &db,
                    &fixture,
                    &format!(
                        "MATCH (a:Person {{id: 0}}), (b:Person {{id: {to}}}) OPTIONAL MATCH p = shortestPath((a)-[:KNOWS*]{arrow}(b)) RETURN length(p)"
                    ),
                );
                run(&db, &sql)
            };
            let (near, far, none) = (of(1), of(n / 2), of(n));
            println!(
                "{n} nodes, {edges} relationships, {arrow}: neighbour {}, far {}, not joined {}",
                near.1, far.1, none.1
            );
            assert_eq!((near.0, far.0, none.0), (1, 1, 1));
            // a few instructions for each relationship in each direction, whatever the cycles
            assert!(
                i64::from(none.1) < 30 * ends * edges,
                "{n} {arrow}: {}",
                none.1
            );
            assert!(far.1 <= none.1 && near.1 < 1000, "{n} {arrow}");
            // with only the end named, the search runs once, from the end, and not from each node
            let sql = sql_of(
                &db,
                &fixture,
                &format!(
                    "MATCH p = shortestPath((a:Person)-[:KNOWS*]{arrow}(b:Person {{id: 1}})) WHERE a.id <> 1 RETURN length(p)"
                ),
            );
            let from_end = run(&db, &sql);
            println!("{n} {arrow}: only the end named {}", from_end.1);
            assert_eq!(from_end.0 as i64, n - 1);
            assert!(
                i64::from(from_end.1) < 80 * ends * edges,
                "{n} {arrow}: {}",
                from_end.1
            );
            unreached.push(none.1);
        }
    }
    // four times the graph, about four times the work
    for i in 0..2 {
        assert!(unreached[i + 2] < 5 * unreached[i], "{unreached:?}");
    }
}
