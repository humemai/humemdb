//! Several labels on one table and one label over several tables (decided 2026-11-30, #102), run
//! on SQLite through the adapter. The keys of `entity` and `entity_person` repeat on purpose: a
//! node is one row of one table, so the table tells them apart.

use humemdb_conformance::Response;
use humemdb_conformance::cypher::{Compiler, adapt};
use rusqlite::Connection;
use serde_json::{Value, json};

fn db() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE entity (_key INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE entity_person (_key INTEGER PRIMARY KEY, name TEXT, loc TEXT);
         CREATE TABLE related (_key INTEGER PRIMARY KEY, _from INTEGER, _to INTEGER);
         CREATE TABLE related_pp (_key INTEGER PRIMARY KEY, _from INTEGER, _to INTEGER);
         INSERT INTO entity VALUES (1, 'Acme'), (2, 'Rome');
         INSERT INTO entity_person VALUES
           (1, 'Ann', '{\"srid\": 4326, \"coordinates\": [4.9, 52.37]}'), (2, 'Bob', NULL);
         INSERT INTO related VALUES (1, 1, 1);
         INSERT INTO related_pp VALUES (1, 1, 2);",
    )
    .unwrap();
    db
}

fn mapping(point: bool) -> Value {
    let prop = |n: &str, t: &str| json!({"name": n, "column": n, "type": t});
    let mut person = vec![prop("name", "string")];
    if point {
        person.push(prop("loc", "point"));
    }
    let rel = |table: &str, to: &str| {
        json!({"type": "RELATED", "kind": "junction", "table": table, "key": ["_key"],
               "from": {"table": "entity_person", "columns": ["_from"]},
               "to": {"table": to, "columns": ["_to"]}, "properties": []})
    };
    json!({
        "nodes": [
            {"table": "entity", "labels": ["Entity"], "key": ["_key"],
             "properties": [prop("name", "string")]},
            {"table": "entity_person", "labels": ["Person", "Entity"], "key": ["_key"],
             "properties": person},
        ],
        "relationships": [rel("related", "entity"), rel("related_pp", "entity_person")],
    })
}

fn answer(q: &str, point: bool) -> Response {
    Compiler.answer(q, &json!({}), &adapt(&mapping(point)), &db())
}

fn rows(q: &str) -> Vec<Vec<Value>> {
    match answer(q, false) {
        Response::Rows { rows, .. } => rows,
        other => panic!("{q}: {other:?}"),
    }
}

fn refused(q: &str, point: bool) -> String {
    match answer(q, point) {
        Response::Refused { feature, .. } => feature,
        other => panic!("{q}: {other:?}"),
    }
}

#[test]
fn a_variable_length_step_chains_hops_over_different_tables() {
    // RELATED joins Person to Entity (related) and Person to Person (related_pp)
    assert_eq!(
        rows("MATCH (p:Person {name: 'Ann'})-[:RELATED*1..2]->(x) RETURN x.name AS n ORDER BY n"),
        [["Acme"], ["Bob"]].map(|r| r.map(Value::from).to_vec())
    );
    // zero hops keep the start node, on the table both ends share
    assert_eq!(
        rows(
            "MATCH (p:Person {name: 'Ann'})-[:RELATED*0..2]->(x:Entity) RETURN x.name AS n ORDER BY n"
        ),
        [["Acme"], ["Ann"], ["Bob"]].map(|r| r.map(Value::from).to_vec())
    );
    assert_eq!(
        rows("MATCH (x)<-[:RELATED*2..3]-(p:Person) RETURN count(*) AS c"),
        [[Value::from(0)]]
    );
}

#[test]
fn a_label_on_two_tables_reads_both() {
    assert_eq!(
        rows("MATCH (e:Entity) RETURN e.name AS n ORDER BY n"),
        [["Acme"], ["Ann"], ["Bob"], ["Rome"]].map(|r| r.map(Value::from).to_vec())
    );
    // keys repeat across the tables, and the nodes are still four
    assert_eq!(
        rows("MATCH (e:Entity) RETURN count(DISTINCT e) AS c"),
        [[json!(4)]]
    );
    assert_eq!(
        rows("MATCH (e:Entity:Person) RETURN count(*) AS c"),
        [[json!(2)]]
    );
}

#[test]
fn every_row_carries_all_labels_of_its_table() {
    assert_eq!(
        rows("MATCH (p:Person) RETURN labels(p) AS l, p.name AS n ORDER BY n"),
        [
            [json!(["Entity", "Person"]), json!("Ann")],
            [json!(["Entity", "Person"]), json!("Bob")]
        ]
    );
    assert_eq!(
        rows("MATCH (p:Person {name: 'Bob'}) RETURN p"),
        [[json!({"$node": {"labels": ["Entity", "Person"], "properties": {"name": "Bob"}}})]]
    );
    // a label on a bound variable checks what it already is
    assert_eq!(
        rows("MATCH (p:Person) WITH p MATCH (p:Entity) RETURN count(*) AS c"),
        [[json!(2)]]
    );
    assert_eq!(
        refused(
            "MATCH (e:Entity) WITH e MATCH (e:Person) RETURN e.name",
            false
        ),
        "read.match.multi_label"
    );
}

#[test]
fn a_relationship_type_on_two_tables_reads_both() {
    assert_eq!(
        rows("MATCH (a:Person)-[:RELATED]->(b:Entity) RETURN a.name AS a, b.name AS b ORDER BY b"),
        [[json!("Ann"), json!("Acme")], [json!("Ann"), json!("Bob")]]
    );
    assert_eq!(
        rows("MATCH (a)-[:RELATED]->(b:Person) RETURN a.name AS a, b.name AS b"),
        [[json!("Ann"), json!("Bob")]]
    );
}

#[test]
fn an_id_names_the_table_and_compares_across_variables() {
    let id = |t: &str| json!({"$id": t});
    assert_eq!(
        rows("MATCH (e:Entity) RETURN id(e) AS i ORDER BY e.name"),
        [
            [id("entity:1")],
            [id("entity_person:1")],
            [id("entity_person:2")],
            [id("entity:2")]
        ]
    );
    assert_eq!(
        rows("MATCH (a:Entity), (b:Person) WHERE id(a) = id(b) RETURN count(*) AS c"),
        [[json!(2)]]
    );
}

#[test]
fn nodes_over_different_tables_compare_by_property_only() {
    assert_eq!(
        refused(
            "MATCH (a:Entity), (b:Person) WHERE a = b RETURN a.name",
            false
        ),
        "read.where"
    );
}

#[test]
fn a_point_is_refused_where_it_is_read() {
    assert_eq!(
        refused("MATCH (p:Person) RETURN p", true),
        "read.values.point"
    );
    assert_eq!(
        refused("MATCH (p:Person) RETURN p.loc AS l", true),
        "read.values.point"
    );
    assert_eq!(
        refused("MATCH (e:Entity) RETURN properties(e) AS p", true),
        "read.values.point"
    );
    match answer("MATCH (p:Person) RETURN p.name AS n ORDER BY n", true) {
        Response::Rows { rows, .. } => assert_eq!(rows, [[json!("Ann")], [json!("Bob")]]),
        other => panic!("{other:?}"),
    }
}
