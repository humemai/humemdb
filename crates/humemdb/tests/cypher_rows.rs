//! Statements that changed or deleted the wrong rows in 0.4.1 (#820), through the engine: the
//! direct write paths (`MATCH` by key with `SET` or `DELETE`, `UNWIND` of rows) and the open
//! graph, which the compiler's conformance cases do not reach. A value that a map, a list, or a
//! parameter holds is compared as Cypher compares it, whatever the column beside it stores.

use std::collections::BTreeMap;

use humemdb::{Database, Options, Value};

fn text(s: &str) -> Value {
    Value::Text(s.to_owned())
}

fn map(entries: &[(&str, Value)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect::<BTreeMap<_, _>>(),
    )
}

fn ids(db: &Database, q: &str, p: &[(&str, Value)]) -> Vec<i64> {
    let mut v: Vec<i64> = db
        .cypher(q, p)
        .unwrap()
        .to_values()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{other:?}"),
        })
        .collect();
    v.sort();
    v
}

/// Four people over a table of integers, as the report of #820 has them.
fn people() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER);
         INSERT INTO person VALUES (1,'Ada',30),(2,'Bob',NULL),(3,NULL,30),(4,'Dan',40);
         CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person);",
    )
    .unwrap();
    db
}

#[test]
fn a_key_of_another_type_finds_no_row_on_the_direct_paths() {
    for key in [text("3"), Value::Boolean(true), Value::Null] {
        let db = people();
        db.cypher(
            "MATCH (p:Person {id: $k}) SET p.name = 'hit'",
            &[("k", key.clone())],
        )
        .unwrap();
        db.cypher("MATCH (p:Person {id: $k}) DETACH DELETE p", &[("k", key)])
            .unwrap();
        assert_eq!(ids(&db, "MATCH (p:Person) RETURN p.id", &[]), [1, 2, 3, 4]);
        assert_eq!(
            ids(&db, "MATCH (p:Person {name: 'hit'}) RETURN p.id", &[]),
            Vec::<i64>::new()
        );
    }
    // the integer 3 and the float 3.0 are one number
    let db = people();
    db.cypher(
        "MATCH (p:Person {id: $k}) DETACH DELETE p",
        &[("k", Value::Real(3.0))],
    )
    .unwrap();
    assert_eq!(ids(&db, "MATCH (p:Person) RETURN p.id", &[]), [1, 2, 4]);
}

#[test]
fn rows_of_other_types_find_no_row_when_unwound_and_matched() {
    let rows = Value::List(vec![
        map(&[("id", text("3")), ("name", text("a"))]),
        map(&[("id", Value::Integer(4)), ("name", text("b"))]),
        map(&[("id", Value::Boolean(true)), ("name", text("c"))]),
        map(&[("id", Value::Null), ("name", text("d"))]),
    ]);
    let db = people();
    db.cypher(
        "UNWIND $rows AS r MATCH (p:Person {id: r.id}) SET p.name = r.name",
        &[("rows", rows.clone())],
    )
    .unwrap();
    assert_eq!(
        ids(&db, "MATCH (p:Person) WHERE p.name = 'b' RETURN p.id", &[]),
        [4]
    );
    assert_eq!(
        ids(
            &db,
            "MATCH (p:Person) WHERE p.name IN ['a', 'c', 'd'] RETURN p.id",
            &[]
        ),
        Vec::<i64>::new()
    );
    db.cypher(
        "UNWIND $rows AS r MATCH (p:Person {id: r.id}) DETACH DELETE p",
        &[("rows", rows)],
    )
    .unwrap();
    assert_eq!(ids(&db, "MATCH (p:Person) RETURN p.id", &[]), [1, 2, 3]);
}

#[test]
fn collected_nodes_are_found_by_identity_and_a_null_list_deletes_nothing() {
    let db = people();
    db.cypher(
        "MATCH (p:Person) WHERE p.id < 3 WITH collect(p) AS keep \
         MATCH (q:Person) WHERE NOT q IN keep DETACH DELETE q",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&db, "MATCH (p:Person) RETURN p.id", &[]), [1, 2]);
    let db = people();
    db.cypher(
        "MATCH (p:Person) WHERE NOT p.id IN $m.ids DETACH DELETE p",
        &[("m", map(&[]))],
    )
    .unwrap();
    assert_eq!(ids(&db, "MATCH (p:Person) RETURN p.id", &[]), [1, 2, 3, 4]);
    // an empty list holds nothing: every row is not in it
    let db = people();
    db.cypher(
        "MATCH (p:Person) WHERE NOT p.id IN $l DETACH DELETE p",
        &[("l", Value::List(Vec::new()))],
    )
    .unwrap();
    assert_eq!(
        ids(&db, "MATCH (p:Person) RETURN p.id", &[]),
        Vec::<i64>::new()
    );
}

#[test]
fn a_null_list_is_no_row_to_unwind_and_nothing_to_create() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT);
         CREATE PROPERTY GRAPH h VERTEX TABLES (city LABEL City);",
    )
    .unwrap();
    db.cypher(
        "UNWIND $l AS x CREATE (:City {id: 9, name: 'new'})",
        &[("l", Value::Null)],
    )
    .unwrap();
    assert_eq!(
        ids(&db, "MATCH (c:City) RETURN c.id", &[]),
        Vec::<i64>::new()
    );
    let size = db
        .cypher("RETURN size($l) AS n", &[("l", Value::Null)])
        .unwrap()
        .to_values();
    assert_eq!(size, vec![vec![Value::Null]]);
}

#[test]
fn a_property_nobody_declared_keeps_its_type_in_the_open_graph() {
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    db.cypher(
        "CREATE (:Thing {id: 1, flag: true, n: 1, s: '3', tags: ['a']}), \
         (:Thing {id: 2, flag: false, n: 2, s: 'x'})",
        &[],
    )
    .unwrap();
    let one = |q: &str| ids(&db, q, &[]);
    // a stored true is not 1, and a stored text is not a number
    assert_eq!(
        one("MATCH (t:Thing) WHERE t.flag = 1 RETURN t.id"),
        Vec::<i64>::new()
    );
    assert_eq!(
        one("MATCH (t:Thing) WHERE t.flag IN [1] RETURN t.id"),
        Vec::<i64>::new()
    );
    assert_eq!(
        one("MATCH (t:Thing) WHERE t.flag IN [true] RETURN t.id"),
        [1]
    );
    assert_eq!(
        one("MATCH (t:Thing) WHERE t.s = 3 RETURN t.id"),
        Vec::<i64>::new()
    );
    assert_eq!(
        one("MATCH (t:Thing) WHERE t.s > 2 RETURN t.id"),
        Vec::<i64>::new()
    );
    assert_eq!(one("MATCH (t:Thing) WHERE t.n > 1 RETURN t.id"), [2]);
    // a property a node does not have is null, so it is in no list and not out of one
    assert_eq!(one("MATCH (t:Thing) WHERE 'a' IN t.tags RETURN t.id"), [1]);
    assert_eq!(
        one("MATCH (t:Thing) WHERE NOT 'a' IN t.tags RETURN t.id"),
        Vec::<i64>::new()
    );
    // a value a map holds meets a stored number as Cypher meets it
    let key = |v: Value| -> Vec<i64> {
        ids(
            &db,
            "MATCH (t:Thing) WHERE t.n = $m.k RETURN t.id",
            &[("m", map(&[("k", v)]))],
        )
    };
    assert_eq!(key(text("2")), Vec::<i64>::new());
    assert_eq!(key(Value::Boolean(true)), Vec::<i64>::new());
    assert_eq!(key(Value::Real(2.0)), [2]);
    // the write paths take the same rule
    db.cypher(
        "MATCH (t:Thing) WHERE NOT t.id IN $m.ids SET t.s = 'gone'",
        &[("m", map(&[]))],
    )
    .unwrap();
    assert_eq!(
        one("MATCH (t:Thing) WHERE t.s = 'gone' RETURN t.id"),
        Vec::<i64>::new()
    );
}
