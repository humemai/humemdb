//! A property named like the keys that a result shows a node's labels and a relationship's type
//! under, `_labels` and `_type`, is read as any other property (#1404).

use std::collections::BTreeMap;

use humemdb::{Database, Value};

fn graph() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, _labels TEXT, _type TEXT);
         CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id),
             _type INTEGER, _labels INTEGER, PRIMARY KEY(src, dst));
         INSERT INTO person VALUES (1, 'l1', 't1'), (2, 'l2', 't2');
         INSERT INTO knows VALUES (1, 2, 7, 8);",
    )
    .unwrap();
    db
}

fn one_row(db: &Database, q: &str) -> Vec<Value> {
    let mut rows = db
        .cypher(q, &[])
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values();
    assert_eq!(rows.len(), 1, "{q}");
    rows.remove(0)
}

fn int(i: i64) -> Value {
    Value::Integer(i)
}

fn text(s: &str) -> Value {
    Value::Text(s.to_owned())
}

fn list(items: impl IntoIterator<Item = Value>) -> Value {
    Value::List(items.into_iter().collect())
}

fn map<const N: usize>(entries: [(&str, Value); N]) -> Value {
    Value::Map(BTreeMap::from(entries.map(|(k, v)| (k.to_owned(), v))))
}

const PATH: &str = "MATCH p = (:person)-[:knows*1..2]->() ";
const HOP: &str = "MATCH (a:person)-[r:knows]->(b) WITH collect(r) AS rs, collect(a) AS ns ";

#[test]
fn a_path_reads_and_filters_the_property() {
    let db = graph();
    for (test, n) in [
        ("all(r IN relationships(p) WHERE r._type = 7)", 1),
        ("all(r IN relationships(p) WHERE r._labels = 8)", 1),
        ("any(r IN relationships(p) WHERE r._type = 'knows')", 0),
        ("all(x IN nodes(p) WHERE x._labels STARTS WITH 'l')", 1),
        ("all(x IN nodes(p) WHERE x._type STARTS WITH 't')", 1),
    ] {
        let q = format!("{PATH}WHERE {test} RETURN count(*) AS n");
        assert_eq!(one_row(&db, &q), [int(n)], "{q}");
    }
    let q = format!(
        "{PATH}RETURN [r IN relationships(p) | r._type], [r IN relationships(p) | r._labels],
             [x IN nodes(p) | x._labels], [x IN nodes(p) | x._type]"
    );
    assert_eq!(
        one_row(&db, &q),
        [
            list([int(7)]),
            list([int(8)]),
            list([text("l1"), text("l2")]),
            list([text("t1"), text("t2")]),
        ]
    );
}

#[test]
fn an_item_of_a_list_reads_the_property_and_lists_its_keys() {
    let db = graph();
    let q = format!(
        "{HOP}RETURN rs[0]._type, head(rs)._labels, ns[0]._labels, [x IN ns | x._type], keys(rs[0]), keys(ns[0])"
    );
    assert_eq!(
        one_row(&db, &q),
        [
            int(7),
            int(8),
            text("l1"),
            list([text("t1")]),
            list([text("_labels"), text("_type")]),
            list([text("_labels"), text("_type"), text("id")]),
        ]
    );
}

#[test]
fn a_relationship_without_the_property_has_none() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY);
         CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id),
             PRIMARY KEY(src, dst));
         INSERT INTO person VALUES (1), (2);
         INSERT INTO knows VALUES (1, 2);",
    )
    .unwrap();
    let q = format!(
        "{PATH}RETURN [r IN relationships(p) | r._type], [x IN nodes(p) | x._labels],
             [r IN relationships(p) | keys(r)], [x IN nodes(p) | keys(x)]"
    );
    assert_eq!(
        one_row(&db, &q),
        [
            list([Value::Null]),
            list([Value::Null, Value::Null]),
            list([list([])]),
            list([list([text("id")]), list([text("id")])]),
        ]
    );
}

/// A returned map has one name for both, and shows the labels or the type under it.
#[test]
fn a_returned_map_shows_the_labels_and_the_type() {
    let db = graph();
    let node = map([
        ("_labels", list([text("person")])),
        ("_type", text("t1")),
        ("id", int(1)),
    ]);
    let rel = map([("_labels", int(8)), ("_type", text("knows"))]);
    let q = format!("{HOP}RETURN ns, rs, {{x: rs[0]}}");
    assert_eq!(
        one_row(&db, &q),
        [list([node]), list([rel.clone()]), map([("x", rel.clone())])]
    );
}

#[test]
fn an_infinite_property_keeps_the_names() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, x REAL);
         INSERT INTO person VALUES (1, 9e999);",
    )
    .unwrap();
    assert_eq!(
        one_row(&db, "MATCH (a:person) RETURN [a]"),
        [list([map([
            ("_labels", list([text("person")])),
            ("id", int(1)),
            ("x", Value::Real(f64::INFINITY)),
        ])])]
    );
}

#[test]
fn a_node_is_found_in_a_list_by_its_label_and_key() {
    let db = graph();
    let q = "MATCH (a:person)-[:knows]->(b) WITH a, b, collect(a) AS ns \
             WHERE a IN ns AND NOT b IN ns RETURN count(*) AS n";
    assert_eq!(one_row(&db, q), [int(1)]);
    let q = "MATCH (a:person)-[:knows]->(b) WITH a, b, collect(a) AS ns \
             WHERE a = head(ns) AND NOT b = head(ns) RETURN count(*) AS n";
    assert_eq!(one_row(&db, q), [int(1)]);
}

/// A map out of a list of mixed values can be turned into text, which shows a node inside it with
/// the same names.
#[test]
fn a_text_of_a_node_shows_the_same_names() {
    let db = graph();
    let q = "MATCH (a:person) WHERE a.id = 1 WITH [{n: a}, 's'] AS l \
             RETURN toString(l[0]), [toString(l[0])], '' + l[0]";
    let row = one_row(&db, q);
    let Value::Text(t) = &row[0] else {
        panic!("{row:?}")
    };
    assert!(t.contains("\"_labels\":[\"person\"]"), "{t}");
    assert!(!t.contains('\u{fdd0}'), "{t}");
    assert_eq!(row[1], list([text(t)]));
    assert_eq!(row[2], text(t));
}

/// The character that marks the keys of the tags is an ordinary one in a user's own text.
#[test]
fn the_mark_stays_in_a_users_text() {
    let db = graph();
    let user = "a\u{fdd0}b \u{fdd0}_type";
    let mut rows = db
        .cypher(
            "MATCH (a:person) WHERE a.id = 1 RETURN $x, [$x], [a, $x]",
            &[("x", text(user))],
        )
        .unwrap()
        .to_values();
    let row = rows.remove(0);
    assert_eq!(row[0], text(user));
    assert_eq!(row[1], list([text(user)]));
    let Value::List(items) = &row[2] else {
        panic!("{row:?}")
    };
    assert_eq!(items[1], text(user));
}
