//! `type()` and `labels()` of a node or relationship that is an item of a list, and a node out of
//! a list of mixed values, which is no text (#1423).

use humemdb::{Database, Value};

fn graph() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id),
             PRIMARY KEY(src, dst));
         INSERT INTO person VALUES (1, 'ann'), (2, 'bo');
         INSERT INTO knows VALUES (1, 2);",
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

fn refused(db: &Database, q: &str, message: &str) {
    let error = db.cypher(q, &[]).expect_err(q).to_string();
    assert!(error.contains(message), "{q}: {error}");
}

fn text(s: &str) -> Value {
    Value::Text(s.to_owned())
}

fn list(items: impl IntoIterator<Item = Value>) -> Value {
    Value::List(items.into_iter().collect())
}

fn knows() -> Value {
    text("knows")
}

fn person() -> Value {
    list([text("person")])
}

const PATH: &str = "MATCH p = (:person)-[:knows*1..2]->() ";
const HOP: &str = "MATCH (a:person)-[r:knows]->(b) ";

#[test]
fn an_item_of_a_path_list_has_its_type_or_labels() {
    let db = graph();
    let q = format!(
        "{PATH}RETURN [r IN relationships(p) | type(r)], [n IN nodes(p) | labels(n)],
             type(relationships(p)[0]), labels(head(nodes(p))), type(last(relationships(p))),
             [r IN relationships(p) WHERE type(r) = 'knows' | 1]"
    );
    assert_eq!(
        one_row(&db, &q),
        [
            list([knows()]),
            list([person(), person()]),
            knows(),
            person(),
            knows(),
            list([Value::Integer(1)]),
        ]
    );
    let q = format!("{PATH}RETURN type(relationships(p)[9]), labels(nodes(p)[9])");
    assert_eq!(one_row(&db, &q), [Value::Null, Value::Null]);
}

#[test]
fn an_item_of_a_collected_or_nested_list_has_them() {
    let db = graph();
    let q = format!(
        "{HOP}WITH collect(r) AS rs, collect(a) AS ns
         RETURN type(rs[0]), labels(ns[0]), [x IN rs | type(x)], [x IN [ns, ns] | labels(x[0])],
             [x IN [ns] | [y IN x | labels(y)]]"
    );
    assert_eq!(
        one_row(&db, &q),
        [
            knows(),
            person(),
            list([knows()]),
            list([person(), person()]),
            list([list([person()])]),
        ]
    );
    let q = format!(
        "{HOP}WITH {{n: a, r: [r]}} AS m WITH m.n AS n, m.r[0] AS r RETURN labels(n), type(r)"
    );
    assert_eq!(one_row(&db, &q), [person(), knows()]);
}

#[test]
fn an_unwound_item_has_them() {
    let db = graph();
    // with nothing else that reads the list, `x` stays the relationship itself
    let q = format!("{HOP}WITH collect(r) AS rs UNWIND rs AS x RETURN type(x)");
    assert_eq!(one_row(&db, &q), [knows()]);
    // here the list is read again, so `x` is a value out of it
    let q = format!("{HOP}WITH collect(a) AS ns UNWIND ns AS x RETURN labels(x), size(ns)");
    assert_eq!(one_row(&db, &q), [person(), Value::Integer(1)]);
}

#[test]
fn a_null_item_gives_null() {
    let db = graph();
    let q = format!(
        "{HOP}WITH [a, r, null] AS l RETURN labels(l[0]), type(l[1]), labels(l[2]), type(l[2])"
    );
    assert_eq!(
        one_row(&db, &q),
        [person(), knows(), Value::Null, Value::Null]
    );
    let q = format!("{HOP}WITH [r, null] AS l RETURN [x IN l | type(x)], type(null), labels(null)");
    assert_eq!(
        one_row(&db, &q),
        [list([knows(), Value::Null]), Value::Null, Value::Null]
    );
}

#[test]
fn a_write_filters_by_what_an_item_gives() {
    let db = graph();
    db.cypher(
        "MATCH (a:person)-[r:knows]->(b) WITH collect(r) AS rs, b
         WHERE type(rs[0]) = 'knows' SET b.name = 'met'",
        &[],
    )
    .unwrap();
    assert_eq!(
        one_row(&db, "MATCH (b:person {id: 2}) RETURN b.name"),
        [text("met")]
    );
}

#[test]
fn an_item_of_another_kind_is_a_type_error() {
    let db = graph();
    for item in ["r", "1", "true", "'s'", "'{}'", "{k: 1}", "[1]"] {
        let q = format!("{HOP}WITH [a, {item}] AS l RETURN labels(l[1])");
        refused(&db, &q, "TypeError: labels() takes a node");
    }
    let q = format!("{HOP}WITH [a, r] AS l RETURN type(l[0])");
    refused(&db, &q, "TypeError: type() takes a relationship");
    let q = format!("{HOP}WITH [a, 1] AS l UNWIND l AS x RETURN labels(x)");
    refused(&db, &q, "TypeError: labels() takes a node");
}

#[test]
fn a_type_known_before_the_query_runs_is_refused_then() {
    let db = graph();
    for (what, function) in [("type(ns[0])", "type"), ("labels(rs[0])", "labels")] {
        let q = format!("{HOP}WITH collect(r) AS rs, collect(a) AS ns RETURN {what}");
        refused(&db, &q, &format!("{function} does not take this argument"));
    }
}

#[test]
fn a_node_out_of_a_mixed_list_is_no_text() {
    let db = graph();
    for item in ["a", "r"] {
        let with = format!("{HOP}WITH [{item}, 's', 1] AS l ");
        for what in [
            "toString(l[0])",
            "size(toString(l[0]))",
            "toString(head(l))",
            "[x IN l | toString(x)]",
            "toUpper(l[0])",
            "toLower(l[0])",
            "trim(l[0])",
            "ltrim(l[0])",
            "rtrim(l[0])",
        ] {
            refused(&db, &format!("{with}RETURN {what}"), "TypeError");
        }
        for what in [
            "l[0] + 's'",
            "'s' + l[0]",
            "l[0] + l[1]",
            "l[1] + l[0]",
            "l[0] + 1",
        ] {
            refused(
                &db,
                &format!("{with}RETURN {what}"),
                "TypeError: + does not join",
            );
        }
        refused(
            &db,
            &format!("{with}UNWIND l AS x RETURN toString(x)"),
            "TypeError",
        );
    }
}

#[test]
fn a_chain_of_additions_over_a_mixed_list_stays_small() {
    let db = graph();
    let ones = " + 1".repeat(30);
    let q = format!("{HOP}WITH [a, 1] AS l RETURN l[1]{ones}");
    assert_eq!(one_row(&db, &q), [Value::Integer(31)]);
    let items = " + l[1]".repeat(30);
    let q = format!("{HOP}WITH [a, 1] AS l RETURN l[1]{items}");
    assert_eq!(one_row(&db, &q), [Value::Integer(31)]);
}

#[test]
fn a_null_in_a_json_column_gives_null() {
    let db = graph();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, body JSON); INSERT INTO doc VALUES (1, 'null');",
    )
    .unwrap();
    let q = "MATCH (d:doc) RETURN labels(d.body), type(d.body)";
    assert_eq!(one_row(&db, q), [Value::Null, Value::Null]);
}

#[test]
fn the_other_items_of_a_mixed_list_are_still_text() {
    let db = graph();
    let q = format!(
        "{HOP}WITH [a, 's', 1, null] AS l
         RETURN toString(l[1]), toString(l[2]), toString(l[3]), l[1] + 'x', l[2] + 1,
             toUpper(l[1]), l[0] + l[3], l[3] + l[0]"
    );
    assert_eq!(
        one_row(&db, &q),
        [
            text("s"),
            text("1"),
            Value::Null,
            text("sx"),
            Value::Integer(2),
            text("S"),
            Value::Null,
            Value::Null,
        ]
    );
    // a property of a node that went into a map is a value like any other
    let q = format!("{HOP}WITH {{n: a}} AS m RETURN toString(m.n.name), m.n.name + '!'");
    assert_eq!(one_row(&db, &q), [text("ann"), text("ann!")]);
}

#[cfg(feature = "analytics")]
#[test]
fn duckdb_reads_the_type_and_labels_of_an_item() {
    let db = graph();
    let q =
        format!("{HOP}WITH collect(r) AS rs, collect(a) AS ns RETURN type(rs[0]), labels(ns[0])");
    let read = db.cypher_on(&q, &[], humemdb::Engine::DuckDb);
    match read {
        Ok(routed) => assert_eq!(routed.rows.to_values(), [[knows(), person()]]),
        Err(e) => panic!("{e}"),
    }
}
