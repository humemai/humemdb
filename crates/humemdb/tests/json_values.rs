//! A value of a JSON column or of an open graph keeps its JSON type however it is reached, and
//! `IN` and `size()` follow the same rules as `UNWIND` (#1034).

use humemdb::{Database, Options, Value};

/// `(d:doc)` with `meta`, a column declared `JSON`, and `(p:person)` in the open graph.
fn db(meta: &str) -> Database {
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    db.cypher("CREATE (:person {name: 'a', tags: 'plain', n: 5})", &[])
        .unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, meta JSON); \
         INSERT INTO doc VALUES (1, '{meta}'); \
         CREATE PROPERTY GRAPH g VERTEX TABLES (doc PROPERTIES (id, CAST(meta AS JSON) AS meta))"
    ))
    .unwrap();
    db
}

fn one(db: &Database, cypher: &str) -> Value {
    let rows = db
        .cypher(cypher, &[])
        .unwrap_or_else(|e| panic!("{cypher}: {e}"))
        .to_values();
    assert_eq!(rows.len(), 1, "{cypher}: {rows:?}");
    rows[0][0].clone()
}

/// The ways to the value of `d.meta`, as a `WITH` that binds it to `v`.
const WAYS: [&str; 8] = [
    "WITH d.meta AS v",
    "WITH properties(d).meta AS v",
    "WITH {m: d.meta}.m AS v",
    "WITH collect(d.meta) AS ms WITH ms[0] AS v",
    "WITH collect(d.meta) AS ms WITH head(ms) AS v",
    "WITH collect(d.meta) AS ms WITH last(ms) AS v",
    "WITH head(collect(d.meta)) AS v",
    "WITH collect(d.meta) AS ms UNWIND ms AS v",
];

/// The same, written into the expression that uses it.
const DIRECT: [&str; 5] = [
    "d.meta",
    "properties(d).meta",
    "{m: d.meta}.m",
    "[d.meta][0]",
    "head([d.meta])",
];

#[test]
fn a_value_keeps_its_type_however_it_is_reached() {
    let text = |s: &str| Value::Text(s.into());
    for (stored, want, size) in [
        ("\"abc\"", text("abc"), Some(3)),
        ("\"12\"", text("12"), Some(2)),
        ("true", Value::Boolean(true), None),
        ("7", Value::Integer(7), None),
    ] {
        let db = db(stored);
        let literal = match &want {
            Value::Text(s) => format!("'{s}'"),
            Value::Integer(i) => i.to_string(),
            _ => "true".to_owned(),
        };
        let mut queries = Vec::new();
        for way in WAYS {
            queries.push((format!("MATCH (d:doc) {way} "), "v".to_owned()));
        }
        for direct in DIRECT {
            queries.push(("MATCH (d:doc) ".to_owned(), direct.to_owned()));
        }
        for (head, v) in queries {
            let q = format!("{head}UNWIND {v} AS x RETURN x");
            assert_eq!(one(&db, &q), want, "{stored}: {q}");
            for test in [
                format!("{literal} IN {v}"),
                format!("any(x IN {v} WHERE x = {literal})"),
                format!("all(x IN {v} WHERE x = {literal})"),
                format!("single(x IN {v} WHERE x = {literal})"),
                format!("NOT none(x IN {v} WHERE x = {literal})"),
                format!("[x IN {v}] = [{literal}]"),
            ] {
                let q = format!("{head}RETURN {test}");
                assert_eq!(one(&db, &q), Value::Boolean(true), "{stored}: {q}");
            }
            let q = format!("{head}RETURN size({v})");
            let want_size = Value::Integer(size.unwrap_or(0));
            assert_eq!(one(&db, &q), want_size, "{stored}: {q}");
        }
    }
}

#[test]
fn in_takes_a_map_as_one_value_and_a_list_as_it_is() {
    let map = db("{\"k\": 1}");
    for v in DIRECT {
        let q = format!("MATCH (d:doc) RETURN 1 IN {v}");
        assert_eq!(one(&map, &q), Value::Boolean(false), "{q}");
        let q = format!("MATCH (d:doc) RETURN {{k: 1}} IN {v}");
        assert_eq!(one(&map, &q), Value::Boolean(true), "{q}");
    }
    let list = db("[1, \"a\", true]");
    for v in DIRECT {
        let q = format!("MATCH (d:doc) RETURN 'a' IN {v} AND size({v}) = 3 AND NOT 'b' IN {v}");
        assert_eq!(one(&list, &q), Value::Boolean(true), "{q}");
    }
}

#[test]
fn in_and_size_take_a_stored_string() {
    let db = db("null");
    for (test, want) in [
        ("'plain' IN p.tags", Value::Boolean(true)),
        ("'pla' IN p.tags", Value::Boolean(false)),
        ("size(p.tags)", Value::Integer(5)),
        ("5 IN p.n", Value::Boolean(true)),
        ("size(p.n)", Value::Integer(0)),
        ("size(p.missing)", Value::Null),
        ("'x' IN p.missing", Value::Null),
    ] {
        let q = format!("MATCH (p:person) RETURN {test}");
        assert_eq!(one(&db, &q), want, "{q}");
    }
}
