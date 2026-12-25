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

#[test]
fn in_over_a_stored_null_is_null_for_a_value_that_carries_its_type() {
    for meta in ["null", "[null]"] {
        let db = db(meta);
        let q = "MATCH (p:person), (d:doc) RETURN p.tags IN d.meta";
        assert_eq!(one(&db, q), Value::Null, "{meta}: {q}");
    }
}

#[test]
fn size_of_a_number_that_is_not_stored_raises() {
    let db = db("null");
    let rows = Value::List(vec![Value::List(vec![
        Value::Text("ab".into()),
        Value::Boolean(true),
    ])]);
    let q = "UNWIND $rows AS r UNWIND r AS x RETURN size(x)";
    let error = db.cypher(q, &[("rows", rows)]).expect_err(q).to_string();
    assert!(error.contains("size() takes a string or a list"), "{error}");
}

#[test]
fn coalesce_and_case_keep_the_type() {
    let db = db("\"abc\"");
    for v in [
        "coalesce(d.meta, [])",
        "coalesce(properties(d).meta, [])",
        "coalesce(properties(d).meta, d.meta)",
        "coalesce(head([d.meta]), 'x')",
        "CASE WHEN d.id = 1 THEN d.meta ELSE [] END",
        "CASE WHEN d.id = 1 THEN properties(d).meta ELSE {a: 1} END",
    ] {
        let q = format!("MATCH (d:doc) UNWIND {v} AS x RETURN x");
        assert_eq!(one(&db, &q), Value::Text("abc".into()), "{q}");
        let q = format!("MATCH (d:doc) RETURN size({v})");
        assert_eq!(one(&db, &q), Value::Integer(3), "{q}");
        let q = format!("MATCH (d:doc) RETURN 'abc' IN {v}");
        assert_eq!(one(&db, &q), Value::Boolean(true), "{q}");
        let q = format!("MATCH (d:doc) RETURN {v}");
        assert_eq!(one(&db, &q), Value::Text("abc".into()), "{q}");
    }
    let q = "MATCH (d:doc) WITH head(collect(d.meta)) AS v RETURN size(coalesce(v, []))";
    assert_eq!(one(&db, q), Value::Integer(3), "{q}");
}

#[test]
fn head_of_a_collect_is_returned_with_its_type() {
    for (stored, want) in [
        ("\"abc\"", Value::Text("abc".into())),
        ("\"12\"", Value::Text("12".into())),
        ("true", Value::Boolean(true)),
        ("7", Value::Integer(7)),
    ] {
        let db = db(stored);
        for q in [
            "MATCH (d:doc) RETURN head(collect(d.meta))",
            "MATCH (d:doc) RETURN last(collect(d.meta))",
            "MATCH (d:doc) WITH head(collect(d.meta)) AS v RETURN v",
        ] {
            assert_eq!(one(&db, q), want, "{stored}: {q}");
        }
    }
}

#[test]
fn a_variable_that_only_a_filter_reads_keeps_its_type() {
    let abc = db("\"abc\"");
    let q = "MATCH (d:doc) WITH properties(d).meta AS v WITH 1 AS one WHERE 'abc' IN v RETURN one";
    assert_eq!(one(&abc, q), Value::Integer(1), "{q}");
}

#[test]
fn head_last_and_an_index_of_a_stored_string_are_null() {
    let db = db("null");
    for q in [
        "MATCH (p:person) RETURN head(p.tags)",
        "MATCH (p:person) RETURN last(p.tags)",
        "MATCH (p:person) RETURN p.tags[0]",
        "MATCH (p:person) WITH p.tags AS t RETURN head(t)",
        "MATCH (p:person) WITH p.tags AS t RETURN t[0]",
    ] {
        assert_eq!(one(&db, q), Value::Null, "{q}");
    }
}

#[test]
fn size_of_a_stored_number_or_boolean_is_0_on_every_path() {
    let db = db("true");
    for q in [
        "MATCH (p:person) RETURN size(p.n)",
        "MATCH (p:person) WITH p.n AS v RETURN size(v)",
        "MATCH (p:person) WITH collect(p.n) AS ns RETURN size(head(ns))",
        "MATCH (p:person) WITH collect(p.n) AS ns UNWIND ns AS v RETURN size(v)",
        "MATCH (p:person) WITH {a: p.n} AS m RETURN size(m.a)",
        "MATCH (d:doc) WITH properties(d).meta AS v RETURN size(v)",
        "MATCH (d:doc) WITH d.meta AS v WITH 1 AS one, v AS w RETURN size(w)",
    ] {
        assert_eq!(one(&db, q), Value::Integer(0), "{q}");
    }
}

#[test]
fn in_compares_a_map_and_a_list_whatever_the_order_of_the_keys() {
    let map = db("{\"a\": 1, \"b\": 2}");
    for q in [
        "MATCH (d:doc) RETURN {b: 2, a: 1} IN d.meta",
        "MATCH (d:doc) RETURN d.meta IN d.meta",
        "MATCH (d:doc) RETURN properties(d).meta IN d.meta",
    ] {
        assert_eq!(one(&map, q), Value::Boolean(true), "{q}");
    }
    let q = "MATCH (d:doc) RETURN {a: 1} IN d.meta";
    assert_eq!(one(&map, q), Value::Boolean(false), "{q}");
    let list = db("[{\"a\": 1, \"b\": 2}, \"[1]\"]");
    let q = "MATCH (d:doc) RETURN {b: 2, a: 1} IN d.meta AND NOT [1] IN d.meta";
    assert_eq!(one(&list, q), Value::Boolean(true), "{q}");
}

#[test]
fn coalesce_of_one_argument_is_that_argument() {
    let db = db("null");
    let q = "MATCH (p:person) RETURN coalesce(p.tags)";
    assert_eq!(one(&db, q), Value::Text("plain".into()), "{q}");
}

#[test]
fn coalesce_and_case_take_text_that_is_not_json_as_a_string() {
    let db = db("hello");
    for v in [
        "coalesce(d.meta, 'none')",
        "coalesce(d.meta, [])",
        "CASE WHEN d.id = 1 THEN d.meta ELSE 'n/a' END",
    ] {
        let q = format!("MATCH (d:doc) RETURN {v}");
        assert_eq!(one(&db, &q), Value::Text("hello".into()), "{q}");
        let q = format!("MATCH (d:doc) RETURN size({v})");
        assert_eq!(one(&db, &q), Value::Integer(5), "{q}");
    }
}

#[test]
fn coalesce_of_a_column_equals_the_column() {
    for stored in [
        "\"abc\"",
        "\"12\"",
        "true",
        "7",
        "[1, 2]",
        "{\"a\": 1, \"b\": 2}",
        "hello",
    ] {
        let db = db(stored);
        for v in ["coalesce(d.meta, [])", "properties(d).meta"] {
            // (a map of a column that is not JSON cannot be built)
            if stored == "hello" && v.starts_with("properties") {
                continue;
            }
            for (test, want) in [
                (format!("{v} = d.meta"), true),
                (format!("d.meta = {v}"), true),
                (format!("{v} <> d.meta"), false),
                (format!("{v} IN [d.meta]"), true),
                (format!("d.meta IN [{v}]"), true),
            ] {
                let q = format!("MATCH (d:doc) RETURN {test}");
                assert_eq!(one(&db, &q), Value::Boolean(want), "{stored}: {q}");
            }
        }
    }
}

#[test]
fn a_column_is_found_in_a_stored_list_by_its_json_value() {
    for stored in ["\"abc\"", "true", "7", "{\"a\": 1}"] {
        let db = db(stored);
        let q = "MATCH (d:doc) RETURN d.meta IN d.meta";
        assert_eq!(one(&db, q), Value::Boolean(true), "{stored}: {q}");
    }
}

/// The type of each branch was asked twice, so `n` nested calls took `2^n` steps.
#[test]
fn nested_coalesce_is_planned_at_once() {
    let db = db("\"abc\"");
    let mut v = "properties(d).meta".to_owned();
    for _ in 0..30 {
        v = format!("coalesce({v}, d.meta)");
    }
    let started = std::time::Instant::now();
    let q = format!("MATCH (d:doc) RETURN {v}");
    assert_eq!(one(&db, &q), Value::Text("abc".into()), "{q}");
    let took = started.elapsed().as_secs_f64();
    assert!(took < 5.0, "{took} s");
}
