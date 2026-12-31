//! A value of a JSON column or of a `DYNAMIC PROPERTIES` column keeps its JSON type however it is reached, and
//! `IN` and `size()` follow the same rules as `UNWIND` (#1034).

use humemdb::{Database, Value};

/// `(d:doc)` with `meta`, a column declared `JSON`, and `(p:person)`, whose properties are in a
/// `DYNAMIC PROPERTIES` column.
fn db(meta: &str) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, meta JSON); \
         CREATE TABLE person(id INTEGER PRIMARY KEY, props TEXT); \
         INSERT INTO doc VALUES (1, '{meta}'); \
         CREATE PROPERTY GRAPH g VERTEX TABLES (doc PROPERTIES (id, CAST(meta AS JSON) AS meta), \
         person PROPERTIES (id) DYNAMIC PROPERTIES (props))"
    ))
    .unwrap();
    db.cypher("CREATE (:person {name: 'a', tags: 'plain', n: 5})", &[])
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
fn written_lists_compare_json_by_value_in_both_directions() {
    for (stored, value) in [
        ("[1, 2]", "[1, 2]"),
        ("[1, 2]", "[1, 2.0]"),
        (r#"{"a": 1, "b": 2}"#, "{b: 2, a: 1}"),
    ] {
        let db = db(stored);
        for test in [
            format!("d.meta = {value}"),
            format!("d.meta IN [{value}]"),
            format!("{value} IN [d.meta]"),
        ] {
            let q = format!("MATCH (d:doc) RETURN {test}");
            assert_eq!(one(&db, &q), Value::Boolean(true), "{q}");
        }
    }
}

#[test]
fn bound_and_collected_lists_keep_sqlite_blob_text() {
    let db = db("[1, 2]");
    db.execute_batch(
        "UPDATE doc SET meta=CAST('[1,2]' AS BLOB); INSERT INTO doc VALUES (2, '[1, 2]')",
    )
    .unwrap();
    let items = Value::List(vec![
        Value::List(vec![Value::Integer(1), Value::Integer(2)]),
        Value::Text("x".into()),
    ]);
    let q = "MATCH (d:doc) WHERE d.id = 1 RETURN d.meta IN $items";
    let rows = db.cypher(q, &[("items", items)]).unwrap();
    assert_eq!(rows.to_values(), vec![vec![Value::Boolean(true)]], "{q}");
    let q = "MATCH (a:doc), (c:doc) WHERE a.id = 1 AND c.id = 2 WITH a, collect(c.meta) AS items RETURN a.meta IN items";
    assert_eq!(one(&db, q), Value::Boolean(true), "{q}");
}

#[test]
fn lists_of_lists_keep_value_equality_when_bound() {
    let db = db("[1, 2]");
    let q = "MATCH (d:doc) WITH d, [[1, 2.0]] AS items RETURN d.meta IN items";
    assert_eq!(one(&db, q), Value::Boolean(true), "{q}");
    let items = Value::List(vec![Value::List(vec![Value::Integer(1), Value::Real(2.0)])]);
    for q in [
        "MATCH (d:doc) RETURN d.meta IN $items",
        "RETURN [1, 2] IN $items",
    ] {
        let rows = db.cypher(q, &[("items", items.clone())]).unwrap();
        assert_eq!(rows.to_values()[0][0], Value::Boolean(true), "{q}");
    }
}

#[test]
fn stored_lists_accept_sqlite_json_formats() {
    let db = db("[1, 2]");
    for stored in ["'[[1,2,],]'", "jsonb('[[1,2]]')"] {
        db.execute_batch(&format!("UPDATE doc SET meta = {stored}"))
            .unwrap();
        let q = "MATCH (d:doc) RETURN [1, 2] IN d.meta";
        assert_eq!(one(&db, q), Value::Boolean(true), "{stored}");
    }
}

#[test]
fn mixed_candidates_keep_sql_comparisons() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, meta JSON, raw BLOB, t TEXT);
        INSERT INTO doc VALUES (1, '[1,2]', x'ff00', CAST(x'ff' AS TEXT))",
    )
    .unwrap();
    let mut wrong = Vec::new();
    for (stored, test, want) in [
        (
            "'[{\"a\":1}]'",
            "d.meta IN [d.raw, [1]]",
            Value::Boolean(false),
        ),
        (
            "'hello'",
            "d.meta IN [d.t, 'hello', [1]]",
            Value::Boolean(true),
        ),
        ("'5'", "d.meta IN ['5', null]", Value::Boolean(true)),
        ("'5'", "d.meta IN ['5', [2]]", Value::Boolean(true)),
        ("0.1+0.2", "d.meta IN [0.1+0.2, [1]]", Value::Boolean(true)),
        ("0.1+0.2", "d.meta IN [d.meta]", Value::Boolean(true)),
        (
            "0.1+0.2",
            "coalesce(d.meta, d.meta) IN [0.1+0.2, [1]]",
            Value::Boolean(true),
        ),
        ("0.1+0.2", "d.meta IN [0.3, [1]]", Value::Boolean(false)),
        (
            r#"'["doc",1]'"#,
            "d.meta IN [coalesce(id(d), 'x'), [3]]",
            Value::Boolean(true),
        ),
        ("jsonb('[1,2]')", "d.meta IN [[1,2]]", Value::Boolean(true)),
        ("jsonb('[1,2]')", "d.meta IN [d.meta]", Value::Boolean(true)),
        (
            "jsonb('[1,2]')",
            "coalesce(d.meta, d.meta) IN [d.raw, [3]]",
            Value::Boolean(false),
        ),
        (
            "jsonb('[1,2]')",
            "coalesce(null, d.meta) IN ['[1,2]', [1,2]]",
            Value::Boolean(true),
        ),
        (r#"'["\ud800",[1]]'"#, "[1] IN d.meta", Value::Boolean(true)),
    ] {
        db.execute_batch(&format!("UPDATE doc SET meta={stored}"))
            .unwrap();
        let q = format!("MATCH (d:doc) RETURN {test}");
        let got = db.cypher(&q, &[]).map(|r| r.to_values()[0][0].clone());
        if !matches!(&got, Ok(value) if value == &want) {
            wrong.push(format!("{stored}: {q} {got:?}, expected {want:?}"));
        }
    }
    db.execute_batch("UPDATE doc SET meta=jsonb('[1,2]'), raw=jsonb('[1,2]')")
        .unwrap();
    let q = "MATCH (d:doc) RETURN coalesce(d.meta, d.meta) IN [d.raw, [3]]";
    assert_eq!(one(&db, q), Value::Boolean(true), "{q}");
    db.execute_batch(r#"UPDATE doc SET meta='["doc",1]'"#)
        .unwrap();
    let q = "MATCH (d:doc) WITH d, id(d) AS i RETURN d.meta IN [i, [3]]";
    let got = db.cypher(q, &[]).map(|r| r.to_values()[0][0].clone());
    if !matches!(got, Ok(Value::Boolean(true))) {
        wrong.push(format!("{q} {got:?}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn mixed_candidates_keep_sql_scalar_types() {
    let db = db("1");
    for test in [
        "d.meta IN [1, [2]]",
        "d.meta IN [1.0, [2]]",
        "d.meta IN [1, null]",
    ] {
        let q = format!("MATCH (d:doc) RETURN {test}");
        assert_eq!(one(&db, &q), Value::Boolean(true), "{q}");
    }
}

#[test]
fn written_lists_compare_expressions_and_aggregates() {
    let db = db("[1, 2]");
    for test in [
        "[1, 2] IN [d.meta, [3]]",
        "d.meta IN [d.meta, [3]]",
        "collect(d.id) IN [[1], [3]]",
        "[1] IN [collect(d.id), [3]]",
        "['doc', 1] = id(d)",
        "['doc', 1] IN [[3], id(d)]",
    ] {
        let q = format!("MATCH (d:doc) RETURN {test}");
        assert_eq!(one(&db, &q), Value::Boolean(true), "{q}");
    }
}

#[test]
fn collected_membership_skips_unreadable_strings() {
    let db = db("[1]");
    for value in [r#"'"\ud800"'"#, "CAST(x'22ff22' AS TEXT)"] {
        db.execute_batch(&format!(
            "DELETE FROM doc WHERE id=2; INSERT INTO doc VALUES (2, {value})"
        ))
        .unwrap();
        let q = "MATCH (d:doc) WITH collect(d.meta) AS items RETURN [1] IN items";
        assert_eq!(one(&db, q), Value::Boolean(true), "{value}");
    }
}

#[test]
fn mixed_membership_keeps_coalesce_lazy() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, meta JSON, embedding BLOB);
        CREATE VECTOR INDEX dv ON doc(embedding) WITH (dimensions = 1);
        INSERT INTO doc VALUES (1, '[1]', NULL)",
    )
    .unwrap();
    let q = "MATCH (d:doc) RETURN coalesce(d.embedding, d.meta) IN ['x', [1]]";
    assert_eq!(one(&db, q), Value::Boolean(true), "{q}");
}

#[test]
fn membership_preserves_aggregate_scope() {
    let db = db("[1, 2]");
    let items = Value::List(vec![
        Value::List(vec![Value::Integer(1)]),
        Value::List(vec![Value::Integer(3)]),
    ]);
    let q = "MATCH (d:doc) RETURN collect(d.id) IN $items";
    let rows = db.cypher(q, &[("items", items)]).unwrap();
    assert_eq!(rows.to_values(), vec![vec![Value::Boolean(true)]], "{q}");
    for test in [
        "collect(1) IN [[1], [3]]",
        "[count(*)] IN [[1], [3]]",
        "{n: count(*)} IN [{n: 1}, {n: 3}]",
    ] {
        let q = format!("MATCH (d:doc) RETURN {test}");
        assert_eq!(one(&db, &q), Value::Boolean(true), "{q}");
    }
    db.execute_batch("INSERT INTO doc VALUES (2, '[1, 2]')")
        .unwrap();
    let q = "MATCH (d:doc) RETURN [2] IN [[count(*)], [3]]";
    assert_eq!(one(&db, q), Value::Boolean(true), "{q}");
}

#[test]
fn nested_membership_plans_the_subject_once() {
    let db = db("[1, 2]");
    let items = Value::List(vec![Value::List(vec![Value::Integer(1)])]);
    for list in ["$items", "[[1], null]", "[[1], id(d)]", "[[1], i]"] {
        let mut test = "d.id = 1".to_owned();
        for _ in 0..4 {
            test = format!("[CASE WHEN {test} THEN 1 ELSE 0 END] IN {list}");
        }
        let q = format!("MATCH (d:doc) WITH d, id(d) AS i RETURN {test}");
        let params = if list == "$items" {
            vec![("items", items.clone())]
        } else {
            vec![]
        };
        let sql = db.explain(&q, &params).unwrap().steps[0]
            .sql
            .clone()
            .unwrap();
        assert_eq!(sql.matches("humemdb_json_in").count(), 4, "{list}: {sql}");
        let rows = db.cypher(&q, &params).unwrap();
        assert_eq!(rows.to_values(), vec![vec![Value::Boolean(true)]], "{q}");
    }
}

#[test]
fn nested_membership_with_null_and_unknown_type_stays_single() {
    let db = db("[1, 2]");
    let mut test = "d.id = 1".to_owned();
    for _ in 0..4 {
        test = format!("[CASE WHEN {test} THEN 1 ELSE 0 END] IN [null, id(d)]");
    }
    let q = format!("MATCH (d:doc) RETURN {test}");
    let sql = db.explain(&q, &[]).unwrap().steps[0].sql.clone().unwrap();
    assert_eq!(sql.matches(" IN (").count(), 4, "{sql}");
    assert_eq!(one(&db, &q), Value::Null);
}

#[test]
fn computed_json_subjects_stay_single() {
    let db = db("[1, 2]");
    let mut test = "d.id = 1".to_owned();
    for _ in 0..4 {
        test = format!("(CASE WHEN {test} THEN d.meta ELSE d.meta END) IN [1, [1, 2]]");
    }
    let q = format!("MATCH (d:doc) RETURN {test}");
    let sql = db.explain(&q, &[]).unwrap().steps[0].sql.clone().unwrap();
    assert_eq!(sql.matches("humemdb_json_in").count(), 4, "{sql}");
    assert_eq!(one(&db, &q), Value::Boolean(true));
}

#[test]
fn a_long_written_list_of_lists_stays_flat() {
    let db = db("[1, 2]");
    let mut items = vec!["[0]"; 1_500];
    items.push("[1, 2]");
    let q = format!("MATCH (d:doc) RETURN d.meta IN [{}]", items.join(", "));
    let sql = db.explain(&q, &[]).unwrap().steps[0].sql.clone().unwrap();
    assert_eq!(sql.matches("humemdb_json_in").count(), 1);
    assert_eq!(one(&db, &q), Value::Boolean(true));
}

#[test]
fn nested_membership_does_not_repeat_the_inner_test() {
    let db = db("[1, 2]");
    let mut test = "d.meta IN [[1, 2], [3]]".to_owned();
    for _ in 0..40 {
        test = format!("({test}) IN [true, d.meta]");
    }
    let q = format!("MATCH (d:doc) RETURN {test}");
    let sql = db.explain(&q, &[]).unwrap().steps[0].sql.clone().unwrap();
    assert_eq!(sql.matches("humemdb_json_in").count(), 1);
    assert_eq!(one(&db, &q), Value::Boolean(true));
}

#[test]
fn written_lists_keep_unknown_comparisons_until_a_match() {
    let db = db("[1, 2]");
    for (test, want) in [
        ("d.meta IN [[1, null], [2, 3]]", Value::Null),
        ("d.meta IN [[1, null], [1, 2]]", Value::Boolean(true)),
        ("d.meta IN [[2, null], [2, 3]]", Value::Boolean(false)),
    ] {
        let q = format!("MATCH (d:doc) RETURN {test}");
        assert_eq!(one(&db, &q), want, "{q}");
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

/// `x IN [a, b]` is `x = a OR x = b` for values of every type, on a row that holds them and on one that holds only
/// nulls: an element of another type than `x` is not equal to it, and where it is null the answer is not known.
#[test]
fn in_a_written_list_is_the_or_of_its_equals() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, x REAL, b BOOLEAN, day DATE,
                        meta JSON, v BLOB);
         CREATE VECTOR INDEX p_v ON p(v) WITH (metric = 'cosine', dimensions = 2);
         INSERT INTO p(id) VALUES (1);
         INSERT INTO p VALUES (2, 'a', 1, 1.0, 1, '2026-01-02', '[1,2]', vector_from_json('[1, 2]'));",
    )
    .unwrap();
    let values = [
        "1",
        "1.0",
        "'a'",
        "true",
        "null",
        "[1, 2]",
        "n.id",
        "n.name",
        "n.age",
        "n.x",
        "n.b",
        "n.day",
        "n.meta",
        "n.v",
        "n.nothing",
        "$one",
        "toUpper(n.name)",
        "size([1])",
    ];
    let mut wrong = Vec::new();
    let mut compared = 0;
    for id in [1, 2] {
        let ask = |test: &str| {
            let query = format!("MATCH (n:p) WHERE n.id = {id} RETURN {test} AS v");
            db.cypher(&query, &[("one", Value::from(1i64))])
                .map(|r| r.to_values()[0][0].clone())
                .map_err(|e| e.to_string())
        };
        for x in values {
            for a in values {
                for b in ["n.name", "2", "n.age"] {
                    // what `=` refuses is not compared
                    let or = ask(&format!("{x} = {a} OR {x} = {b}"));
                    if or.is_err() {
                        continue;
                    }
                    let is_in = ask(&format!("{x} IN [{a}, {b}]"));
                    compared += 1;
                    if or != is_in {
                        wrong.push(format!(
                            "row {id}: {x} IN [{a}, {b}]: {is_in:?}, not {or:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(compared > 1000, "{compared} compared");
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// A written list is never null, so it is not asked: SQLite takes at most 1,000
/// arguments for one function, which a long list inside the list would exceed.
#[test]
fn a_long_written_list_that_no_number_equals_is_left_out() {
    let db = Database::open_in_memory().unwrap();
    let long = vec!["1"; 1_500].join(", ");
    let rows = db.cypher(&format!("RETURN 1 IN [[{long}]] AS v"), &[]);
    assert_eq!(rows.unwrap().to_values()[0][0], Value::from(false));
}

/// A parameter of a type that the column never equals leaves the primary key in use.
#[test]
fn a_parameter_of_another_type_in_the_list_keeps_the_index() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let query = "MATCH (n:p) WHERE n.id IN [1, 'b', $text] RETURN n.name";
    let plan = db.explain(query, &[("text", Value::from("a"))]).unwrap();
    let sql = plan.steps[0].sql.clone().unwrap();
    // a term beside the IN would make SQLite read every row
    assert!(sql.contains("IN (1)") && !sql.contains("CASE"), "{sql}");
    // a null one makes the answer null where no element matches
    let rows = db.cypher("RETURN 1 IN [2, $text] AS v", &[("text", Value::Null)]);
    assert_eq!(rows.unwrap().to_values()[0][0], Value::Null);
}

#[test]
fn membership_preserves_spellings_already_compared_inside_containers() {
    for (stored, value) in [
        ("[+1]", "[1]"),
        ("[1.]", "[1]"),
        ("[.5]", "[0.5]"),
        (r#"{"a": +1}"#, "{a: 1}"),
        ("[\"a\tb\"]", r"['a\tb']"),
        ("{\"k\":\"a\tb\"}", r"{k: 'a\tb'}"),
    ] {
        let db = db(stored);
        for test in [format!("d.meta = {value}"), format!("d.meta IN [{value}]")] {
            let q = format!("MATCH (d:doc) RETURN {test}");
            assert_eq!(one(&db, &q), Value::Boolean(true), "{stored}: {q}");
        }
    }
}

#[test]
fn numbers_in_text_mapped_as_json_keep_their_spelling() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, meta TEXT);
        INSERT INTO doc VALUES (1, '007'), (2, '[7]'), (3, '7');
        CREATE PROPERTY GRAPH g VERTEX TABLES (doc PROPERTIES (id, CAST(meta AS JSON) AS meta))",
    )
    .unwrap();
    for (id, test) in [(2, "a.meta IN b.meta"), (3, "a.meta IN [b.meta]")] {
        let q = format!("MATCH (a:doc), (b:doc) WHERE a.id = 1 AND b.id = {id} RETURN {test}");
        assert_eq!(one(&db, &q), Value::Boolean(false), "{q}");
    }
}

#[test]
fn scalar_membership_with_null_stays_in_sql() {
    let db = db("5");
    db.execute_batch("CREATE INDEX by_meta ON doc(meta)")
        .unwrap();
    let q = "MATCH (d:doc) WHERE d.meta IN [5, null] RETURN d.id";
    let sql = db.explain(q, &[]).unwrap().steps[0].sql.clone().unwrap();
    assert!(
        sql.contains("IN (5, NULL)") && !sql.contains("humemdb_json_in"),
        "{sql}"
    );
    assert_eq!(one(&db, q), Value::Integer(1));
}

#[test]
fn ordering_by_membership_keeps_the_aggregate_alias_in_scope() {
    let db = db("[1]");
    db.execute_batch("INSERT INTO doc VALUES (2, '[2]'), (3, '[1]');")
        .unwrap();
    let rows = db.cypher("MATCH (d:doc) RETURN d.meta AS m, count(*) AS c ORDER BY (CASE WHEN c > 0 THEN m END) IN ['x', [1]]", &[]).unwrap().to_values();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][1], Value::from(1));
    assert_eq!(rows[1][1], Value::from(2));
}

#[test]
fn ordering_by_projected_json_membership() {
    let db = db("[1, 2]");
    db.execute_batch("UPDATE doc SET meta=jsonb('[1,2]'); INSERT INTO doc VALUES (2, '5')")
        .unwrap();
    for test in ["m IN ['5', [2]]", "m IN [[1,2]]"] {
        let q = format!("MATCH (d:doc) RETURN d.id, d.meta AS m ORDER BY {test}, d.id");
        let rows = db.cypher(&q, &[]).unwrap().to_values();
        let wanted = if test.starts_with("m IN ['5'") { 1 } else { 2 };
        assert_eq!(rows[0][0], Value::Integer(wanted), "{q}");
    }
}

#[test]
fn written_lists_handle_opaque_values_and_jsonb_strings() {
    let db = db("[1, 2]");
    db.execute_batch("UPDATE doc SET meta=CAST(x'5b22ff222c5b312c325d5d' AS TEXT)")
        .unwrap();
    let q = "MATCH (d:doc) RETURN [1,2] IN d.meta";
    assert_eq!(one(&db, q), Value::Boolean(true), "{q}");
    let mut wrong = Vec::new();
    for (stored, test, want) in [
        (
            "jsonb('[1,2]')",
            "coalesce(d.meta, d.meta) IN ['[1,2]', [3]]",
            Value::Boolean(false),
        ),
        (
            "jsonb('[1,2]')",
            "coalesce(d.meta, d.meta) IN ['[1,2]', [1,2]]",
            Value::Boolean(true),
        ),
        (
            r#"jsonb('"5"')"#,
            "d.meta IN [d.meta]",
            Value::Boolean(true),
        ),
        (
            r#"jsonb('"[1,2]"')"#,
            "[1,2] IN [d.meta]",
            Value::Boolean(false),
        ),
        (
            "jsonb('[1,2]')",
            "coalesce(d.meta, d.meta) IN [d.meta]",
            Value::Boolean(true),
        ),
        (
            "jsonb('[1,2]')",
            "d.meta IN [coalesce(d.meta, d.meta)]",
            Value::Boolean(true),
        ),
        (
            "jsonb('[1,2]')",
            "(CASE WHEN d.id = 1 THEN d.meta END) IN [d.meta]",
            Value::Boolean(true),
        ),
        ("x'ff00'", "d.meta IN [[1]]", Value::Boolean(false)),
        ("x'ff00'", "[1] IN [d.meta]", Value::Boolean(false)),
        ("x'ff00'", "d.meta IN ['5', null]", Value::Null),
        (
            "CAST(x'ff' AS TEXT)",
            "[1,2] IN [d.meta, [1,2]]",
            Value::Boolean(true),
        ),
        (r#"'"\ud800"'"#, "d.meta IN [d.meta]", Value::Boolean(true)),
        (r#"'"\ud800"'"#, "d.meta IN [[1]]", Value::Boolean(false)),
    ] {
        db.execute_batch(&format!("UPDATE doc SET meta={stored}"))
            .unwrap();
        let q = format!("MATCH (d:doc) RETURN {test}");
        let got = db.cypher(&q, &[]).map(|r| r.to_values()[0][0].clone());
        if !matches!(&got, Ok(value) if value == &want) {
            wrong.push(format!("{stored}: {q} {got:?}, expected {want:?}"));
        }
    }
    db.execute_batch("INSERT INTO doc VALUES (2, NULL)")
        .unwrap();
    for (a, b, test, want) in [
        (
            r#"'"\uD800" x'"#,
            r#"'"\ud800" x'"#,
            "a.meta IN [b.meta]",
            Value::Boolean(false),
        ),
        (
            "printf('%.*c', 1001, '[') || 'x'",
            "printf('%.*c', 1001, '[') || 'x '",
            "a.meta IN [b.meta]",
            Value::Boolean(false),
        ),
        (
            r#"'"\uD800"'"#,
            r#"'"\ud800"'"#,
            "a.meta IN [b.meta]",
            Value::Boolean(true),
        ),
        (
            "CAST('[1,2]' AS BLOB)",
            "'[[1,2]]'",
            "coalesce(a.meta, a.meta) IN b.meta",
            Value::Boolean(true),
        ),
        (
            r#"'"\ud800\u0061"'"#,
            r#"'["\ud800a"]'"#,
            "coalesce(a.meta, a.meta) IN b.meta",
            Value::Boolean(true),
        ),
        (
            "CAST(x'6122ff' AS TEXT)",
            "CAST(x'5b22615c22ff225d' AS TEXT)",
            "coalesce(a.meta, a.meta) IN b.meta",
            Value::Boolean(true),
        ),
        (
            r#"'"abc"'"#,
            r#"'["\ud800", "abc"]'"#,
            "a.meta IN b.meta",
            Value::Boolean(true),
        ),
        (
            r#"'"abc"'"#,
            r#"'[["\ud800"], "abc"]'"#,
            "a.meta IN b.meta",
            Value::Boolean(true),
        ),
        (
            r#"'"\ud800"'"#,
            r#"'["\ud800"]'"#,
            "a.meta IN b.meta",
            Value::Boolean(true),
        ),
        ("NULL", r#"'["\ud800"]'"#, "a.meta IN b.meta", Value::Null),
        (
            "CAST('[1,2]' AS BLOB)",
            "'[[1,2]]'",
            "a.meta IN b.meta",
            Value::Boolean(true),
        ),
        (
            r#"'"\ud800\u0061"'"#,
            r#"'["\ud800a"]'"#,
            "a.meta IN b.meta",
            Value::Boolean(true),
        ),
        (
            "CAST(x'6122ff' AS TEXT)",
            "CAST(x'5b22615c22ff225d' AS TEXT)",
            "a.meta IN b.meta",
            Value::Boolean(true),
        ),
        (
            "CAST(x'ff' AS TEXT)",
            "CAST(x'5b22ff225d' AS TEXT)",
            "a.meta IN b.meta",
            Value::Boolean(true),
        ),
        (
            r#"'"\ud800"'"#,
            r#"'["\uD800"]'"#,
            "a.meta IN b.meta",
            Value::Boolean(true),
        ),
        (
            r#"'"\udc00\udcff"'"#,
            "CAST(x'22ff22' AS TEXT)",
            "a.meta IN [b.meta]",
            Value::Boolean(false),
        ),
        (
            "CAST(x'ff' AS TEXT)",
            "x'ff'",
            "a.meta IN [b.meta]",
            Value::Boolean(false),
        ),
        (
            "CAST(x'22ff22' AS TEXT)",
            "CAST(x'5b22ff225d' AS TEXT)",
            "a.meta IN b.meta",
            Value::Boolean(true),
        ),
        (
            r#"'"\ud800\udc00"'"#,
            "CAST(x'5b22ff5c7564633030225d' AS TEXT)",
            "a.meta IN b.meta",
            Value::Boolean(false),
        ),
        (
            r#"'"a' || char(9) || 'b"'"#,
            r#"'["a\tb"]'"#,
            "a.meta IN b.meta",
            Value::Boolean(false),
        ),
    ] {
        db.execute_batch(&format!(
            "UPDATE doc SET meta={a} WHERE id=1; UPDATE doc SET meta={b} WHERE id=2"
        ))
        .unwrap();
        let q = format!("MATCH (a:doc), (b:doc) WHERE a.id = 1 AND b.id = 2 RETURN {test}");
        let got = db.cypher(&q, &[]).map(|r| r.to_values()[0][0].clone());
        if !matches!(&got, Ok(value) if value == &want) {
            wrong.push(format!("{a} {b}: {q} {got:?}, expected {want:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
