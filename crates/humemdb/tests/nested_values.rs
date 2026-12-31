//! A key read from a map, a list, `CASE`, or `coalesce()` is written once in the SQL, so that
//! nesting it costs what its text costs (#1287). The answers keep the JSON type of the value.

use humemdb::{Database, Value};

fn one(db: &Database, cypher: &str) -> Value {
    let rows = db
        .cypher(cypher, &[])
        .unwrap_or_else(|e| panic!("{cypher}: {e}"))
        .to_values();
    assert_eq!(rows.len(), 1, "{cypher}: {rows:?}");
    rows[0][0].clone()
}

#[test]
fn a_nested_read_gives_the_value_with_its_type() {
    let db = Database::open_in_memory().unwrap();
    let text = |s: &str| Value::Text(s.into());
    let values = [
        ("null", Value::Null),
        ("true", Value::Boolean(true)),
        ("1", Value::Integer(1)),
        ("1.0", Value::Real(1.0)),
        ("'null'", text("null")),
        ("'true'", text("true")),
        ("'[1]'", text("[1]")),
        ("[1, 'a']", Value::List(vec![Value::Integer(1), text("a")])),
    ];
    // each form gives back the value in the place of `@`
    let forms = [
        "{a: {b: @}}.a.b",
        "{a: {b: @}}['a']['b']",
        "head([last([@])])",
        "[[@, 1][0], 'x'][0]",
        "{a: CASE WHEN true THEN {b: @}.b END}.a",
        "{a: coalesce({b: @}.b, null)}.a",
        "coalesce(coalesce(@, null), null)",
    ];
    for (literal, value) in &values {
        for form in forms {
            let mut e = format!("{{v: {literal}}}.v");
            for level in 1..=8 {
                e = form.replace('@', &e);
                for query in [
                    format!("RETURN {e} AS r"),
                    format!("WITH {e} AS v RETURN v AS r"),
                ] {
                    assert_eq!(&one(&db, &query), value, "level {level}: {query}");
                }
            }
        }
    }
}

#[test]
fn a_form_that_multiplies_is_refused_and_a_few_levels_of_it_answer() {
    let db = Database::open_in_memory().unwrap();
    let nest = |levels| {
        (0..levels).fold("{a: null}.a.b".to_owned(), |e, _| {
            format!("{{a: {{b: {e} = 1}}}}.a.b")
        })
    };
    let few = format!("RETURN {} AS r", nest(3));
    assert_eq!(one(&db, &few), Value::Null);
    let error = db
        .cypher(&format!("RETURN {} AS r", nest(12)), &[])
        .unwrap_err()
        .to_string();
    assert!(error.contains("read.expression_size"), "{error}");
}

#[test]
fn an_entry_compares_by_its_value() {
    let db = Database::open_in_memory().unwrap();
    let number = one(
        &db,
        "UNWIND [{v: 1}, {v: 1.0}] AS m RETURN size(collect(DISTINCT m.v)) AS n",
    );
    assert_eq!(number, Value::Integer(1));
    db.execute_batch(
        "CREATE TABLE d(id INTEGER PRIMARY KEY, a JSON, b JSON); \
         INSERT INTO d VALUES (1, 'null', 'true'); \
         CREATE PROPERTY GRAPH g VERTEX TABLES (d)",
    )
    .unwrap();
    assert_eq!(
        one(
            &db,
            "MATCH (d:d) RETURN coalesce(coalesce(d.a, d.b), 7) AS r"
        ),
        one(
            &db,
            "MATCH (d:d) WITH coalesce(d.a, d.b) AS c RETURN coalesce(c, 7) AS r"
        ),
    );
}

/// SQLite reads `TRUE` and `FALSE` as columns where a table has columns of those names, and
/// writes a membership test twice beside a `NOCASE` column.
#[test]
fn a_boolean_and_a_collated_column() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, \"true\" BOOLEAN, \
                             \"false\" BOOLEAN); \
         INSERT INTO person VALUES (1, 'True', 0, 1); \
         CREATE PROPERTY GRAPH g VERTEX TABLES (person)",
    )
    .unwrap();
    assert_eq!(
        one(
            &db,
            "MATCH (p:person) RETURN {a: p.id = 1, b: p.id = 2} AS r"
        ),
        one(&db, "RETURN {a: true, b: false} AS r"),
    );
    assert_eq!(
        one(
            &db,
            "MATCH p = (:person)-[*0..1]-() RETURN nodes(p)[0].`true` AS r"
        ),
        Value::Boolean(false),
    );
    let nest = |levels| {
        (0..levels).fold("true".to_owned(), |e, _| {
            format!("p.name IN [toString({e})]")
        })
    };
    let few = format!("MATCH (p:person) RETURN {} AS r", nest(2));
    one(&db, &few);
    let error = db
        .cypher(&format!("MATCH (p:person) RETURN {} AS r", nest(20)), &[])
        .unwrap_err()
        .to_string();
    assert!(error.contains("read.expression_size"), "{error}");
}
