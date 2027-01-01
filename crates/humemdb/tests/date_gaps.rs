//! What `date(x)` and the parts of a date still refused or missed (#974).

use humemdb::{Database, Value};
use humemdb_cypher::temporal::{Form, index_ddl};

fn db(statements: &[&str]) -> Database {
    let db = Database::open_in_memory().unwrap();
    for sql in statements {
        db.execute(sql, &[]).unwrap();
    }
    db
}

fn events() -> Database {
    let db = db(&[
        "CREATE NODE TABLE Event(id INT64, day DATE, at TIMESTAMPTZ, PRIMARY KEY (id))",
        "INSERT INTO event VALUES (1, NULL, '2026-03-01T10:00:00+00:00')",
    ]);
    for (column, form) in [("at", Form::DateTime), ("day", Form::Date)] {
        db.execute(&index_ddl("Event", column, form), &[]).unwrap();
    }
    db
}

fn rows(db: &Database, query: &str) -> Vec<Vec<Value>> {
    db.cypher(query, &[])
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_values()
}

#[test]
fn a_date_read_from_a_map_has_its_parts() {
    let db = events();
    let query = "MATCH (e:Event) RETURN {d: coalesce(e.day, e.at)}.d.year";
    assert_eq!(rows(&db, query), [[Value::Integer(2026)]]);
}

#[test]
fn datetime_of_a_date_property_is_null_for_null_and_an_error_for_a_date() {
    let db = events();
    for query in [
        "MATCH (e:Event) RETURN datetime(e.day)",
        "MATCH (e:Event) RETURN localdatetime(e.day)",
    ] {
        assert_eq!(rows(&db, query), [[Value::Null]], "{query}");
    }
    db.execute("UPDATE event SET day = '2026-03-01'", &[])
        .unwrap();
    for query in [
        "MATCH (e:Event) RETURN datetime(e.day)",
        "RETURN datetime(date('2026-03-01'))",
    ] {
        let error = db.cypher(query, &[]).unwrap_err().to_string();
        assert!(error.contains("time of day"), "{query}: {error}");
    }
}

#[test]
fn a_computed_duration_unit_keeps_the_index_range() {
    let db = events();
    db.execute("CREATE INDEX event_at ON event(at)", &[])
        .unwrap();
    let query = "MATCH (e:Event) \
                 WHERE date(e.at) = date('2026-02-27') + duration({days: 1 + 1}) \
                 RETURN e.at.day";
    assert_eq!(rows(&db, query), [[Value::Integer(1)]]);
    let explain = db.explain(query, &[]).unwrap();
    let step = explain.steps.iter().find(|s| s.kind == "query").unwrap();
    // EXPLAIN QUERY PLAN takes no binds: the date written in the statement goes into the text
    let sql = step.sql.as_deref().unwrap().replace("?1", "'2026-02-27'");
    let plan = db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[]).unwrap();
    let plan = format!("{:?}", plan.to_values());
    assert!(plan.contains("at>? AND at<?"), "{plan}");
}

#[test]
fn a_repeated_map_key_does_not_resolve_an_ambiguous_date_part() {
    let db = events();
    let query = "MATCH (e:Event) RETURN head([{year: 1, year: 2}, e.at]).year";
    let error = db.cypher(query, &[]).unwrap_err().to_string();
    assert!(error.contains("every row"), "{query}: {error}");
}

#[test]
fn a_selected_literal_string_is_not_a_stored_vector() {
    let db = db(&[
        "CREATE NODE TABLE Doc(id INT64, at TIMESTAMPTZ, embedding BLOB, PRIMARY KEY (id))",
        "CREATE VECTOR INDEX doc_v ON Doc(embedding) WITH (dimensions = 2)",
        "INSERT INTO doc VALUES (1, '2026-03-01T10:00:00+00:00', vector_from_json('[1,2]'))",
        &index_ddl("Doc", "at", Form::DateTime),
    ]);
    assert_eq!(
        rows(&db, "MATCH (d:Doc) WHERE [1,2] = d.embedding RETURN 1"),
        [[Value::Integer(1)]]
    );
    for expr in ["{year: '[1,2]'}.year", "head([{year: '[1,2]'}, d.at]).year"] {
        for q in [
            format!("MATCH (d:Doc) WHERE {expr} = d.embedding RETURN 1"),
            format!("MATCH (d:Doc) WITH d, {expr} AS y WHERE d.embedding = y RETURN 1"),
            format!("MATCH (d:Doc) WHERE d.embedding IN [{expr}] RETURN 1"),
        ] {
            assert!(rows(&db, &q).is_empty(), "{q}");
        }
    }
}

#[test]
fn a_date_bound_by_with_keeps_the_index_range() {
    let db = events();
    db.execute("CREATE INDEX event_at ON event(at)", &[])
        .unwrap();
    db.execute(
        "INSERT INTO event VALUES (2, NULL, '2026-03-02T00:00:00+00:00')",
        &[],
    )
    .unwrap();
    let date = Value::Date("2026-03-01".into());
    for (query, params) in [
        (
            "WITH date('2026-03-01') AS d MATCH (e:Event) WHERE date(e.at) = d RETURN e.at.day AS day",
            vec![],
        ),
        (
            "WITH $day AS d WITH d AS next MATCH (e:Event) WHERE next = date(e.at) RETURN e.at.day AS day",
            vec![("day", date.clone())],
        ),
    ] {
        assert_eq!(
            db.cypher(query, &params).unwrap().to_values(),
            [[Value::Integer(1)]]
        );
        let explain = db.explain(query, &params).unwrap();
        let step = explain.steps.iter().find(|s| s.kind == "query").unwrap();
        let sql = step.sql.as_deref().unwrap();
        let plan = db
            .query(
                &format!("EXPLAIN QUERY PLAN {sql}"),
                &vec![date.clone(); step.parameters.len()],
            )
            .unwrap();
        let plan = format!("{:?}", plan.to_values());
        assert!(plan.contains("event_at (at>? AND at<?)"), "{query}: {plan}");
    }
    // A row-dependent WITH value still changes from one input row to the next.
    assert_eq!(
        rows(
            &db,
            "MATCH (a:Event) WITH date(a.at) AS d MATCH (e:Event) WHERE date(e.at) = d RETURN e.at.day AS day ORDER BY day"
        ),
        [[Value::Integer(1)], [Value::Integer(2)]]
    );
}
