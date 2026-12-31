//! Date and datetime parameter values of the `Database` API (#166).

use humemdb::{Database, Error, Type, Value};

fn date(s: &str) -> Value {
    Value::Date(s.to_owned())
}

fn datetime(s: &str) -> Value {
    Value::DateTime(s.to_owned())
}

#[test]
fn a_parameter_is_typed_by_its_value() {
    let db = Database::open_in_memory().unwrap();
    let r = db
        .cypher(
            "RETURN $d AS d, $t AS t, $d = $s AS e",
            &[
                ("d", date("2026-01-31")),
                ("t", datetime("2026-01-31T09:30:00+01:00")),
                ("s", Value::from("2026-01-31")),
            ],
        )
        .unwrap();
    // a date is not the string that spells it
    assert_eq!(
        r.to_values(),
        vec![vec![
            Value::from("2026-01-31"),
            Value::from("2026-01-31T09:30:00+01:00"),
            Value::Boolean(false),
        ]]
    );
    assert_eq!(r.types(), [Type::Date, Type::DateTime, Type::Boolean]);
}

#[test]
fn sql_stores_the_text() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(d TEXT)", &[]).unwrap();
    db.execute("INSERT INTO t VALUES (?)", &[date("2026-01-31")])
        .unwrap();
    let r = db.query("SELECT d FROM t", &[]).unwrap();
    assert_eq!(r.to_values(), vec![vec![Value::from("2026-01-31")]]);
}

#[test]
fn the_forms_that_cypher_takes() {
    let db = Database::open_in_memory().unwrap();
    for v in [
        date("2024-02-29"),
        datetime("2026-01-31T09:30:00"),
        datetime("2026-01-31T09:30:00Z"),
        datetime("2026-01-31T09:30:00.000001-05:00"),
        // zeros after the sixth digit are no finer than a microsecond
        datetime("2026-01-31T09:30:00.000000000+00:00"),
        datetime("1900-01-01T00:00:00+00:19:32"),
        Value::List(vec![date("2026-01-31"), Value::Null]),
    ] {
        db.cypher("RETURN $x AS x", &[("x", v.clone())])
            .unwrap_or_else(|e| panic!("{v:?}: {e}"));
    }
}

#[test]
fn what_cypher_refuses() {
    let db = Database::open_in_memory().unwrap();
    for v in [
        date("2026-02-29"),
        date("2026-1-31"),
        date("2026-01-31T00:00:00"),
        datetime("2026-01-31"),
        datetime("2026-01-31 09:30:00"),
        datetime("2026-01-31T24:00:00"),
        datetime("2026-01-31T09:30:00."),
        datetime("2026-01-31T09:30:00+1"),
        datetime("2026-01-31T09:30:00.0000001"),
        Value::List(vec![datetime("soon")]),
    ] {
        match db.cypher("RETURN $x AS x", &[("x", v.clone())]) {
            Err(Error::Statement { code, .. }) => {
                assert_eq!(code, "Neo.ClientError.Statement.ArgumentError", "{v:?}");
            }
            other => panic!("{v:?}: {other:?}"),
        }
    }
    for other in [Value::from("2026-01-31"), datetime("2026-01-31T00:00:00")] {
        let mixed = Value::List(vec![date("2026-01-31"), other]);
        assert!(matches!(
            db.cypher("RETURN $x AS x", &[("x", mixed)]),
            Err(Error::Refused { .. })
        ));
    }
}

#[test]
fn unwind_mixed_temporal_parameters_preserves_each_wall_date() {
    let db = Database::open_in_memory().unwrap();
    let q = "UNWIND $days AS d RETURN date(d) AS day, d.year AS year";
    let items = Value::List(vec![
        Value::Null,
        date("2026-03-01"),
        datetime("2026-01-01T00:15:00+05:00"),
        datetime("2025-12-31T23:45:00"),
    ]);
    let params = [("days", items.clone())];
    let rows = db.cypher(q, &params).unwrap();
    assert_eq!(rows.types(), &[Type::Date, Type::Integer]);
    assert_eq!(
        rows.to_values(),
        vec![
            vec![Value::Null, Value::Null],
            vec![Value::from("2026-03-01"), Value::Integer(2026)],
            vec![Value::from("2026-01-01"), Value::Integer(2026)],
            vec![Value::from("2025-12-31"), Value::Integer(2025)],
        ]
    );
    let sorted = db
        .cypher(
            "UNWIND $days AS d RETURN date(d) AS day ORDER BY day",
            &params,
        )
        .unwrap();
    assert_eq!(
        sorted.to_values(),
        vec![
            vec![Value::from("2025-12-31")],
            vec![Value::from("2026-01-01")],
            vec![Value::from("2026-03-01")],
            vec![Value::Null],
        ]
    );
    // The cached plan must not treat a string as a date.
    let text = Value::List(vec![date("2026-03-01"), Value::from("2026-03-02")]);
    assert!(matches!(
        db.cypher(q, &[("days", text)]),
        Err(Error::Refused { .. })
    ));
    for suffix in [
        "RETURN d ORDER BY d",
        "RETURN *",
        "RETURN d + 1",
        "RETURN toString(d)",
        "RETURN date(d), d",
        "RETURN date(d + 1)",
        "WITH {at: d} AS m WHERE m.at = '2026-03-01' RETURN m.at",
    ] {
        let q = format!("UNWIND $days AS d {suffix}");
        assert!(
            matches!(db.cypher(&q, &params), Err(Error::Refused { .. })),
            "{q}"
        );
    }
    assert!(matches!(
        db.cypher("RETURN $days", &params),
        Err(Error::Refused { .. })
    ));
    assert!(matches!(
        db.cypher(
            "UNWIND $days AS d RETURN date(d)",
            &[("days", Value::List(vec![items]))]
        ),
        Err(Error::Refused { .. })
    ));
    let invalid = Value::List(vec![date("2026-02-29"), datetime("2026-03-01T12:23:00")]);
    assert!(matches!(
        db.cypher(q, &[("days", invalid)]),
        Err(Error::Statement { .. })
    ));
}
