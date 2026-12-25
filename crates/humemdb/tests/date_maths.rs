//! Date maths in Cypher (#938): the clock in reads, durations, `duration.between()` and its kin,
//! and the parts of a date. The expected answers are Neo4j's, recorded from Neo4j
//! 5 (`neo4j@sha256:eedb3acecd599df040cc3eef195f7b2bc723876b12dbef87de470989a3104bf0`).

use humemdb::{Database, Value};
use humemdb_cypher::temporal::{Form, index_ddl};

fn db() -> Database {
    Database::open_in_memory().unwrap()
}

/// The one row of `RETURN <expression>`, as text.
fn value(db: &Database, expression: &str) -> String {
    let rows = db
        .cypher(&format!("RETURN {expression} AS v"), &[])
        .unwrap_or_else(|e| panic!("{expression}: {e}"));
    match &rows.to_values()[0][0] {
        Value::Null => "null".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Boolean(b) => b.to_string(),
        // a date or datetime is text in a column of its type
        Value::Text(t) => t.clone(),
        other => panic!("{expression}: {other:?}"),
    }
}

#[track_caller]
fn check(cases: &[(&str, &str)]) {
    let db = db();
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(e, want)| {
            let got = value(&db, e);
            (got != *want).then(|| format!("{e}: {got}, not {want}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn months_are_added_before_days_and_stop_at_the_end_of_a_month() {
    check(&[
        ("date('2024-01-31') + duration('P1M')", "2024-02-29"),
        ("date('2023-01-31') + duration('P1M')", "2023-02-28"),
        ("date('2024-03-31') - duration('P1M')", "2024-02-29"),
        ("date('2024-02-29') + duration('P1Y')", "2025-02-28"),
        ("date('2024-02-29') - duration('P4Y')", "2020-02-29"),
        ("date('2024-01-31') + duration('P1M1D')", "2024-03-01"),
        ("date('2024-03-01') - duration('P1M1D')", "2024-01-31"),
        (
            "date('2024-03-31') - duration({months: 1, days: 1})",
            "2024-02-28",
        ),
        ("duration('P7D') + date('2024-01-01')", "2024-01-08"),
    ]);
}

#[test]
fn a_date_takes_the_whole_days_of_a_time() {
    check(&[
        ("date('2024-01-01') + duration('PT23H59M')", "2024-01-01"),
        ("date('2024-01-01') + duration('PT25H')", "2024-01-02"),
        ("date('2024-01-01') - duration('PT25H')", "2023-12-31"),
        ("date('2024-01-01') - duration('PT23H')", "2024-01-01"),
        (
            "date('2024-01-01') + duration({seconds: 86400})",
            "2024-01-02",
        ),
        ("date('2024-01-01') + duration('P1DT25H')", "2024-01-03"),
        ("date('2024-01-01') + duration('P1DT-25H')", "2024-01-01"),
        (
            "date('2024-01-01') + duration({days: -1, hours: 49})",
            "2024-01-02",
        ),
        // the whole seconds of the duration are rounded down before the sign of the operator
        (
            "date('2026-01-02') - duration('PT23H59M59.5S')",
            "2026-01-02",
        ),
        (
            "date('2026-01-02') + duration('-PT23H59M59.5S')",
            "2026-01-01",
        ),
        (
            "date('2026-01-02') - duration('-PT23H59M59.5S')",
            "2026-01-03",
        ),
        ("date('2026-01-02') + duration('-PT0.5S')", "2026-01-02"),
        // a unit that is null is left out
        (
            "date('2024-01-01') + duration({days: 1, hours: null})",
            "2024-01-02",
        ),
    ]);
}

#[test]
fn a_computed_date_comes_in_a_column_of_its_type() {
    let db = db();
    let q = "RETURN date() + duration('P1D') AS a, datetime() - duration('P1D') AS b, localdatetime() AS c, date().year AS d";
    let rows = db.cypher(q, &[]).unwrap();
    assert_eq!(
        format!("{:?}", rows.types()),
        "[Date, DateTime, LocalDateTime, Integer]"
    );
}

#[test]
fn a_datetime_keeps_its_offset() {
    check(&[
        (
            "datetime('2024-01-31T10:00:00Z') + duration('P1M1DT1H1.5S')",
            "2024-03-01T11:00:01.500000+00:00",
        ),
        (
            "datetime('2024-03-31T00:00:00Z') - duration('P1MT1S')",
            "2024-02-28T23:59:59+00:00",
        ),
        (
            "localdatetime('2024-02-28T23:00:00') + duration('PT2H')",
            "2024-02-29T01:00:00",
        ),
        (
            "datetime('2024-01-31T10:00:00+05:30') + duration('P1M')",
            "2024-02-29T10:00:00+05:30",
        ),
        (
            "datetime('2024-01-01T00:00:00-05:00') - duration({milliseconds: 1, microseconds: 2})",
            "2023-12-31T23:59:59.998998-05:00",
        ),
        (
            "datetime('2024-03-30T12:00:00Z') + duration({weeks: 2, years: 1})",
            "2025-04-13T12:00:00+00:00",
        ),
    ]);
}

#[test]
fn durations_between_two_values() {
    // each duration as its months, days, seconds, and microseconds of the second
    let cases: &[(&str, &str, [i64; 4])] = &[
        (
            "between",
            "date('2024-01-31'), date('2024-03-01')",
            [1, 1, 0, 0],
        ),
        (
            "between",
            "date('2024-03-01'), date('2024-01-31')",
            [-1, -1, 0, 0],
        ),
        (
            "between",
            "date('2024-01-31'), date('2024-02-29')",
            [0, 29, 0, 0],
        ),
        (
            "between",
            "date('2024-02-29'), date('2024-03-31')",
            [1, 2, 0, 0],
        ),
        (
            "between",
            "date('2024-03-31'), date('2024-02-29')",
            [-1, 0, 0, 0],
        ),
        (
            "between",
            "datetime('2024-01-31T12:00:00Z'), datetime('2024-03-01T11:00:00Z')",
            [0, 29, 82800, 0],
        ),
        (
            "between",
            "datetime('2024-03-01T11:00:00Z'), datetime('2024-01-31T12:00:00Z')",
            [-1, 0, -82800, 0],
        ),
        (
            "between",
            "date('2024-01-31'), datetime('2024-03-01T11:00:00Z')",
            [1, 1, 39600, 0],
        ),
        (
            "between",
            "datetime('2024-03-01T11:00:00Z'), date('2024-01-31')",
            [-1, -1, -39600, 0],
        ),
        (
            "between",
            "localdatetime('2024-01-31T11:00:00'), datetime('2024-03-01T11:00:00+02:00')",
            [1, 1, 0, 0],
        ),
        (
            "between",
            "datetime('2024-03-01T11:00:00+02:00'), datetime('2024-03-01T11:00:00Z')",
            [0, 0, 7200, 0],
        ),
        (
            "between",
            "datetime('2024-01-31T23:00:00-05:00'), datetime('2024-03-01T01:00:00+05:00')",
            [0, 28, 57600, 0],
        ),
        (
            "between",
            "datetime('2024-03-01T01:00:00+05:00'), datetime('2024-01-31T23:00:00-05:00')",
            [0, -28, -57600, 0],
        ),
        (
            "between",
            "datetime('2025-02-28T09:00:00.5Z'), datetime('2023-05-30T10:00:00Z')",
            [-20, -28, -82801, 500_000],
        ),
        (
            "between",
            "date('2024-01-01'), localdatetime('2024-03-01T11:00:00')",
            [2, 0, 39600, 0],
        ),
        (
            "between",
            "datetime('2024-01-01T00:00:00+02:00'), date('2024-03-01')",
            [2, 0, 0, 0],
        ),
        (
            "inMonths",
            "date('2024-01-31'), date('2024-02-29')",
            [0, 0, 0, 0],
        ),
        (
            "inMonths",
            "date('2024-01-29'), date('2024-02-29')",
            [1, 0, 0, 0],
        ),
        (
            "inMonths",
            "datetime('2024-01-29T10:00:00Z'), datetime('2024-02-29T09:00:00Z')",
            [0, 0, 0, 0],
        ),
        (
            "inMonths",
            "date('2024-02-29'), date('2024-01-29')",
            [-1, 0, 0, 0],
        ),
        (
            "inDays",
            "datetime('2024-01-29T10:00:00Z'), datetime('2024-02-29T09:00:00Z')",
            [0, 30, 0, 0],
        ),
        (
            "inDays",
            "datetime('2024-02-29T09:00:00Z'), datetime('2024-01-29T10:00:00Z')",
            [0, -30, 0, 0],
        ),
        (
            "inSeconds",
            "datetime('2024-01-29T10:00:00Z'), datetime('2024-02-29T09:00:00.25Z')",
            [0, 0, 2_674_800, 250_000],
        ),
        (
            "inSeconds",
            "date('2024-01-01'), date('2024-01-02')",
            [0, 0, 86400, 0],
        ),
    ];
    let db = db();
    let mut wrong = Vec::new();
    for (measure, values, [months, days, seconds, micros]) in cases {
        let of = |part: &str| value(&db, &format!("duration.{measure}({values}).{part}"));
        let got = [
            of("months"),
            of("days"),
            of("seconds"),
            of("microsecondsOfSecond"),
        ];
        let want = [months, days, seconds, micros].map(i64::to_string);
        if got != want {
            wrong.push(format!("{measure}({values}): {got:?}, not {want:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn date_of_a_datetime_is_the_date_on_its_own_clock_and_aggregates_go_in() {
    check(&[
        (
            "duration.inDays(date(datetime('2026-01-01T00:30:00+01:00') - duration('P0D')), date('2026-01-01')).days",
            "0",
        ),
        (
            "duration.inDays(date(datetime('2026-01-01T00:30:00+01:00')), date('2026-01-01')).days",
            "0",
        ),
        ("duration.inDays(date(datetime()), date()).days", "0"),
    ]);
    let db = events();
    let q = "MATCH (e:Event) RETURN duration.inDays(min(e.at), max(e.at)).days > 20";
    assert_eq!(
        db.cypher(q, &[]).unwrap().to_values()[0][0],
        Value::Boolean(true)
    );
    let q = "MATCH (e:Event) RETURN e.name ORDER BY CASE WHEN e.n = 1 THEN e.at.year ELSE e.at.month END DESC, e.name";
    assert_eq!(names(&db, q, &[]), ["new", "old"]);
}

#[test]
fn the_parts_of_a_duration() {
    // Neo4j: P1Y8M28DT23H0.5S and its negation
    for (values, parts) in [
        (
            "datetime('2023-05-30T10:00:00Z'), datetime('2025-02-28T09:00:00.5Z')",
            [
                1,
                6,
                20,
                4,
                28,
                23,
                1380,
                82800,
                82_800_500,
                82_800_500_000,
                82_800_500_000_000,
                2,
                2,
                8,
                0,
                0,
                0,
                500,
                500_000,
                500_000_000,
            ],
        ),
        (
            "datetime('2025-02-28T09:00:00.5Z'), datetime('2023-05-30T10:00:00Z')",
            [
                -1,
                -6,
                -20,
                -4,
                -28,
                -23,
                -1380,
                -82801,
                -82_800_500,
                -82_800_500_000,
                -82_800_500_000_000,
                -2,
                -2,
                -8,
                0,
                0,
                -1,
                500,
                500_000,
                500_000_000,
            ],
        ),
    ] {
        let db = db();
        let names = [
            "years",
            "quarters",
            "months",
            "weeks",
            "days",
            "hours",
            "minutes",
            "seconds",
            "milliseconds",
            "microseconds",
            "nanoseconds",
            "quartersOfYear",
            "monthsOfQuarter",
            "monthsOfYear",
            "daysOfWeek",
            "minutesOfHour",
            "secondsOfMinute",
            "millisecondsOfSecond",
            "microsecondsOfSecond",
            "nanosecondsOfSecond",
        ];
        for (name, want) in names.iter().zip(parts) {
            let got = value(&db, &format!("duration.between({values}).{name}"));
            assert_eq!(got, i64::to_string(&want), "{values}: {name}");
        }
    }
}

#[test]
fn the_parts_of_a_date_and_nulls() {
    check(&[
        ("datetime('2024-01-31T10:00:00Z').year", "2024"),
        ("date('2024-12-30').month", "12"),
        ("localdatetime('2024-12-30T10:00:00').day", "30"),
        ("datetime('2024-12-30T23:00:00-05:00').day", "30"),
        ("null + duration('P1D')", "null"),
        ("null - duration('P1D')", "null"),
        ("duration.between(null, date()).days", "null"),
        // the second value is in the year 10000 at the offset of the first
        (
            "duration.between(datetime('9999-12-01T00:00:00+05:00'), datetime('9999-12-31T23:00:00Z')).months",
            "1",
        ),
        ("duration.inDays(date(), null).days", "null"),
    ]);
}

#[test]
fn every_use_of_the_clock_in_a_statement_reads_one_time() {
    check(&[
        ("date() = date()", "true"),
        ("datetime() = datetime()", "true"),
        ("timestamp() = timestamp()", "true"),
        ("localdatetime() = localdatetime()", "true"),
        ("duration.inSeconds(datetime(), datetime()).seconds", "0"),
        (
            "duration.inSeconds(localdatetime(), datetime()).seconds",
            "0",
        ),
        (
            "duration.inDays(date(), datetime() + duration('P2D')).days",
            "2",
        ),
    ]);
}

/// `event(at)` with a datetime column and its index, one event an hour ago and one a month ago.
fn events() -> Database {
    let db = db();
    db.execute(
        "CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT, at TEXT, n INTEGER)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (event LABEL Event PROPERTIES (name, n, CAST(at AS TIMESTAMP WITH TIME ZONE) AS at))",
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX event_at ON event(at)", &[])
        .unwrap();
    db.execute(&index_ddl("event", "at", Form::DateTime), &[])
        .unwrap();
    db.cypher(
        "CREATE (:Event {name: 'new', n: 1, at: datetime() - duration('PT1H')})",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE (:Event {name: 'old', n: 2, at: datetime() - duration({months: 1})})",
        &[],
    )
    .unwrap();
    db
}

fn names(db: &Database, q: &str, params: &[(&str, Value)]) -> Vec<String> {
    db.cypher(q, params)
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
        .into_iter()
        .map(|r| match &r[0] {
            Value::Text(t) => t.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn the_last_seven_days_search_the_index() {
    let db = events();
    for (q, params) in [
        (
            "MATCH (e:Event) WHERE e.at > datetime() - duration('P7D') RETURN e.name",
            vec![],
        ),
        (
            "MATCH (e:Event) WHERE e.at > datetime() - duration({days: $days}) RETURN e.name",
            vec![("days", Value::Integer(7))],
        ),
        (
            "MATCH (e:Event) WHERE datetime() - duration('P7D') < e.at RETURN e.name",
            vec![],
        ),
    ] {
        assert_eq!(names(&db, q, &params), ["new"], "{q}");
        let explain = db.explain(q, &params).unwrap();
        let step = explain.steps.iter().find(|s| s.kind == "query").unwrap();
        let mut sql = step.sql.clone().unwrap();
        for i in (0..step.parameters.len()).rev() {
            sql = sql.replace(&format!("?{}", i + 1), "'2026-01-01T00:00:00+00:00'");
        }
        let plan = format!(
            "{:?}",
            db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
                .unwrap()
                .to_values()
        );
        assert!(plan.contains("event_at (at"), "{q}: {plan}");
    }
    // the columns of a row, and a value bound by WITH
    let q = "MATCH (e:Event) WHERE duration.inDays(e.at, datetime()).days > 20 RETURN e.name";
    assert_eq!(names(&db, q, &[]), ["old"]);
    let q = "WITH datetime() - duration('P7D') AS since MATCH (e:Event) WHERE e.at < since RETURN e.name";
    assert_eq!(names(&db, q, &[]), ["old"]);
    let q = "MATCH (e:Event) WHERE e.at + duration('P7D') > datetime() AND e.at.year > 2000 RETURN e.name";
    assert_eq!(names(&db, q, &[]), ["new"]);
    db.cypher(
        "MATCH (e:Event) WHERE e.name = 'old' SET e.at = e.at + duration('P2M')",
        &[],
    )
    .unwrap();
    let q = "MATCH (e:Event) WHERE e.at > datetime() RETURN e.name";
    assert_eq!(names(&db, q, &[]), ["old"]);
}

#[test]
fn what_is_left_out_is_refused_with_the_way_to_write_it() {
    let db = db();
    for (q, part) in [
        ("RETURN duration('P7D')", "datetime() - duration('P7D')"),
        (
            "RETURN duration.between(date(), date())",
            "duration.between(a, b).days",
        ),
        ("RETURN date() + duration('P1.5M')", "whole numbers"),
        ("RETURN date() + duration({days: 1.5})", "whole number"),
        ("RETURN date() + duration({nanoseconds: 1})", "microseconds"),
        ("RETURN date() + duration($d)", "duration({days: $days})"),
        ("RETURN 1 + duration('P1D')", "takes a date"),
        ("RETURN '2024-01-01' - duration('P1D')", "takes a date"),
        ("RETURN date().week", ".year, .month, or .day"),
        (
            "RETURN duration.between(date(), '2024-02-02').days",
            "takes a date",
        ),
        ("RETURN datetime({year: 2024})", "no argument"),
        ("RETURN time()", "no argument"),
        ("RETURN date.truncate('day', date())", "no argument"),
    ] {
        let params = [("d", Value::Text("P1D".to_owned()))];
        let params: &[_] = if q.contains('$') { &params } else { &[] };
        let e = db.cypher(q, params).map(|_| ()).unwrap_err().to_string();
        assert!(e.contains(part), "{q}: {e}");
    }
    for q in [
        "RETURN date() + duration({days: null})",
        "RETURN date('9999-12-31') + duration('P1D')",
        "RETURN date('9999-12-31') + duration('P1M')",
        "RETURN date('0000-01-01') - duration('P1M')",
    ] {
        assert!(db.cypher(q, &[]).is_err(), "{q}");
    }
    // a boolean of a row is no number: SQLite would read true as 1
    let q = "UNWIND $rows AS r RETURN date('2024-01-01') + duration({days: r.n})";
    for (n, ok) in [
        (Value::Boolean(true), false),
        (Value::Real(1.5), false),
        (Value::Text("2".to_owned()), false),
        (Value::Integer(2), true),
    ] {
        let rows = Value::List(vec![Value::Map([("n".to_owned(), n.clone())].into())]);
        assert_eq!(db.cypher(q, &[("rows", rows)]).is_ok(), ok, "{n:?}");
    }
}
