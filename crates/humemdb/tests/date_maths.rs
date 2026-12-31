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

#[test]
fn date_and_datetime_of_one_value() {
    check(&[
        ("date(date('2026-01-31'))", "2026-01-31"),
        // on its own wall clock, not in UTC
        (
            "date(datetime('2026-01-01T00:30:00+01:00') - duration('P0D'))",
            "2026-01-01",
        ),
        ("date(datetime('2026-01-01T23:30:00-05:00'))", "2026-01-01"),
        ("date(localdatetime('2026-01-31T09:30:00'))", "2026-01-31"),
        (
            "datetime(datetime('2026-01-01T00:30:00+01:00'))",
            "2026-01-01T00:30:00+01:00",
        ),
        (
            "datetime(localdatetime('2026-01-31T09:30:00.25'))",
            "2026-01-31T09:30:00.250000+00:00",
        ),
        (
            "localdatetime(datetime('2026-01-01T00:30:00.5-05:00'))",
            "2026-01-01T00:30:00.500000",
        ),
        ("date(datetime()) = date()", "true"),
        ("date(datetime('2026-03-05T12:00:00Z')).year", "2026"),
        (
            "date(datetime('2026-03-05T12:00:00Z')) + duration('P1D')",
            "2026-03-06",
        ),
        ("date(null)", "null"),
        ("datetime(null)", "null"),
        ("localdatetime(null)", "null"),
    ]);
}

/// Events on both sides of the days around 2026-03-01. `at` is a datetime, `day` a date.
fn days() -> Database {
    let db = db();
    db.execute(
        "CREATE TABLE event(id INTEGER PRIMARY KEY, n INTEGER, at TEXT, day TEXT)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (event LABEL E PROPERTIES (n, CAST(at AS TIMESTAMP WITH TIME ZONE) AS at, CAST(day AS DATE) AS day))",
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX event_at ON event(at)", &[])
        .unwrap();
    db.execute(&index_ddl("event", "at", Form::DateTime), &[])
        .unwrap();
    db.execute(&index_ddl("event", "day", Form::Date), &[])
        .unwrap();
    db.cypher(
        "CREATE (:E {n: 1, at: datetime('2026-03-01T00:00:00Z'), day: date('2026-02-28')}), \
         (:E {n: 2, at: datetime('2026-03-01T23:59:59.999999Z'), day: date('2026-03-01')}), \
         (:E {n: 3, at: datetime('2026-03-02T00:00:00Z')}), (:E {n: 4}), \
         (:E {n: 5, at: datetime('2026-02-28T23:59:59Z')})",
        &[],
    )
    .unwrap();
    db
}

/// The first column of the rows of `q`, a date or a number as text.
fn column(db: &Database, q: &str, params: &[(&str, Value)]) -> String {
    db.cypher(q, params)
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
        .iter()
        .map(|r| match &r[0] {
            Value::Null => "null".to_owned(),
            Value::Integer(i) => i.to_string(),
            Value::Text(t) => t.clone(),
            other => panic!("{q}: {other:?}"),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn a_comparison_of_the_date_of_a_column_searches_its_index() {
    let db = days();
    let d = "date('2026-03-01')";
    let day = [("d", Value::Text("2026-03-01".to_owned()))];
    for (filter, want) in [
        (format!("date(e.at) = {d}"), "1 2"),
        (format!("date(e.at) < {d}"), "5"),
        (format!("date(e.at) <= {d}"), "1 2 5"),
        (format!("date(e.at) > {d}"), "3"),
        (format!("date(e.at) >= {d}"), "1 2 3"),
        (format!("{d} > date(e.at)"), "5"),
        (
            "date(e.at) = date('2026-03-02') - duration('P1D')".to_owned(),
            "1 2",
        ),
        (
            "date(e.at) = date(datetime('2026-03-01T12:00:00Z'))".to_owned(),
            "1 2",
        ),
    ] {
        let q = format!("MATCH (e:E) WHERE {filter} RETURN e.n ORDER BY e.n");
        assert_eq!(column(&db, &q, &[]), want, "{q}");
        let q = format!("MATCH (e:E) WHERE {filter} RETURN e.n");
        let explain = db.explain(&q, &[]).unwrap();
        let step = explain.steps.iter().find(|s| s.kind == "query").unwrap();
        let mut sql = step.sql.clone().unwrap();
        for i in (0..step.parameters.len()).rev() {
            sql = sql.replace(&format!("?{}", i + 1), "'2026-03-01'");
        }
        let plan = format!(
            "{:?}",
            db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
                .unwrap()
                .to_values()
        );
        assert!(plan.contains("event_at (at"), "{q}: {plan}");
    }
    // under OR and NOT, and with a parameter
    for (filter, want) in [
        (format!("date(e.at) = {d} OR e.n = 3"), "1 2 3"),
        (format!("NOT date(e.at) = {d}"), "3 5"),
        (format!("date(e.at) <> {d}"), "3 5"),
        (format!("date(coalesce(e.day, e.at)) = {d}"), "2"),
    ] {
        let q = format!("MATCH (e:E) WHERE {filter} RETURN e.n ORDER BY e.n");
        assert_eq!(column(&db, &q, &[]), want, "{q}");
    }
    // a computed datetime with an offset is on its own wall clock, not in UTC
    for at in ["2026-03-01T00:30:00+01:00", "2026-03-01T23:00:00-05:00"] {
        let q = format!("UNWIND [datetime('{at}')] AS d WITH d WHERE date(d) = {d} RETURN date(d)");
        assert_eq!(column(&db, &q, &[]), "2026-03-01", "{q}");
    }
    let today = "MATCH (e:E) WHERE date(e.at) = date() RETURN e.n";
    assert_eq!(column(&db, today, &[]), "");
    let q = "MATCH (e:E) WHERE date(e.at) = date($d) RETURN e.n";
    let e = db.cypher(q, &day).map(|_| ()).unwrap_err().to_string();
    assert!(e.contains("not text"), "{e}");
}

// a date that WITH computed, or that is moved after it, gives the rows the date itself gives (#974)
#[test]
fn a_date_computed_by_with_compares_as_the_date_itself() {
    let db = days();
    let with = "WITH date('2026-03-02') - duration('P1D') AS d MATCH (e:E)";
    let moved = "WITH date('2026-03-02') AS d MATCH (e:E)";
    for (op, want) in [
        ("=", "1 2"),
        ("<", "5"),
        ("<=", "1 2 5"),
        (">", "3"),
        (">=", "1 2 3"),
    ] {
        for q in [
            format!("{with} WHERE date(e.at) {op} d RETURN e.n ORDER BY e.n"),
            format!(
                "{moved} WHERE date(e.at) {op} d - duration({{days: 1}}) RETURN e.n ORDER BY e.n"
            ),
        ] {
            assert_eq!(column(&db, &q, &[]), want, "{q}");
        }
    }
}

// each column names the one before twice, and is still looked at once for the index range
#[test]
fn a_long_chain_of_with_is_planned_for_its_date_range() {
    let db = days();
    let chain: String = (0..40)
        .map(|i| format!("WITH DISTINCT n{i} + n{i} AS n{} ", i + 1))
        .collect();
    let q = format!(
        "WITH 0 AS n0 {chain}MATCH (e:E) WHERE date(e.at) = date('2026-03-01') + duration({{days: n40}}) RETURN e.n ORDER BY e.n"
    );
    assert_eq!(column(&db, &q, &[]), "1 2");
}

#[test]
fn the_date_of_a_value_in_results_grouping_order_and_writes() {
    let db = days();
    for (q, want) in [
        (
            "MATCH (e:E) RETURN date(e.at) AS d, count(*) ORDER BY d",
            "2026-02-28 2026-03-01 2026-03-02 null",
        ),
        (
            "MATCH (e:E) RETURN e.n ORDER BY date(e.at) DESC, e.n",
            "4 3 1 2 5",
        ),
        (
            "MATCH (e:E) WITH collect(date(e.at)) AS l UNWIND l AS d RETURN d.day AS v ORDER BY v",
            "1 1 2 28",
        ),
    ] {
        assert_eq!(column(&db, q, &[]), want, "{q}");
    }
    db.cypher(
        "MATCH (e:E {n: 4}) SET e.day = date(datetime('2026-05-06T07:00:00Z'))",
        &[],
    )
    .unwrap();
    db.cypher("MATCH (e:E {n: 5}) SET e.day = date(e.at)", &[])
        .unwrap();
    db.cypher("CREATE (:E {n: 6, day: date(datetime())})", &[])
        .unwrap();
    let q = "MATCH (e:E) WHERE e.n IN [4, 5] RETURN e.day ORDER BY e.n";
    assert_eq!(column(&db, q, &[]), "2026-05-06 2026-02-28");
}

#[test]
fn a_value_that_is_a_date_or_a_datetime_has_the_parts_of_a_date() {
    let db = days();
    for (q, want) in [
        (
            "MATCH (e:E) RETURN coalesce(e.day, e.at).year AS v ORDER BY e.n",
            "2026 2026 2026 null 2026",
        ),
        (
            "MATCH (e:E) WITH coalesce(e.day, e.at) AS d, e.n AS n RETURN d.day ORDER BY n",
            "28 1 2 null 28",
        ),
        (
            "MATCH (e:E) WITH CASE WHEN e.n = 1 THEN e.at ELSE e.day END AS d, e.n AS n WHERE d.month = 3 RETURN n ORDER BY n",
            "1 2",
        ),
        (
            "MATCH (e:E) WHERE coalesce(e.day, e.at).day + 1 > 28 RETURN e.n ORDER BY e.n",
            "1 5",
        ),
        (
            "UNWIND [date('2026-01-31'), datetime('2025-03-04T00:00:00Z'), localdatetime('2024-05-06T00:00:00')] AS x RETURN x.day",
            "31 4 6",
        ),
        (
            "UNWIND [date('2026-01-31'), datetime('2025-03-04T00:00:00Z')] AS x RETURN date(x)",
            "2026-01-31 2025-03-04",
        ),
    ] {
        assert_eq!(column(&db, q, &[]), want, "{q}");
    }
    let q = "RETURN any(x IN [date('2026-01-31'), datetime('2025-03-04T00:00:00Z')] WHERE x.year = 2025)";
    assert_eq!(
        db.cypher(q, &[]).unwrap().to_values()[0][0],
        Value::Boolean(true)
    );
    let q = "MATCH (e:E {n: 1}) RETURN [e.at, {name: 'x'}][1].name";
    assert_eq!(column(&db, q, &[]), "x");
    // one property that is a date on one label and a datetime on another
    let db = self::db();
    for sql in [
        "CREATE TABLE a(id INTEGER PRIMARY KEY, d TEXT)",
        "CREATE TABLE b(id INTEGER PRIMARY KEY, d TEXT)",
        "CREATE PROPERTY GRAPH g VERTEX TABLES (a LABEL N PROPERTIES (CAST(d AS DATE) AS d), b LABEL N PROPERTIES (CAST(d AS TIMESTAMP WITH TIME ZONE) AS d))",
        "INSERT INTO a(d) VALUES ('2026-01-31')",
        "INSERT INTO b(d) VALUES ('2025-03-04T10:00:00+00:00')",
    ] {
        db.execute(sql, &[]).unwrap();
    }
    let q = "MATCH (x:N) RETURN x.d.year AS y ORDER BY y";
    assert_eq!(column(&db, q, &[]), "2025 2026", "{q}");
    let q = "MATCH (x:N) RETURN date(x.d) AS y ORDER BY x.d.year";
    assert_eq!(column(&db, q, &[]), "2025-03-04 2026-01-31", "{q}");
}

#[test]
fn what_date_and_datetime_do_not_take() {
    let db = days();
    for (q, part) in [
        ("RETURN date(1)", "take a date or a datetime, not a"),
        ("RETURN datetime(true)", "take a date or a datetime, not a"),
        (
            "RETURN localdatetime([1])",
            "take a date or a datetime, not a",
        ),
        (
            "MATCH (e:E) RETURN date(e.n)",
            "take a date or a datetime, not a",
        ),
        // Neo4j's TypeError: there is no time of day to take
        (
            "RETURN datetime(date('2026-01-31'))",
            "a time of day, not a Date",
        ),
        (
            "MATCH (e:E) RETURN localdatetime(e.day)",
            "a time of day, not a date",
        ),
        (
            "MATCH (e:E) RETURN datetime(coalesce(e.day, e.at))",
            "a time of day, not a date",
        ),
        (
            "UNWIND ['2026-01-31'] AS s RETURN date(s)",
            "one string literal",
        ),
        (
            "MATCH (e:E) RETURN date(coalesce(e.at, 'never'))",
            "every row",
        ),
        (
            "MATCH (e:E) RETURN coalesce(e.at, 'never').year",
            "every row",
        ),
        (
            "MATCH (e:E) RETURN coalesce(e.day, e.at).week",
            ".year, .month, or .day",
        ),
    ] {
        let e = db.cypher(q, &[]).map(|_| ()).unwrap_err().to_string();
        assert!(e.contains(part), "{q}: {e}");
    }
}

#[test]
fn another_key_of_a_value_that_is_a_map_or_a_date_is_read_from_the_map() {
    let db = days();
    for of in [
        "head([CASE WHEN e.n = 1 THEN {name: 'x'} ELSE e.at END, e.at])",
        "coalesce({name: 'x'}, e.at)",
        "CASE WHEN e.n = 1 THEN {name: 'x'} ELSE e.at END",
    ] {
        let q = format!("MATCH (e:E {{n: 1}}) RETURN {of}.name");
        assert_eq!(column(&db, &q, &[]), "x", "{q}");
    }
    // a part of a date is not read through head(), where the value picked is not known
    let q = "MATCH (e:E {n: 1}) RETURN head([CASE WHEN e.n = 1 THEN {name: 'x'} ELSE e.at END, e.at]).year";
    let e = db.cypher(q, &[]).map(|_| ()).unwrap_err().to_string();
    assert!(e.contains("every row"), "{q}: {e}");
}

// CASE and coalesce() say which value they pick, so each is read as what it is (#974)
#[test]
fn a_key_named_as_a_part_of_a_date_is_read_from_a_map_or_a_date() {
    let db = days();
    // `day` of events 1 to 5: 2026-02-28, 2026-03-01, and null for the others
    for (of, want) in [
        ("coalesce(e.day, {year: 1}).year", "2026 2026 1 1 1"),
        (
            "CASE WHEN e.day IS NULL THEN {year: 1} ELSE e.day END.year",
            "2026 2026 1 1 1",
        ),
        (
            "CASE e.n WHEN 1 THEN {month: 7} ELSE e.day END.month",
            "7 3 null null null",
        ),
        (
            "coalesce(e.day, CASE WHEN e.n = 3 THEN {day: 9} END).day",
            "28 1 9 null null",
        ),
        (
            "coalesce(e.day, e.at, {year: 1}).year + 1",
            "2027 2027 2027 2 2027",
        ),
    ] {
        let q = format!("MATCH (e:E) RETURN {of} ORDER BY e.n");
        assert_eq!(column(&db, &q, &[]), want, "{q}");
    }
    // every value is a part of a date or a literal, so the comparison is one of numbers
    let q =
        "MATCH (e:E) WHERE coalesce(e.day, e.at, {year: 1}).year = 2026 RETURN e.n ORDER BY e.n";
    assert_eq!(column(&db, q, &[]), "1 2 3 5");
    // a map under another repeated key is still followed
    let q = "MATCH (e:E {n: 1}) RETURN {d: coalesce(e.day, e.at), x: 1, x: 2}.d.day";
    assert_eq!(column(&db, q, &[]), "28", "{q}");
    // of a repeated key nothing is told, so the value that SQL reads is read as it is
    let q = "MATCH (e:E {n: 1}) WITH {d: {year: 7}, d: coalesce(e.day, e.at)} AS m RETURN m.d.year";
    assert_eq!(column(&db, q, &[]), "7", "{q}");
    // a list of dates is no date
    let q = "RETURN coalesce([date('2026-01-01')], {year: 1}).year";
    let err = db.cypher(q, &[]).map(|_| ()).unwrap_err().to_string();
    assert!(err.contains("every row"), "{err}");
    // a repeated key, whose first value SQL would read, is not read this way
    let q = "MATCH (e:E) RETURN coalesce(e.day, {year: 1, year: 2}).year";
    let err = db.cypher(q, &[]).map(|_| ()).unwrap_err().to_string();
    assert!(err.contains("every row"), "{err}");
    // no value is left out of an aggregation
    let q = "MATCH (e:E) RETURN coalesce(max(e.day), {year: 1}).year";
    assert_eq!(column(&db, q, &[]), "2026", "{q}");
    // a column in the map is not read this way: it would be checked as a number on every row
    let q = "MATCH (e:E) RETURN coalesce(e.day, {year: e.n}).year";
    let err = db.cypher(q, &[]).map(|_| ()).unwrap_err().to_string();
    assert!(err.contains("every row"), "{err}");
}

// what a CASE tests is not compared as a number with what it is compared with
#[test]
fn a_null_column_in_the_test_of_a_case_keeps_the_row() {
    let db = days();
    db.execute("UPDATE event SET n = NULL WHERE n = 3", &[])
        .unwrap();
    for of in [
        "CASE WHEN e.n IS NULL THEN {year: 2001} ELSE e.day END.year",
        "CASE WHEN e.n IS NULL THEN 2001 ELSE 2026 END",
        "CASE e.n WHEN 1 THEN 2026 ELSE 2001 END",
    ] {
        let q = format!("MATCH (e:E) WHERE e.n IS NULL AND {of} > 2000 RETURN 1");
        assert_eq!(column(&db, &q, &[]), "1", "{q}");
    }
    // an ordering in the test still reads a number column that holds text as null
    db.execute("UPDATE event SET n = 'x' WHERE n IS NULL", &[])
        .unwrap();
    let q = "MATCH (e:E) WHERE CASE WHEN e.n > 0 THEN 1 ELSE 2 END > 1 RETURN count(*)";
    assert_eq!(column(&db, q, &[]), "1", "{q}");
}

// a map keeps the type of a date entry through WITH and another map (#974)
#[test]
fn a_date_or_datetime_out_of_a_map_has_its_parts() {
    let db = days();
    let d = "coalesce(e.day, e.at)";
    // the first of `day` and `at` that is not null, for events 1, 2, 3, and 5
    let days = "28 1 2 28";
    for query in [
        format!("WITH e, {{d: {d}}} AS m RETURN m.d.day"),
        format!("WITH e, {{d: {d}}} AS m RETURN m['d'].day"),
        format!("RETURN {{a: {{d: {d}}}}}.a.d.day"),
        format!("WITH e, {{d: {d}}} AS m WITH m AS k, e RETURN k.d.day"),
        format!("WITH e, {{d: {d}}} AS m WITH m.d AS v, e RETURN v.day"),
        format!("WITH e, {{a: {{d: {d}}}}} AS m WITH m.a AS a, e RETURN a.d.day"),
    ] {
        let q = format!("MATCH (e:E) WHERE e.n <> 4 {query} ORDER BY e.n");
        assert_eq!(column(&db, &q, &[]), days, "{q}");
    }
    // each projection reads the one before twice: its type is made once, not once for each read
    let again = "WITH {d: coalesce(m.d, m.d)} AS m ".repeat(40);
    db.explain(&format!("WITH {{d: 1}} AS m {again}RETURN 1"), &[])
        .unwrap();
    let q =
        format!("MATCH (e:E) WHERE e.n <> 4 WITH e, {{d: {d}}} AS m RETURN date(m.d) ORDER BY e.n");
    assert_eq!(
        column(&db, &q, &[]),
        "2026-02-28 2026-03-01 2026-03-02 2026-02-28"
    );
    let q = format!(
        "MATCH (e:E) WITH e, {{d: {d}}} AS m WHERE m.d.month = 3 RETURN e.n ORDER BY m.d.day, e.n"
    );
    assert_eq!(column(&db, &q, &[]), "2 3");
}

#[test]
fn a_case_of_dates_from_two_columns_is_grouped_ordered_and_compared() {
    let db = days();
    let of = "CASE WHEN e.n = 1 THEN date(e.at) ELSE e.day END";
    for (q, want) in [
        (
            format!("MATCH (e:E) RETURN {of} AS d, count(*) ORDER BY d"),
            "2026-03-01 null",
        ),
        (
            format!("MATCH (e:E) RETURN e.n ORDER BY {of}, e.n"),
            "1 2 3 4 5",
        ),
        (
            format!("MATCH (e:E) WHERE {of} = date('2026-03-01') RETURN e.n ORDER BY e.n"),
            "1 2",
        ),
    ] {
        assert_eq!(column(&db, &q, &[]), want, "{q}");
    }
}

#[test]
fn a_datetime_counts_from_1970_in_milliseconds_or_seconds() {
    check(&[
        ("datetime({epochMillis: 0})", "1970-01-01T00:00:00+00:00"),
        (
            "datetime({epochMillis: -1})",
            "1969-12-31T23:59:59.999000+00:00",
        ),
        (
            "datetime({epochMillis: 1330473600123})",
            "2012-02-29T00:00:00.123000+00:00",
        ),
        (
            "datetime({epochSeconds: -86401})",
            "1969-12-30T23:59:59+00:00",
        ),
        // Neo4j takes the key in any case
        ("datetime({EPOCHSECONDS: -1}).day", "31"),
        ("datetime({epochmillis: 1709251199999}).day", "29"),
        ("datetime({epochMillis: -2208988800000}).year", "1900"),
        ("datetime({epochMillis: -62167219200000}).year", "0"),
        (
            "datetime({epochSeconds: 1709251200}) + duration('P1M')",
            "2024-04-01T00:00:00+00:00",
        ),
        ("date(datetime({epochMillis: -1}))", "1969-12-31"),
    ]);
}

#[test]
fn a_datetime_from_1970_takes_only_an_integer() {
    let db = db();
    // Neo4j raises for each of these, a null too
    for (e, code) in [
        ("datetime({epochMillis: null})", "not null"),
        ("datetime({epochMillis: 1.5})", "not a Float"),
        ("datetime({epochSeconds: '5'})", "not a String"),
        ("datetime({epochMillis: true})", "not a Boolean"),
        (
            "datetime({epochMillis: 9223372036854775807})",
            "ArithmeticError",
        ),
        // Neo4j gives the year 10000, which no column holds
        (
            "datetime({epochMillis: 253402300800000})",
            "ArithmeticError",
        ),
    ] {
        let error = db
            .cypher(&format!("RETURN {e}"), &[])
            .map(|_| ())
            .unwrap_err();
        assert!(error.to_string().contains(code), "{e}: {error}");
    }
    let q = "RETURN datetime({epochMillis: $n})";
    for (n, code) in [(Value::Null, "not null"), (Value::Real(1.0), "not a Float")] {
        let error = db.cypher(q, &[("n", n)]).map(|_| ()).unwrap_err();
        assert!(error.to_string().contains(code), "{error}");
    }
    // other components are not built here
    for e in [
        "datetime({epochMillis: 5, nanosecond: 5})",
        "datetime({epochMillis: 5, timezone: '+01:00'})",
        "localdatetime({epochMillis: 5})",
    ] {
        let error = db
            .cypher(&format!("RETURN {e}"), &[])
            .map(|_| ())
            .unwrap_err();
        assert!(error.to_string().contains("read.temporal"), "{e}: {error}");
    }
}

#[test]
fn a_datetime_from_1970_is_written_and_searches_the_index() {
    let db = events();
    // 2001-09-09T01:46:40Z
    let n = [("n", Value::Integer(1_000_000_000_000))];
    db.cypher(
        "CREATE (:Event {name: 'epoch', n: 3, at: datetime({epochMillis: $n})})",
        &n,
    )
    .unwrap();
    for (q, want) in [
        (
            "MATCH (e:Event) WHERE e.at = datetime({epochMillis: $n}) RETURN e.name",
            "epoch",
        ),
        (
            "MATCH (e:Event) WHERE e.at <= datetime({epochMillis: $n}) RETURN e.name",
            "epoch",
        ),
        (
            "MATCH (e:Event) WHERE date(e.at) = date(datetime({epochMillis: $n})) RETURN e.name",
            "epoch",
        ),
    ] {
        assert_eq!(names(&db, q, &n), [want], "{q}");
        let explain = db.explain(q, &n).unwrap();
        let step = explain.steps.iter().find(|s| s.kind == "query").unwrap();
        let mut sql = step.sql.clone().unwrap();
        for i in (0..step.parameters.len()).rev() {
            sql = sql.replace(&format!("?{}", i + 1), "1000000000000");
        }
        let plan = format!(
            "{:?}",
            db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
                .unwrap()
                .to_values()
        );
        assert!(plan.contains("event_at (at"), "{q}: {plan}");
    }
}

/// The forms of the LDBC SNB queries BI1, BI2, BI13, BI16, BI17, and IC10 (#939).
#[test]
fn the_date_forms_of_the_ldbc_snb_queries() {
    let db = db();
    db.execute(
        "CREATE TABLE message(id INTEGER PRIMARY KEY, at TEXT, birthday INTEGER)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (message LABEL Message PROPERTIES (id, birthday, CAST(at AS TIMESTAMP WITH TIME ZONE) AS at))",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO message VALUES \
         (1,'1969-12-31T23:59:59.999000+00:00',0),(2,'1900-02-28T12:00:00+00:00',-1),\
         (3,'2023-01-31T10:00:00+00:00',-86400000),(4,'2023-02-28T23:59:59+00:00',-2208988800000),\
         (5,'2024-01-31T00:00:00+00:00',951782400000),(6,'2024-02-29T12:00:00+00:00',1709164800000),\
         (7,'2024-03-01T00:00:00+00:00',1330473600123),(8,'2012-09-16T23:59:59+00:00',653616000000),\
         (9,'2012-05-08T00:00:00+00:00',-14182940000),(10,NULL,1)",
        &[],
    )
    .unwrap();
    db.execute(&index_ddl("message", "at", Form::DateTime), &[])
        .unwrap();
    let ints = |q: &str| -> Vec<Vec<Option<i64>>> {
        db.cypher(q, &[])
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .to_values()
            .into_iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        Value::Integer(i) => Some(*i),
                        Value::Null => None,
                        other => panic!("{q}: {other:?}"),
                    })
                    .collect()
            })
            .collect()
    };
    let flat = |q: &str| -> Vec<i64> { ints(q).into_iter().flatten().flatten().collect() };
    // BI1
    assert_eq!(
        flat(
            "MATCH (m:Message) WHERE m.at < datetime('2024-03-01T00:00:00Z') RETURN m.at.year AS y, count(m) ORDER BY y DESC"
        ),
        [2024, 2, 2023, 2, 2012, 2, 1969, 1, 1900, 1]
    );
    // BI2
    assert_eq!(
        flat(
            "WITH datetime('2023-01-31T10:00:00Z') AS d MATCH (m:Message) WHERE d <= m.at AND m.at < d + duration({days: 100}) RETURN m.id ORDER BY m.id"
        ),
        [3, 4]
    );
    // BI13
    let end = "datetime('2024-03-01T01:00:00+05:30')";
    assert_eq!(
        flat(&format!(
            "MATCH (m:Message) WHERE m.at < {end} WITH m, 12 * ({end}.year - m.at.year) + ({end}.month - m.at.month) + 1 AS months RETURN months ORDER BY m.id"
        )),
        [652, 1490, 15, 14, 3, 2, 139, 143]
    );
    // BI16
    assert_eq!(
        flat(
            "MATCH (m:Message) WHERE date(m.at) = date(datetime('2012-09-16T00:00:00Z')) RETURN m.id"
        ),
        [8]
    );
    // BI17
    assert_eq!(
        flat(
            "MATCH (a:Message), (b:Message) WHERE b.at > a.at + duration({hours: 11}) AND b.at < a.at + duration({months: 1}) RETURN a.id, b.id"
        ),
        [6, 7]
    );
    // IC10
    let birthday = "MATCH (m:Message) WITH m, datetime({epochMillis: m.birthday}) AS b";
    assert_eq!(
        flat(&format!(
            "{birthday} WHERE (b.month = 2 AND b.day >= 21) OR (b.month = (2 % 12) + 1 AND b.day < 22) RETURN m.id ORDER BY m.id"
        )),
        [5, 6, 7]
    );
    assert_eq!(
        flat(&format!(
            "{birthday} WHERE m.id = 9 RETURN b.year, b.month, b.day"
        )),
        [1969, 7, 20]
    );
}

#[test]
fn a_value_of_unknown_type_is_looked_at_row_by_row() {
    let db = db();
    for rows in [r#"[{"n": "a"}]"#, r#"[{"n": true}]"#, r#"[{"n": 1.5}]"#] {
        let q = "UNWIND $rows AS r RETURN datetime({epochMillis: r.n})";
        let rows = Value::from_json(serde_json::from_str(rows).unwrap());
        let error = db.cypher(q, &[("rows", rows)]).map(|_| ()).unwrap_err();
        assert!(error.to_string().contains("TypeError"), "{error}");
    }
    let q = "UNWIND [1, null] AS n RETURN datetime({epochMillis: n})";
    let error = db.cypher(q, &[]).map(|_| ()).unwrap_err().to_string();
    assert!(error.contains("ArgumentError"), "{q}: {error}");
}

/// An optional filter: the guard holds when the parameter is null, as in Neo4j.
#[test]
fn a_guard_keeps_a_null_parameter_from_the_datetime() {
    let db = events();
    let none = [("n", Value::Null)];
    for q in [
        "MATCH (e:Event) WHERE $n IS NULL OR e.at >= datetime({epochMillis: $n}) RETURN e.name ORDER BY e.n",
        "MATCH (e:Event) WHERE $n IS NULL OR date(e.at) = date(datetime({epochMillis: $n})) RETURN e.name ORDER BY e.n",
    ] {
        assert_eq!(names(&db, q, &none), ["new", "old"], "{q}");
    }
    let q = "RETURN CASE WHEN $n IS NULL THEN null ELSE datetime({epochMillis: $n}) END";
    let rows = db.cypher(q, &none).unwrap();
    assert!(matches!(rows.to_values()[0][0], Value::Null), "{q}");
}

#[test]
fn head_and_last_of_a_literal_list_read_the_selected_map_key_or_date_part() {
    let db = days();
    for (expr, want) in [
        ("head([{year: 1}, e.at]).year", "1"),
        ("last([e.day, {month: 5}]).month", "5"),
        ("head([{day: 17}, e.at]).day", "17"),
        ("head([{name: 'x'}, e.at]).name", "x"),
        ("head([{name: 'x'}, e.at]).year", "null"),
        ("head([e.day, {year: 1}]).year", "2026"),
        ("last([{month: 5}, e.at]).month", "3"),
        ("head([null, e.at]).year", "null"),
        ("last([e.day, null]).day", "null"),
    ] {
        let q = format!("MATCH (e:E {{n: 1}}) RETURN {expr}");
        assert_eq!(column(&db, &q, &[]), want, "{q}");
    }
}

#[test]
fn literal_list_date_parts_keep_null_types_and_refuse_ambiguous_values() {
    let db = days();
    for q in [
        "MATCH (e:E) RETURN head([e, e.at]).day",
        "MATCH (e:E {n: 1}) RETURN head([{year: coalesce(e.day, e.at)}, e.at]).year.month",
        "MATCH (e:E {n: 1}) RETURN head([{year: {at: coalesce(e.day, e.at)}}, e.at]).year.at.month",
        "MATCH (e:E) WITH e, CASE WHEN e.n = 1 THEN {month: 1} ELSE e.at END AS v RETURN head([{year: v}, e.at]).year.month",
        "MATCH (e:E) WITH e, CASE WHEN e.n = 1 THEN {year: 1} ELSE e.at END AS v RETURN head([v, e.at]).year",
        "MATCH (e:E) RETURN last([e.at, CASE WHEN e.n = 1 THEN {year: 1} ELSE e.at END]).year",
    ] {
        let err = db.cypher(q, &[]).map(|_| ()).unwrap_err().to_string();
        assert!(err.contains("every row"), "{q}: {err}");
    }
    assert_eq!(
        column(
            &db,
            "MATCH (e:E) WHERE head([null, e.day, e.at]).year = 2026 RETURN e.n",
            &[]
        ),
        ""
    );
    db.cypher("MATCH (e:E {n: 1}) SET e.n = head([null, e.at]).year", &[])
        .unwrap();
    assert_eq!(
        column(&db, "MATCH (e:E) WHERE e.n IS NULL RETURN e.n", &[]),
        "null"
    );
}

#[test]
fn the_selected_map_entry_keeps_its_scalar_type() {
    let db = days();
    let err = db
        .cypher(
            "MATCH (e:E) RETURN head([{year: 'abc'}, e.at]).year.month",
            &[],
        )
        .unwrap_err();
    assert!(err.to_string().contains("InvalidArgumentType"), "{err}");
}

#[test]
fn literal_list_map_keys_keep_membership_and_ignore_unselected_numeric_columns() {
    let db = days();
    let q = "MATCH (e:E {n: 1}) RETURN 'x' IN head([{name: 'x'}, e.at]).name";
    assert_eq!(
        db.cypher(q, &[]).unwrap().to_values(),
        [[Value::Boolean(true)]]
    );
    db.execute("UPDATE event SET n = NULL WHERE n = 1", &[])
        .unwrap();
    for expr in [
        "head([e.at, {year: 1}, e.n]).year",
        "head([{year: 2026}, e.at, e.n]).year",
    ] {
        let q = format!("MATCH (e:E) WHERE e.n IS NULL AND {expr} > 2000 RETURN 1");
        assert_eq!(column(&db, &q, &[]), "1", "{q}");
    }
}
