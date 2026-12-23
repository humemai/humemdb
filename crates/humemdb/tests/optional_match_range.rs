//! A range filter in the `WHERE` of an `OPTIONAL MATCH` is the `ON` of a left join (#894). It is
//! written in the `WHERE` form there, which an index can serve. Checked here: the rows are those
//! of the `CASE` form it replaces, on data with nulls and text, and the plan searches the index.

use humemdb::{Database, Value};

/// `item(v INTEGER, tag INTEGER)` with an index on `v`: integers, reals, text, and nulls.
fn items() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE item(id INTEGER PRIMARY KEY, v INTEGER, tag INTEGER)",
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX item_v ON item(v)", &[]).unwrap();
    for id in 1..=30i64 {
        let v = match id % 6 {
            0 => Value::Null,
            1 => "seven".into(),
            2 => Value::Real((id % 11) as f64 + 0.5),
            _ => (id % 11).into(),
        };
        let tag = if id % 7 == 0 {
            Value::Null
        } else {
            (id % 2).into()
        };
        db.execute("INSERT INTO item VALUES (?1, ?2, ?3)", &[id.into(), v, tag])
            .unwrap();
    }
    db
}

/// The form the filter had: a comparison behind its number test, null when the test fails.
fn guarded(comparison: &str) -> String {
    format!("CASE WHEN m.v < '' THEN {comparison} END")
}

#[test]
fn the_rows_are_those_of_the_case_form() {
    let db = items();
    let (lt, le) = (guarded("m.v < ?1"), guarded("m.v <= ?1"));
    let (gt, ge) = (guarded("m.v > ?1"), guarded("m.v >= ?1"));
    let cases = [
        ("m.v < $b", lt.clone()),
        ("m.v <= $b", le.clone()),
        ("m.v > $b", gt.clone()),
        ("m.v >= $b", ge.clone()),
        ("NOT m.v < $b", format!("NOT ({lt})")),
        ("m.v < $b OR m.tag = 1", format!("({lt}) OR m.tag = 1")),
        ("m.v < $b XOR m.tag = 1", format!("({lt}) <> (m.tag = 1)")),
        ("(m.v < $b) IS NULL", format!("({lt}) IS NULL")),
        (
            "NOT (m.v >= $b AND m.tag = 1)",
            format!("NOT (({ge}) AND m.tag = 1)"),
        ),
        (
            "(m.v <= $b OR m.tag = 1) AND NOT m.v > $b",
            format!("(({le}) OR m.tag = 1) AND NOT ({gt})"),
        ),
        (
            "m.v > $b AND m.tag = a.tag",
            format!("({gt}) AND m.tag = a.tag"),
        ),
    ];
    for (filter, on) in cases {
        // a bound no row of `v` reaches too: every row of `a` then comes back with a null
        for b in [5i64, -1, 100] {
            let got = db
                .cypher(
                    &format!(
                        "MATCH (a:item) OPTIONAL MATCH (m:item) WHERE {filter} \
                         RETURN a.id AS a, m.id AS m ORDER BY a, m"
                    ),
                    &[("b", b.into())],
                )
                .unwrap_or_else(|e| panic!("{filter}: {e}"))
                .to_values();
            let sql = format!(
                "SELECT a.id, m.id FROM item AS a LEFT JOIN item AS m ON {on} ORDER BY a.id, m.id"
            );
            let params: &[Value] = if on.contains("?1") { &[b.into()] } else { &[] };
            let want = db.query(&sql, params).unwrap().to_values();
            assert_eq!(got, want, "{filter}, b = {b}");
            assert!(want.len() >= 30, "{filter}: every row of `a` stays");
        }
    }
}

#[test]
fn a_range_in_optional_match_searches_the_index() {
    let db = items();
    for (op, searched) in [("<", "v<"), ("<=", "v<"), (">", "v>"), (">=", "v>")] {
        let e = db
            .explain(
                &format!(
                    "MATCH (a:item {{id: 1}}) OPTIONAL MATCH (m:item) WHERE m.v {op} $b \
                     RETURN a.id, m.id"
                ),
                &[("b", 5i64.into())],
            )
            .unwrap();
        let sql = e.steps.last().unwrap().sql.clone().unwrap();
        let plan: Vec<Value> = db
            .query(&format!("EXPLAIN QUERY PLAN {sql}"), &[5i64.into()])
            .unwrap()
            .to_values()
            .into_iter()
            .map(|r| r[3].clone())
            .collect();
        let want = format!("INDEX item_v ({searched}");
        assert!(
            plan.iter()
                .any(|l| matches!(l, Value::Text(t) if t.contains(&want))),
            "{op}: {plan:?}\n{sql}"
        );
    }
}
