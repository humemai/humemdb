//! A range against a bound that reads no row, as in `m.created > $now - 86400`, searches the index
//! of the column (#900). The rows and the errors are those of the guarded comparison alone, which
//! `NOT NOT (...)` still compiles to.

use humemdb::{Database, Value};

const OPERATORS: [&str; 4] = ["<", "<=", ">", ">="];

/// Bounds that are computed, over `$a` and `$b`: each is written on either side.
const BOUNDS: [&str; 11] = [
    "$a - $b",
    "$a + $b",
    "$a * $b",
    "$a / $b",
    "-($a - $b)",
    "$a - 86400",
    "90000 - 86400",
    "($a + $b) * 2",
    "$a - 1.5",
    "$a % $b",
    "90000 - ($a % $b)",
];

/// Stored values of every type, the extremes of the integers, and both infinities.
fn values() -> Vec<Value> {
    vec![
        Value::Null,
        i64::MIN.into(),
        (-5i64).into(),
        0i64.into(),
        3i64.into(),
        Value::Real(3.5),
        3600i64.into(),
        90000i64.into(),
        i64::MAX.into(),
        Value::Real(f64::INFINITY),
        Value::Real(f64::NEG_INFINITY),
        "3".into(),
        "seven".into(),
        Value::Blob(vec![1]),
    ]
}

/// Values of `$a` and `$b`: some overflow, some are of a type that arithmetic refuses.
fn parameters() -> Vec<(Value, Value)> {
    let max = Value::Integer(i64::MAX);
    let min = Value::Integer(i64::MIN);
    vec![
        (90000i64.into(), 86400i64.into()),
        (3i64.into(), 0i64.into()),
        (Value::Real(2.5), 1i64.into()),
        (Value::Null, 1i64.into()),
        (max.clone(), 2i64.into()),
        (min.clone(), 1i64.into()),
        (min, (-1i64).into()),
        (max, (-1i64).into()),
        ("x".into(), 1i64.into()),
        (Value::Boolean(true), 1i64.into()),
    ]
}

/// `memory(id, created)` with an index on `created`.
fn mapped(rows: &[Value]) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, created INTEGER)",
        &[],
    )
    .unwrap();
    db.execute("CREATE INDEX memory_created ON memory(created)", &[])
        .unwrap();
    for (id, v) in rows.iter().enumerate() {
        db.execute(
            "INSERT INTO memory VALUES (?1, ?2)",
            &[(id as i64).into(), v.clone()],
        )
        .unwrap();
    }
    db
}

/// Nodes `memory` in a `DYNAMIC PROPERTIES` column, with `created` as each value that a property can hold, and an
/// index on the key.
fn dynamic(rows: &[Value]) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, props TEXT);
         CREATE PROPERTY GRAPH g VERTEX TABLES (memory PROPERTIES (id) DYNAMIC PROPERTIES (props))",
    )
    .unwrap();
    for (id, v) in rows.iter().enumerate() {
        let v = match v {
            Value::Blob(_) => continue,
            Value::Real(f) if f.is_infinite() => continue,
            v => v.clone(),
        };
        db.cypher(
            "CREATE (:memory {id: $id, created: $v})",
            &[("id", (id as i64).into()), ("v", v)],
        )
        .unwrap();
    }
    db.execute(
        "CREATE INDEX memory_props ON memory(json_extract(props, '$.\"created\"'))",
        &[],
    )
    .unwrap();
    db
}

/// The ids that `q` returns, or the error it raises.
fn answer(db: &Database, q: &str, params: &[(&str, Value)]) -> Result<Vec<String>, String> {
    // an error that compiling raises names the column, which differs between the two
    let result = db.cypher(q, params).map_err(|e| {
        let e = e.to_string();
        match e
            .strip_prefix("Cypher: 1:")
            .and_then(|e| e.split_once(": "))
        {
            Some((_, message)) => message.to_owned(),
            None => e,
        }
    })?;
    let mut ids: Vec<String> = result
        .to_values()
        .into_iter()
        .map(|r| format!("{r:?}"))
        .collect();
    ids.sort();
    Ok(ids)
}

fn used<'a>(q: &str, a: &Value, b: &Value) -> Vec<(&'a str, Value)> {
    [("a", a), ("b", b)]
        .into_iter()
        .filter(|(name, _)| q.contains(&format!("${name}")))
        .map(|(name, v)| (name, v.clone()))
        .collect()
}

fn compare(db: &Database, key: &str) {
    let mut raised = 0;
    for bound in BOUNDS {
        for op in OPERATORS {
            for comparison in [format!("{key} {op} {bound}"), format!("{bound} {op} {key}")] {
                let q = format!("MATCH (m:memory) WHERE {comparison} RETURN m.id");
                let plain = format!("MATCH (m:memory) WHERE NOT NOT ({comparison}) RETURN m.id");
                for (a, b) in parameters() {
                    let params = used(&q, &a, &b);
                    let got = answer(db, &q, &params);
                    let want = answer(db, &plain, &params);
                    raised += usize::from(want.is_err());
                    assert_eq!(got, want, "{q} with {params:?}");
                }
            }
        }
    }
    assert!(raised > 100, "only {raised} statements raised");
}

#[test]
fn a_computed_bound_answers_and_raises_as_the_guarded_comparison_does() {
    compare(&mapped(&values()), "m.created");
    // one row at a time, so that no other row raises in its place, and no rows at all
    for v in values() {
        compare_one(&mapped(std::slice::from_ref(&v)), "m.created");
    }
    compare_one(&mapped(&[]), "m.created");
    compare(&dynamic(&values()), "m.created");
}

/// [`compare`] for a few bounds, where an empty answer and an error must still agree.
fn compare_one(db: &Database, key: &str) {
    for bound in ["$a - $b", "$a + $b", "-($a - $b)", "$a % $b"] {
        for op in OPERATORS {
            let q = format!("MATCH (m:memory) WHERE {key} {op} {bound} RETURN m.id");
            let plain = format!("MATCH (m:memory) WHERE NOT NOT ({key} {op} {bound}) RETURN m.id");
            for (a, b) in parameters() {
                let params = used(&q, &a, &b);
                assert_eq!(
                    answer(db, &q, &params),
                    answer(db, &plain, &params),
                    "{q} with {params:?}"
                );
            }
        }
    }
}

/// The plan of the SQL that Cypher `q` compiles to, as one line.
fn plan_of(db: &Database, q: &str) -> String {
    let params = [("a", Value::Integer(90000)), ("b", Value::Integer(2))];
    let explain = db.explain(q, &used(q, &params[0].1, &params[1].1)).unwrap();
    let step = explain.steps.iter().find(|s| s.kind == "query").unwrap();
    let mut sql = step.sql.clone().unwrap();
    // the values go into the text: EXPLAIN QUERY PLAN takes no binds
    for (i, n) in step.parameters.iter().enumerate().rev() {
        let v = if n == "a" { "90000" } else { "2" };
        sql = sql.replace(&format!("?{}", i + 1), v);
    }
    db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|r| format!("{:?}", r[3]))
        .collect::<Vec<_>>()
        .join(" | ")
}

#[test]
fn a_computed_bound_searches_the_index() {
    let mapped = mapped(&values());
    let dynamic_db = dynamic(&values());
    for bound in BOUNDS.into_iter().chain(["$a", "90000"]) {
        for op in OPERATORS {
            for comparison in [
                format!("m.created {op} {bound}"),
                format!("{bound} {op} m.created"),
            ] {
                for q in [
                    format!("MATCH (m:memory) WHERE {comparison} RETURN m.id"),
                    format!(
                        "MATCH (p:memory) WHERE p.id = 1 OPTIONAL MATCH (m:memory) WHERE {comparison} RETURN m.id"
                    ),
                ] {
                    let plan = plan_of(&mapped, &q);
                    assert!(plan.contains("memory_created (created"), "{q}: {plan}");
                    let plan = plan_of(&dynamic_db, &q);
                    assert!(plan.contains("memory_props (<expr>"), "{q}: {plan}");
                }
            }
        }
    }
}

/// Where `what` stands in the SQL of `q`, and where the parameter `cursor` does.
fn positions(db: &Database, q: &str, what: &str) -> (usize, usize) {
    let params = [
        ("a", Value::Integer(90000)),
        ("b", Value::Integer(86400)),
        ("cursor", Value::Integer(80000)),
    ];
    let explain = db.explain(q, &params).unwrap();
    let step = explain.steps.iter().find(|s| s.kind == "query").unwrap();
    let sql = step.sql.as_deref().unwrap();
    let cursor = step.parameters.iter().position(|p| p == "cursor").unwrap();
    let find = |part: &str| sql.find(part).unwrap_or_else(|| panic!("{part} in {sql}"));
    (find(what), find(&format!("?{}", cursor + 1)))
}

/// SQLite seeks by the first lower bound it reads, so the one the statement gives as it is, such
/// as a page's cursor, comes before the computed one: written after it, but for a `UNION ALL`
/// subquery, whose arms read the terms in reverse.
#[test]
fn a_plain_bound_is_read_before_a_computed_one() {
    let mapped = mapped(&values());
    let dynamic_db = dynamic(&values());
    let union = Database::open_in_memory().unwrap();
    for t in ["a", "b"] {
        union
            .execute(
                &format!("CREATE TABLE {t}(id INTEGER PRIMARY KEY, created INTEGER)"),
                &[],
            )
            .unwrap();
    }
    union
        .execute("CREATE TABLE person(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    union
        .execute(
            "CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL person PROPERTIES (id), a LABEL memory PROPERTIES (id, created), b LABEL memory PROPERTIES (id, created))",
            &[],
        )
        .unwrap();
    for comparisons in [
        "m.created > $a - $b AND m.created > $cursor",
        "m.created > $cursor AND m.created > $a - $b",
    ] {
        let q = format!("MATCH (m:memory) WHERE {comparisons} RETURN m.id");
        for db in [&mapped, &dynamic_db] {
            let (computed, cursor) = positions(db, &q, "coalesce(");
            assert!(cursor < computed, "{q}");
        }
        // over the tables alone, and joined to what an earlier clause found
        for before in ["", "MATCH (p:person) "] {
            let q = format!("{before}{q}");
            let (computed, cursor) = positions(&union, &q, "coalesce(");
            assert!(computed < cursor, "{q}");
        }
    }
}

/// Arithmetic on a float cannot raise, and is computed all the same: on a dynamic property, its bound is written after a plain one.
#[test]
fn a_float_bound_counts_as_computed() {
    let dynamic_db = dynamic(&values());
    let q = "MATCH (m:memory) WHERE m.created > $a - 1.5 AND m.created > $cursor RETURN m.id";
    let params = [
        ("a", Value::Integer(90000)),
        ("cursor", Value::Integer(80000)),
    ];
    let explain = dynamic_db.explain(q, &params).unwrap();
    let step = explain.steps.iter().find(|s| s.kind == "query").unwrap();
    let sql = step.sql.as_deref().unwrap();
    let place = |name: &str| {
        let i = step.parameters.iter().position(|p| p == name).unwrap();
        sql.rfind(&format!("?{}", i + 1)).unwrap()
    };
    assert!(place("cursor") < place("a"), "{sql}");
}
