//! A range filter in the `WHERE` of an `OPTIONAL MATCH` is the `ON` of a left join (#894). It is
//! written in the `WHERE` form there, which an index can serve. Checked here: the rows are those
//! of the `CASE` form it replaces, on data with nulls and text, and a range reads only the rows in
//! it, counted in SQLite's instructions.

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

/// Tables for a right side of each shape: one node table (`item`, which SQLite flattens into the
/// join), and relationships over one and two tables, alone (end nodes that only give their keys
/// are not joined) or joined to their end nodes (which SQLite keeps as a subquery).
const TABLES: [&str; 7] = [
    "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE likes(src INTEGER NOT NULL REFERENCES person(id), \
     dst INTEGER NOT NULL REFERENCES person(id), v INTEGER, PRIMARY KEY (src, dst))",
    "CREATE TABLE knows(src INTEGER NOT NULL REFERENCES person(id), \
     dst INTEGER NOT NULL REFERENCES person(id), v INTEGER, PRIMARY KEY (src, dst))",
    "CREATE INDEX likes_v ON likes(v)",
    "CREATE INDEX knows_v ON knows(v)",
    "CREATE TABLE item(id INTEGER PRIMARY KEY, v INTEGER, name TEXT)",
    "CREATE INDEX item_v ON item(v)",
];

const SHAPES: [(&str, &str, &str); 4] = [
    ("one table", "OPTIONAL MATCH (r:item)", "r.name"),
    // the end nodes are only keys, so their tables are pruned from the statement
    (
        "a relationship alone",
        "OPTIONAL MATCH (x:person)-[r:likes]->(y:person)",
        "y.id",
    ),
    (
        "a join",
        "OPTIONAL MATCH (x:person)-[r:likes]->(y:person)",
        "y.name",
    ),
    (
        "a union",
        "OPTIONAL MATCH (x:person)-[r:likes|knows]->(y:person)",
        "y.name",
    ),
];

/// What follows the filter: each makes SQLite plan the statement another way.
const TAILS: [(&str, &str); 6] = [
    ("plain", "RETURN a.id, {read}"),
    ("DISTINCT", "RETURN DISTINCT a.id, {read}"),
    (
        "WITH DISTINCT",
        "WITH DISTINCT a.id AS a, {read} AS x RETURN a, x",
    ),
    ("aggregate", "RETURN a.id, count({read})"),
    (
        "ORDER BY LIMIT",
        "RETURN a.id, {read} AS x ORDER BY x LIMIT 3",
    ),
    (
        "DISTINCT, ORDER BY LIMIT",
        "RETURN DISTINCT a.id, {read} AS x ORDER BY x LIMIT 3",
    ),
];

/// Each range reads only the rows between its bounds, on every shape of right side, under every
/// tail, and in both written orders: counted in SQLite's instructions, since a plan reads `v<?`
/// the same when the number test is the upper bound of the search (#894).
#[test]
fn a_range_in_optional_match_reads_only_the_rows_in_range() {
    let db = Database::open_in_memory().unwrap();
    let large = rusqlite::Connection::open_in_memory().unwrap();
    for ddl in TABLES {
        db.execute(ddl, &[]).unwrap();
        large.execute_batch(ddl).unwrap();
    }
    let n = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000)";
    large
        .execute_batch(&format!(
            "{n} INSERT INTO person SELECT i, 'p' FROM n;
             {n} INSERT INTO likes SELECT i, i, i FROM n;
             {n} INSERT INTO knows SELECT i, i, i FROM n;
             {n} INSERT INTO item SELECT i, i, 'i' FROM n;"
        ))
        .unwrap();
    let mut slow = Vec::new();
    for (shape, pattern, read) in SHAPES {
        for (tail, returns) in TAILS {
            let returns = returns.replace("{read}", read);
            let mut most = 0;
            for (filter, lo, hi) in [
                ("r.v < $hi", 0i64, 20i64),
                ("r.v <= $hi", 0, 20),
                ("r.v > $lo", 19_980, 0),
                ("r.v >= $lo", 19_980, 0),
                ("r.v >= $lo AND r.v < $hi", 10, 20),
                ("r.v < $hi AND r.v >= $lo", 10, 20),
                ("r.v > $lo AND r.v <= $hi", 10, 20),
                ("r.v >= $lo AND r.v < $hi OR r.v > 19990", 10, 20),
                ("r.v < $hi OR r.v > $lo", 19_990, 10),
            ] {
                let cypher =
                    format!("MATCH (a:person {{id: 1}}) {pattern} WHERE {filter} {returns}");
                let e = db
                    .explain(&cypher, &[("lo", lo.into()), ("hi", hi.into())])
                    .unwrap();
                let step = e.steps.last().unwrap();
                let sql = step.sql.as_deref().unwrap();
                let params: Vec<i64> = step
                    .parameters
                    .iter()
                    .map(|p| if p == "lo" { lo } else { hi })
                    .collect();
                let mut statement = large.prepare(sql).unwrap();
                let mut found = statement.query(rusqlite::params_from_iter(params)).unwrap();
                while found.next().unwrap().is_some() {}
                drop(found);
                let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
                most = most.max(steps);
                // at most 50 rows of 20,000 pass: a read of a whole table is over 100,000
                if steps >= 10_000 {
                    slow.push(format!("{shape}, {tail}, {filter}: {steps}\n{sql}"));
                }
            }
            println!("{shape} | {tail} | at most {most}");
        }
    }
    assert!(slow.is_empty(), "{} slow:\n{}", slow.len(), slow.join("\n"));
}

/// The rows of a right side that is a union, against the `CASE` form written out.
#[test]
fn the_rows_of_a_union_right_side_are_those_of_the_case_form() {
    let db = Database::open_in_memory().unwrap();
    for ddl in TABLES {
        db.execute(ddl, &[]).unwrap();
    }
    for id in 1..=30i64 {
        db.execute("INSERT INTO person VALUES (?1, 'p')", &[id.into()])
            .unwrap();
        let v = match id % 6 {
            0 => Value::Null,
            1 => "seven".into(),
            2 => Value::Real((id % 11) as f64 + 0.5),
            _ => (id % 11).into(),
        };
        let table = if id % 2 == 0 { "likes" } else { "knows" };
        db.execute(
            &format!("INSERT INTO {table} VALUES (?1, ?1, ?2)"),
            &[id.into(), v],
        )
        .unwrap();
    }
    let guarded = |c: &str| format!("CASE WHEN r.v < '' THEN {c} END");
    let (lt, ge) = (guarded("r.v < ?2"), guarded("r.v >= ?1"));
    for (filter, on) in [
        ("r.v < $hi", lt.clone()),
        ("r.v >= $lo AND r.v < $hi", format!("({ge}) AND ({lt})")),
        ("NOT r.v < $hi", format!("NOT ({lt})")),
        ("r.v < $hi OR r.v = 9", format!("({lt}) OR r.v = 9")),
        ("r.v >= $lo XOR r.v < $hi", format!("({ge}) <> ({lt})")),
        ("(r.v < $hi) IS NULL", format!("({lt}) IS NULL")),
    ] {
        // bounds that some rows pass, and bounds that none does
        for (lo, hi) in [(3i64, 8i64), (100, -1)] {
            let mut got = db
                .cypher(
                    &format!(
                        "MATCH (a:person {{id: 1}}) \
                         OPTIONAL MATCH (x:person)-[r:likes|knows]->(y:person) WHERE {filter} \
                         RETURN a.id, y.id, r.v"
                    ),
                    &[("lo", lo.into()), ("hi", hi.into())],
                )
                .unwrap_or_else(|e| panic!("{filter}: {e}"))
                .to_values();
            let sql = format!(
                "SELECT 1, r.dst, r.v FROM (SELECT 1) LEFT JOIN \
                 (SELECT dst, v FROM likes UNION ALL SELECT dst, v FROM knows) AS r ON {on} \
                 WHERE ?1 IS NOT NULL AND ?2 IS NOT NULL"
            );
            let mut want = db.query(&sql, &[lo.into(), hi.into()]).unwrap().to_values();
            got.sort_by_key(|r| format!("{r:?}"));
            want.sort_by_key(|r| format!("{r:?}"));
            assert_eq!(got, want, "{filter}, {lo} to {hi}");
            assert!(!want.is_empty(), "{filter}: the left row stays");
        }
    }
}
