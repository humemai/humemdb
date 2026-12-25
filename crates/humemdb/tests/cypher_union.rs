//! `UNION` and `UNION ALL` in Cypher reads (#939). The rows, the column order, and the statements
//! that are errors are recorded from Neo4j 2026.10.2
//! (`neo4j@sha256:eedb3acecd599df040cc3eef195f7b2bc723876b12dbef87de470989a3104bf0`).

use humemdb::{Database, Value};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, score REAL,
                             nick TEXT COLLATE NOCASE, born DATE, vip BOOLEAN);
         CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(k INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id),
                            dst INTEGER NOT NULL REFERENCES person(id));
         INSERT INTO person VALUES (1, 'Ann', 30, 30.0, 'x', '2020-01-01', 1),
             (2, 'Bob', 25, 2.5, 'X', '2021-02-03', 0), (3, 'Cid', NULL, NULL, NULL, NULL, NULL);
         INSERT INTO topic VALUES (1, 'rust'), (2, 'Ann');
         INSERT INTO knows(src, dst) VALUES (1, 2), (2, 3), (1, 3);",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g
             VERTEX TABLES (person PROPERTIES (id, name, age, score, nick,
                                               CAST(born AS DATE) AS born, vip),
                            topic)
             EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
                                DESTINATION KEY (dst) REFERENCES person (id))",
        &[],
    )
    .unwrap();
    // a date is compared only where an index finds the values stored in another form
    let error = db
        .cypher("MATCH (p:person) RETURN DISTINCT p.born AS v", &[])
        .unwrap_err()
        .to_string();
    db.execute_batch(&error[error.find("CREATE INDEX").unwrap()..])
        .unwrap();
    db
}

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "null".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => format!("{f:?}"),
        Value::Boolean(b) => b.to_string(),
        Value::Text(t) => t.clone(),
        Value::List(xs) => format!("[{}]", xs.iter().map(cell).collect::<Vec<_>>().join(",")),
        other => format!("{other:?}"),
    }
}

/// The rows of a result: cells joined by `,` and rows by `; `.
fn text(rows: &[Vec<Value>]) -> String {
    rows.iter()
        .map(|r| r.iter().map(cell).collect::<Vec<_>>().join(","))
        .collect::<Vec<_>>()
        .join("; ")
}

fn run(db: &Database, query: &str, params: &[(&str, Value)]) -> (Vec<String>, Vec<Vec<Value>>) {
    let rows = db
        .cypher(query, params)
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    (rows.columns.to_vec(), rows.to_values())
}

/// Each query with its rows. Without an `ORDER BY` the order is not fixed, so they are sorted.
#[track_caller]
fn check(cases: &[(&str, &str)]) {
    let db = db();
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(q, want)| {
            let mut rows = run(&db, q, &[]).1;
            if !q.contains("ORDER BY") {
                rows.sort_by_key(|r| text(std::slice::from_ref(r)));
            }
            let got = text(&rows);
            (got != *want).then(|| format!("{q}: {got}, not {want}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn union_removes_the_duplicate_rows_of_the_whole_result_and_union_all_keeps_them() {
    check(&[
        ("RETURN 1 AS x UNION RETURN 1 AS x", "1"),
        ("RETURN 1 AS x UNION ALL RETURN 1 AS x", "1; 1"),
        (
            "MATCH (p:person) RETURN p.name AS n UNION MATCH (t:topic) RETURN t.name AS n",
            "Ann; Bob; Cid; rust",
        ),
        (
            "MATCH (p:person) RETURN p.name AS n UNION ALL MATCH (t:topic) RETURN t.name AS n",
            "Ann; Ann; Bob; Cid; rust",
        ),
        // the duplicates of one part go too, and three parts are one set
        (
            "MATCH (p:person)-[:knows]->(q:person) RETURN q.name AS n
             UNION MATCH (p:person) WHERE p.age > 20 RETURN p.name AS n
             UNION RETURN 'Cid' AS n",
            "Ann; Bob; Cid",
        ),
        // two nulls are one value, and so are 1 and 1.0
        (
            "MATCH (p:person) RETURN p.age AS v UNION RETURN null AS v",
            "25; 30; null",
        ),
        // (of 30 and 30.0 either may be the one kept: Neo4j keeps the first, SQLite the last)
        (
            "UNWIND [30, 2] AS v RETURN v UNION UNWIND [30.0, 2.5] AS v RETURN v",
            "2; 2.5; 30.0",
        ),
        (
            "MATCH (p:person) RETURN p.age AS v UNION MATCH (p:person) RETURN p.score AS v",
            "2.5; 25; 30.0; null",
        ),
        // a number and a string of the same digits are two values
        ("RETURN 1 AS v UNION RETURN '1' AS v", "1; 1"),
        // a column declared NOCASE is compared as Cypher compares strings
        (
            "MATCH (p:person) WHERE p.id < 3 RETURN p.nick AS v UNION RETURN 'x' AS v",
            "X; x",
        ),
        (
            "RETURN 'x' AS v UNION MATCH (p:person) WHERE p.id < 3 RETURN p.nick AS v",
            "X; x",
        ),
        (
            "MATCH (p:person) RETURN p.born AS v UNION MATCH (p:person) RETURN p.born AS v",
            "2020-01-01; 2021-02-03; null",
        ),
        (
            "MATCH (p:person) RETURN p.vip AS v UNION RETURN true AS v",
            "false; null; true",
        ),
        (
            "MATCH (p:person) WHERE p.id = 1 RETURN collect(p.name) AS v UNION RETURN ['Ann'] AS v",
            "[Ann]",
        ),
    ]);
}

/// A value of a `CASE` or a `coalesce()` of two types is carried as JSON text: the strings and
/// numbers of the other parts are written so beside it.
#[test]
fn numbers_and_strings_mix_with_a_value_of_two_types() {
    check(&[
        (
            "MATCH (p:person) RETURN coalesce(p.age, 'none') AS v UNION RETURN 'none' AS v
             UNION RETURN 30.0 AS v UNION RETURN 'x' AS v UNION RETURN null AS v",
            "25; 30; none; null; x",
        ),
        (
            "UNWIND [1, 'a'] AS x RETURN x AS v UNION ALL RETURN 2 AS v UNION ALL RETURN 'a' AS v",
            "1; 2; a; a",
        ),
        ("RETURN [1] AS v UNION RETURN '[1]' AS v", "[1]; [1]"),
    ]);
}

/// Whether a UNION is accepted, and its rows, do not depend on the order of its parts.
#[test]
fn every_order_of_the_parts_gives_the_same() {
    let db = db();
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for (values, want) in [
        (["1", "'a'", "[1]"], Some("1; [1]; a")),
        (["1", "2.5", "[1]"], Some("1; 2.5; [1]")),
        (
            ["null", "'a'", "{k: 1}"],
            Some(r#"Map({"k": Integer(1)}); a; null"#),
        ),
        (["1", "'a'", "null"], Some("1; a; null")),
        (["1", "'a'", "true"], None),
        (["1", "[1]", "true"], None),
        (["1", "2.5", "true"], None),
    ] {
        for order in orders {
            let q = order
                .map(|i| format!("RETURN {} AS v", values[i]))
                .join(" UNION ");
            match db.cypher(&q, &[]) {
                Ok(rows) => {
                    let mut got: Vec<String> =
                        rows.to_values().iter().map(|r| cell(&r[0])).collect();
                    got.sort();
                    assert_eq!(Some(got.join("; ").as_str()), want, "{q}");
                }
                Err(e) => {
                    let e = e.to_string();
                    assert!(
                        want.is_none() && e.contains("one kind of value"),
                        "{q}: {e}"
                    );
                }
            }
        }
    }
}

/// A float written as JSON text beside a mixed column keeps every digit.
#[test]
fn a_float_beside_a_mixed_column_keeps_its_digits() {
    let db = db();
    let rows = |q: &str| run(&db, q, &[]).1;
    let sum = Value::Real(0.1 + 0.2);
    let q = "RETURN 0.1 + 0.2 AS v UNION ALL UNWIND [1, 'a'] AS x RETURN x AS v";
    assert_eq!(rows(q)[0], std::slice::from_ref(&sum));
    for q in [
        "RETURN 0.1 + 0.2 AS v UNION RETURN coalesce(0.1 + 0.2, 'a') AS v",
        "RETURN coalesce(0.1 + 0.2, 'a') AS v UNION RETURN 0.1 + 0.2 AS v",
    ] {
        assert_eq!(rows(q), [[sum.clone()]], "{q}");
    }
    let q = "RETURN 0.3 AS v UNION RETURN coalesce(0.1 + 0.2, 'a') AS v";
    assert_eq!(rows(q).len(), 2);
}

#[test]
fn each_part_has_its_own_clauses_variables_and_columns_match_by_name() {
    check(&[
        // ORDER BY, SKIP, and LIMIT belong to their part
        (
            "MATCH (p:person) RETURN p.name AS n ORDER BY n DESC LIMIT 2
             UNION ALL MATCH (p:person) RETURN p.name AS n ORDER BY n SKIP 1",
            "Cid; Bob; Bob; Cid",
        ),
        (
            "UNWIND [2, 1] AS x RETURN x ORDER BY x UNION ALL UNWIND [4, 3] AS x RETURN x ORDER BY x",
            "1; 2; 3; 4",
        ),
        (
            "UNWIND [2, 1] AS x RETURN x UNION ALL UNWIND [4, 3] AS x RETURN x ORDER BY x LIMIT 1",
            "2; 1; 3",
        ),
        (
            "MATCH (p:person) RETURN p.name AS n LIMIT 0 UNION MATCH (t:topic) RETURN t.name AS n",
            "Ann; rust",
        ),
        // one name in two parts is two variables, of two labels
        (
            "MATCH (a:person) WITH a WHERE a.age > 26 RETURN a.name AS n
             UNION ALL MATCH (a:topic) RETURN a.name AS n",
            "Ann; Ann; rust",
        ),
        // empty parts
        (
            "MATCH (p:person) WHERE p.age > 99 RETURN p.name AS n
             UNION MATCH (p:person) WHERE p.age > 99 RETURN p.name AS n",
            "",
        ),
        (
            "MATCH (p:person) WHERE p.age > 99 RETURN count(*) AS n UNION ALL RETURN 7 AS n",
            "0; 7",
        ),
        // columns by name, in the order of the first part
        (
            "RETURN 1 AS a, 2 AS b UNION ALL RETURN 3 AS b, 4 AS a",
            "1,2; 4,3",
        ),
        (
            "WITH 1 AS a, 2 AS b RETURN * UNION WITH 3 AS b, 4 AS a RETURN *",
            "1,2; 4,3",
        ),
        (
            "MATCH (p:person) WHERE p.id = 1 RETURN p.name AS n, count(*) AS c
             UNION MATCH (p:person) WHERE p.id = 1 RETURN count(*) AS c, p.name AS n",
            "Ann,1",
        ),
        // patterns that nothing reads add up across parts and do not multiply
        (
            "MATCH (:person) RETURN 1 AS x UNION MATCH (:person) RETURN 1 AS x",
            "1",
        ),
    ]);
    let db = db();
    let columns = run(
        &db,
        "RETURN 1 AS b, 2 AS a UNION RETURN 3 AS a, 4 AS b",
        &[],
    )
    .0;
    assert_eq!(columns, ["b", "a"]);
    assert_eq!(run(&db, "RETURN 1 UNION RETURN 1", &[]).0, ["1"]);
}

#[test]
fn parameters_are_read_by_every_part() {
    let db = db();
    let params = [
        ("min", Value::Integer(20)),
        ("l", Value::Integer(1)),
        ("s", Value::Text("Ann".into())),
    ];
    let q = "MATCH (p:person) WHERE p.age > $min RETURN p.name AS n ORDER BY n LIMIT $l
             UNION MATCH (t:topic {name: $s}) RETURN t.name AS n
             UNION RETURN $s AS n";
    assert_eq!(text(&run(&db, q, &params).1), "Ann");
    // two parameters of two types in one column
    let q = "RETURN $min AS v UNION RETURN $s AS v";
    assert_eq!(run(&db, q, &params).1.len(), 2);
}

#[test]
fn the_rows_are_those_of_the_sql_written_by_hand() {
    let db = db();
    for (cypher, sql) in [
        (
            "MATCH (p:person) RETURN p.name AS n UNION MATCH (t:topic) RETURN t.name AS n",
            "SELECT name FROM person UNION SELECT name FROM topic",
        ),
        (
            "MATCH (a:person)-[:knows]->(b:person) RETURN a.name AS a, b.name AS b
             UNION ALL MATCH (a:person)<-[:knows]-(b:person) RETURN a.name AS a, b.name AS b",
            "SELECT a.name, b.name FROM knows k JOIN person a ON a.id = k.src JOIN person b ON b.id = k.dst
             UNION ALL
             SELECT a.name, b.name FROM knows k JOIN person a ON a.id = k.dst JOIN person b ON b.id = k.src",
        ),
        (
            "MATCH (p:person) RETURN p.age AS v, count(*) AS c
             UNION MATCH (t:topic) RETURN t.id AS v, count(*) AS c",
            "SELECT age, count(*) FROM person GROUP BY age
             UNION SELECT id, count(*) FROM topic GROUP BY id",
        ),
    ] {
        let sorted = |mut rows: Vec<Vec<Value>>| {
            rows.sort_by_key(|r| text(std::slice::from_ref(r)));
            text(&rows)
        };
        let by_hand = db.query(sql, &[]).unwrap().to_values();
        assert_eq!(sorted(run(&db, cypher, &[]).1), sorted(by_hand), "{cypher}");
    }
}

#[test]
fn nodes_and_relationships_pass_union_all_from_one_table() {
    let db = db();
    for q in [
        "MATCH (p:person {id: 1}) RETURN p AS v UNION ALL MATCH (p:person {id: 1}) RETURN p AS v",
        "MATCH (:person {id: 1})-[r:knows]->() RETURN r AS v
         UNION ALL MATCH (:person {id: 2})-[r:knows]->() RETURN r AS v",
    ] {
        let rows = run(&db, q, &[]).1;
        assert!(
            rows.iter().all(|r| matches!(r[0], Value::Entity(_))),
            "{q}: {rows:?}"
        );
        assert!(rows.len() >= 2, "{q}");
    }
}

#[test]
fn what_is_refused_names_the_fix() {
    let db = db();
    let refused = |q: &str, fix: &str| match db.cypher(q, &[]) {
        Err(e) => {
            let e = e.to_string();
            assert!(e.contains(fix), "{q}: {e}");
        }
        Ok(rows) => panic!("{q}: {:?}", rows.to_values()),
    };
    // errors of Neo4j
    refused(
        "RETURN 1 AS a UNION RETURN 2 AS a UNION ALL RETURN 3 AS a",
        "cannot be mixed",
    );
    refused(
        "RETURN 1 AS a UNION ALL RETURN 2 AS a UNION RETURN 3 AS a",
        "cannot be mixed",
    );
    refused(
        "RETURN 1 AS a UNION RETURN 2 AS b",
        "one returns (a), another (b)",
    );
    refused(
        "RETURN 1 AS a UNION RETURN 2 AS a, 3 AS b",
        "one returns (a), another (a, b)",
    );
    refused("MATCH (p:person) UNION RETURN 1 AS x", "expected RETURN");
    refused(
        "RETURN 1 AS x UNION MATCH (p:person) RETURN p.name AS x ORDER BY y",
        "y",
    );
    // Neo4j runs these; HumemDB refuses them
    for q in [
        "MATCH (p:person) RETURN p.name AS n UNION CREATE (t:topic {name: 'a'}) RETURN t.name AS n",
        "MATCH (p:person) SET p.age = 1 RETURN p.name AS n UNION ALL RETURN 'a' AS n",
    ] {
        refused(q, "parts that only read");
    }
    refused(
        "MATCH (p:person) RETURN p AS v UNION MATCH (p:person) RETURN p AS v",
        "UNION ALL",
    );
    refused(
        "MATCH (p:person) RETURN collect(p) AS v UNION MATCH (p:person) RETURN collect(p) AS v",
        "UNION ALL",
    );
    refused(
        "MATCH (p:person) RETURN p AS v UNION ALL MATCH (t:topic) RETURN t AS v",
        "same properties",
    );
    refused(
        "MATCH (p:person) RETURN p AS v UNION ALL RETURN null AS v",
        "same properties",
    );
    for q in [
        "MATCH (p:person) RETURN p.vip AS v UNION RETURN 1 AS v",
        "MATCH (p:person) RETURN p.born AS v UNION RETURN '2020-01-01' AS v",
        "MATCH (p:person) RETURN p AS v UNION ALL MATCH (p:person) RETURN p.name AS v",
        "MATCH (p:person) RETURN collect(p.born) AS v UNION ALL RETURN [] AS v",
    ] {
        refused(q, "one kind of value");
    }
    // a node or relationship inside a list or a map, too
    for q in [
        "MATCH (p:person) RETURN collect(p) AS v UNION RETURN [] AS v",
        "MATCH (p:person) RETURN {n: p} AS v UNION MATCH (p:person) RETURN {n: p} AS v",
        "MATCH (p:person) WITH collect(p) AS l UNWIND l AS x WITH {n: x} AS m
         RETURN m AS v UNION RETURN null AS v",
    ] {
        refused(q, "cannot tell two nodes");
    }
}

/// An open graph reads a property as JSON text, where 1 and 1.0, and null and a missing key, are
/// written in two ways.
#[test]
fn union_of_open_properties_compares_the_values() {
    let db =
        Database::open_in_memory_with(humemdb::Options::default().with_open_graph(true)).unwrap();
    db.cypher(
        "CREATE (:A {k: 'a', v: 1}), (:A {k: 'b', v: 'x'}), (:A {k: 'c', v: true}), (:A {k: 'd'}),
                (:B {v: 1.0}), (:B {v: 'x'}), (:B {v: 1.5}), (:B {v: '1'}), (:B {k: 'e'})",
        &[],
    )
    .unwrap();
    let q = "MATCH (a:A) RETURN a.v AS v UNION MATCH (b:B) RETURN b.v AS v";
    let mut got: Vec<String> = run(&db, q, &[]).1.iter().map(|r| cell(&r[0])).collect();
    got.sort();
    // 1 or 1.0, whichever row the group keeps
    let one = got.iter().filter(|v| *v == "1" || *v == "1.0").count();
    assert_eq!((got.len(), one), (6, 2), "{got:?}");
}

/// The read has no form for the DuckDB copy, so it runs on SQLite.
#[cfg(feature = "analytics")]
#[test]
fn a_union_stays_on_sqlite() {
    let db = db();
    let q = "MATCH (p:person) RETURN count(*) AS n UNION ALL MATCH (t:topic) RETURN count(*) AS n";
    let routed = db.cypher_on(q, &[], humemdb::Engine::DuckDb).unwrap();
    assert_eq!(routed.engine, humemdb::Engine::Sqlite, "{}", routed.reason);
}
