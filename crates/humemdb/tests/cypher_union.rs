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

/// A `DYNAMIC PROPERTIES` column gives a property as JSON text, where 1 and 1.0, and null and a missing key, are
/// written in two ways.
#[test]
fn union_of_dynamic_properties_compares_the_values() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE A(id INTEGER PRIMARY KEY, props TEXT); CREATE TABLE B(id INTEGER PRIMARY KEY, props TEXT);
         CREATE PROPERTY GRAPH g VERTEX TABLES (A PROPERTIES (id) DYNAMIC PROPERTIES (props), B PROPERTIES (id) DYNAMIC PROPERTIES (props))",
    )
    .unwrap();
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

#[test]
fn a_leading_call_exports_only_its_return_and_preserves_rows() {
    check(&[
        ("CALL () { RETURN 1 AS x } RETURN x + 1 AS y", "2"),
        (
            "CALL () { RETURN 1 AS x UNION ALL RETURN 1 AS x } RETURN count(*) AS n",
            "2",
        ),
        (
            "CALL () { MATCH (p:person) RETURN p } MATCH (p)-[:knows]->(q) RETURN q.name AS name",
            "Bob; Cid; Cid",
        ),
        (
            "CALL () { MATCH (p:person) RETURN p UNION MATCH (p:person) RETURN p } RETURN count(*) AS n",
            "3",
        ),
        (
            "CALL () { MATCH (p:person) RETURN p.name AS n ORDER BY n LIMIT 2 } RETURN n ORDER BY n",
            "Ann; Bob",
        ),
        (
            "CALL () { MATCH (p:person) WHERE false RETURN p } RETURN count(*) AS n",
            "0",
        ),
        (
            "CALL () { RETURN 1 AS a, 2 AS b UNION RETURN 3 AS b, 1 AS a } RETURN a",
            "1; 1",
        ),
        (
            "CALL () { RETURN 1 AS a UNION ALL RETURN 1 AS a } RETURN a",
            "1; 1",
        ),
        (
            "CALL () { RETURN 1 AS a UNION RETURN 1 AS a } RETURN a",
            "1",
        ),
    ]);
    let db = db();
    assert!(
        db.cypher(
            "CALL () { MATCH (p:person) RETURN p.name AS n } RETURN p",
            &[]
        )
        .is_err()
    );
}

#[test]
fn a_leading_call_keeps_node_identity_through_union_and_an_outer_filter() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE Entity(id INTEGER PRIMARY KEY, name_key TEXT, type TEXT, merged_into INTEGER);
         INSERT INTO Entity VALUES (1,'ana','person',NULL), (2,'ana','person',NULL),
             (3,'ava','person',9), (4,'ada','other',NULL);",
    ).unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (Entity PROPERTIES (name_key, type, merged_into))",
        &[],
    )
    .unwrap();
    let (columns, rows) = run(
        &db,
        "CALL () {
            MATCH (e:Entity) WHERE $head IS NOT NULL AND e.name_key STARTS WITH $head RETURN e
            UNION
            MATCH (e:Entity) WHERE $tail IS NOT NULL AND e.name_key ENDS WITH $tail RETURN e
        } WITH e WHERE e.type = $type AND e.merged_into IS NULL RETURN e LIMIT $limit",
        &[
            ("head", Value::from("a")),
            ("tail", Value::from("a")),
            ("type", Value::from("person")),
            ("limit", Value::Integer(3)),
        ],
    );
    assert_eq!(columns, ["e"]);
    // Both branches find both people. The key is hidden from the returned properties.
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], rows[1]);
}

#[test]
fn whole_paths_are_final_results_and_not_subquery_bindings() {
    let db = db();
    let q = "CALL () { MATCH (a:person {id: 1}) RETURN a }
             MATCH p = (a)-[:knows]->(b:person) RETURN p";
    let (_, rows) = run(&db, q, &[]);
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert!(matches!(row.as_slice(), [Value::Map(_)]));
    }
    let q = "CALL () { MATCH p = (a:person)-[:knows]->(b:person) RETURN p } RETURN p";
    assert!(
        db.cypher(q, &[])
            .unwrap_err()
            .to_string()
            .contains("read.named_path")
    );
}

#[test]
fn a_call_refuses_writes_procedures_and_unknown_imports() {
    let db = db();
    for q in [
        "CALL () { CREATE (p:person) RETURN p } RETURN p",
        "CALL () { MATCH (p:person) DELETE p } RETURN 1",
        "CALL () { RETURN 1 AS x } CREATE (p:person) RETURN p",
        "CALL () { RETURN 1 AS x } IN TRANSACTIONS RETURN x",
        "CALL () { CALL db.labels() YIELD label RETURN label } RETURN label",
        "CALL () { RETURN 1 AS x } CALL db.index.fulltext.queryNodes('idx', 'x') YIELD node RETURN node",
        "CALL () { MATCH (p:person) RETURN p } SET p.age = 100 RETURN p",
        "CALL () { RETURN 1 AS x UNION CREATE (p:person) RETURN 1 AS x } RETURN x",
        "CALL () { CALL () { RETURN 1 AS x } RETURN x } RETURN x",
        "CALL (x) { RETURN x } RETURN x",
        "OPTIONAL CALL () { RETURN 1 AS x } RETURN x",
        "CALL () { RETURN 1 AS x UNION RETURN 1 AS y } RETURN x",
        "CALL () { RETURN 1 AS x, 2 AS x } RETURN x",
        "CALL () { RETURN 1 } RETURN 1",
        "CALL () { RETURN 1 AS x UNION RETURN true AS x } RETURN x",
        "CALL () { MATCH (p:person) RETURN p UNION MATCH (p:topic) RETURN p } RETURN p",
        "CALL () { MATCH (p:person) RETURN p } RETURN p UNION MATCH (p:person) RETURN p",
    ] {
        assert!(db.cypher(q, &[]).is_err(), "{q}");
    }
    assert_eq!(
        text(&run(&db, "MATCH (p:person) RETURN count(*) AS n", &[]).1),
        "3"
    );
}

#[test]
fn a_call_union_checks_all_sources_of_numeric_values_in_either_order() {
    let db = db();
    db.execute_batch("UPDATE person SET age = 'old' WHERE id = 3")
        .unwrap();
    let ages = "MATCH (p:person) RETURN p.age AS v";
    for other in ["MATCH (t:topic) RETURN t.id AS v", "RETURN 1 AS v"] {
        for (first, second) in [(other, ages), (ages, other)] {
            let call = format!("CALL () {{ {first} UNION ALL {second} }}");
            let q = format!("{call} WITH v WHERE v > 5 RETURN v ORDER BY v");
            assert_eq!(text(&run(&db, &q, &[]).1), "25; 30", "{q}");
            let q = format!("{call} RETURN min(v) AS lo, max(v) AS hi");
            assert_eq!(text(&run(&db, &q, &[]).1), "old,30", "{q}");
            let q = format!("{call} RETURN v ORDER BY v LIMIT 1");
            assert_eq!(text(&run(&db, &q, &[]).1), "old", "{q}");
            for aggregate in ["sum", "avg"] {
                let q = format!("{call} RETURN {aggregate}(v) AS n");
                assert!(db.cypher(&q, &[]).is_err(), "{q}");
            }
        }
    }
    let q = "CALL () { RETURN $name AS n UNION MATCH (p:person) RETURN p.name AS n } RETURN n ORDER BY n";
    assert_eq!(
        text(&run(&db, q, &[("name", Value::from("Ann"))]).1),
        "Ann; Bob; Cid"
    );
    check(&[
        (
            "CALL () { MATCH (p:person) RETURN p.name AS n UNION RETURN 'Cid' AS n } RETURN n",
            "Ann; Bob; Cid",
        ),
        (
            "CALL () { RETURN 1 + 1 AS n UNION MATCH (t:topic) RETURN t.id AS n } RETURN n",
            "1; 2",
        ),
    ]);
}

#[test]
fn a_call_keeps_collect_unwind_and_shortest_distance_plans() {
    check(&[
        (
            "CALL () { MATCH (p:person) WITH collect(p) AS ps UNWIND ps AS q
         MATCH (q)-[:knows]->(r) RETURN r.name AS n } RETURN n",
            "Bob; Cid; Cid",
        ),
        (
            "CALL () { MATCH (p:person) RETURN p } WITH collect(p) AS ps UNWIND ps AS q
         MATCH (q)-[:knows]->(r) RETURN r.name AS n",
            "Bob; Cid; Cid",
        ),
    ]);
    let db = db();
    // An endpoint bound by an earlier clause has the same plan as the equivalent WITH.
    let path = "MATCH path = (a)-[:knows*]->(b:person) RETURN b.id AS id, min(length(path)) AS d";
    let bound = format!("CALL () {{ MATCH (a:person {{id: 1}}) RETURN a }} {path}");
    let with = format!("MATCH (a:person {{id: 1}}) WITH a {path}");
    let plan = |q: &str| {
        db.explain(q, &[])
            .unwrap()
            .steps
            .into_iter()
            .find(|s| s.kind == "query")
            .unwrap()
            .sql
            .unwrap()
    };
    assert_eq!(plan(&bound), plan(&with));
    for q in [
        "CALL () { RETURN 1 AS x }
         MATCH path = (a:person {id: 1})-[:knows*]->(b:person) RETURN b.id AS id, min(length(path)) AS d",
        "CALL () { MATCH path = (a:person {id: 1})-[:knows*]->(b:person)
         RETURN b.id AS id, min(length(path)) AS d } RETURN id, d",
    ] {
        assert!(plan(q).contains(humemdb_cypher::plan::REACH), "{q}");
        let mut rows = run(&db, q, &[]).1;
        rows.sort_by_key(|r| cell(&r[0]));
        assert_eq!(text(&rows), "2,1; 3,1", "{q}");
    }
}

#[test]
fn a_call_union_keeps_list_elements_separate_from_seeded_rows() {
    check(&[
        (
            "CALL () { MATCH (a:person {id: 1}) RETURN a
                   UNION MATCH (a:person {id: 2}) RETURN a }
          MATCH (a)-[:knows]-(b:person) RETURN [x IN [1, 2] | x] AS l",
            "[1,2]; [1,2]; [1,2]; [1,2]",
        ),
        (
            "CALL () { MATCH (a:person {id: 1}) RETURN a
                   UNION ALL MATCH (a:person {id: 2}) RETURN a }
          MATCH (a)-[:knows]-(b:person) WHERE any(x IN [2, 3] WHERE x = b.id)
          RETURN b.id AS id",
            "2; 3; 3",
        ),
    ]);
}

#[test]
fn an_outer_list_name_does_not_keep_the_inner_list_alive() {
    check(&[
        (
            "CALL () { MATCH (p:person) WITH collect(p) AS ps UNWIND ps AS q
                   MATCH (q)-[:knows]->(r) RETURN r }
          WITH collect(r) AS ps RETURN size(ps) AS n",
            "3",
        ),
        (
            "CALL () { MATCH (r:person {id: 1}) RETURN r
                   UNION ALL MATCH (p:person) WITH collect(p) AS ps UNWIND ps AS q
                   MATCH (q)-[:knows]->(r) RETURN r }
          WITH collect(r) AS ps RETURN size(ps) AS n",
            "4",
        ),
    ]);
    let q = "CALL () { MATCH (p:person) WITH collect(p) AS ps UNWIND ps AS q
             MATCH (q)-[:knows]->(r) RETURN size(ps) AS n } RETURN n";
    let err = db().cypher(q, &[]).unwrap_err().to_string();
    assert!(err.contains("read.with"), "{err}");
}

#[test]
fn a_call_union_bounds_the_walk_only_if_each_branch_is_few() {
    let db = db();
    let lookup = "MATCH (a:person {id: 1}) RETURN a";
    let other = "MATCH (a:person {id: 2}) RETURN a";
    let broad = "MATCH (a:person) RETURN a";
    for (first, union, second, seeded, expected) in [
        (lookup, "UNION ALL", broad, false, "3; 3"),
        (broad, "UNION ALL", lookup, false, "3; 3"),
        (lookup, "UNION", broad, false, "3"),
        (lookup, "UNION ALL", other, true, "3"),
        (lookup, "UNION", other, true, "3"),
    ] {
        let q = format!(
            "CALL () {{ {first} {union} {second} }}
             MATCH (a)-[:knows]->(b:person)
             MATCH (b)-[:knows*]->(c:person) RETURN c.id"
        );
        let sql = db
            .explain(&q, &[])
            .unwrap()
            .steps
            .into_iter()
            .find(|s| s.kind == "query")
            .unwrap()
            .sql
            .unwrap();
        assert_eq!(sql.contains("humemdb_rows1"), seeded, "{q}: {sql}");
        assert_eq!(text(&run(&db, &q, &[]).1), expected, "{q}");
    }
}

#[test]
fn a_call_exports_the_variable_name_without_source_punctuation() {
    check(&[
        (
            "CALL () { MATCH (`a b`:person) RETURN `a b` } RETURN `a b`.id",
            "1; 2; 3",
        ),
        (
            "CALL () { MATCH (p:person) RETURN (p) } RETURN p.id",
            "1; 2; 3",
        ),
        (
            "CALL () { MATCH (x:person) RETURN `x` UNION MATCH (x:person) RETURN x } RETURN x.id",
            "1; 2; 3",
        ),
        (
            "CALL () { MATCH (p:person) RETURN (p) AS `a b` } RETURN `a b`.id",
            "1; 2; 3",
        ),
    ]);
    let db = db();
    let q = "CALL () { MATCH (x:person) RETURN x, `x` } RETURN x.id";
    assert!(db.cypher(q, &[]).is_err());
    assert_eq!(run(&db, "MATCH (x:person) RETURN `x`", &[]).0, ["`x`"]);
}
