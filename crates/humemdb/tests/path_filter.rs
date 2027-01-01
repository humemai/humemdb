//! Tests on the relationships of a path search (#1367): `all()` and `none()` over
//! `relationships(p)`, and a property map, are applied to each relationship as it is taken.

use humemdb::{Database, Value};

fn db() -> Database {
    graph(Database::open_in_memory().unwrap())
}

fn graph(db: Database) -> Database {
    db.execute_batch(
        "CREATE NODE TABLE person(id INT64 PRIMARY KEY);
         CREATE NODE TABLE post(id INT64 PRIMARY KEY);
         CREATE NODE TABLE comment(id INT64 PRIMARY KEY);
         CREATE REL TABLE knows(FROM person TO person, valid_to INT64, w INT64);
         CREATE REL TABLE reply_of(FROM comment TO post, FROM comment TO comment, ok BOOL);",
    )
    .unwrap();
    db.cypher(
        "CREATE (a:person {id: 1}), (b:person {id: 2}), (c:person {id: 3}),
         (d:person {id: 4}), (e:person {id: 5}),
         (a)-[:knows {valid_to: 2020, w: 9}]->(b), (a)-[:knows {w: 1}]->(c),
         (c)-[:knows {w: 1}]->(d), (d)-[:knows {w: 1}]->(b),
         (b)-[:knows {w: 1}]->(e), (e)-[:knows {w: 1}]->(a),
         (p:post {id: 1}), (x:comment {id: 1}), (y:comment {id: 2}), (z:comment {id: 3}),
         (x)-[:reply_of {ok: true}]->(p), (y)-[:reply_of {ok: true}]->(x),
         (z)-[:reply_of {ok: false}]->(y)",
        &[],
    )
    .unwrap();
    db
}

fn rows(db: &Database, q: &str) -> Vec<Vec<Value>> {
    db.cypher(q, &[("w", Value::Integer(1))])
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
}

fn ints(db: &Database, q: &str) -> Vec<i64> {
    let mut out: Vec<i64> = rows(db, q)
        .into_iter()
        .flatten()
        .map(|v| match v {
            Value::Integer(i) => i,
            Value::Null => -1,
            other => panic!("{q}: {other:?}"),
        })
        .collect();
    out.sort_unstable();
    out
}

const VALID: &str = "all(r IN relationships(p) WHERE r.valid_to IS NULL)";

/// Each query with its answer.
fn cases() -> Vec<(String, Vec<i64>)> {
    let mut cases: Vec<(String, Vec<i64>)> = Vec::new();
    let mut case = |q: String, want: &[i64]| cases.push((q, want.to_vec()));
    // shortestPath: ends inside it, ends matched before, ends matched beside it
    for q in [
        format!(
            "MATCH p = shortestPath((a:person {{id: 1}})-[:knows*]->(b:person {{id: 2}})) WHERE {VALID} RETURN length(p)"
        ),
        format!(
            "MATCH (a:person {{id: 1}}), (b:person {{id: 2}}) MATCH p = shortestPath((a)-[:knows*]->(b)) WHERE {VALID} RETURN length(p)"
        ),
        format!(
            "MATCH (a:person {{id: 1}}), (b:person {{id: 2}}), p = shortestPath((a)-[:knows*]->(b)) WHERE {VALID} RETURN length(p)"
        ),
    ] {
        case(q, &[3]);
    }
    case(
        "MATCH p = shortestPath((a:person {id: 1})-[:knows*]->(b:person {id: 2})) RETURN length(p)"
            .into(),
        &[1],
    );
    case(
        "MATCH p = shortestPath((a:person {id: 1})-[:knows* {w: $w}]->(b:person {id: 2})) RETURN length(p)".into(),
        &[3],
    );
    case(
        "MATCH p = shortestPath((a:person {id: 1})-[:knows {w: 1}]->(b:person {id: 2})) RETURN length(p)".into(),
        &[],
    );
    case(
        "MATCH p = shortestPath((a:person {id: 1})-[:knows*]->(b:person {id: 2})) WHERE none(r IN relationships(p) WHERE r.valid_to = 2020 OR r.w > 1) RETURN length(p)".into(),
        // null OR false is null, so no relationship without a valid_to passes none()
        &[],
    );
    case(
        "MATCH p = shortestPath((a:person {id: 2})-[:knows*]-(b:person {id: 1})) WHERE all(r IN relationships(p) WHERE r.w = $w) RETURN length(p)".into(),
        &[2],
    );
    case(
        "MATCH (a:person {id: 1}), (b:person {id: 2}) OPTIONAL MATCH p = shortestPath((a)-[:knows*]->(b)) WHERE all(r IN relationships(p) WHERE r.w > 100) RETURN length(p)".into(),
        &[-1],
    );
    case(
        format!(
            "MATCH p = shortestPath((a:person {{id: 1}})-[:knows*]->(b:person)) WHERE b.id <> 1 AND {VALID} RETURN length(p)"
        ),
        &[1, 2, 3, 4],
    );
    case(
        format!(
            "MATCH p = (a:person {{id: 1}})-[:knows*]->(b:person {{id: 2}}) WHERE {VALID} RETURN min(length(p))"
        ),
        &[3],
    );
    // listed paths, with an upper bound, without one, and past 32 branches
    for bound in ["*1..3", "*", "*1..40"] {
        case(
            format!(
                "MATCH p = (a:person {{id: 1}})-[:knows{bound}]->(b:person {{id: 2}}) WHERE {VALID} RETURN length(p)"
            ),
            &[3],
        );
        case(
            format!(
                "MATCH (a:person {{id: 1}})-[:knows{bound} {{w: 1}}]->(b:person {{id: 2}}) RETURN count(*)"
            ),
            &[1],
        );
    }
    // a fixed hop in the same path is tested too
    case(
        format!(
            "MATCH p = (a:person {{id: 1}})-[:knows*1..2]->(m)-[:knows]->(b:person {{id: 2}}) WHERE {VALID} RETURN length(p)"
        ),
        &[3],
    );
    case(
        "MATCH (a:person {id: 1}) RETURN COUNT { (a)-[:knows*1..2 {w: 1}]->(:person) }".into(),
        &[2],
    );
    case(
        "MATCH (a:person) WHERE EXISTS { (a)-[:knows*1..2 {valid_to: 2020}]->(:person) } RETURN a.id".into(),
        &[1],
    );
    // a type that joins two pairs of labels
    for bound in ["*1..3", "*"] {
        case(
            format!(
                "MATCH p = (c:comment)-[:reply_of{bound}]->(m:post) WHERE all(r IN relationships(p) WHERE r.ok) RETURN c.id"
            ),
            &[1, 2],
        );
        case(
            format!("MATCH (c:comment)-[:reply_of{bound} {{ok: true}}]->(m:post) RETURN c.id"),
            &[1, 2],
        );
    }
    case(
        "MATCH p = shortestPath((c:comment {id: 2})-[:reply_of*]->(m:post {id: 1})) WHERE all(r IN relationships(p) WHERE r.ok) RETURN length(p)".into(),
        &[2],
    );
    case(
        "MATCH p = shortestPath((c:comment {id: 3})-[:reply_of*]->(m:post {id: 1})) WHERE all(r IN relationships(p) WHERE r.ok) RETURN length(p)".into(),
        &[],
    );
    cases
}

#[test]
fn the_condition_holds_for_every_relationship_of_the_path() {
    let db = db();
    for (q, want) in cases() {
        assert_eq!(ints(&db, &q), want, "{q}");
    }
}

#[test]
fn a_bounded_path_answers_as_the_test_over_its_list_does() {
    let db = db();
    for arrow in [("-", "->"), ("<-", "-"), ("-", "-")] {
        for test in ["r.valid_to IS NULL", "r.w = 1", "r.valid_to > 2000"] {
            let q = |condition: String| {
                format!(
                    "MATCH p = (a:person){}[:knows*0..4]{}(b:person) WHERE {condition} RETURN a.id * 1000 + b.id * 10 + length(p)",
                    arrow.0, arrow.1
                )
            };
            let hops = q(format!("all(r IN relationships(p) WHERE {test})"));
            let list = q(format!("NOT any(r IN relationships(p) WHERE NOT ({test}))"));
            assert_eq!(ints(&db, &hops), ints(&db, &list), "{hops}");
        }
    }
}

#[test]
fn a_condition_keeps_the_checks_of_a_where() {
    let db = db();
    let path = "MATCH p = (a:person {id: 1})-[:knows*1..2]->(b:person) WHERE";
    for (q, part) in [
        (
            format!("{path} {VALID} AND [] RETURN b.id"),
            "InvalidArgumentType",
        ),
        (
            format!("{path} all(r IN relationships(DISTINCT p) WHERE r.w = 1) RETURN b.id"),
            "DISTINCT",
        ),
    ] {
        let e = db.cypher(&q, &[]).unwrap_err().to_string();
        assert!(e.contains(part), "{q}: {e}");
    }
    // a parameter of a condition is bound, also inside braces and in a search
    for q in [
        "MATCH (a:person {id: 1}) RETURN COUNT { (a)-[:knows*1..2 {w: $w}]->(:person) }",
        "MATCH p = shortestPath((a:person {id: 1})-[:knows* {w: $w}]->(b:person {id: 4})) RETURN length(p)",
    ] {
        assert_eq!(ints(&db, q), [2], "{q}");
    }
}

#[test]
fn types_that_give_a_property_different_types_are_not_tested_hop_by_hop() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE n(id INT64 PRIMARY KEY);
         CREATE REL TABLE a(FROM n TO n, flag BOOL, w INT64);
         CREATE REL TABLE b(FROM n TO n, flag INT64, w INT64);",
    )
    .unwrap();
    db.cypher(
        "CREATE (x:n {id: 1}), (y:n {id: 2}), (x)-[:b {flag: 1, w: 1}]->(y)",
        &[],
    )
    .unwrap();
    // an integer 1 is not true: the list of a bounded path says so
    let q = "MATCH p = (x:n)-[:a|b*1..2]->(y) WHERE all(r IN relationships(p) WHERE r.flag = true) RETURN y.id";
    assert_eq!(ints(&db, q), [0i64; 0], "{q}");
    for q in [
        "MATCH p = (x:n)-[:a|b*]->(y) WHERE all(r IN relationships(p) WHERE r.flag = true) RETURN y.id",
        "MATCH p = shortestPath((x:n {id: 1})-[:a|b*]->(y:n {id: 2})) WHERE none(r IN relationships(p) WHERE r.flag = true) RETURN length(p)",
        "MATCH (x:n)-[:a|b*1..2 {flag: true}]->(y) RETURN y.id",
    ] {
        let e = db.cypher(q, &[]).unwrap_err().to_string();
        assert!(e.contains("different types"), "{q}: {e}");
    }
    // a property that the types agree on is tested as the path is searched
    let q = "MATCH p = shortestPath((x:n {id: 1})-[:a|b*]->(y:n {id: 2})) WHERE all(r IN relationships(p) WHERE r.w = 1) RETURN length(p)";
    assert_eq!(ints(&db, q), [1], "{q}");
}

#[test]
fn a_search_with_a_condition_uses_the_traversal_indexes() {
    let db = db();
    let q = format!(
        "MATCH p = shortestPath((a:person {{id: 1}})-[:knows*]->(b:person {{id: 2}})) WHERE {VALID} RETURN length(p)"
    );
    let sql = db.explain(&q, &[]).unwrap().steps[0].sql.clone().unwrap();
    let plan = db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[]).unwrap();
    let plan = format!("{:?}", plan.to_values());
    assert!(
        plan.contains("SEARCH e USING INDEX humemdb_traversal"),
        "{plan}"
    );
}

#[test]
fn other_conditions_on_a_path_search_are_refused() {
    let db = db();
    let path = "MATCH p = shortestPath((a:person {id: 1})-[:knows*]->(b:person {id: 2})) WHERE";
    for (q, part) in [
        (
            format!("{path} any(r IN relationships(p) WHERE r.w = 1) RETURN length(p)"),
            "all(r IN relationships(p) WHERE ...)",
        ),
        (
            format!("{path} all(r IN relationships(p) WHERE r.w < a.id) RETURN length(p)"),
            "reads only r",
        ),
        (
            format!("{path} {VALID} OR a.id = 1 RETURN length(p)"),
            "read.named_path",
        ),
        (
            "MATCH (a:person)-[:knows* {w: a.id}]->(b:person) RETURN b.id".into(),
            "read.var_length.properties",
        ),
        (
            "MATCH (a:person)-[k:knows*1..2]->(b:person) RETURN b.id".into(),
            "relationships(p)",
        ),
    ] {
        let e = db.cypher(&q, &[]).unwrap_err().to_string();
        assert!(e.contains(part), "{q}: {e}");
    }
}

#[cfg(feature = "analytics")]
#[test]
fn both_engines_give_the_same_answers() {
    use humemdb::Engine;
    let dir = std::env::temp_dir().join(format!("humemdb-path-filter-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = graph(Database::open(dir.join("a.db")).unwrap());
    let run = |q: &str, engine| {
        let r = db
            .cypher_on(q, &[("w", Value::Integer(1))], engine)
            .unwrap_or_else(|e| panic!("{q}: {e}"));
        let mut rows: Vec<String> = r
            .rows
            .to_values()
            .iter()
            .map(|v| format!("{v:?}"))
            .collect();
        rows.sort();
        (rows, r.engine)
    };
    for (q, _) in cases() {
        assert_eq!(run(&q, Engine::Sqlite).0, run(&q, Engine::DuckDb).0, "{q}");
    }
    // A path of one length is one join, which the copy runs, with or without a condition. A range
    // of lengths is a UNION, which never goes to the copy.
    for (q, want) in [
        ("MATCH (a:person)-[:knows*3]->(b:person) RETURN count(*)", 8),
        (
            "MATCH p = (a:person)-[:knows*3]->(b:person) WHERE all(r IN relationships(p) WHERE r.valid_to IS NULL) RETURN count(*)",
            5,
        ),
        (
            "MATCH p = (a:person)-[:knows*3]->(b:person) WHERE none(r IN relationships(p) WHERE r.w > 1) RETURN count(*)",
            5,
        ),
        (
            "MATCH (a:person)-[:knows*3 {w: $w}]->(b:person) RETURN count(*)",
            5,
        ),
    ] {
        let want = vec![format!("{:?}", vec![Value::Integer(want)])];
        assert_eq!(
            run(q, Engine::Sqlite),
            (want.clone(), Engine::Sqlite),
            "{q}"
        );
        assert_eq!(run(q, Engine::DuckDb), (want, Engine::DuckDb), "{q}");
    }
    let range = "MATCH (a:person)-[:knows*1..3]->(b:person) RETURN count(*)";
    assert_eq!(run(range, Engine::DuckDb).1, Engine::Sqlite);
    let _ = std::fs::remove_dir_all(&dir);
}
