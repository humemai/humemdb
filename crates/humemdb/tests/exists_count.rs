//! `EXISTS { pattern }` and `COUNT { pattern }` in Cypher (#939). The expected answers, and the
//! statements that are errors, are recorded from Neo4j 2026.10.2
//! (`neo4j@sha256:eedb3acecd599df040cc3eef195f7b2bc723876b12dbef87de470989a3104bf0`).

use humemdb::{Database, Error, Options, Value};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, n INTEGER);
         CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(k INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id),
                            dst INTEGER NOT NULL REFERENCES person(id), since INTEGER);
         CREATE TABLE likes(k INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id),
                            dst INTEGER NOT NULL REFERENCES topic(id));
         CREATE INDEX knows_src ON knows(src);
         INSERT INTO person(id, name, age) VALUES (1, 'Ann', 30), (2, 'Bob', 25), (3, 'Cid', NULL),
             (4, 'Dee', 40), (5, 'Eve', 35);
         INSERT INTO topic VALUES (1, 'rust'), (2, 'sql');
         INSERT INTO knows(src, dst, since) VALUES (1, 2, 2020), (1, 2, 2023), (1, 3, 2021),
             (2, 3, 2022), (3, 1, NULL), (5, 5, 2019);
         INSERT INTO likes(src, dst) VALUES (1, 1), (2, 1), (2, 2), (4, 2);",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g
             VERTEX TABLES (person, topic)
             EDGE TABLES (
                 knows SOURCE KEY (src) REFERENCES person (id)
                       DESTINATION KEY (dst) REFERENCES person (id),
                 likes SOURCE KEY (src) REFERENCES person (id)
                       DESTINATION KEY (dst) REFERENCES topic (id))",
        &[],
    )
    .unwrap();
    db
}

/// The rows of a read: cells joined by `,` and rows by `; `.
fn rows(db: &Database, query: &str) -> String {
    let cell = |v: &Value| match v {
        Value::Null => "null".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Text(t) => t.clone(),
        other => panic!("{query}: {other:?}"),
    };
    db.cypher(query, &[])
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_values()
        .iter()
        .map(|r| r.iter().map(cell).collect::<Vec<_>>().join(","))
        .collect::<Vec<_>>()
        .join("; ")
}

#[track_caller]
fn check(cases: &[(&str, &str)]) {
    let db = db();
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(q, want)| {
            let got = rows(&db, q);
            (got != *want).then(|| format!("{q}: {got}, not {want}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn exists_and_count_filter_in_where() {
    check(&[
        (
            "MATCH (p:person) WHERE EXISTS { (p)-[:knows]->() } RETURN p.name ORDER BY p.name",
            "Ann; Bob; Cid; Eve",
        ),
        (
            "MATCH (p:person) WHERE NOT EXISTS { (p)-[:knows]->() } RETURN p.name ORDER BY p.name",
            "Dee",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { MATCH (p)-[:knows]->(f:person) WHERE f.age > 26 } RETURN p.name ORDER BY p.name",
            "Cid; Eve",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { (p)-[:knows]->(f:person) WHERE f.age > p.age } RETURN p.name ORDER BY p.name",
            "",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { (p)-[r:knows]->() WHERE r.since IS NULL } RETURN p.name ORDER BY p.name",
            "Cid",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { (p)-[:knows {since: 2020}]->() } RETURN p.name ORDER BY p.name",
            "Ann",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { MATCH (p)-[:knows]->(f:person), (f)-[:likes]->(:topic) } RETURN p.name ORDER BY p.name",
            "Ann; Cid",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { (p)-[:knows]->()-[:knows]->(p) } RETURN p.name ORDER BY p.name",
            "Ann; Cid",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { (p)-[:knows]->(f) WHERE EXISTS { (f)-[:likes]->(:topic) } } RETURN p.name ORDER BY p.name",
            "Ann; Cid",
        ),
        (
            "MATCH (p:person) WHERE COUNT { (p)-[:knows]->() } > 1 RETURN p.name ORDER BY p.name",
            "Ann",
        ),
        (
            "MATCH (p:person) WHERE COUNT { (p)-[:knows]->(f) WHERE COUNT { (f)-[:knows]->() } > 0 } = 1 RETURN p.name ORDER BY p.name",
            "Bob; Cid; Eve",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { (p) WHERE p.age > 30 } RETURN p.name ORDER BY p.name",
            "Dee; Eve",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { (p)-[:knows]->(f) WHERE f.age > 100 OR null } RETURN p.name ORDER BY p.name",
            "",
        ),
        (
            "MATCH (p:person) WHERE NOT EXISTS { (p)-[:knows]->(f) WHERE f.age > 26 } AND p.age IS NOT NULL RETURN p.name ORDER BY p.name",
            "Ann; Bob; Dee",
        ),
    ]);
}

#[test]
fn they_are_values_in_return_with_and_order_by() {
    check(&[
        (
            "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows]->() } ORDER BY p.name",
            "Ann,3; Bob,1; Cid,1; Dee,0; Eve,1",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows]-() } ORDER BY p.name",
            "Ann,4; Bob,3; Cid,3; Dee,0; Eve,1",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows]->(f) WHERE f.age > 26 } ORDER BY p.name",
            "Ann,0; Bob,0; Cid,1; Dee,0; Eve,1",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { MATCH (p)-[:likes]->(t:topic) } ORDER BY p.name",
            "Ann,1; Bob,2; Cid,0; Dee,1; Eve,0",
        ),
        (
            "MATCH (p:person) RETURN p.name, EXISTS { (p)-[:likes]->(:topic) } ORDER BY p.name",
            "Ann,true; Bob,true; Cid,false; Dee,true; Eve,false",
        ),
        (
            "MATCH (p:person) RETURN p.name, EXISTS { (p)-[:likes]->(:topic) } OR p.age > 30 ORDER BY p.name",
            "Ann,true; Bob,true; Cid,null; Dee,true; Eve,true",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { MATCH (p)-[:knows]->(x:person), (p)-[:knows]->(y:person) } ORDER BY p.name",
            "Ann,6; Bob,0; Cid,0; Dee,0; Eve,0",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows]-()-[:knows]-() } ORDER BY p.name",
            "Ann,8; Bob,8; Cid,8; Dee,0; Eve,0",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows*1..3]->() } ORDER BY p.name",
            "Ann,10; Bob,5; Cid,6; Dee,0; Eve,1",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows*1..2]->(f) WHERE f.name = 'Cid' } ORDER BY p.name",
            "Ann,3; Bob,1; Cid,1; Dee,0; Eve,0",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { (f:person) WHERE f.age > p.age } ORDER BY p.name",
            "Ann,2; Bob,3; Cid,0; Dee,0; Eve,1",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { (:person) } ORDER BY p.name",
            "Ann,5; Bob,5; Cid,5; Dee,5; Eve,5",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows]->() } * 10 + COUNT { (p)-[:likes]->() } ORDER BY p.name",
            "Ann,31; Bob,12; Cid,10; Dee,1; Eve,10",
        ),
        (
            "MATCH (p:person) RETURN p.name, CASE WHEN EXISTS { (p)-[:knows]->() } THEN COUNT { (p)-[:knows]->() } ELSE -1 END ORDER BY p.name",
            "Ann,3; Bob,1; Cid,1; Dee,-1; Eve,1",
        ),
        (
            "MATCH (p:person) RETURN p.name ORDER BY COUNT { (p)-[:knows]->() } DESC, p.name",
            "Ann; Bob; Cid; Eve; Dee",
        ),
        (
            "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows]->() } AS n ORDER BY n, p.name",
            "Dee,0; Bob,1; Cid,1; Eve,1; Ann,3",
        ),
        (
            "MATCH (p:person) RETURN COUNT { (p)-[:knows]->() } AS n, count(*) AS c ORDER BY n",
            "0,1; 1,3; 3,1",
        ),
        (
            "MATCH (p:person) RETURN EXISTS { (p)-[:knows]->() } AS k, count(*) AS c ORDER BY k",
            "false,1; true,4",
        ),
        (
            "MATCH (p:person) RETURN sum(COUNT { (p)-[:knows]->() }) AS s",
            "6",
        ),
        (
            "MATCH (p:person) WITH p, COUNT { (p)-[:knows]->() } AS n WHERE n > 0 AND EXISTS { (p)-[:likes]->() } RETURN p.name, n ORDER BY p.name",
            "Ann,3; Bob,1",
        ),
        (
            "MATCH (p:person) WITH p WHERE COUNT { (p)-[:knows]->() } = 0 RETURN p.name ORDER BY p.name",
            "Dee",
        ),
        ("RETURN COUNT { (:person)-[:knows]->(:person) } AS n", "6"),
        ("RETURN EXISTS { (:person {name: 'Zed'}) } AS n", "false"),
    ]);
}

#[test]
fn a_null_outer_node_matches_nothing() {
    check(&[
        (
            "MATCH (p:person) OPTIONAL MATCH (p)-[:likes]->(t:topic) RETURN p.name, t.name, EXISTS { (:person)-[:likes]->(t) }, COUNT { (:person)-[:likes]->(t) } ORDER BY p.name, t.name",
            "Ann,rust,true,2; Bob,rust,true,2; Bob,sql,true,2; Cid,null,false,0; Dee,sql,true,2; Eve,null,false,0",
        ),
        (
            "MATCH (p:person) OPTIONAL MATCH (p)-[:knows]->(f:person) WITH p, f WHERE NOT EXISTS { (f)-[:knows]->() } RETURN p.name, f.name ORDER BY p.name, f.name",
            "Dee,null",
        ),
    ]);
}

#[test]
fn relationships_of_the_outer_match_may_be_matched_again() {
    check(&[
        (
            "MATCH (a:person)-[r:knows]->(b:person) RETURN a.name, b.name, COUNT { (a)-[:knows]->(b) } AS n ORDER BY a.name, b.name, n",
            "Ann,Bob,2; Ann,Bob,2; Ann,Cid,1; Bob,Cid,1; Cid,Ann,1; Eve,Eve,1",
        ),
        (
            "MATCH (a:person)-[r:knows]->(b:person) WHERE EXISTS { (a)-[:knows]->(b)-[:knows]->(a) } RETURN a.name, b.name ORDER BY a.name, b.name",
            "Ann,Cid; Cid,Ann",
        ),
    ]);
}

#[test]
fn outer_variables_correlate_and_inner_names_end_with_the_braces() {
    check(&[
        (
            "MATCH (p:person) MATCH (p)-[:knows]->(f:person) WITH DISTINCT p RETURN p.name, COUNT { (p)-[:likes]->(f:topic) } ORDER BY p.name",
            "Ann,1; Bob,2; Cid,0; Eve,0",
        ),
        (
            "MATCH (p:person) WHERE EXISTS { (p)-[:knows]->(f:person) } MATCH (p)-[:likes]->(f:topic) RETURN p.name, f.name ORDER BY p.name, f.name",
            "Ann,rust; Bob,rust; Bob,sql",
        ),
        (
            "UNWIND [2020, 2022, 1999] AS y RETURN y, COUNT { (:person)-[:knows {since: y}]->(:person) } ORDER BY y",
            "1999,0; 2020,1; 2022,1",
        ),
        (
            "UNWIND [26, 36] AS age MATCH (p:person) WHERE EXISTS { (p)-[:knows]->(f:person) WHERE f.age > age } RETURN age, p.name ORDER BY age, p.name",
            "26,Cid; 26,Eve",
        ),
        (
            "MATCH (f:person {name: 'Bob'}) MATCH (p:person) WHERE EXISTS { (p)-[:knows]->(f) } RETURN p.name ORDER BY p.name",
            "Ann",
        ),
    ]);
}

#[test]
fn what_neo4j_refuses_is_refused() {
    let db = db();
    for q in [
        "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows]->() } + count(*) AS s ORDER BY p.name, s",
        "MATCH (p:person) RETURN count(*) + COUNT { (p)-[:knows]->() }",
        "MATCH (p:person) WHERE EXISTS { (p)-[:knows]->(f) } RETURN f.name",
        "MATCH (p:person) WHERE COUNT { (p)-[:knows]->() } RETURN p.name",
        "MATCH (p:person) RETURN p.name, COUNT { (p)-[:knows]->() } + count(*) AS s",
    ] {
        assert!(db.cypher(q, &[]).is_err(), "{q}");
    }
}

/// A full subquery is not built: the message says what to write.
#[test]
fn a_full_subquery_is_refused_with_the_form_that_works() {
    let db = db();
    for inner in [
        "MATCH (p)-[:knows]->(f) RETURN f",
        "MATCH (p)-[:knows]->(f) RETURN f UNION MATCH (p)-[:likes]->(f) RETURN f",
        "MATCH (p)-[:knows]->(f) WITH f MATCH (f)-[:knows]->(g) RETURN g",
        "MATCH (p)-[:knows]->(f) MATCH (f)-[:knows]->()",
        "OPTIONAL MATCH (p)-[:knows]->(f)",
        "CREATE (p)-[:knows]->(p)",
    ] {
        for (word, id) in [
            ("EXISTS", "read.where.exists_subquery"),
            ("COUNT", "ext.count_subquery"),
        ] {
            let q = format!("MATCH (p:person) RETURN {word} {{ {inner} }}");
            match db.cypher(&q, &[]) {
                Err(Error::Refused { feature, fix }) => {
                    assert_eq!(feature, id, "{q}");
                    assert!(fix.contains("pattern WHERE predicate"), "{q}: {fix}");
                }
                // a form that the parser itself does not take is a syntax error
                Err(Error::Cypher(_)) => {}
                other => panic!("{q}: {other:?}"),
            }
        }
    }
}

/// The SQL of a read, and the plan SQLite makes of it.
fn plan(db: &Database, query: &str) -> (String, String) {
    let sql: Vec<String> = db
        .explain(query, &[])
        .unwrap()
        .steps
        .iter()
        .filter_map(|s| s.sql.clone())
        .collect();
    let sql = sql.join("\n");
    let plan = db
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
        .unwrap()
        .to_values()
        .iter()
        .map(|r| format!("{r:?}"))
        .collect::<Vec<_>>()
        .join("\n");
    (sql, plan)
}

#[test]
fn the_braces_compile_as_the_bare_pattern_does_and_use_its_index() {
    let db = db();
    let q = |w: &str| format!("MATCH (p:person) WHERE {w} RETURN p.name");
    let (bare, bare_plan) = plan(&db, &q("(p)-[:knows]->()"));
    let (exists, _) = plan(&db, &q("EXISTS { (p)-[:knows]->() }"));
    assert_eq!(bare, exists);
    let (_, count_plan) = plan(&db, &q("COUNT { (p)-[:knows]->() } > 1"));
    for plan in [bare_plan, count_plan] {
        assert!(plan.contains("INDEX knows_src (src=?)"), "{plan}");
    }
}

/// A write reads the graph in them as it does in a bare pattern, after what it wrote.
#[test]
fn a_write_reads_them() {
    let db = db();
    let q = "MATCH (p:person {name: 'Dee'}), (q:person {name: 'Eve'}) CREATE (p)-[:knows]->(q) RETURN COUNT { (p)-[:knows]->() }";
    assert_eq!(rows(&db, q), "1");
    let q = "MATCH (p:person) WHERE EXISTS { (p)-[:knows]->() } CREATE (p)-[:likes]->(:topic {id: 9 + p.id, name: 'x'}) RETURN count(*)";
    assert_eq!(rows(&db, q), "5");
}

/// The open graph: the labels and types that only the patterns in braces name.
#[test]
fn the_patterns_in_braces_read_the_open_graph() {
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    db.cypher(
        "CREATE (:Person {name: 'a'})-[:KNOWS]->(:Person {name: 'b'})",
        &[],
    )
    .unwrap();
    let q = "MATCH (p:Person) RETURN p.name, COUNT { (p)-[:KNOWS]->(f:Person) WHERE f.name = 'b' }, EXISTS { (p)-[:LIKES]->() } ORDER BY p.name";
    assert_eq!(rows(&db, q), "a,1,false; b,0,false");
}

/// A type that only the `WHERE` of a `CALL ... YIELD` names is read from the open graph too.
#[test]
fn the_where_of_a_search_call_reads_the_open_graph() {
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, body TEXT);
         INSERT INTO doc VALUES (1, 'rust'), (2, 'rust sql');",
    )
    .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX d IF NOT EXISTS FOR (d:doc) ON EACH [d.body]",
        &[],
    )
    .unwrap();
    db.cypher(
        "MATCH (a:doc {id: 1}), (b:doc {id: 2}) CREATE (a)-[:LIKES]->(b)",
        &[],
    )
    .unwrap();
    for w in [
        "(node)-[:LIKES]->()",
        "EXISTS { (node)-[:LIKES]->() }",
        "COUNT { (node)-[:LIKES]->() } = 1",
    ] {
        let q = format!(
            "CALL db.index.fulltext.queryNodes('d', 'rust') YIELD node WHERE {w} RETURN node.id"
        );
        assert_eq!(rows(&db, &q), "1", "{w}");
    }
}

/// Ordering a count, or a predicate, whose braces read a property: the property is read inside
/// the braces only.
#[test]
fn a_count_that_reads_a_property_inside_is_ordered() {
    let db = db();
    for (w, want) in [
        (
            "COUNT { (p)-[:knows]->(f) WHERE f.age > 26 } > 0",
            "Cid; Eve",
        ),
        ("COUNT { (p)-[:knows {since: 2020}]->() } >= 1", "Ann"),
        (
            "0 < COUNT { (p)-[r:knows]->() WHERE r.since < 2022 }",
            "Ann; Eve",
        ),
        (
            "p.age < COUNT { (p)-[:knows]->(f) WHERE f.age > 0 } * 100",
            "Ann; Eve",
        ),
    ] {
        let q = format!("MATCH (p:person) WHERE {w} RETURN p.name ORDER BY p.name");
        assert_eq!(rows(&db, &q), want, "{w}");
    }
    let q = "MATCH (p:person) RETURN sum(COUNT { (p)-[:knows]->(f) WHERE f.age > 26 })";
    assert_eq!(rows(&db, q), "2");
}

/// A type that only a property map names is read from the open graph too: `LIKES` has a
/// relationship, so neither form is false, and no node has `f: true`.
#[test]
fn a_property_map_reads_the_open_graph() {
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    db.cypher(
        "CREATE (:Person {name: 'a', f: false})-[:LIKES]->(:Person {name: 'b', f: false})",
        &[],
    )
    .unwrap();
    for pattern in [
        "()-[:LIKES]->()",
        "EXISTS { ()-[:LIKES]->() }",
        "COUNT { ()-[:LIKES]->() } = 1",
    ] {
        let q = format!("MATCH (p:Person {{f: {pattern}}}) RETURN p.name");
        assert_eq!(rows(&db, &q), "", "{q}");
    }
}

/// A sort key that repeats a returned pattern or count, after an aggregation or `DISTINCT`. The
/// answers for `EXISTS` and `COUNT` are Neo4j's; a bare pattern there, which Neo4j refuses, ran
/// in 0.6.0 and answers as `EXISTS` does.
#[test]
fn a_sort_key_repeats_a_returned_pattern() {
    let db = db();
    let exists = "0,1; 1,4";
    for (f, want) in [
        ("(p)-[:knows]->()", exists),
        ("EXISTS { (p)-[:knows]->() }", exists),
        ("COUNT { (p)-[:knows]->() }", "0,1; 1,3; 3,1"),
    ] {
        // booleans show as true and false
        let want = if f.starts_with("COUNT") {
            want.to_owned()
        } else {
            "false,1; true,4".to_owned()
        };
        for order in [f.to_owned(), format!("{f}, c")] {
            let q = format!("MATCH (p:person) RETURN {f} AS k, count(*) AS c ORDER BY {order}");
            assert_eq!(rows(&db, &q), want, "{q}");
        }
        let q = format!("MATCH (p:person) RETURN DISTINCT {f} AS k ORDER BY {f}");
        let keys: Vec<&str> = want
            .split("; ")
            .map(|r| r.split(',').next().unwrap())
            .collect();
        assert_eq!(rows(&db, &q), keys.join("; "), "{q}");
    }
    // the names inside the braces do not matter, the labels do
    let q = "MATCH (p:person) RETURN COUNT { (p)-[:knows]->(x) } AS k, count(*) AS c ORDER BY COUNT { (p)-[:knows]->(y) }";
    assert_eq!(rows(&db, q), "0,1; 1,3; 3,1");
}

/// What 0.6.0 ran with a pattern in a sort key or next to an aggregate that reads grouping keys.
#[test]
fn a_pattern_beside_an_aggregate_still_runs() {
    let db = db();
    for q in [
        "MATCH (p:person) RETURN (p)-[:knows]->() AS k, count(*) AS c ORDER BY NOT (p)-[:knows]->()",
        "MATCH (p:person) RETURN p.name AS n, count(*) AS c ORDER BY (p)-[:knows]->(), n",
        "MATCH (p:person) RETURN count(*) AS c ORDER BY (p)-[:knows]->()",
        "MATCH (p:person) RETURN p.name AS n, count(*) > 0 AND (:person {name: p.name})-[:knows]->() AS x ORDER BY n",
    ] {
        assert!(!rows(&db, q).is_empty(), "{q}");
    }
    let q = "MATCH (p:person) RETURN p.name AS n, count(*) > 0 AND (:person {name: p.name})-[:knows]->() AS x ORDER BY n";
    assert_eq!(
        rows(&db, q),
        "Ann,true; Bob,true; Cid,true; Dee,false; Eve,true"
    );
}

/// `startNode(r)` and `endNode(r)` read hidden variables of the match, not of the braces.
#[test]
fn the_ends_of_an_outer_relationship_are_told_apart() {
    let db = db();
    let older = |of: &str| format!("EXISTS {{ (x:person) WHERE x.id = {of}.id AND x.age > 26 }}");
    let q = |key: &str| {
        format!(
            "MATCH (a:person)-[r:knows]->(b:person) RETURN a.name AS m, b.name AS n, {} AS k \
             ORDER BY {}, m, n",
            older("startNode(r)"),
            older(key),
        )
    };
    assert_eq!(rows(&db, &q("endNode(r)")), rows(&db, &q("b")));
    assert_ne!(rows(&db, &q("endNode(r)")), rows(&db, &q("startNode(r)")));
    let beside = older("startNode(r)");
    let q = format!("MATCH (:person)-[r:knows]->(:person) RETURN count(*) > 0 AND {beside} AS x");
    assert!(db.cypher(&q, &[]).is_err(), "{q}");
    let q =
        format!("MATCH (:person)-[r:knows]->(:person) RETURN r, count(*) > 0 AND {beside} AS x");
    assert_eq!(db.cypher(&q, &[]).unwrap().to_values().len(), 6);
}

/// A property that no table has, on a variable of the braces, is null there.
#[test]
fn a_missing_property_inside_the_braces_reads_as_null() {
    let db = db();
    let inner = "(:person)-[:knows]->(f) WHERE f.nickname IS NULL";
    for (q, want) in [
        (
            format!("MATCH (p:person) RETURN count(*) > 0 AND EXISTS {{ {inner} }} AS x"),
            "true",
        ),
        (
            format!("MATCH (p:person) RETURN p.name AS n, count(*) AS c ORDER BY COUNT {{ {inner} }}, n"),
            "Ann,1; Bob,1; Cid,1; Dee,1; Eve,1",
        ),
        (
            "MATCH (p:person) RETURN DISTINCT p.name AS n ORDER BY COUNT { (p)-[:knows]->(f) WHERE f.nickname IS NULL }, n".to_owned(),
            "Dee; Bob; Cid; Eve; Ann",
        ),
    ] {
        assert_eq!(rows(&db, &q), want, "{q}");
    }
}
