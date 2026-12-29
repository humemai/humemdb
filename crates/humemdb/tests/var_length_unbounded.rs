//! Variable-length paths without an upper bound (#939): `*`, `*0..`, `*2..`. They are walked by
//! one recursive statement in which a path takes a relationship once, as in Neo4j.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use humemdb::{Database, Options, Progress, Value};

const SCHEMA: &str = "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id),
        dst INTEGER NOT NULL REFERENCES person(id));
    CREATE TABLE likes(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id),
        dst INTEGER NOT NULL REFERENCES person(id));
    CREATE PROPERTY GRAPH g NODE TABLES (person)
        EDGE TABLES (
            knows SOURCE KEY (src) REFERENCES person (id)
                DESTINATION KEY (dst) REFERENCES person (id),
            likes SOURCE KEY (src) REFERENCES person (id)
                DESTINATION KEY (dst) REFERENCES person (id));";

/// Persons `1..=n`, and the relationships of `knows` in the order given, ids from 1.
fn graph(n: i64, knows: &[(i64, i64)]) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    fill(&db, n, knows);
    db
}

fn fill(db: &Database, n: i64, knows: &[(i64, i64)]) {
    db.transaction(|tx| {
        for i in 1..=n {
            tx.execute(
                "INSERT INTO person VALUES (?1, 'p' || ?1)",
                &[Value::from(i)],
            )?;
        }
        for &(a, b) in knows {
            tx.execute(
                "INSERT INTO knows (src, dst) VALUES (?1, ?2)",
                &[Value::from(a), Value::from(b)],
            )?;
        }
        Ok(())
    })
    .unwrap();
}

/// The rows of a query whose columns are integers, sorted.
fn rows(db: &Database, query: &str) -> Vec<Vec<i64>> {
    let mut out: Vec<Vec<i64>> = db
        .cypher(query, &[])
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_values()
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|v| match v {
                    Value::Integer(i) => i,
                    Value::Null => -1,
                    other => panic!("{query}: {other:?}"),
                })
                .collect()
        })
        .collect();
    out.sort();
    out
}

/// The `(end, length)` of the paths from person 1.
fn from_1(db: &Database, pattern: &str) -> Vec<Vec<i64>> {
    rows(
        db,
        &format!("MATCH path = (a:person {{id: 1}}){pattern}(b:person) RETURN b.id, length(path)"),
    )
}

fn pairs(p: &[(i64, i64)]) -> Vec<Vec<i64>> {
    p.iter().map(|&(a, b)| vec![a, b]).collect()
}

#[test]
fn a_tree_a_diamond_a_cycle_and_a_self_loop() {
    let tree = graph(5, &[(1, 2), (1, 3), (2, 4), (2, 5)]);
    assert_eq!(
        from_1(&tree, "-[:knows*]->"),
        pairs(&[(2, 1), (3, 1), (4, 2), (5, 2)])
    );
    assert_eq!(
        from_1(&tree, "-[:knows*0..]->"),
        pairs(&[(1, 0), (2, 1), (3, 1), (4, 2), (5, 2)])
    );
    assert_eq!(from_1(&tree, "-[:knows*2..]->"), pairs(&[(4, 2), (5, 2)]));
    assert_eq!(from_1(&tree, "<-[:knows*]-"), pairs(&[]));
    // each distinct path is a row
    let diamond = graph(4, &[(1, 2), (1, 3), (2, 4), (3, 4)]);
    assert_eq!(
        from_1(&diamond, "-[:knows*]->"),
        pairs(&[(2, 1), (3, 1), (4, 2), (4, 2)])
    );
    assert_eq!(
        rows(
            &diamond,
            "MATCH (a:person {id: 1})-[:knows*]->(b:person) RETURN count(b), count(DISTINCT b)"
        ),
        vec![vec![4, 3]]
    );
    // a cycle ends where its relationships do, and comes back to the start once
    let cycle = graph(3, &[(1, 2), (2, 3), (3, 1)]);
    assert_eq!(
        from_1(&cycle, "-[:knows*]->"),
        pairs(&[(1, 3), (2, 1), (3, 2)])
    );
    assert_eq!(
        from_1(&cycle, "-[:knows*]-"),
        pairs(&[(1, 3), (1, 3), (2, 1), (2, 2), (3, 1), (3, 2)])
    );
    // one variable at both ends: the paths that come back to their start
    assert_eq!(
        rows(
            &cycle,
            "MATCH path = (a:person)-[:knows*]->(a) RETURN a.id, length(path)"
        ),
        pairs(&[(1, 3), (2, 3), (3, 3)])
    );
    let own = graph(2, &[(1, 1), (1, 2)]);
    assert_eq!(
        from_1(&own, "-[:knows*]->"),
        pairs(&[(1, 1), (2, 1), (2, 2)])
    );
    // a self-loop matches an undirected relationship once
    assert_eq!(
        from_1(&own, "-[:knows*]-"),
        pairs(&[(1, 1), (2, 1), (2, 2)])
    );
}

#[test]
fn a_chain_of_1000() {
    let edges: Vec<(i64, i64)> = (1..1000).map(|i| (i, i + 1)).collect();
    let db = graph(1000, &edges);
    assert_eq!(
        rows(
            &db,
            "MATCH path = (a:person {id: 1})-[:knows*]->(b:person) \
             RETURN count(*), max(length(path)), max(b.id)"
        ),
        vec![vec![999, 999, 1000]]
    );
    // walked from the far end, the one that is named
    assert_eq!(
        rows(
            &db,
            "MATCH (a:person)-[:knows*0..]->(b:person {id: 1000}) RETURN count(*), min(a.id)"
        ),
        vec![vec![1000, 1]]
    );
}

#[test]
fn no_match_optional_exists_and_where() {
    let db = graph(4, &[(1, 2), (2, 3)]);
    assert_eq!(from_1(&db, "-[:likes*]->"), pairs(&[]));
    assert_eq!(
        rows(
            &db,
            "MATCH (a:person) OPTIONAL MATCH (a)-[:knows*]->(b:person) RETURN a.id, b.id"
        ),
        pairs(&[(1, 2), (1, 3), (2, 3), (3, -1), (4, -1)])
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (a:person) WHERE (a)-[:knows*]->(:person {id: 3}) RETURN a.id"
        ),
        vec![vec![1], vec![2]]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (a:person) RETURN a.id, COUNT { (a)-[:knows*]->() } AS n"
        ),
        pairs(&[(1, 2), (2, 1), (3, 0), (4, 0)])
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (a:person)-[:knows*]->(b:person) WHERE a.id > 1 AND b.id < 4 RETURN a.id, b.id"
        ),
        pairs(&[(2, 3)])
    );
    // bound by an earlier clause
    assert_eq!(
        rows(
            &db,
            "MATCH (a:person {id: 2}) WITH a MATCH (a)-[:knows*0..]->(b:person) RETURN b.id"
        ),
        vec![vec![2], vec![3]]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH path = (a:person {id: 1})-[:knows*]->(b:person) \
             WHERE length(path) > 1 RETURN b.id"
        ),
        vec![vec![3]]
    );
    // the shortest of the listed paths
    assert_eq!(
        rows(
            &db,
            "MATCH path = (a:person {id: 1})-[:knows*]->(b:person {id: 3}) RETURN min(length(path))"
        ),
        vec![vec![2]]
    );
}

#[test]
fn a_relationship_is_used_once_across_a_match() {
    let db = graph(3, &[(1, 2), (2, 3), (3, 1)]);
    // the fixed hop holds 1->2, so the walk from 2 stops before it takes it again
    assert_eq!(
        rows(
            &db,
            "MATCH (a:person {id: 1})-[:knows]->(b:person)-[:knows*]->(c:person) RETURN c.id"
        ),
        vec![vec![1], vec![3]]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (c:person)-[:knows*]->(a:person {id: 1})-[:knows]->(b:person) RETURN c.id"
        ),
        vec![vec![2], vec![3]]
    );
    // two walks of one MATCH share no relationship: 3 relationships in two paths of 1 or more
    let two = rows(
        &db,
        "MATCH p = (a:person {id: 1})-[:knows*]->(b:person), q = (b)-[:knows*]->(c:person) \
         RETURN length(p), length(q)",
    );
    assert_eq!(two, pairs(&[(1, 1), (1, 2), (2, 1)]));
    // and the walk and a bounded pattern likewise
    assert_eq!(
        rows(
            &db,
            "MATCH (a:person {id: 1})-[:knows*2]->(b:person)-[:knows*]->(c:person) RETURN c.id"
        ),
        vec![vec![1]]
    );
}

#[test]
fn several_types_and_node_tables_and_text_and_composite_keys() {
    // replies: a comment answers a comment or a post, which lives in another table
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE post(forum TEXT, n INTEGER, PRIMARY KEY (forum, n));
         CREATE TABLE comment(id INTEGER PRIMARY KEY, up INTEGER REFERENCES comment(id),
             forum TEXT, n INTEGER, FOREIGN KEY (forum, n) REFERENCES post(forum, n));
         INSERT INTO post VALUES ('a', 1), ('a', 2);
         INSERT INTO comment VALUES (1, NULL, 'a', 1), (2, 1, NULL, NULL), (3, 2, NULL, NULL);
         CREATE PROPERTY GRAPH g
             NODE TABLES (post LABEL Post, comment LABEL Comment)
             EDGE TABLES (
                 comment AS to_comment SOURCE KEY (id) REFERENCES comment (id)
                     DESTINATION KEY (up) REFERENCES comment (id) LABEL REPLY_OF,
                 comment AS to_post SOURCE KEY (id) REFERENCES comment (id)
                     DESTINATION KEY (forum, n) REFERENCES post (forum, n) LABEL REPLY_OF)",
    )
    .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH path = (c:Comment {id: 3})-[:REPLY_OF*0..]->(p:Post) RETURN p.n, length(path)"
        ),
        pairs(&[(1, 3)])
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (c:Comment)-[:REPLY_OF*]->(p:Post {forum: 'a', n: 1}) RETURN c.id"
        ),
        vec![vec![1], vec![2], vec![3]]
    );

    let db = graph(3, &[(1, 2)]);
    db.execute("INSERT INTO likes (src, dst) VALUES (2, 3)", &[])
        .unwrap();
    assert_eq!(from_1(&db, "-[:knows|likes*]->"), pairs(&[(2, 1), (3, 2)]));
}

#[test]
fn strict_any_key_does_not_convert_a_text_start_into_a_number() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id ANY PRIMARY KEY, name TEXT) STRICT;
         CREATE TABLE knows(src NUMERIC REFERENCES person(id),
            dst NUMERIC REFERENCES person(id), PRIMARY KEY (src, dst));
         INSERT INTO person VALUES (1,'int'), ('1','text'), (2,'b');
         INSERT INTO knows VALUES (1, 2);
         CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person)
           EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
              DESTINATION KEY (dst) REFERENCES person (id) LABEL KNOWS);",
    )
    .unwrap();
    let path = "(a:Person {name:'text'})-[:KNOWS*]->(b:Person {name:'b'})";
    assert!(rows(&db, &format!("MATCH p = {path} RETURN length(p)")).is_empty());
    assert_eq!(
        rows(&db, &format!("MATCH p = {path} RETURN min(length(p))")),
        vec![vec![-1]]
    );
    let q = format!("MATCH p = shortestPath({path}) RETURN length(p)");
    assert!(
        db.cypher(&q, &[])
            .unwrap_err()
            .to_string()
            .contains("read.shortest_path")
    );
}

#[test]
fn a_walk_keeps_the_node_affinity_when_edge_columns_are_untyped() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, n INTEGER);
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src REFERENCES person(id), dst REFERENCES person(id));
         INSERT INTO person VALUES (1, 10), (2, 20), (3, 30);
         INSERT INTO knows VALUES (1, '01', '2'), (2, '02', '3');
         CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person)
             EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
                 DESTINATION KEY (dst) REFERENCES person (id) LABEL KNOWS);",
    )
    .unwrap();
    let q = "MATCH p = (a:Person)-[:KNOWS*1..]->(b:Person) RETURN a.n, b.n, length(p)";
    assert_eq!(
        rows(&db, q),
        vec![vec![10, 20, 1], vec![10, 30, 2], vec![20, 30, 1]]
    );
    let back = "MATCH p = (a:Person)-[:KNOWS*1..]->(b:Person {n: 30}) RETURN a.n, length(p)";
    assert_eq!(rows(&db, back), pairs(&[(10, 2), (20, 1)]));
    for pattern in [
        "-[:KNOWS]->(:Person)-[:KNOWS*1..]->",
        "-[:KNOWS*1..]->(:Person)-[:KNOWS]->",
        "-[:KNOWS*2..2]->",
    ] {
        let q = format!("MATCH (a:Person){pattern}(b:Person) RETURN a.n, b.n");
        assert_eq!(rows(&db, &q), pairs(&[(10, 30)]), "{q}");
    }
}

#[test]
fn a_reference_uses_the_node_type_in_both_directions() {
    for (node, edge, people) in [
        ("TEXT", "", "('1', 10), ('2', 20), ('3', 30)"),
        ("", "INTEGER", "(1, 10), ('1', 11), (2, 20), (3, 30)"),
    ] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE person(id {node} PRIMARY KEY, n INTEGER);
             CREATE TABLE knows(id INTEGER PRIMARY KEY, src {edge} REFERENCES person(id), dst {edge} REFERENCES person(id));
             INSERT INTO person VALUES {people};
             INSERT INTO knows VALUES (1, 1, 2), (2, 2, 3);
             CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person)
                 EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
                     DESTINATION KEY (dst) REFERENCES person (id) LABEL KNOWS);",
        )).unwrap();
        for (len, expected) in [("", 2), ("*2..2", 1), ("*1..", 3)] {
            let q = format!("MATCH (:Person)-[:KNOWS{len}]->(:Person) RETURN count(*)");
            assert_eq!(rows(&db, &q), vec![vec![expected]], "{node}/{edge}: {q}");
        }
        let q = "MATCH (a:Person)-[:KNOWS*]->(b:Person) RETURN a.n, b.n";
        assert_eq!(rows(&db, q), pairs(&[(10, 20), (10, 30), (20, 30)]));
    }
}

#[test]
fn mixed_references_to_the_same_node_make_one_undirected_loop() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id TEXT PRIMARY KEY, n INTEGER);
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src, dst);
         INSERT INTO person VALUES ('1', 10);
         INSERT INTO knows VALUES (1, 1, '1');
         CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person)
             EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
                 DESTINATION KEY (dst) REFERENCES person (id) LABEL KNOWS);",
    )
    .unwrap();
    for len in ["", "*1.."] {
        let q = format!("MATCH (a:Person)-[:KNOWS{len}]-(b:Person) RETURN a.n, b.n");
        assert_eq!(rows(&db, &q), pairs(&[(10, 10)]), "{q}");
    }
}

#[test]
fn an_untyped_reference_and_a_blob_key_need_no_extra_joins() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id BLOB PRIMARY KEY);
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src REFERENCES person(id), dst REFERENCES person(id));
         INSERT INTO person VALUES (x'01');
         INSERT INTO knows VALUES (1, x'01', x'01');
         CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person)
             EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
                 DESTINATION KEY (dst) REFERENCES person (id) LABEL KNOWS);",
    )
    .unwrap();
    // Retaining all the node joins would exceed SQLite's table limit.
    let q = "MATCH (a:Person)-[:KNOWS*32..32]->(b:Person) RETURN count(*)";
    assert_eq!(rows(&db, q), vec![vec![0]]);
}

#[test]
fn a_walk_rejoins_the_exact_node_after_a_case_insensitive_edge_match() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id TEXT COLLATE NOCASE, n INTEGER, PRIMARY KEY(id COLLATE BINARY));
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src TEXT, dst TEXT);
         INSERT INTO person VALUES ('a', 1), ('A', 2), ('b', 3);
         INSERT INTO knows VALUES (1, 'a', 'b');
         CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Person)
             EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
                 DESTINATION KEY (dst) REFERENCES person (id) LABEL KNOWS);",
    )
    .unwrap();
    // Both spellings match the edge. Each stored node starts exactly one trail.
    let q = "MATCH p = (a:Person)-[:KNOWS*0..]->(b:Person) RETURN a.n, b.n, length(p)";
    let sql = db
        .explain(q, &[])
        .unwrap()
        .steps
        .into_iter()
        .find(|s| s.kind == "query")
        .unwrap()
        .sql
        .unwrap();
    // Keep an indexable comparison alongside the exact test, including inside the walk.
    assert!(sql.matches("COLLATE NOCASE = (+").count() >= 3, "{sql}");
    assert_eq!(
        rows(&db, q),
        vec![
            vec![1, 1, 0],
            vec![1, 3, 1],
            vec![2, 2, 0],
            vec![2, 3, 1],
            vec![3, 3, 0]
        ]
    );
}

#[test]
fn keys_of_different_types_stay_apart() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY);
         CREATE TABLE tag(code TEXT PRIMARY KEY);
         CREATE TABLE tagged(person INTEGER NOT NULL REFERENCES person(id),
             tag TEXT NOT NULL REFERENCES tag(code), PRIMARY KEY (person, tag));
         CREATE TABLE parent(child TEXT NOT NULL REFERENCES tag(code),
             up TEXT NOT NULL REFERENCES tag(code), PRIMARY KEY (child, up));
         INSERT INTO person VALUES (1);
         INSERT INTO tag VALUES ('7'), ('007'), ('x');
         INSERT INTO person VALUES (2);
         INSERT INTO tagged VALUES (1, '7'), (2, '007');
         INSERT INTO parent VALUES ('007', 'x');
         CREATE PROPERTY GRAPH g NODE TABLES (person, tag)
             EDGE TABLES (
                 tagged SOURCE KEY (person) REFERENCES person (id)
                     DESTINATION KEY (tag) REFERENCES tag (code),
                 parent SOURCE KEY (child) REFERENCES tag (code)
                     DESTINATION KEY (up) REFERENCES tag (code))",
    )
    .unwrap();
    let got = db
        .cypher(
            "MATCH (:person {id: 1})-[:tagged|parent*]->(t:tag) RETURN t.code",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(got, vec![vec![Value::from("7")]]);
    // and a key that looks like a number keeps its text on the way through the walk
    let got = db
        .cypher(
            "MATCH (:person {id: 2})-[:tagged|parent*]->(t:tag) RETURN t.code ORDER BY t.code",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(got, vec![vec![Value::from("007")], vec![Value::from("x")]]);
}

#[test]
fn an_open_graph_walks_too() {
    let mut options = Options::default();
    options.open_graph = true;
    let db = Database::open_in_memory_with(options).unwrap();
    for write in [
        "UNWIND [1, 2, 3, 4] AS i CREATE (:N {i: i})",
        "MATCH (a:N {i: 1}), (b:N {i: 2}) CREATE (a)-[:R]->(b)",
        "MATCH (a:N {i: 2}), (b:N {i: 3}) CREATE (a)-[:R]->(b)",
        "MATCH (a:N {i: 3}), (b:N {i: 4}) CREATE (a)-[:S]->(b)",
    ] {
        db.cypher(write, &[]).unwrap();
    }
    assert_eq!(
        rows(&db, "MATCH (a:N {i: 1})-[:R*]->(b) RETURN b.i"),
        vec![vec![2], vec![3]]
    );
    assert_eq!(
        rows(&db, "MATCH (a:N {i: 1})-[*]->(b) RETURN b.i"),
        vec![vec![2], vec![3], vec![4]]
    );
    // the typed hop and the walk read the same edge table: one relationship, not walked back
    let back = rows(&db, "MATCH (x:N {i: 1})-[:R]->(y)-[*]-(z) RETURN z.i");
    assert_eq!(back, vec![vec![3], vec![4]]);
    // a label is no reason to start a walk at an end: the walk starts where the property is
    let plan = db
        .explain("MATCH (a:N)-[:R*]->(b:N {i: 3}) RETURN a.i", &[])
        .unwrap();
    let sql: Vec<&str> = plan.steps.iter().filter_map(|s| s.sql.as_deref()).collect();
    let seed = sql[0].split(" UNION ALL ").next().unwrap();
    assert!(
        seed.contains("$.\"i\"") || seed.contains("'$.i'") || seed.contains(" = 3"),
        "{seed}"
    );
    assert_eq!(
        rows(&db, "MATCH (a:N)-[:R*]->(b:N {i: 3}) RETURN a.i"),
        vec![vec![1], vec![2]]
    );
}

#[test]
fn a_walk_runs_on_sqlite_and_stops_when_asked() {
    let stop = Arc::new(AtomicBool::new(false));
    let asked = Arc::clone(&stop);
    let mut options = Options::default();
    options.progress = Some(Progress {
        every: 1000,
        check: Arc::new(move || asked.load(Ordering::Relaxed)),
    });
    let db = Database::open_in_memory_with(options).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    // every person knows every other: far more paths than can ever be listed
    let all: Vec<(i64, i64)> = (1..=20)
        .flat_map(|a| (1..=20).filter(move |b| *b != a).map(move |b| (a, b)))
        .collect();
    fill(&db, 20, &all);
    let query = "MATCH (a:person {id: 1})-[:knows*]->(b:person) RETURN count(*)";
    let plan = db.explain(query, &[]).unwrap();
    assert!(
        plan.steps
            .iter()
            .filter_map(|s| s.sql.as_deref())
            .any(|sql| sql.contains("WITH RECURSIVE \"humemdb_walk")),
        "{plan:?}"
    );
    stop.store(true, Ordering::Relaxed);
    let error = db.cypher(query, &[]).map(|r| r.to_values()).unwrap_err();
    assert!(error.to_string().contains("interrupted"), "{error}");
    stop.store(false, Ordering::Relaxed);
    // a LIMIT ends the walk once it has its rows
    assert_eq!(
        rows(
            &db,
            "MATCH (a:person {id: 1})-[:knows*]->(b:person) WITH b LIMIT 5 RETURN count(*)"
        ),
        vec![vec![5]]
    );
}

/// The `(start, end, length)` of every path of at least `min` relationships that uses none twice.
fn walk(n: i64, edges: &[(i64, i64)], direction: &str, min: usize) -> Vec<Vec<i64>> {
    fn step(
        edges: &[(i64, i64)],
        direction: &str,
        min: usize,
        start: i64,
        at: i64,
        used: &mut Vec<usize>,
        out: &mut Vec<Vec<i64>>,
    ) {
        if used.len() >= min {
            out.push(vec![start, at, used.len() as i64]);
        }
        for (i, &(a, b)) in edges.iter().enumerate() {
            if used.contains(&i) {
                continue;
            }
            let next = match direction {
                "out" if a == at => b,
                "in" if b == at => a,
                "both" if a == at => b,
                "both" if b == at => a,
                _ => continue,
            };
            used.push(i);
            step(edges, direction, min, start, next, used, out);
            used.pop();
        }
    }
    let mut out = Vec::new();
    for s in 1..=n {
        step(edges, direction, min, s, s, &mut Vec::new(), &mut out);
    }
    out.sort();
    out
}

#[test]
fn random_graphs_give_the_paths_of_a_plain_walk() {
    let mut seed: u64 = 939;
    let mut next = move |below: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % below
    };
    let mut total = 0;
    for _ in 0..60 {
        let n = 2 + next(5) as i64;
        let edges: Vec<(i64, i64)> = (0..next(9))
            .map(|_| (1 + next(n as u64) as i64, 1 + next(n as u64) as i64))
            .collect();
        let db = graph(n, &edges);
        for (direction, left, right) in [("out", "-", "->"), ("in", "<-", "-"), ("both", "-", "-")]
        {
            for min in [0, 1, 2] {
                let want = walk(n, &edges, direction, min);
                total += want.len();
                let pattern = format!("{left}[:knows*{min}..]{right}");
                let got = rows(
                    &db,
                    &format!(
                        "MATCH path = (a:person){pattern}(b:person) RETURN a.id, b.id, length(path)"
                    ),
                );
                assert_eq!(got, want, "{pattern} {edges:?}");
                // a named end, so the walk starts from it
                let target = 1 + next(n as u64) as i64;
                let got = rows(
                    &db,
                    &format!(
                        "MATCH path = (a:person){pattern}(b:person {{id: {target}}}) \
                         RETURN a.id, b.id, length(path)"
                    ),
                );
                let ending: Vec<Vec<i64>> =
                    want.iter().filter(|r| r[1] == target).cloned().collect();
                assert_eq!(got, ending, "{pattern} to {target} {edges:?}");
            }
        }
    }
    assert!(total > 1000, "{total}");
}
