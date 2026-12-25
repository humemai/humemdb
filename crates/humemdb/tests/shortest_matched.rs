//! `shortestPath()` between two nodes that an earlier clause matched (#939).

use humemdb::{Database, Value};

/// Two ways from 1 to 4 (the shorter by `LIKES`), a cycle back to 1, and 9 that nothing reaches.
fn graph() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY (id));
         CREATE REL TABLE KNOWS(FROM Person TO Person);
         CREATE REL TABLE LIKES(FROM Person TO Person);
         INSERT INTO Person(id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (9, 'z');
         INSERT INTO KNOWS(src, dst) VALUES (1, 2), (2, 3), (3, 4), (4, 1), (2, 1);
         INSERT INTO LIKES(src, dst) VALUES (1, 3);",
    )
    .unwrap();
    db
}

fn rows(db: &Database, q: &str) -> Vec<Vec<Value>> {
    db.cypher(q, &[])
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
}

/// The length, or -1, from `a` to `b` by the pattern `rel`.
fn length(db: &Database, a: i64, b: i64, rel: &str) -> i64 {
    let q = format!(
        "MATCH (a:Person {{id: {a}}}), (b:Person {{id: {b}}}) \
         OPTIONAL MATCH p = shortestPath((a){rel}(b)) \
         RETURN CASE WHEN p IS NULL THEN -1 ELSE length(p) END"
    );
    match rows(db, &q).as_slice() {
        [row] => match row.as_slice() {
            [Value::Integer(n)] => *n,
            other => panic!("{q}: {other:?}"),
        },
        other => panic!("{q}: {other:?}"),
    }
}

#[test]
fn matched_ends_give_the_least_length() {
    let db = graph();
    for (a, b, rel, want) in [
        (1, 4, "-[:KNOWS*]->", 3),
        (1, 4, "-[:KNOWS*]-", 1),
        (4, 1, "<-[:KNOWS*]-", 3),
        (1, 4, "-[:KNOWS|LIKES*]->", 2),
        (1, 4, "-[:KNOWS*..2]->", -1),
        (1, 4, "-[:KNOWS*..3]->", 3),
        (1, 4, "-[:KNOWS*..1000]->", 3),
        (1, 2, "-[:KNOWS]->", 1),
        (1, 9, "-[:KNOWS*]-", -1),
        (9, 1, "-[:KNOWS*]->", -1),
        (1, 1, "-[:KNOWS*0..]->", 0),
    ] {
        assert_eq!(length(&db, a, b, rel), want, "{a} {rel} {b}");
    }
}

#[test]
fn one_search_for_each_row() {
    let db = graph();
    let q = "MATCH (a:Person {id: 1}), (b:Person) WHERE b.id <> 1 \
             MATCH p = shortestPath((a)-[:KNOWS*]->(b)) RETURN b.id, length(p) ORDER BY b.id";
    let int = Value::Integer;
    assert_eq!(
        rows(&db, q),
        vec![
            vec![int(2), int(1)],
            vec![int(3), int(2)],
            vec![int(4), int(3)]
        ]
    );
    // a WHERE of the OPTIONAL MATCH that is false gives a null path and keeps the row
    let q = "MATCH (a:Person {id: 1}), (b:Person) WHERE b.id IN [2, 3] \
             OPTIONAL MATCH p = shortestPath((a)-[:KNOWS*]->(b)) WHERE b.id = 3 \
             RETURN b.id, coalesce(length(p), -1) ORDER BY b.id";
    assert_eq!(
        rows(&db, q),
        vec![vec![int(2), int(-1)], vec![int(3), int(2)]]
    );
    // through WITH, and an end that an OPTIONAL MATCH left null
    let q = "MATCH (x:Person {id: 1}) OPTIONAL MATCH (y:Person {id: 77}) WITH x AS a, y AS b \
             OPTIONAL MATCH p = shortestPath((a)-[:KNOWS*]->(b)) RETURN length(p)";
    assert_eq!(rows(&db, q), vec![vec![Value::Null]]);
}

#[test]
fn the_same_node_twice_raises() {
    let db = graph();
    let q = "MATCH (a:Person {id: 1}), (b:Person {id: 1}) \
             OPTIONAL MATCH p = shortestPath((a)-[:KNOWS*]-(b)) RETURN length(p)";
    let e = db.cypher(q, &[]).expect_err(q).to_string();
    assert!(e.contains("start and end nodes are the same"), "{e}");
}

#[test]
fn keys_of_two_columns() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE place(x INTEGER NOT NULL, y TEXT NOT NULL, PRIMARY KEY (x, y));
         CREATE TABLE road(x1 INTEGER NOT NULL, y1 TEXT NOT NULL, x2 INTEGER NOT NULL, y2 TEXT NOT NULL,
             PRIMARY KEY (x1, y1, x2, y2),
             FOREIGN KEY (x1, y1) REFERENCES place(x, y), FOREIGN KEY (x2, y2) REFERENCES place(x, y));
         INSERT INTO place VALUES (1, 'a'), (1, 'b'), (2, 'a');
         INSERT INTO road VALUES (1, 'a', 1, 'b'), (1, 'b', 2, 'a');",
    )
    .unwrap();
    let q = "MATCH (a:place {x: 1, y: 'a'}), (b:place {x: 2, y: 'a'}) \
             MATCH p = shortestPath((a)-[:road*]->(b)) RETURN length(p)";
    assert_eq!(rows(&db, q), vec![vec![Value::Integer(2)]]);
}

#[test]
fn equal_keys_in_two_tables_are_two_nodes() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE Person(id INT64, PRIMARY KEY (id));
         CREATE NODE TABLE Company(id INT64, PRIMARY KEY (id));
         CREATE REL TABLE AT(FROM Person TO Company);
         INSERT INTO Person(id) VALUES (1);
         INSERT INTO Company(id) VALUES (1);
         INSERT INTO AT(src, dst) VALUES (1, 1);",
    )
    .unwrap();
    // each end may be on either table, so there is one search for each pair of tables
    let q = "MATCH (a)-[:AT]-(b) MATCH p = shortestPath((a)-[:AT*]-(b)) RETURN length(p)";
    let one = vec![Value::Integer(1)];
    assert_eq!(rows(&db, q), vec![one.clone(), one]);
}

#[test]
fn the_same_node_raises_with_no_relationship_into_its_table() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE Person(id INT64, PRIMARY KEY (id));
         CREATE NODE TABLE City(id INT64, PRIMARY KEY (id));
         CREATE REL TABLE LIVES_IN(FROM Person TO City);
         INSERT INTO Person(id) VALUES (1);",
    )
    .unwrap();
    let q = "MATCH (a:Person {id: 1}), (b:Person {id: 1}) \
             MATCH p = shortestPath((a)-[:LIVES_IN*]->(b)) RETURN length(p)";
    let e = db.cypher(q, &[]).expect_err(q).to_string();
    assert!(e.contains("start and end nodes are the same"), "{e}");
}

#[test]
fn only_the_end_filtered_searches_from_the_end() {
    let db = graph();
    let int = Value::Integer;
    let want = vec![
        vec![int(1), int(3)],
        vec![int(2), int(2)],
        vec![int(3), int(1)],
    ];
    for q in [
        "MATCH p = shortestPath((a:Person)-[:KNOWS*]->(b:Person {id: 4})) WHERE a.id <> 4 RETURN a.id, length(p) ORDER BY a.id",
        "MATCH p = (a:Person)-[:KNOWS*]->(b:Person {id: 4}) WHERE a.id <> 4 RETURN a.id, min(length(p)) ORDER BY a.id",
    ] {
        assert_eq!(rows(&db, q), want, "{q}");
    }
}

#[test]
fn what_is_still_refused() {
    let db = graph();
    for q in [
        // one end from an earlier clause, one new
        "MATCH (a:Person {id: 1}) MATCH p = shortestPath((a)-[:KNOWS*]->(b:Person {id: 4})) RETURN length(p)",
        // both matched in the same clause as the path
        "MATCH (a:Person {id: 1}), (b:Person {id: 4}), p = shortestPath((a)-[:KNOWS*]->(b)) RETURN length(p)",
        "MATCH (a:Person {id: 1}), (b:Person {id: 4}) MATCH p = shortestPath((a)-[:KNOWS*]->(b)) WHERE length(p) > 3 RETURN length(p)",
    ] {
        let e = db.cypher(q, &[]).expect_err(q).to_string();
        assert!(e.contains("read.shortest_path"), "{q}: {e}");
    }
}

#[test]
fn without_an_upper_bound_inside_the_pattern_and_as_the_least_length() {
    let db = graph();
    let one = vec![vec![Value::Integer(3)]];
    let q =
        "MATCH p = shortestPath((a:Person {id: 1})-[:KNOWS*]->(b:Person {id: 4})) RETURN length(p)";
    assert_eq!(rows(&db, q), one);
    let q = "MATCH p = (a:Person {id: 1})-[:KNOWS*]->(b:Person {id: 4}) RETURN min(length(p))";
    assert_eq!(rows(&db, q), one);
    // back to the start, round the shortest cycle
    let q = "MATCH p = (a:Person {id: 1})-[:KNOWS*]->(b:Person {id: 1}) RETURN min(length(p))";
    assert_eq!(rows(&db, q), vec![vec![Value::Integer(2)]]);
}
