//! A reference column declared with another type than the key it references (#670): SQLite
//! allows it, and a pattern must read the same rows and the key's type as a join does.

use humemdb::{Database, Value};

fn graph() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(a TEXT NOT NULL REFERENCES person(id), b TEXT NOT NULL REFERENCES person(id), w INTEGER, PRIMARY KEY (a, b));
         INSERT INTO person VALUES (1, 'a'), (2, 'b'), (3, 'c');
         INSERT INTO knows VALUES ('1', '2', 1), ('2', '3', 1);",
    )
    .unwrap();
    db
}

fn ids(db: &Database, q: &str) -> Vec<Vec<i64>> {
    db.cypher(q, &[])
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
        .into_iter()
        .map(|r| {
            r.into_iter()
                .map(|v| match v {
                    Value::Integer(i) => i,
                    other => panic!("{q}: the key is an integer, got {other:?}"),
                })
                .collect()
        })
        .collect()
}

#[test]
fn a_length_of_zero_and_a_filter_on_the_start_keep_their_rows() {
    let db = graph();
    let q = "MATCH (a:person {id: 1})-[:knows*0..2]->(b:person) RETURN b.id ORDER BY b.id";
    assert_eq!(ids(&db, q), vec![vec![1], vec![2], vec![3]]);
    let q = "MATCH (a:person)-[:knows*0..2]->(b:person) WHERE a.id < 5 RETURN a.id, b.id ORDER BY a.id, b.id";
    assert_eq!(
        ids(&db, q),
        vec![
            vec![1, 1],
            vec![1, 2],
            vec![1, 3],
            vec![2, 2],
            vec![2, 3],
            vec![3, 3]
        ]
    );
}

#[test]
fn the_ends_have_the_type_of_their_key() {
    let db = graph();
    let q = "MATCH (a:person {id: 1})-[:knows*1..2]->(b:person) RETURN b.id ORDER BY b.id";
    assert_eq!(ids(&db, q), vec![vec![2], vec![3]]);
    let q = "MATCH (a:person)-[:knows]->(b:person) RETURN a.id, b.id ORDER BY a.id";
    assert_eq!(ids(&db, q), vec![vec![1, 2], vec![2, 3]]);
}
