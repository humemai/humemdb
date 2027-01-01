//! A write after a later pattern that starts from the earlier rows (#1037): the read of the write
//! holds the table of earlier rows inside the statement that keeps its rows.

use humemdb::{Database, Value};

#[test]
fn a_write_sets_what_the_restricted_pattern_matched() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, seen INTEGER);
         CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), PRIMARY KEY(src, dst));
         INSERT INTO person(id) VALUES (1), (2), (3), (4), (5);
         INSERT INTO knows VALUES (1, 2), (2, 3), (2, 4), (5, 4);",
    )
    .unwrap();
    db.execute_batch("CREATE INDEX knows_dst_src ON knows(dst, src)")
        .unwrap();
    let query = "MATCH (a:person {id: $id}) OPTIONAL MATCH (a)-[:knows]->(b)-[:knows]->(c) SET c.seen = a.id RETURN c.id AS c ORDER BY c";
    let id: &[(&str, Value)] = &[("id", 1.into())];
    let sql = db.explain(query, id).unwrap().steps;
    assert!(sql.iter().any(|s| {
        s.sql
            .as_deref()
            .is_some_and(|s| s.contains("humemdb_rows1"))
    }),);
    let rows = db.cypher(query, id).unwrap().to_values();
    assert_eq!(rows, vec![vec![Value::from(3)], vec![Value::from(4)]]);
    let seen = db
        .query("SELECT id FROM person WHERE seen = 1 ORDER BY id", &[])
        .unwrap()
        .to_values();
    assert_eq!(seen, rows);
}

/// The table of earlier rows holds every column that is read later, and SQLite takes 2000 at most:
/// past that the pattern is read as it was.
#[test]
fn a_chain_over_wide_tables_still_runs() {
    let db = Database::open_in_memory().unwrap();
    let columns: Vec<String> = (0..350).map(|i| format!("c{i} INTEGER")).collect();
    db.execute_batch(&format!(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, {});
         CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), PRIMARY KEY(src, dst));
         INSERT INTO person(id) VALUES (1), (2), (3);
         INSERT INTO knows VALUES (1, 2), (2, 3), (3, 1);",
        columns.join(", ")
    ))
    .unwrap();
    db.execute_batch("CREATE INDEX knows_dst_src ON knows(dst, src)")
        .unwrap();
    let mut query = "MATCH (n0:person {id: 1})".to_owned();
    for i in 0..7 {
        query += &format!(" OPTIONAL MATCH (n{i})-[:knows]->(n{}:person)", i + 1);
    }
    query += " RETURN [n0, n1, n2, n3, n4, n5, n6, n7] AS l";
    let rows = db.cypher(&query, &[]).unwrap().to_values();
    assert_eq!(rows.len(), 1);
}
