//! A relationship type that is the label of a node table, and a label that is the type of a relationship, match nothing
//! as in Neo4j, and the notice of the result says why and what to run (#797). The answers are the same as without it.

use humemdb::{Database, Value};

const TABLES: &str = "
CREATE TABLE item(id INTEGER PRIMARY KEY, k INTEGER);
CREATE TABLE link(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES item(id), dst INTEGER NOT NULL REFERENCES item(id));
INSERT INTO item VALUES (1, 1), (2, 2);
INSERT INTO link(src, dst) VALUES (1, 2);
";

const QUERY: &str = "MATCH (a:item)-[:link]->(b:item) RETURN a.k AS a, b.k AS b";

fn database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(TABLES).unwrap();
    db
}

/// The notices of the result that talk about `word`, leaving the one about traversal indexes out.
fn about(rows: &humemdb::Rows, word: &str) -> Vec<String> {
    rows.notices
        .iter()
        .filter(|n| n.starts_with(word))
        .cloned()
        .collect()
}

#[test]
fn a_node_table_written_as_a_relationship_type_says_so_and_names_the_statement_that_fixes_it() {
    let db = database();
    let rows = db.cypher(QUERY, &[]).unwrap();
    // the answer is what it was: nothing
    assert!(rows.to_values().is_empty());
    // one notice names the node table and the statement
    let told = about(&rows, "the relationship type link");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    assert!(
        told[0].contains("label of the node table link"),
        "{}",
        told[0]
    );
    let at = told[0].find("CREATE PROPERTY GRAPH").expect(&told[0]);
    let statement = &told[0][at..];
    assert_eq!(
        statement,
        "CREATE PROPERTY GRAPH g VERTEX TABLES (item) EDGE TABLES (link SOURCE KEY (src) REFERENCES item (id) DESTINATION KEY (dst) REFERENCES item (id))"
    );
    // the statement in the notice makes the query return the row
    db.execute_batch(statement).unwrap();
    let rows = db.cypher(QUERY, &[]).unwrap();
    assert_eq!(
        rows.to_values(),
        vec![vec![Value::Integer(1), Value::Integer(2)]]
    );
    assert!(about(&rows, "the relationship type").is_empty());
}

#[test]
fn a_type_that_names_nothing_still_returns_nothing_with_the_old_notice() {
    let db = database();
    let rows = db
        .cypher("MATCH (a:item)-[:nothing]->(b:item) RETURN a.k AS a", &[])
        .unwrap();
    assert!(rows.to_values().is_empty());
    assert_eq!(
        about(&rows, "the relationship type nothing"),
        vec!["the relationship type nothing is not in the mapping".to_owned()]
    );
}

#[test]
fn a_node_table_without_two_foreign_keys_gets_the_notice_without_a_statement() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE item(id INTEGER PRIMARY KEY, k INTEGER);
         CREATE TABLE note(id INTEGER PRIMARY KEY, item_id INTEGER REFERENCES item(id), text TEXT);",
    )
    .unwrap();
    let rows = db
        .cypher("MATCH (a:item)-[:note]->(b:item) RETURN a.k AS a", &[])
        .unwrap();
    let told = about(&rows, "the relationship type note");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    assert!(
        told[0].contains("label of the node table note"),
        "{}",
        told[0]
    );
    assert!(!told[0].contains("SOURCE KEY"), "{}", told[0]);
}

#[test]
fn a_relationship_type_written_as_a_label_says_so() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE item(id INTEGER PRIMARY KEY, k INTEGER);
         CREATE TABLE link(src INTEGER NOT NULL REFERENCES item(id), dst INTEGER NOT NULL REFERENCES item(id), PRIMARY KEY (src, dst));
         INSERT INTO item VALUES (1, 1), (2, 2);
         INSERT INTO link VALUES (1, 2);",
    )
    .unwrap();
    // the relationship works as a type
    let rows = db.cypher(QUERY, &[]).unwrap();
    assert_eq!(rows.to_values().len(), 1);
    // and as a label it matches nothing, with the reason
    let rows = db.cypher("MATCH (l:link) RETURN l.src AS s", &[]).unwrap();
    assert!(rows.to_values().is_empty());
    let told = about(&rows, "the label link");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    assert!(told[0].contains("relationship type"), "{}", told[0]);
}

#[test]
fn a_reference_to_a_unique_column_keeps_the_column_and_the_statement_still_works() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE item(id INTEGER PRIMARY KEY, code INTEGER NOT NULL UNIQUE, k INTEGER);
         CREATE TABLE link(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES item(code), dst INTEGER NOT NULL REFERENCES item(code));
         INSERT INTO item VALUES (1, 101, 1), (2, 202, 2);
         INSERT INTO link(src, dst) VALUES (101, 202);",
    )
    .unwrap();
    let rows = db.cypher(QUERY, &[]).unwrap();
    let told = about(&rows, "the relationship type link");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    let statement = &told[0][told[0].find("CREATE PROPERTY GRAPH").expect(&told[0])..];
    assert!(statement.contains("REFERENCES item (code)"), "{statement}");
    db.execute_batch(statement).unwrap();
    assert_eq!(
        db.cypher(QUERY, &[]).unwrap().to_values(),
        vec![vec![Value::Integer(1), Value::Integer(2)]]
    );
}

#[test]
fn with_a_graph_stored_the_notice_has_no_statement_that_would_be_refused() {
    let db = database();
    db.execute_batch("CREATE PROPERTY GRAPH g0 VERTEX TABLES (item)")
        .unwrap();
    let rows = db.cypher(QUERY, &[]).unwrap();
    let told = about(&rows, "the relationship type link");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    assert!(
        told[0].contains("label of the node table link"),
        "{}",
        told[0]
    );
    assert!(!told[0].contains("SOURCE KEY"), "{}", told[0]);
}
