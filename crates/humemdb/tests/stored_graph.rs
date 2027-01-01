//! A database file that holds a graph stored by HumemDB 0.11.0 or earlier (#1333). The tables
//! would give other labels and relationships without it, so the graph is refused by name rather
//! than read differently.

use humemdb::{Database, Error, Value};

/// The row that 0.11.0 wrote for a stored graph that gave the table `person` the label `Human`.
const STORED: &str = "INSERT INTO humemdb_objects \
    (name, kind, entity, tbl, columns, type, object, sql) \
    VALUES ('g', 'PROPERTY GRAPH', '', '', '[]', 'graph', 'g', \
    'CREATE PROPERTY GRAPH g VERTEX TABLES (person KEY (id) LABEL Human PROPERTIES (id, name))')";

const REMOVE: &str = "DELETE FROM humemdb_objects WHERE kind = 'PROPERTY GRAPH'";

fn refused<T: std::fmt::Debug>(result: Result<T, Error>) {
    let text = result.unwrap_err().to_string();
    for part in ["holds the stored graph g", "HumemDB 0.11.0", REMOVE] {
        assert!(text.contains(part), "{part} not in: {text}");
    }
}

#[test]
fn a_stored_graph_is_an_error_and_is_never_read_as_the_tables() {
    let path = std::env::temp_dir().join(format!("humemdb-stored-graph-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch("CREATE NODE TABLE city (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.execute_batch(
        "CREATE TABLE person (id INTEGER PRIMARY KEY, name TEXT);
         INSERT INTO person VALUES (1, 'ada')",
    )
    .unwrap();
    db.execute(STORED, &[]).unwrap();
    drop(db);

    let db = Database::open(&path).unwrap();
    // SQL reads the tables as before
    let rows = db.query("SELECT name FROM person", &[]).unwrap();
    assert_eq!(rows.to_values(), [[Value::from("ada")]]);
    for query in [
        "MATCH (p:person) RETURN p.name",
        "MATCH (p:Human) RETURN p.name",
        "CREATE (:person {name: 'bea'})",
    ] {
        refused(db.cypher(query, &[]));
        refused(db.explain(query, &[]));
    }
    refused(db.transaction(|tx| tx.cypher("MATCH (n) RETURN n", &[])));

    // the statement that the error names removes the graph, and the tables are read by their keys
    assert_eq!(db.execute(REMOVE, &[]).unwrap(), 1);
    let rows = db.cypher("MATCH (p:person) RETURN p.name", &[]).unwrap();
    assert_eq!(rows.to_values(), [[Value::from("ada")]]);
    drop(db);
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn the_statements_of_a_stored_graph_are_not_statements() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE person (id INTEGER PRIMARY KEY)")
        .unwrap();
    for sql in [
        "CREATE PROPERTY GRAPH g VERTEX TABLES (person)",
        "CREATE OR REPLACE PROPERTY GRAPH g VERTEX TABLES (person)",
        "DROP PROPERTY GRAPH g",
    ] {
        for result in [
            db.execute(sql, &[]).map(drop),
            db.execute_batch(sql),
            db.query(sql, &[]).map(drop),
        ] {
            let text = result.unwrap_err().to_string();
            assert!(text.contains("syntax error"), "{sql}: {text}");
        }
    }
}
