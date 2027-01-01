//! A database file that holds a graph stored by HumemDB 0.11.0 or earlier (#1333). The tables
//! would give other labels and relationships without it, so the graph is refused by name rather
//! than read differently.

use humemdb::{Database, Error};

/// The row that 0.11.0 wrote for a stored graph that gave the table `person` the label `Human`.
const STORED: &str = "INSERT INTO humemdb_objects \
    (name, kind, entity, tbl, columns, type, object, sql) \
    VALUES ('g', 'PROPERTY GRAPH', '', '', '[]', 'graph', 'g', \
    'CREATE PROPERTY GRAPH g VERTEX TABLES (person KEY (id) LABEL Human PROPERTIES (id, name))')";

#[test]
fn a_file_with_a_stored_graph_is_not_opened() {
    let path = std::env::temp_dir().join(format!("humemdb-stored-graph-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch("CREATE NODE TABLE city (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.execute(STORED, &[]).unwrap();
    drop(db);

    let error = Database::open(&path).err().unwrap();
    assert!(matches!(error, Error::Open(_)), "{error:?}");
    let text = error.to_string();
    for part in [
        "holds the stored graph g",
        "HumemDB 0.11.0",
        "DROP PROPERTY GRAPH \"g\"",
    ] {
        assert!(text.contains(part), "{part} not in: {text}");
    }
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn a_stored_graph_that_appears_while_the_file_is_open_is_refused() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE NODE TABLE city (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.cypher("MATCH (c:city) RETURN c.id", &[]).unwrap();
    db.execute(STORED, &[]).unwrap();
    // 0.11.0 moves the schema version when it stores a graph
    db.execute_batch("CREATE TABLE person (id INTEGER PRIMARY KEY)")
        .unwrap();
    for query in ["MATCH (c:city) RETURN c.id", "DROP TABLE city"] {
        let text = db.cypher(query, &[]).unwrap_err().to_string();
        assert!(text.contains("holds the stored graph g"), "{query}: {text}");
    }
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
