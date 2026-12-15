//! The STRICT rebuild of docs/cypher.md ("Upgrading from 0.2.0", #594) in one caller transaction:
//! the drops, the rebuild, and the recreation run through `db.transaction`, and an error at the
//! end rolls all of it back.

use humemdb::{Database, Error, Value};

const INDEX: &str = "CREATE VECTOR INDEX note_embedding IF NOT EXISTS FOR (n:note) ON n.embedding \
    OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";
const CONSTRAINT: &str = "CREATE CONSTRAINT note_body_category IF NOT EXISTS FOR (n:note) \
    REQUIRE (n.body, n.category) IS UNIQUE";
const SEARCH: &str = "CALL db.index.vector.queryNodes('note_embedding', 3, [1.0, 0.0, 0.0]) \
    YIELD node, score RETURN node.id AS id ORDER BY score DESC, id";

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE note (id INTEGER PRIMARY KEY, text TEXT, category TEXT, embedding BLOB) STRICT;
         CREATE PROPERTY GRAPH g VERTEX TABLES (note PROPERTIES (id, text AS body, category, embedding) LABEL note);",
    )
    .unwrap();
    db.cypher(INDEX, &[]).unwrap();
    db.cypher(
        "CREATE (:note {id: 1, body: 'a', category: 'x', embedding: [1.0, 0.0, 0.0]})",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE (:note {id: 2, body: 'b', category: 'x', embedding: [0.0, 1.0, 0.0]})",
        &[],
    )
    .unwrap();
    db.cypher(CONSTRAINT, &[]).unwrap();
    db
}

/// Everything the recipe touches, as values: the catalog rows, the schema, and the data.
fn state(db: &Database) -> Vec<Vec<Vec<Value>>> {
    [
        "SELECT name, kind, tbl, entity, columns FROM humemdb_objects WHERE tbl = 'note' ORDER BY name, kind, columns",
        "SELECT type, name FROM sqlite_schema WHERE tbl_name LIKE 'note%' ORDER BY type, name",
        "SELECT strict FROM pragma_table_list WHERE name = 'note'",
        "SELECT id, text, category, length(embedding) FROM note ORDER BY id",
    ]
    .iter()
    .map(|q| db.query(q, &[]).unwrap().to_values())
    .collect()
}

/// The recipe: drop, rebuild, make again, all on the transaction.
fn recipe(tx: &humemdb::Transaction<'_>) -> humemdb::Result<()> {
    tx.cypher("DROP INDEX note_embedding", &[])?;
    tx.cypher("DROP CONSTRAINT note_body_category", &[])?;
    tx.execute_batch(
        "CREATE TABLE note_new (id INTEGER PRIMARY KEY, text TEXT, category TEXT, embedding BLOB) STRICT;
         INSERT INTO note_new SELECT id, text, category, CASE WHEN typeof(embedding) = 'text' THEN vec1_from_json(embedding) ELSE embedding END FROM note;
         DROP TABLE note;
         ALTER TABLE note_new RENAME TO note;",
    )?;
    tx.cypher(INDEX, &[])?;
    tx.cypher(CONSTRAINT, &[])?;
    Ok(())
}

#[test]
fn the_recipe_commits_in_one_transaction() {
    let db = db();
    let before = state(&db);
    db.transaction(recipe).unwrap();
    // the same objects, made again, over a rebuilt table
    assert_eq!(state(&db), before);
    let ids = db.cypher(SEARCH, &[]).unwrap().to_values();
    assert_eq!(ids[0], vec![Value::from(1)]);
    // the constraint holds: ('a', 'x') is taken, ('a', 'y') is new
    assert!(
        db.cypher(
            "CREATE (:note {id: 3, body: 'a', category: 'x', embedding: [0.0, 0.0, 1.0]})",
            &[]
        )
        .is_err()
    );
    db.cypher(
        "CREATE (:note {id: 3, body: 'a', category: 'y', embedding: [0.0, 0.0, 1.0]})",
        &[],
    )
    .unwrap();
}

#[test]
fn an_error_at_the_end_rolls_back_the_table_the_indexes_the_constraint_and_the_catalog() {
    let db = db();
    let before = state(&db);
    let err = db
        .transaction(|tx| {
            recipe(tx)?;
            // the rebuilt state is visible inside the transaction
            let rows = tx.query("SELECT count(*) FROM note", &[])?.to_values();
            assert_eq!(rows, vec![vec![Value::from(2)]]);
            // the last step fails
            tx.execute("INSERT INTO note_missing VALUES (1)", &[])?;
            Ok(())
        })
        .unwrap_err();
    assert!(!matches!(err, Error::Misuse(_)), "{err}");
    assert_eq!(state(&db), before);
    // the old table and index still work
    let ids = db.cypher(SEARCH, &[]).unwrap().to_values();
    assert_eq!(ids[0], vec![Value::from(1)]);
    assert!(
        db.cypher(
            "CREATE (:note {id: 3, body: 'a', category: 'x', embedding: [0.0, 0.0, 1.0]})",
            &[]
        )
        .is_err()
    );
}
