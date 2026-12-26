//! The STRICT rebuild of docs/cypher.md ("Upgrading from 0.2.0", #594) in one caller transaction:
//! the drops, the rebuild, and the recreation run through `db.transaction`, and an error at the
//! end rolls all of it back.

use humemdb::{Database, Error, Value};

const INDEX: &str = "CREATE VECTOR INDEX note_embedding IF NOT EXISTS FOR (n:note) ON n.embedding \
    OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";
const CONSTRAINT: &str = "CREATE CONSTRAINT note_text_cat IF NOT EXISTS FOR (n:note) \
    REQUIRE (n.body, n.category) IS UNIQUE";
const RANGE: &str = "CREATE INDEX note_category_idx IF NOT EXISTS FOR (n:note) ON (n.category)";
/// The recipe's snapshot of the user's own indexes and triggers: nothing HumemDB registered.
const OWN: &str = "SELECT sql FROM sqlite_schema WHERE tbl_name = 'note' AND type IN ('index', 'trigger') \
    AND sql IS NOT NULL AND name NOT LIKE 'humemdb%' \
    AND NOT ((type, name) IN (SELECT type, object FROM humemdb_objects))";
const FULLTEXT: &str = "CREATE FULLTEXT INDEX note_ft IF NOT EXISTS FOR (n:note) ON EACH [n.body]";
const WORDS: &str = "CALL db.index.fulltext.queryNodes('note_ft', 'banana') YIELD node, score \
    RETURN node.id AS id";
const SEARCH: &str = "CALL db.index.vector.queryNodes('note_embedding', 3, [1.0, 0.0, 0.0]) \
    YIELD node, score RETURN node.id AS id ORDER BY score DESC, id";

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE note (id INTEGER PRIMARY KEY, text TEXT, category TEXT, embedding BLOB) STRICT;
         CREATE TABLE other (id INTEGER PRIMARY KEY, label TEXT);
         CREATE TABLE log (id INTEGER);
         CREATE PROPERTY GRAPH g VERTEX TABLES (note PROPERTIES (id, text AS body, category, embedding) LABEL note, other LABEL other);",
    )
    .unwrap();
    db.cypher(INDEX, &[]).unwrap();
    db.cypher(
        "CREATE (:note {id: 1, body: 'apple', category: 'x', embedding: [1.0, 0.0, 0.0]})",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE (:note {id: 2, body: 'banana', category: 'x', embedding: [0.0, 1.0, 0.0]})",
        &[],
    )
    .unwrap();
    db.cypher(CONSTRAINT, &[]).unwrap();
    db.cypher(RANGE, &[]).unwrap();
    db.cypher(FULLTEXT, &[]).unwrap();
    db.execute("CREATE INDEX note_mine ON note(category, id)", &[])
        .unwrap();
    // a HumemDB index on another table, and a user trigger on `note` with the same name:
    // SQLite keeps index and trigger names apart, so the snapshot must match on the type too
    db.cypher(
        "CREATE INDEX other_label IF NOT EXISTS FOR (n:other) ON (n.label)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE TRIGGER other_label AFTER INSERT ON note BEGIN INSERT INTO log VALUES (new.id); END",
        &[],
    )
    .unwrap();
    db
}

/// Everything the recipe touches, as values: the catalog rows, the schema, and the data.
fn state(db: &Database) -> Vec<Vec<Vec<Value>>> {
    [
        "SELECT name, kind, tbl, entity, columns, object FROM humemdb_objects WHERE tbl = 'note' ORDER BY name, kind, columns",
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
    // the inventory is the first step, after the writer is held (`BEGIN IMMEDIATE`) and before
    // any drop, so no other connection can add a trigger between the reads and the rebuild; the
    // backing indexes of HumemDB's own objects are still in `sqlite_schema` and must not be in
    // the snapshot
    let catalog = tx
        .query(
            "SELECT DISTINCT name, kind FROM humemdb_objects WHERE tbl = 'note' ORDER BY name",
            &[],
        )?
        .to_values();
    assert_eq!(catalog.len(), 4, "{catalog:?}");
    let all = tx
        .query("SELECT count(*) FROM sqlite_schema WHERE tbl_name = 'note' AND type = 'index' AND sql IS NOT NULL AND name NOT LIKE 'humemdb%'", &[])?
        .to_values();
    // the old filter alone would keep the constraint's and the range index's backing indexes
    assert_eq!(all, vec![vec![Value::from(3)]]);
    let own = tx.query(OWN, &[])?.to_values();
    assert_eq!(own.len(), 2, "{own:?}");
    tx.cypher("DROP INDEX note_embedding", &[])?;
    tx.cypher("DROP CONSTRAINT note_text_cat", &[])?;
    tx.cypher("DROP INDEX note_category_idx", &[])?;
    tx.cypher("DROP INDEX note_ft", &[])?;
    tx.execute_batch(
        "CREATE TABLE note_new (id INTEGER PRIMARY KEY, text TEXT, category TEXT, embedding BLOB) STRICT;
         INSERT INTO note_new SELECT id, text, category, CASE WHEN typeof(embedding) = 'text' THEN vector_from_json(embedding) ELSE embedding END FROM note;
         DROP TABLE note;
         ALTER TABLE note_new RENAME TO note;",
    )?;
    for row in &own {
        let Value::Text(sql) = &row[0] else {
            unreachable!()
        };
        tx.execute(sql, &[])?;
    }
    tx.cypher(INDEX, &[])?;
    tx.cypher(CONSTRAINT, &[])?;
    tx.cypher(RANGE, &[])?;
    tx.cypher(FULLTEXT, &[])?;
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
    assert_eq!(
        db.cypher(WORDS, &[]).unwrap().to_values(),
        vec![vec![Value::from(2)]]
    );
    // the user's trigger is back and fires
    db.execute(
        "INSERT INTO note (id, text, category) VALUES (9, 'cherry', 'z')",
        &[],
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT id FROM log", &[]).unwrap().to_values(),
        vec![vec![Value::from(9)]]
    );
    // the constraint holds: ('a', 'x') is taken, ('a', 'y') is new
    assert!(
        db.cypher(
            "CREATE (:note {id: 3, body: 'apple', category: 'x', embedding: [0.0, 0.0, 1.0]})",
            &[]
        )
        .is_err()
    );
    db.cypher(
        "CREATE (:note {id: 3, body: 'apple', category: 'y', embedding: [0.0, 0.0, 1.0]})",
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
    assert_eq!(
        db.cypher(WORDS, &[]).unwrap().to_values(),
        vec![vec![Value::from(2)]]
    );
    assert!(
        db.cypher(
            "CREATE (:note {id: 3, body: 'apple', category: 'x', embedding: [0.0, 0.0, 1.0]})",
            &[]
        )
        .is_err()
    );
}
