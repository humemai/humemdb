//! `Database::explain` (#44, #48): what a Cypher statement would do, without running it.

use humemdb::{Database, Error, Value};

fn database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE town(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE shop(id INTEGER PRIMARY KEY, name TEXT, town_id INTEGER REFERENCES town(id));
         CREATE TABLE log(town INTEGER REFERENCES town(id) ON DELETE CASCADE);
         INSERT INTO town VALUES (1, 'Delft'), (2, 'Leiden');
         INSERT INTO log VALUES (2)",
    )
    .unwrap();
    db
}

fn count(db: &Database, table: &str) -> Value {
    db.query(&format!("SELECT count(*) FROM {table}"), &[])
        .unwrap()
        .to_values()[0][0]
        .clone()
}

#[test]
fn a_read_shows_its_sql_columns_and_parameters() {
    let db = database();
    let found = db
        .explain(
            "MATCH (t:town) WHERE t.id = $id RETURN t.name AS name",
            &[("id", Value::Integer(1))],
        )
        .unwrap();
    assert_eq!(found.access, "read");
    assert_eq!(found.parameters, ["id"]);
    assert_eq!(found.columns.len(), 1);
    assert_eq!(found.columns[0].0, "name");
    let query = found.steps.iter().find(|s| s.kind == "query").unwrap();
    assert!(query.sql.as_deref().unwrap().contains("town"), "{query:?}");
    assert_eq!(query.parameters, ["id"]);
    // the value of the parameter did not reach the SQL
    assert!(!query.sql.as_deref().unwrap().contains("Delft"));
}

#[test]
fn a_write_is_described_and_nothing_is_written() {
    let db = database();
    let found = db
        .explain(
            "CREATE (t:town {name: $name}) RETURN t.id AS id",
            &[("name", Value::from("Gouda"))],
        )
        .unwrap();
    assert_eq!(found.access, "write");
    let create = found.steps.iter().find(|s| s.kind == "create").unwrap();
    assert_eq!(create.tables, ["town"]);
    assert_eq!(count(&db, "town"), Value::Integer(2));
}

#[test]
fn a_delete_names_the_actions_on_tables_outside_the_graph() {
    let db = database();
    let found = db
        .explain(
            "MATCH (t:town {id: $id}) DELETE t",
            &[("id", Value::Integer(2))],
        )
        .unwrap();
    assert_eq!(found.access, "write");
    // one delete step for the relationships (none here) and one for the nodes
    let deleted: Vec<&str> = found
        .steps
        .iter()
        .filter(|s| s.kind == "delete")
        .flat_map(|s| s.tables.iter().map(String::as_str))
        .collect();
    assert_eq!(deleted, ["town"]);
    assert!(
        found
            .notices
            .iter()
            .any(|n| n.contains("log") && n.contains("ON DELETE CASCADE")),
        "{:?}",
        found.notices
    );
    // nothing ran: the town and the row of the log that the action would take are still there
    assert_eq!(count(&db, "town"), Value::Integer(2));
    assert_eq!(count(&db, "log"), Value::Integer(1));
    // the notices of the result are the ones that explain named
    let done = db.cypher("MATCH (t:town {id: 2}) DELETE t", &[]).unwrap();
    assert!(
        done.notices.iter().any(|n| found.notices.contains(n)),
        "{:?}",
        done.notices
    );
}

#[test]
fn a_name_the_mapping_lacks_is_a_notice_and_a_refusal_is_the_error_of_cypher() {
    let db = database();
    let found = db.explain("MATCH (x:Nope) RETURN x", &[]).unwrap();
    assert!(
        found.notices.iter().any(|n| n.contains("Nope")),
        "{found:?}"
    );
    let refused = db.explain("CALL db.labels() YIELD label RETURN label", &[]);
    assert!(
        matches!(refused, Err(Error::Cypher(_) | Error::Refused { .. })),
        "{refused:?}"
    );
}

#[test]
fn explain_runs_in_a_block_and_sees_what_the_block_wrote() {
    let db = database();
    db.transaction(|tx| {
        tx.execute_batch("CREATE TABLE sight(id INTEGER PRIMARY KEY, what TEXT)")?;
        let found = tx.explain("MATCH (s:sight) RETURN s.what AS what", &[])?;
        assert_eq!(found.access, "read");
        // the fixture's own tables lack traversal indexes (#510), which explain names; the
        // statement itself has nothing to say about the table of the block
        assert!(
            found.notices.iter().all(|n| !n.contains("sight")),
            "{:?}",
            found.notices
        );
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_full_text_search_names_each_index_and_its_tokenizer() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE note(id INTEGER PRIMARY KEY, text TEXT);
         INSERT INTO note VALUES (1, 'running')",
    )
    .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX notes_text IF NOT EXISTS FOR (n:note) ON EACH [n.text]",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX notes_cjk IF NOT EXISTS FOR (n:note) ON EACH [n.text] OPTIONS {indexConfig: {`fulltext.analyzer`: 'cjk'}}",
        &[],
    )
    .unwrap();
    let searches = |index: &str| {
        db.explain(
            &format!(
                "CALL db.index.fulltext.queryNodes('{index}', 'run') YIELD node RETURN node.id AS id"
            ),
            &[],
        )
        .unwrap()
        .searches
    };
    assert_eq!(
        searches("notes_text"),
        ["fulltext index notes_text (tokenizer porter unicode61)"]
    );
    assert_eq!(
        searches("notes_cjk"),
        ["fulltext index notes_cjk (tokenizer trigram)"]
    );
    // a statement with no search says nothing of it
    let plain = db.explain("MATCH (n:note) RETURN n.id AS id", &[]).unwrap();
    assert!(plain.searches.is_empty());
}
