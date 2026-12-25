//! `advise` (#901): the index statements it returns run as they are, the plan then uses them, and
//! nothing is created by asking.

use humemdb::{Database, Value};

/// `(action, statement, why)` of each row.
fn advise(db: &Database, statement: &str) -> Vec<(String, String, String)> {
    let rows = db.advise(statement, &[]).unwrap();
    assert_eq!(rows.columns.as_ref(), ["action", "statement", "why"]);
    rows.to_values()
        .into_iter()
        .map(|r| {
            let text = |v: &Value| match v {
                Value::Text(t) => t.clone(),
                other => panic!("not text: {other:?}"),
            };
            (text(&r[0]), text(&r[1]), text(&r[2]))
        })
        .collect()
}

fn statements(db: &Database, statement: &str) -> Vec<String> {
    advise(db, statement).into_iter().map(|r| r.1).collect()
}

fn plan(db: &Database, sql: &str) -> String {
    let values = vec![Value::Null; sql.matches('?').count()];
    let rows = db
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), &values)
        .unwrap();
    format!("{:?}", rows.to_values())
}

fn events() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE event(id INTEGER PRIMARY KEY, kind TEXT, at INTEGER, doc TEXT);
         CREATE TABLE knows(src INTEGER, dst INTEGER);",
    )
    .unwrap();
    db
}

fn schema(db: &Database) -> Vec<Vec<Value>> {
    db.query("SELECT name, sql FROM sqlite_schema ORDER BY name", &[])
        .unwrap()
        .to_values()
}

/// The three rows of the table in the issue.
#[test]
fn a_json_field_with_no_index_with_one_and_written_another_way() {
    let db = events();
    let a = "SELECT id FROM event WHERE json_extract(doc, '$.user') = ?1";
    let b = "SELECT id FROM event WHERE doc ->> '$.user' = ?1";

    let before = schema(&db);
    let found = advise(&db, a);
    assert_eq!(schema(&db), before, "asking made something");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0, "create index");
    assert_eq!(
        found[0].1,
        "CREATE INDEX IF NOT EXISTS event_user ON event (json_extract(doc, '$.user'))"
    );
    db.execute(&found[0].1, &[]).unwrap();
    assert!(plan(&db, a).contains("INDEX event_user (<expr>=?)"));
    assert_eq!(advise(&db, a), []);

    assert!(plan(&db, b).contains("SCAN event"));
    let found = advise(&db, b);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!((found[0].0.as_str(), found[0].1.as_str()), ("rewrite", a));
    assert!(plan(&db, &found[0].1).contains("INDEX event_user"));
}

#[test]
fn a_rewrite_keeps_the_table_name_of_the_statement() {
    let db = events();
    db.execute("CREATE INDEX u ON event((doc ->> '$.user'))", &[])
        .unwrap();
    assert_eq!(
        statements(
            &db,
            "SELECT e.id FROM event AS e WHERE json_extract(e.doc, '$.user') = 'u3'"
        ),
        ["SELECT e.id FROM event AS e WHERE e.doc ->> '$.user' = 'u3'"]
    );
}

#[test]
fn every_suggestion_runs_and_the_plan_then_uses_it() {
    for sql in [
        "SELECT id FROM event WHERE kind = ?",
        "SELECT id FROM event WHERE at > ?",
        "SELECT id FROM event WHERE kind = ? AND at BETWEEN ? AND ?",
        "SELECT doc FROM event WHERE kind = ? ORDER BY at DESC",
        "SELECT id FROM event WHERE lower(kind) = ?",
        "SELECT id FROM event AS e WHERE e.doc ->> '$.kind' IN ('a', 'b')",
        "SELECT e.doc FROM knows k JOIN event e ON e.id = k.dst WHERE k.src = ?",
        "WITH x AS (SELECT id FROM event WHERE kind = 'a') SELECT * FROM x",
        "SELECT id FROM knows WHERE src IN (SELECT id FROM event WHERE kind = ?)",
        "UPDATE event SET at = 0 WHERE kind = ?",
        "DELETE FROM event WHERE at < ?",
    ] {
        let sql = sql.replace("SELECT id FROM knows", "SELECT dst FROM knows");
        let db = events();
        let found = advise(&db, &sql);
        assert!(!found.is_empty(), "{sql}");
        for (action, create, why) in &found {
            assert_eq!(action, "create index", "{sql}: {why}");
            db.execute(create, &[]).unwrap();
            let name = create.split_whitespace().nth(5).unwrap();
            assert!(
                plan(&db, &sql).contains(&format!("INDEX {name}")),
                "{sql}: {create}"
            );
        }
        assert_eq!(statements(&db, &sql), [""; 0], "{sql}");
    }
}

#[test]
fn a_statement_that_is_served_or_that_no_index_helps_gives_none() {
    let db = events();
    db.execute("CREATE INDEX k ON event(kind, at)", &[])
        .unwrap();
    for sql in [
        "SELECT * FROM event",
        "SELECT * FROM event WHERE id = ?",
        "SELECT * FROM event WHERE id = ? AND at = ?",
        "SELECT * FROM event WHERE kind = ?",
        "SELECT * FROM event WHERE kind = ? AND at > ? ORDER BY at",
        "SELECT * FROM event WHERE kind <> ?",
        "SELECT * FROM event WHERE doc LIKE '%x%'",
        "INSERT INTO event(kind) VALUES (?)",
    ] {
        assert_eq!(statements(&db, sql), [""; 0], "{sql}");
    }
    assert!(db.advise("SELECT * FROM nothing", &[]).is_err());
}

#[test]
fn an_index_that_holds_part_of_the_filter_is_said() {
    let db = events();
    db.execute("CREATE INDEX k ON event(kind)", &[]).unwrap();
    let found = advise(&db, "SELECT * FROM event WHERE kind = ? AND at > ?");
    assert_eq!(
        found[0].1,
        "CREATE INDEX IF NOT EXISTS event_kind_at ON event (kind, at)"
    );
}

#[test]
fn cypher_on_declared_tables_and_in_a_transaction() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER REFERENCES person(id), \
         dst INTEGER REFERENCES person(id), since INTEGER);",
    )
    .unwrap();
    let query = "MATCH (p:person {name: $name}) RETURN p.id";
    let found = advise(&db, query);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].1.contains("ON person (name)"), "{found:?}");
    db.transaction(|tx| {
        tx.execute(&found[0].1, &[])?;
        assert!(tx.advise(query, &[])?.to_values().is_empty());
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_property_of_the_open_graph() {
    let options = humemdb::Options::default().with_open_graph(true);
    let db = Database::open_in_memory_with(options).unwrap();
    db.cypher("CREATE (:City {name: 'a'})", &[]).unwrap();
    let query = "MATCH (c:City) WHERE c.name = 'a' RETURN c.name";
    let found = advise(&db, query);
    assert_eq!(found.len(), 1, "{found:?}");
    db.execute(&found[0].1, &[]).unwrap();
    assert_eq!(advise(&db, query), []);
}
