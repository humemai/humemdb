//! A `RETURN` or `WITH` after a write that reads a row back by its key, and two refusals (#988).

use humemdb::{Database, Mapping, Options};
use humemdb_cypher::mapping::{
    End, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};

/// `tag` and `log` are nodes, `knows` and `likes` relationships from `tag` to `tag` with the key
/// `id`. The tables alone would make `knows` a node, and `likes` nothing.
fn mapping() -> Mapping {
    let properties = |columns: &[(&str, ValueType)]| -> Vec<Property> {
        columns
            .iter()
            .map(|&(name, value_type)| Property {
                name: name.into(),
                column: name.into(),
                value_type,
            })
            .collect()
    };
    let node = |table: &str, key: &str, columns: &[(&str, ValueType)]| NodeSource {
        labels: vec![table.into()],
        table: table.into(),
        key: vec![key.into()],
        properties: properties(columns),
    };
    let end = |column: &str| End {
        table: "tag".into(),
        columns: vec![column.into()],
        referenced: vec!["name".into()],
    };
    let edge = |table: &str, columns: &[(&str, ValueType)]| RelationshipSource {
        rel_type: table.into(),
        origin: RelationshipOrigin::Table {
            table: table.into(),
            key: vec!["id".into()],
        },
        from: end("a"),
        to: end("b"),
        properties: properties(columns),
        enforced: false,
    };
    Mapping {
        nodes: vec![
            node(
                "tag",
                "name",
                &[("name", ValueType::String), ("note", ValueType::String)],
            ),
            node(
                "log",
                "id",
                &[("id", ValueType::Integer), ("seen", ValueType::Integer)],
            ),
        ],
        relationships: vec![
            edge(
                "knows",
                &[("id", ValueType::String), ("since", ValueType::Integer)],
            ),
            edge("likes", &[("id", ValueType::Integer)]),
        ],
        ..Mapping::default()
    }
}

fn db() -> Database {
    let db = Database::open_in_memory_with(Options::with_mapping(mapping())).unwrap();
    for sql in [
        "CREATE TABLE tag(name TEXT PRIMARY KEY, note TEXT)",
        "CREATE TABLE log(id INTEGER PRIMARY KEY, seen INTEGER)",
        "CREATE TABLE knows(id TEXT PRIMARY KEY, a TEXT REFERENCES tag, b TEXT REFERENCES tag, since INTEGER)",
        // an edge table that nothing keeps unique
        "CREATE TABLE likes(id INTEGER, a TEXT, b TEXT)",
        "INSERT INTO tag VALUES (NULL, 'no name')",
        "INSERT INTO log VALUES (1, 0)",
    ] {
        db.execute(sql, &[]).unwrap();
    }
    db
}

fn refusal(db: &Database, query: &str) -> String {
    match db.cypher(query, &[]) {
        Ok(rows) => panic!("{query}: {:?}", rows.to_values()),
        Err(e) => e.to_string(),
    }
}

#[test]
fn a_row_with_a_null_key_is_not_returned_as_nulls() {
    let db = db();
    for query in [
        "MATCH (l:log) MATCH (u:tag) SET l.seen = 1 RETURN u.note AS note",
        "MATCH (u:tag) CREATE (:log) RETURN u.note AS note",
        "MATCH (l:log) SET l.seen = 1 WITH l MATCH (u:tag) SET l.seen = 2 RETURN u.note AS note",
    ] {
        let message = refusal(&db, query);
        assert!(message.contains("whose key name is null"), "{message}");
    }
    let rows = db.cypher("MATCH (l:log) RETURN count(*), sum(l.seen)", &[]);
    let rows = format!("{:?}", rows.unwrap().to_values());
    assert_eq!(rows, "[[Integer(1), Integer(0)]]", "the writes are undone");
}

#[test]
fn a_relationship_is_checked_too_and_a_view_of_edges_still_reads() {
    let database = db();
    for sql in [
        "INSERT INTO tag VALUES ('a', 'x')",
        "INSERT INTO knows VALUES (NULL, 'a', 'a', 1)",
    ] {
        database.execute(sql, &[]).unwrap();
    }
    let query = "MATCH (l:log) MATCH ()-[r:knows]->() SET l.seen = 1 RETURN r.since";
    let message = refusal(&database, query);
    assert!(message.contains("whose key id is null"), "{message}");

    // an edge table that nothing keeps unique is only read by this statement
    let database = db();
    for sql in [
        "INSERT INTO tag VALUES ('a', 'x')",
        "INSERT INTO likes VALUES (7, 'a', 'a')",
    ] {
        database.execute(sql, &[]).unwrap();
    }
    let query = "MATCH (l:log) MATCH ()-[r:likes]->() SET l.seen = 1 RETURN r.id AS id";
    let rows = database.cypher(query, &[]).unwrap().to_values();
    assert_eq!(format!("{rows:?}"), "[[Integer(7)]]");
}

#[test]
fn a_read_after_a_write_names_the_with_that_runs_it() {
    let db = db();
    let message = refusal(&db, "CREATE (:log) MATCH (l:log) RETURN l.seen");
    assert!(message.contains("WITH 1 AS one"), "{message}");
    db.cypher(
        "CREATE (:log) WITH 1 AS one MATCH (l:log) RETURN l.seen",
        &[],
    )
    .unwrap();
}

#[test]
fn a_with_that_reads_the_ends_is_refused_as_a_with() {
    let db = db();
    let message = refusal(
        &db,
        "MATCH (:tag)-[r:knows]->() SET r.since = 1 WITH startNode(r).name AS x CREATE (:tag {name: x})",
    );
    assert!(
        message.contains("a WITH after a write does not read the ends"),
        "{message}"
    );
    assert!(!message.contains("RETURN"), "{message}");
}
