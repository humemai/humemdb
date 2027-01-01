//! A join table with a key of its own is a relationship (#1328).

use humemdb::{Database, Value};

const ENDS: &str = "CREATE TABLE person(id INTEGER PRIMARY KEY);
                    CREATE TABLE city(id INTEGER PRIMARY KEY);";

fn open(ddl: &str) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "{ENDS}{ddl}; INSERT INTO person VALUES (1), (2); INSERT INTO city VALUES (10), (20)"
    ))
    .unwrap();
    db
}

fn ints(db: &Database, query: &str) -> Vec<Vec<i64>> {
    let rows = db.cypher(query, &[]).unwrap().to_values();
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Integer(i) => *i,
                    other => panic!("{query}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

const DJANGO: &str = "CREATE TABLE lives(id INTEGER PRIMARY KEY, \
     person_id INTEGER NOT NULL REFERENCES person(id), \
     city_id INTEGER NOT NULL REFERENCES city(id), since INTEGER";

#[test]
fn a_unique_pair_beside_an_id_is_read_and_written_as_a_relationship() {
    for ddl in [
        format!("{DJANGO}, UNIQUE (person_id, city_id))"),
        format!("{DJANGO}); CREATE UNIQUE INDEX pair ON lives(person_id, city_id)"),
    ] {
        let db = open(&ddl);
        let read =
            "MATCH (p:person)-[r:lives]->(c:city) RETURN p.id, c.id, r.id, r.since ORDER BY r.id";
        db.cypher(
            "MATCH (p:person {id: 1}), (c:city {id: 10}) CREATE (p)-[:lives {since: 2020}]->(c)",
            &[],
        )
        .unwrap();
        assert_eq!(ints(&db, read), [[1, 10, 1, 2020]], "{ddl}");
        for _ in 0..2 {
            db.cypher(
                "MATCH (p:person {id: 2}), (c:city {id: 20}) MERGE (p)-[r:lives]->(c) \
                 ON CREATE SET r.since = 2021",
                &[],
            )
            .unwrap();
        }
        assert_eq!(ints(&db, read), [[1, 10, 1, 2020], [2, 20, 2, 2021]]);
        db.cypher(
            "MATCH (:person {id: 1})-[r:lives]->() SET r.since = 1999",
            &[],
        )
        .unwrap();
        db.cypher("MATCH (:person {id: 2})-[r:lives]->() DELETE r", &[])
            .unwrap();
        assert_eq!(ints(&db, read), [[1, 10, 1, 1999]]);
        let again = "MATCH (p:person {id: 1}), (c:city {id: 10}) CREATE (p)-[:lives]->(c)";
        assert!(db.cypher(again, &[]).is_err(), "the pair is unique");
        let node = db.cypher("MATCH (x:lives) RETURN x", &[]).unwrap();
        assert!(
            node.notices.iter().any(|n| n.contains("-[:lives]->")),
            "{:?}",
            node.notices
        );
    }
}

#[test]
fn the_arrow_starts_at_the_first_column_of_the_unique_pair() {
    let db = open(&format!("{DJANGO}, UNIQUE (city_id, person_id))"));
    db.execute_batch("INSERT INTO lives VALUES (1, 2, 10, NULL)")
        .unwrap();
    assert_eq!(
        ints(&db, "MATCH (c:city)-[:lives]->(p:person) RETURN c.id, p.id"),
        [[10, 2]]
    );
}

#[test]
fn a_unique_index_without_an_id_counts_as_the_constraint_does() {
    let db = open(
        "CREATE TABLE lives(person_id INTEGER REFERENCES person(id), \
         city_id INTEGER REFERENCES city(id)); \
         CREATE UNIQUE INDEX pair ON lives(person_id, city_id)",
    );
    db.execute_batch("INSERT INTO lives VALUES (1, 10)")
        .unwrap();
    let read = "MATCH (p:person)-[:lives]->(c:city) RETURN p.id, c.id";
    assert_eq!(ints(&db, read), [[1, 10]]);
    // the mapping follows the index
    db.execute_batch("DROP INDEX pair").unwrap();
    assert!(db.cypher(read, &[]).unwrap().to_values().is_empty());
    db.execute_batch("CREATE UNIQUE INDEX pair ON lives(person_id, city_id)")
        .unwrap();
    assert_eq!(ints(&db, read), [[1, 10]]);
}

#[test]
fn other_tables_with_two_references_stay_nodes() {
    let columns = "id INTEGER PRIMARY KEY, person_id INTEGER NOT NULL REFERENCES person(id), \
                   city_id INTEGER NOT NULL REFERENCES city(id), n INTEGER NOT NULL";
    for ddl in [
        format!("CREATE TABLE lives({columns})"),
        format!("CREATE TABLE lives({columns}, UNIQUE (person_id, city_id, n))"),
        format!(
            "CREATE TABLE lives({columns}); CREATE UNIQUE INDEX i ON lives(person_id, city_id) WHERE n > 0"
        ),
        format!(
            "CREATE TABLE lives({columns}); CREATE UNIQUE INDEX i ON lives(person_id, abs(city_id))"
        ),
        format!("CREATE TABLE lives({columns}); CREATE UNIQUE INDEX i ON lives(person_id)"),
        "CREATE TABLE lives(id INTEGER PRIMARY KEY, person_id INTEGER REFERENCES person(id), \
         city_id INTEGER NOT NULL REFERENCES city(id), UNIQUE (person_id, city_id))"
            .to_owned(),
        format!(
            "CREATE TABLE lives({columns}, UNIQUE (person_id, city_id)); \
                 CREATE TABLE note(id INTEGER PRIMARY KEY, l INTEGER REFERENCES lives(id))"
        ),
    ] {
        let db = open(&ddl);
        let found = db.cypher("MATCH (x:lives) RETURN x", &[]).unwrap();
        assert!(
            found
                .notices
                .iter()
                .all(|n| !n.contains("not in the mapping")),
            "{ddl}"
        );
    }
}

#[test]
fn a_key_that_sqlite_does_not_fill_is_not_left_null() {
    let db = open(
        "CREATE TABLE lives(id TEXT NOT NULL PRIMARY KEY, person_id INTEGER NOT NULL REFERENCES person(id), \
         city_id INTEGER NOT NULL REFERENCES city(id), UNIQUE (person_id, city_id))",
    );
    let create = "MATCH (p:person {id: 1}), (c:city {id: 10}) CREATE (p)-[:lives]->(c)";
    assert!(db.cypher(create, &[]).is_err());
    db.cypher(
        "MATCH (p:person {id: 1}), (c:city {id: 10}) CREATE (p)-[:lives {id: 'a'}]->(c)",
        &[],
    )
    .unwrap();
}

#[test]
fn only_a_primary_key_and_a_qualifying_table_count() {
    let refs = "person_id INTEGER NOT NULL REFERENCES person(id), \
                city_id INTEGER NOT NULL REFERENCES city(id)";
    // a nullable unique column is no key of a relationship
    let db = open(&format!(
        "CREATE TABLE lives(tag TEXT UNIQUE, {refs}, UNIQUE (person_id, city_id))"
    ));
    let found = db.cypher("MATCH (x:lives) RETURN x", &[]).unwrap();
    assert!(
        found
            .notices
            .iter()
            .all(|n| !n.contains("not in the mapping"))
    );
    // a reference to the table, in another case, keeps it a node
    let db = open(&format!(
        "CREATE TABLE lives(id INTEGER PRIMARY KEY, {refs}, UNIQUE (person_id, city_id)); \
         CREATE TABLE note(id INTEGER PRIMARY KEY, l INTEGER REFERENCES LIVES(id))"
    ));
    let found = db.cypher("MATCH (x:lives) RETURN x", &[]).unwrap();
    assert!(
        found
            .notices
            .iter()
            .all(|n| !n.contains("not in the mapping"))
    );
    // a table with only a unique index and an end that is no node stays unmapped
    let db = open(
        "CREATE TABLE log(line TEXT); \
         CREATE TABLE lives(person_id INTEGER REFERENCES person(id), n INTEGER REFERENCES log(rowid)); \
         CREATE UNIQUE INDEX pair ON lives(person_id, n)",
    );
    let found = db.cypher("MATCH (x:lives) RETURN x", &[]).unwrap();
    assert!(
        found
            .notices
            .iter()
            .any(|n| n.contains("not in the mapping"))
    );
    // a generated reference leaves the rest of the graph working
    let db = open(
        "CREATE TABLE lives(person_id INTEGER REFERENCES person(id), c INTEGER, \
         city_id INTEGER GENERATED ALWAYS AS (c) REFERENCES city(id)); \
         CREATE UNIQUE INDEX pair ON lives(person_id, city_id)",
    );
    db.cypher("MATCH (p:person) RETURN p.id", &[]).unwrap();
}

#[test]
fn a_descending_integer_key_is_not_the_rowid_and_one_without_rowid_is_never_null() {
    let refs = "person_id INTEGER NOT NULL REFERENCES person(id), city_id INTEGER NOT NULL REFERENCES city(id), \
                UNIQUE (person_id, city_id)";
    let insert = "INSERT INTO lives (id, person_id, city_id) VALUES";
    let edges = "MATCH (:person)-[r:lives]->(:city) RETURN count(r)";
    // SQLite does not fill `INTEGER PRIMARY KEY DESC`, so a row can hold a null there
    let db = open(&format!(
        "CREATE TABLE lives(id INTEGER PRIMARY KEY DESC, {refs})"
    ));
    db.execute_batch(&format!("{insert} (1, 1, 10)")).unwrap();
    assert_eq!(ints(&db, "MATCH (x:lives) RETURN count(x)"), [[1]]);
    // a table without rowid takes no null in its key
    let db = open(&format!(
        "CREATE TABLE lives(id INTEGER PRIMARY KEY, {refs}) WITHOUT ROWID"
    ));
    db.execute_batch(&format!("{insert} (1, 1, 10)")).unwrap();
    assert_eq!(ints(&db, edges), [[1]]);
}
