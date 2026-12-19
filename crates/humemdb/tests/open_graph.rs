//! The open graph (#752): Cypher writes with labels, relationship types, and properties that
//! nobody declared, kept in two tables of HumemDB's, only when the database is opened with the
//! option.

use humemdb::{Database, Options, Value};

fn open() -> Database {
    Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap()
}

fn rows(db: &Database, q: &str, p: &[(&str, Value)]) -> Vec<Vec<Value>> {
    db.cypher(q, p).unwrap().to_values()
}

fn int(db: &Database, q: &str) -> i64 {
    match &rows(db, q, &[])[0][0] {
        Value::Integer(i) => *i,
        other => panic!("{other:?}"),
    }
}

#[test]
fn off_by_default_the_refusal_names_the_option_and_the_declared_way() {
    let db = Database::open_in_memory().unwrap();
    let e = db
        .cypher("CREATE (:City {name: 'Seoul'})", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("CREATE TABLE \"City\""), "{e}");
    assert!(e.contains("humemdb.connect(path, open_graph=True)"), "{e}");
    // nothing was made
    let tables = db
        .query(
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'humemdb_open_%'",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(tables[0][0], Value::Integer(0));
}

#[test]
fn nodes_with_undeclared_labels_and_properties_are_created_read_changed_deleted() {
    let db = open();
    db.cypher("CREATE (:City {name: 'Seoul', pop: 9})", &[])
        .unwrap();
    let id = Value::Integer(7);
    db.cypher(
        "CREATE (:Person {id: $id, name: 'Ada', age: 36})",
        &[("id", id)],
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH (p:Person) RETURN count(p)"), 1);
    assert_eq!(
        rows(&db, "MATCH (p:Person {id: 7}) RETURN p.name, p.age", &[]),
        vec![vec![Value::Text("Ada".into()), Value::Integer(36)]]
    );
    db.cypher("MATCH (p:Person {id: 7}) SET p.age = 37, p.nick = 'A'", &[])
        .unwrap();
    assert_eq!(
        rows(&db, "MATCH (p:Person {id: 7}) RETURN p.age, p.nick", &[]),
        vec![vec![Value::Integer(37), Value::Text("A".into())]]
    );
    // a whole node comes with every property it has, and its label
    let whole = format!("{:?}", rows(&db, "MATCH (p:Person {id: 7}) RETURN p", &[]));
    assert!(whole.contains("Ada") && whole.contains("nick") && whole.contains("Person"), "{whole}");
    assert_eq!(
        rows(&db, "MATCH (p:Person {id: 7}) RETURN labels(p)", &[]).len(),
        1
    );
    db.cypher("MATCH (p:Person {id: 7}) REMOVE p.nick", &[])
        .unwrap();
    db.cypher("MATCH (p:Person {id: 7}) DETACH DELETE p", &[])
        .unwrap();
    assert_eq!(int(&db, "MATCH (p:Person) RETURN count(p)"), 0);
    assert_eq!(int(&db, "MATCH (c:City) RETURN count(c)"), 1);
}

#[test]
fn row_by_row_unwind_and_merge_shapes_of_the_agent_answers() {
    let db = open();
    for i in 0..3 {
        db.cypher(
            "CREATE (:Person {id: $id, name: $n, age: 1, city: 'x'})",
            &[("id", Value::Integer(i)), ("n", Value::Text(format!("n{i}")))],
        )
        .unwrap();
    }
    let list = Value::List(
        (10..14)
            .map(|i| {
                Value::Map(
                    [
                        ("id".to_owned(), Value::Integer(i)),
                        ("name".to_owned(), Value::Text(format!("n{i}"))),
                    ]
                    .into(),
                )
            })
            .collect(),
    );
    db.cypher(
        "UNWIND $rows AS row CREATE (:Person {id: row.id, name: row.name})",
        &[("rows", list)],
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH (p:Person) RETURN count(p)"), 7);
    // MERGE finds, and creates once
    for _ in 0..2 {
        db.cypher(
            "MERGE (p:Person {id: 99}) SET p.name = 'z', p.age = 2",
            &[],
        )
        .unwrap();
    }
    assert_eq!(int(&db, "MATCH (p:Person {id: 99}) RETURN count(p)"), 1);
    assert_eq!(int(&db, "MATCH (p:Person) RETURN count(p)"), 8);
}

#[test]
fn a_name_never_written_matches_nothing_with_a_notice() {
    let db = open();
    db.cypher("CREATE (:Person {id: 1})", &[]).unwrap();
    let r = db.cypher("MATCH (n:Nobody) RETURN count(n)", &[]).unwrap();
    assert_eq!(r.to_values()[0][0], Value::Integer(0));
    let notices = r.notices.join(" | ");
    assert!(notices.contains("Nobody"), "{notices}");
    // a written name has no such notice
    let r = db
        .cypher("MATCH (n:Person) RETURN count(n)", &[])
        .unwrap();
    assert!(r.notices.iter().all(|n| !n.contains("Person")));
}

#[test]
fn a_declared_table_next_to_the_open_graph_is_unchanged() {
    let db = open();
    db.execute_batch("CREATE TABLE Pet(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    db.cypher("CREATE (:Pet {id: 1, name: 'Rex'})", &[]).unwrap();
    db.cypher("CREATE (:Person {id: 1, name: 'Ada'})", &[])
        .unwrap();
    assert_eq!(
        db.query("SELECT count(*) FROM Pet", &[]).unwrap().to_values()[0][0],
        Value::Integer(1)
    );
    assert_eq!(int(&db, "MATCH (p:Pet) RETURN count(p)"), 1);
    assert_eq!(int(&db, "MATCH (p:Person) RETURN count(p)"), 1);
}

#[test]
fn a_connection_without_the_option_reads_the_tables_and_refuses_a_write_to_them() {
    let dir = std::env::temp_dir().join(format!("hdb752-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("g.db");
    {
        let db = Database::open_with(&path, Options::default().with_open_graph(true)).unwrap();
        db.cypher("CREATE (:Person {id: 1, name: 'Ada'})", &[])
            .unwrap();
    }
    let db = Database::open(&path).unwrap();
    assert_eq!(int(&db, "MATCH (p:Person) RETURN count(p)"), 1);
    let e = db
        .cypher("CREATE (:Person {id: 2})", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("humemdb.connect(path, open_graph=True)"), "{e}");
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
