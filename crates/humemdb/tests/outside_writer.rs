//! A writer that is not this handle (#158): another `Database` on the same file, which is what a
//! second process looks like to the first at the level of the file (the writes arrive in the
//! file, with nothing sent to the handle). The first handle keeps compiled Cypher programs and
//! the mapping it read; after the other writer changes the schema or the rows, its answers must be
//! the file's, never those of a program or a mapping compiled before the change.

use humemdb::{Database, Value};

fn two_handles(name: &str) -> (Database, Database, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("humemdb-outside-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("o.db");
    let a = Database::open(&path).unwrap();
    a.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         INSERT INTO person VALUES (1, 'Ada');",
    )
    .unwrap();
    let b = Database::open(&path).unwrap();
    (a, b, dir)
}

fn col(db: &Database, query: &str) -> Vec<Value> {
    db.cypher(query, &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect()
}

#[test]
fn a_column_added_by_another_writer_is_in_the_next_answer_of_a_cached_program() {
    let (a, b, dir) = two_handles("column");
    let q = "MATCH (p:person) RETURN p";
    // the properties a node has, as its debug text names them
    let has = |db: &Database, p: &str| {
        format!("{:?}", db.cypher(q, &[]).unwrap().to_values()[0][0]).contains(&format!("\"{p}\""))
    };
    // the program is compiled and cached by this call
    assert!(has(&a, "name") && !has(&a, "age"));
    b.execute_batch("ALTER TABLE person ADD COLUMN age INTEGER; UPDATE person SET age = 36")
        .unwrap();
    assert!(has(&a, "age"), "a program of the old schema ran");
    assert_eq!(
        col(&a, "MATCH (p:person) RETURN p.age"),
        [Value::Integer(36)]
    );
    b.execute_batch("ALTER TABLE person DROP COLUMN age")
        .unwrap();
    assert!(has(&a, "name") && !has(&a, "age"));
    // a renamed column is a property of another name, and the old name matches nothing
    b.execute_batch("ALTER TABLE person RENAME COLUMN name TO label")
        .unwrap();
    assert_eq!(
        col(&a, "MATCH (p:person) RETURN p.label"),
        [Value::Text("Ada".into())]
    );
    assert_eq!(col(&a, "MATCH (p:person) RETURN p.name"), [Value::Null]);
    drop((a, b));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_table_made_or_dropped_by_another_writer_is_a_label_made_or_gone() {
    let (a, b, dir) = two_handles("label");
    assert!(col(&a, "MATCH (c:city) RETURN c.name").is_empty());
    b.execute_batch("CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO city VALUES (1, 'Delft')")
        .unwrap();
    assert_eq!(
        col(&a, "MATCH (c:city) RETURN c.name"),
        [Value::Text("Delft".into())]
    );
    b.execute_batch("DROP TABLE city").unwrap();
    let after = a.cypher("MATCH (c:city) RETURN c.name", &[]).unwrap();
    assert!(after.is_empty(), "{:?}", after.to_values());
    assert!(
        after.notices.iter().any(|n| n.contains("city")),
        "the notice that the label is unknown: {:?}",
        after.notices
    );
    drop((a, b));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn rows_and_search_indexes_written_by_another_writer_are_found_at_once() {
    let (a, b, dir) = two_handles("rows");
    a.cypher(
        "CREATE FULLTEXT INDEX pn IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
        &[],
    )
    .unwrap();
    let found = |db: &Database, word: &str| {
        db.cypher(
            "CALL db.index.fulltext.queryNodes('pn', $w) YIELD node RETURN node.name AS name",
            &[("w", word.into())],
        )
        .unwrap()
        .to_values()
        .len()
    };
    assert_eq!(found(&a, "Cleo"), 0);
    // the other writer is HumemDB too, so the triggers of the index run there
    b.execute("INSERT INTO person VALUES (2, 'Cleo')", &[])
        .unwrap();
    assert_eq!(found(&a, "Cleo"), 1);
    b.execute("UPDATE person SET name = 'Dora' WHERE id = 2", &[])
        .unwrap();
    assert_eq!((found(&a, "Cleo"), found(&a, "Dora")), (0, 1));
    b.execute("DELETE FROM person WHERE id = 2", &[]).unwrap();
    assert_eq!((found(&a, "Cleo"), found(&a, "Dora")), (0, 0));
    // an index dropped by the other writer is an error that names the index, not an empty answer
    b.cypher("DROP INDEX pn", &[]).unwrap();
    let err = a
        .cypher(
            "CALL db.index.fulltext.queryNodes('pn', 'Ada') YIELD node RETURN node.name",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("pn"), "{err}");
    drop((a, b));
    std::fs::remove_dir_all(&dir).unwrap();
}
