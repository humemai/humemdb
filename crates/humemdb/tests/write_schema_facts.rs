//! The checks of a write that depend on the schema only are decided from facts read with the
//! mapping, once per schema version (#575, #577). A schema change between two runs of the same
//! statement must change the answer: a foreign key added, a trigger added, an `ON DELETE` added.

use humemdb::{Database, Error, Value};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE m(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER); \
         INSERT INTO m VALUES (1, 1, 1), (2, 2, 2)",
    )
    .unwrap();
    db
}

fn set(db: &Database, column: &str, value: i64) -> Result<humemdb::Rows, Error> {
    db.cypher(
        &format!("MATCH (m:m {{id: 1}}) SET m.{column} = $v"),
        &[("v", Value::from(value))],
    )
}

#[test]
fn a_foreign_key_added_between_two_sets_refuses_the_second() {
    let db = db();
    // a key that no foreign key references can be set
    set(&db, "a", 5).unwrap();
    db.execute_batch("CREATE TABLE child(r INTEGER REFERENCES m(a))")
        .unwrap();
    match set(&db, "a", 6) {
        Err(Error::Refused { fix, .. }) => {
            assert!(fix.contains("a foreign key references"), "{fix}")
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    // another column of the table stays writable
    set(&db, "b", 7).unwrap();
    // and a reference that names no column is to the primary key
    db.execute_batch("CREATE TABLE child2(r INTEGER REFERENCES m)")
        .unwrap();
    match set(&db, "id", 1) {
        Err(Error::Refused { .. }) => {}
        other => panic!("expected a refusal, got {other:?}"),
    }
    // the reference is gone with its table
    db.execute_batch("DROP TABLE child").unwrap();
    set(&db, "a", 8).unwrap();
}

#[test]
fn a_trigger_added_between_two_creates_is_named_by_the_second() {
    let db = db();
    let first = db.cypher("CREATE (:m {id: 10, a: 1, b: 1})", &[]).unwrap();
    assert!(first.notices.is_empty(), "{:?}", first.notices);
    db.execute_batch("CREATE TRIGGER t AFTER INSERT ON m BEGIN SELECT 1; END")
        .unwrap();
    let second = db.cypher("CREATE (:m {id: 11, a: 1, b: 1})", &[]).unwrap();
    assert!(
        second
            .notices
            .iter()
            .any(|n| n.contains("has the trigger t")),
        "{:?}",
        second.notices
    );
    db.execute_batch("DROP TRIGGER t").unwrap();
    let third = db.cypher("CREATE (:m {id: 12, a: 1, b: 1})", &[]).unwrap();
    assert!(third.notices.is_empty(), "{:?}", third.notices);
}

#[test]
fn an_on_delete_action_added_between_two_deletes_is_named_by_the_second() {
    let db = db();
    let first = db.cypher("MATCH (m:m {id: 1}) DELETE m", &[]).unwrap();
    assert!(first.notices.is_empty(), "{:?}", first.notices);
    db.execute_batch(
        "CREATE TABLE log(r INTEGER REFERENCES m(id) ON DELETE CASCADE); \
         INSERT INTO log VALUES (2)",
    )
    .unwrap();
    let second = db.cypher("MATCH (m:m {id: 2}) DELETE m", &[]).unwrap();
    assert!(
        second
            .notices
            .iter()
            .any(|n| n.contains("ON DELETE CASCADE")),
        "{:?}",
        second.notices
    );
}

#[test]
fn a_delete_leaves_no_temporary_table_of_its_own_beside_the_kept_ones() {
    let db = db();
    // the first is a direct delete, which makes no temporary table; a null key takes the steps
    db.cypher("MATCH (m:m {id: 1}) DELETE m", &[]).unwrap();
    db.cypher("MATCH (m:m {id: $k}) DELETE m", &[("k", Value::Null)])
        .unwrap();
    let names: Vec<Value> = db
        .query("SELECT name FROM temp.sqlite_schema ORDER BY name", &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    assert_eq!(
        names,
        vec![Value::from("humemdb_gone"), Value::from("humemdb_held")]
    );
    // the kept table is empty, and a user's own temporary table is still not hidden by it
    assert_eq!(
        db.query("SELECT count(*) FROM temp.humemdb_gone", &[])
            .unwrap()
            .to_values()[0][0],
        Value::from(0)
    );
}

#[test]
fn many_foreign_keys_to_one_table_are_checked_together_and_the_right_one_is_named() {
    let db = db();
    let mut sql = String::from("PRAGMA foreign_keys = OFF;");
    for i in 0..40 {
        sql.push_str(&format!(
            "CREATE TABLE child{i}(id INTEGER PRIMARY KEY, r INTEGER REFERENCES m(id));"
        ));
    }
    // two rows refer to a node that does not exist yet: the first table in order is named
    sql.push_str("INSERT INTO child30 VALUES (1, 99); INSERT INTO child7 VALUES (1, 99);");
    db.execute_batch(&sql).unwrap();
    match db.cypher("CREATE (:m {id: 98, a: 1, b: 1})", &[]) {
        Ok(_) => {}
        other => panic!("a node that nothing refers to is created: {other:?}"),
    }
    match db.cypher("CREATE (:m {id: 99, a: 1, b: 1})", &[]) {
        Err(Error::Refused { fix, .. }) => assert!(fix.contains("child7"), "{fix}"),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn many_date_comparisons_without_their_indexes_are_refused_with_the_fix_not_a_sqlite_error() {
    use humemdb::{Mapping, Options};
    use humemdb_cypher::mapping::{NodeSource, Property, ValueType};
    let property = |name: String, value_type| Property {
        column: name.clone(),
        name,
        value_type,
    };
    let mut properties = vec![property("id".into(), ValueType::Integer)];
    properties.extend((0..8).map(|i| property(format!("d{i}"), ValueType::Date)));
    let mut mapping = Mapping::default();
    mapping.nodes.push(NodeSource {
        labels: vec!["E".into()],
        table: "E".into(),
        key: vec!["id".into()],
        properties,
    });
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    let columns: Vec<String> = (0..8).map(|i| format!("d{i} TEXT")).collect();
    db.execute(
        &format!(
            "CREATE TABLE E(id INTEGER PRIMARY KEY, {})",
            columns.join(", ")
        ),
        &[],
    )
    .unwrap();
    let wheres: Vec<String> = (0..8)
        .map(|i| format!("e.d{i} < date('2026-01-01')"))
        .collect();
    let query = format!(
        "MATCH (e:E) WHERE {} SET e.d0 = date('2026-02-02')",
        wheres.join(" AND ")
    );
    match db.cypher(&query, &[]) {
        Err(Error::Refused { fix, .. }) => assert!(fix.contains("CREATE INDEX"), "{fix}"),
        other => panic!("expected a refusal that names CREATE INDEX, got {other:?}"),
    }
}
