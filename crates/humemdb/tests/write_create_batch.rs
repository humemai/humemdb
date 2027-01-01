//! `UNWIND ... CREATE` of one node inserts the held rows in runs of one statement each (#575):
//! the order of the new keys, the counters, the notices, the stop on a failing row, and the
//! refusal of a table that skips a row must be what a row-by-row insert gave.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use humemdb::{Counters, Database, Error, Mapping, Options, Progress, Value};
use humemdb_cypher::mapping::{
    End, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE n(id INTEGER PRIMARY KEY, a INTEGER, s TEXT DEFAULT 'd'); \
         CREATE TABLE u(id INTEGER PRIMARY KEY, a INTEGER UNIQUE)",
    )
    .unwrap();
    db
}

fn rows(values: &[(Option<i64>, Option<&str>)]) -> Value {
    Value::List(
        values
            .iter()
            .map(|(a, s)| {
                let mut m = std::collections::BTreeMap::new();
                if let Some(a) = a {
                    m.insert("a".to_owned(), Value::from(*a));
                }
                if let Some(s) = s {
                    m.insert("s".to_owned(), Value::from(*s));
                }
                Value::Map(m)
            })
            .collect(),
    )
}

#[test]
fn rows_with_different_columns_are_created_in_order_with_their_keys() {
    let db = db();
    // runs of rows with the same columns: both, a only, both, s only
    let given = rows(&[
        (Some(1), Some("x")),
        (Some(2), Some("y")),
        (Some(3), None),
        (Some(4), Some("z")),
        (None, Some("w")),
    ]);
    let out = db
        .cypher(
            "UNWIND $rows AS r CREATE (m:n {a: r.a, s: r.s}) RETURN m.id AS id, m.a AS a, m.s AS s",
            &[("rows", given)],
        )
        .unwrap();
    assert_eq!(
        out.to_values(),
        vec![
            vec![1.into(), 1.into(), "x".into()],
            vec![2.into(), 2.into(), "y".into()],
            vec![3.into(), 3.into(), "d".into()],
            vec![4.into(), 4.into(), "z".into()],
            vec![5.into(), Value::Null, "w".into()],
        ]
    );
    assert_eq!(
        out.counters,
        Some(Counters {
            nodes_created: 5,
            properties_set: 8,
            ..Counters::default()
        })
    );
    assert_eq!(out.notices.len(), 1, "{:?}", out.notices);
}

#[test]
fn a_node_without_properties_is_created_once_for_each_row() {
    let db = db();
    let out = db
        .cypher("UNWIND [1, 2, 3] AS i CREATE (m:n) RETURN m.id AS id", &[])
        .unwrap();
    assert_eq!(
        out.to_values(),
        vec![vec![1.into()], vec![2.into()], vec![3.into()]]
    );
    assert_eq!(out.counters.unwrap().nodes_created, 3);
}

#[test]
fn a_failing_row_stops_the_statement_and_nothing_is_written() {
    let db = db();
    let given = Value::List(vec![1.into(), 2.into(), 2.into(), 3.into()]);
    match db.cypher("UNWIND $a AS x CREATE (:u {a: x})", &[("a", given)]) {
        Err(Error::Statement { code, message }) => {
            assert!(code.ends_with("ConstraintValidationFailed"), "{code}");
            assert!(message.contains("CREATE"), "{message}");
        }
        other => panic!("expected a constraint error, got {other:?}"),
    }
    let count = db.query("SELECT count(*) FROM u", &[]).unwrap();
    assert_eq!(count.to_values(), vec![vec![Value::from(0)]]);
}

#[test]
fn a_table_that_skips_a_row_is_refused() {
    let db = db();
    db.execute_batch(
        "CREATE TRIGGER skip BEFORE INSERT ON n WHEN new.a = 2 BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    let given = Value::List(vec![1.into(), 2.into(), 3.into()]);
    match db.cypher("UNWIND $a AS x CREATE (:n {a: x})", &[("a", given)]) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "write.create.node");
            assert!(fix.contains("did not keep the row"), "{fix}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    let count = db.query("SELECT count(*) FROM n", &[]).unwrap();
    assert_eq!(count.to_values(), vec![vec![Value::from(0)]]);
}

/// Rows of `{id, a}`: with the key written from the held row, the statement takes the batched
/// insert, so the two failure cases above are checked on that path too.
fn keyed(values: &[(i64, i64)]) -> Value {
    Value::List(
        values
            .iter()
            .map(|(id, a)| {
                Value::Map(
                    [("id", *id), ("a", *a)]
                        .into_iter()
                        .map(|(k, v)| (k.to_owned(), Value::from(v)))
                        .collect(),
                )
            })
            .collect(),
    )
}

#[test]
fn a_failing_row_in_a_batched_insert_stops_the_statement_and_nothing_is_written() {
    let db = db();
    let given = keyed(&[(1, 1), (2, 2), (3, 2), (4, 3)]);
    match db.cypher(
        "UNWIND $a AS x CREATE (:u {id: x.id, a: x.a})",
        &[("a", given)],
    ) {
        Err(Error::Statement { code, message }) => {
            assert!(code.ends_with("ConstraintValidationFailed"), "{code}");
            assert!(message.contains("CREATE"), "{message}");
        }
        other => panic!("expected a constraint error, got {other:?}"),
    }
    let count = db.query("SELECT count(*) FROM u", &[]).unwrap();
    assert_eq!(count.to_values(), vec![vec![Value::from(0)]]);
}

#[test]
fn a_table_that_skips_a_row_in_a_batched_insert_is_refused() {
    let db = db();
    db.execute_batch(
        "CREATE TRIGGER skip BEFORE INSERT ON n WHEN new.a = 2 BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    let given = keyed(&[(1, 1), (2, 2), (3, 3)]);
    match db.cypher(
        "UNWIND $a AS x CREATE (:n {id: x.id, a: x.a})",
        &[("a", given)],
    ) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "write.create.node");
            assert!(fix.contains("did not keep the row"), "{fix}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    let count = db.query("SELECT count(*) FROM n", &[]).unwrap();
    assert_eq!(count.to_values(), vec![vec![Value::from(0)]]);
}

#[test]
fn more_rows_than_one_statement_keeps_come_back_in_order() {
    let db = db();
    let given = Value::List((0..1203).map(|i| Value::from(i * 2)).collect());
    let out = db
        .cypher(
            "UNWIND $a AS x CREATE (m:n {a: x}) RETURN m.id AS id, m.a AS a",
            &[("a", given)],
        )
        .unwrap();
    let rows = out.to_values();
    assert_eq!(rows.len(), 1203);
    for (i, r) in rows.iter().enumerate() {
        assert_eq!(
            r,
            &vec![Value::from(i as i64 + 1), Value::from(i as i64 * 2)]
        );
    }
}

#[test]
fn keys_that_the_statement_writes_stay_with_their_own_rows() {
    let db = db();
    // ids out of order, with a value that tells each row: a key given to the wrong held row
    // would come back beside the wrong property
    let ids = [907_i64, 3, 55_000, 12, 8, 1_000_001, 400];
    let given = Value::List(
        ids.iter()
            .map(|id| {
                let mut m = std::collections::BTreeMap::new();
                m.insert("id".to_owned(), Value::from(*id));
                m.insert("s".to_owned(), Value::from(format!("row{id}")));
                Value::Map(m)
            })
            .collect(),
    );
    let out = db
        .cypher(
            "UNWIND $rows AS r CREATE (m:n {id: r.id, s: r.s}) RETURN m.id AS id, m.s AS s",
            &[("rows", given)],
        )
        .unwrap();
    let rows = out.to_values();
    assert_eq!(rows.len(), ids.len());
    for (r, id) in rows.iter().zip(ids) {
        assert_eq!(r, &vec![Value::from(id), Value::from(format!("row{id}"))]);
    }
}

#[test]
fn generated_keys_stay_with_their_own_rows() {
    let db = db();
    let given = Value::List((0..50).map(|i| Value::from(format!("v{i}"))).collect());
    let out = db
        .cypher(
            "UNWIND $v AS x CREATE (m:n {s: x}) RETURN m.id AS id, m.s AS s",
            &[("v", given)],
        )
        .unwrap();
    for (i, r) in out.to_values().iter().enumerate() {
        let v = Value::from(format!("v{i}"));
        assert_eq!(r, &vec![Value::from(i as i64 + 1), v]);
    }
}

#[test]
fn a_table_with_a_trigger_is_inserted_row_by_row() {
    let db = db();
    // After the keep of row 1 (one row changed), `changes()` is 1 at row 2, so row by row this
    // trigger skips row 2 and the statement is refused. A batch would see the held rows' own
    // count at every row and admit it: the decision must not depend on how the rows are run.
    db.execute_batch(
        "CREATE TRIGGER skip BEFORE INSERT ON n WHEN new.a = 2 AND changes() = 1 \
         BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    let given = keyed(&[(1, 1), (2, 2), (3, 3)]);
    match db.cypher(
        "UNWIND $a AS x CREATE (:n {id: x.id, a: x.a})",
        &[("a", given)],
    ) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "write.create.node");
            assert!(fix.contains("did not keep the row"), "{fix}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    let count = db.query("SELECT count(*) FROM n", &[]).unwrap();
    assert_eq!(count.to_values(), vec![vec![Value::from(0)]]);
}

#[test]
fn a_table_without_a_trigger_beside_one_with_a_trigger_keeps_the_batched_insert() {
    let db = db();
    db.execute_batch("CREATE TRIGGER other BEFORE INSERT ON u BEGIN SELECT 1; END")
        .unwrap();
    // the trigger is on `u`, so `n` takes the same rows as a batch and all three are written
    let given = keyed(&[(1, 1), (2, 2), (3, 3)]);
    let out = db
        .cypher(
            "UNWIND $a AS x CREATE (m:n {id: x.id, a: x.a}) RETURN m.id AS id",
            &[("a", given)],
        )
        .unwrap();
    assert_eq!(out.to_values().len(), 3);
}

#[test]
fn a_vector_indexed_table_without_a_trigger_of_the_caller_keeps_the_batched_insert() {
    // the values of `changes()` that the insert trigger of each row sees: the count of the
    // statement before a batch, and in a row-by-row insert the count of the row before
    let seen = |user_trigger: bool| {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, embedding BLOB)")
            .unwrap();
        db.cypher(
            "CREATE VECTOR INDEX te IF NOT EXISTS FOR (n:t) ON n.embedding OPTIONS \
             {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}",
            &[],
        )
        .unwrap();
        // a trigger of HumemDB, by its name
        db.execute_batch(
            "CREATE TABLE seen(n INTEGER);
             CREATE TRIGGER humemdb_seen AFTER INSERT ON t BEGIN INSERT INTO seen SELECT changes(); END",
        )
        .unwrap();
        if user_trigger {
            db.execute_batch("CREATE TRIGGER mine AFTER INSERT ON t BEGIN SELECT 1; END")
                .unwrap();
        }
        let given = (0..20i64)
            .map(|i| {
                Value::Map(
                    [
                        ("id".to_owned(), Value::from(i)),
                        (
                            "embedding".to_owned(),
                            Value::List(vec![1.0.into(), 0.0.into(), 0.0.into()]),
                        ),
                    ]
                    .into(),
                )
            })
            .collect();
        db.cypher(
            "UNWIND $a AS x CREATE (:t {id: x.id, embedding: x.embedding})",
            &[("a", Value::List(given))],
        )
        .unwrap();
        db.query("SELECT count(*), count(DISTINCT n) FROM seen", &[])
            .unwrap()
            .to_values()
    };
    assert_eq!(seen(false), vec![vec![Value::from(20), Value::from(1)]]);
    assert_ne!(seen(true), vec![vec![Value::from(20), Value::from(1)]]);
}

#[test]
fn a_temp_trigger_on_the_table_is_inserted_row_by_row() {
    let db = db();
    // a TEMP trigger of the connection fires on the main table too: the same decision as the
    // trigger of the main schema above
    db.execute_batch(
        "CREATE TEMP TRIGGER skip BEFORE INSERT ON main.n WHEN new.a = 2 AND changes() = 1 \
         BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    let given = keyed(&[(1, 1), (2, 2), (3, 3)]);
    match db.cypher(
        "UNWIND $a AS x CREATE (:n {id: x.id, a: x.a})",
        &[("a", given)],
    ) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "write.create.node");
            assert!(fix.contains("did not keep the row"), "{fix}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    let count = db.query("SELECT count(*) FROM n", &[]).unwrap();
    assert_eq!(count.to_values(), vec![vec![Value::from(0)]]);
}

const LINKED: &str = "UNWIND $rows AS r MATCH (t:topic {id: 1}) \
                      CREATE (:memory {id: r.i})-[:about]->(t) RETURN 1 AS one";

/// The mapping of `topic`, `memory`, and `about` from `memory` to `topic`, whatever columns
/// `about` has besides its ends and its key.
fn about_mapping(key: &[&str]) -> Mapping {
    let node = |table: &str| NodeSource {
        labels: vec![table.into()],
        table: table.into(),
        key: vec!["id".into()],
        properties: vec![Property {
            name: "id".into(),
            column: "id".into(),
            value_type: ValueType::Integer,
        }],
    };
    let end = |column: &str, table: &str| End {
        table: table.into(),
        columns: vec![column.into()],
        referenced: vec!["id".into()],
    };
    Mapping {
        nodes: vec![node("topic"), node("memory")],
        relationships: vec![RelationshipSource {
            rel_type: "about".into(),
            origin: RelationshipOrigin::Table {
                table: "about".into(),
                key: key.iter().map(|&c| c.to_owned()).collect(),
            },
            from: end("src", "memory"),
            to: end("dst", "topic"),
            properties: Vec::new(),
            enforced: false,
        }],
        ..Mapping::default()
    }
}

fn linked(edge: &str, mut options: Options) -> Database {
    let key: &[&str] = if edge.starts_with("e ") {
        &["e"]
    } else {
        &["src", "dst"]
    };
    options.mapping = Some(about_mapping(key));
    let db = Database::open_in_memory_with(options).unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE topic(id INTEGER PRIMARY KEY); CREATE TABLE memory(id INTEGER PRIMARY KEY); \
         CREATE TABLE about({edge}); CREATE INDEX about_src ON about(src); \
         INSERT INTO topic VALUES (1)"
    ))
    .unwrap();
    db
}

fn ids(n: i64) -> Value {
    Value::List(
        (0..n)
            .map(|i| Value::Map([("i".to_owned(), Value::from(i))].into()))
            .collect(),
    )
}

/// The check that no other row names a new node leaves out the relationships of the statement
/// itself, without reading the held table once for each of them (#1005).
#[test]
fn a_long_list_of_new_relationships_costs_the_same_for_each_row() {
    let per_row = |n: i64| {
        let ticks = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&ticks);
        let mut options = Options::default();
        options.progress = Some(Progress {
            every: 100,
            check: Arc::new(move || {
                seen.fetch_add(1, Ordering::Relaxed);
                false
            }),
        });
        let db = linked("src INTEGER, dst INTEGER, PRIMARY KEY(src, dst)", options);
        ticks.store(0, Ordering::Relaxed);
        let out = db.cypher(LINKED, &[("rows", ids(n))]).unwrap();
        assert_eq!(out.counters.unwrap().relationships_created, n as u64);
        ticks.load(Ordering::Relaxed) as f64 / n as f64
    };
    let (short, long) = (per_row(200), per_row(2000));
    assert!(
        long < 2.0 * short,
        "{short} at 200 rows, {long} at 2,000 rows"
    );
}

#[test]
fn a_row_that_names_a_new_node_is_refused_whatever_the_key_of_the_relationship() {
    for edge in [
        "e INTEGER PRIMARY KEY, src INTEGER, dst INTEGER",
        "src INTEGER, dst INTEGER, PRIMARY KEY(src, dst)",
        "e TEXT PRIMARY KEY DEFAULT (hex(randomblob(8))), src INTEGER, dst INTEGER",
    ] {
        let db = linked(edge, Options::default());
        db.execute("PRAGMA foreign_keys = OFF", &[]).unwrap();
        db.execute("INSERT INTO about(src, dst) VALUES (2, 9)", &[])
            .unwrap();
        let refused = db.cypher(LINKED, &[("rows", ids(3))]).unwrap_err();
        assert!(refused.to_string().contains("already refers"), "{refused}");
        db.execute("DELETE FROM about", &[]).unwrap();
        let out = db.cypher(LINKED, &[("rows", ids(3))]).unwrap();
        assert_eq!(out.counters.unwrap().relationships_created, 3);
    }
}
