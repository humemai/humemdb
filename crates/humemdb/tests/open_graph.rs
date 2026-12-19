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
    assert!(
        whole.contains("Ada") && whole.contains("nick") && whole.contains("Person"),
        "{whole}"
    );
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
            &[
                ("id", Value::Integer(i)),
                ("n", Value::Text(format!("n{i}"))),
            ],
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
        db.cypher("MERGE (p:Person {id: 99}) SET p.name = 'z', p.age = 2", &[])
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
    let r = db.cypher("MATCH (n:Person) RETURN count(n)", &[]).unwrap();
    assert!(r.notices.iter().all(|n| !n.contains("Person")));
}

#[test]
fn a_declared_table_next_to_the_open_graph_is_unchanged() {
    let db = open();
    db.execute_batch("CREATE TABLE Pet(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    db.cypher("CREATE (:Pet {id: 1, name: 'Rex'})", &[])
        .unwrap();
    db.cypher("CREATE (:Person {id: 1, name: 'Ada'})", &[])
        .unwrap();
    assert_eq!(
        db.query("SELECT count(*) FROM Pet", &[])
            .unwrap()
            .to_values()[0][0],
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

// ---- slice 2: indexes -------------------------------------------------------------------

fn texts(db: &Database, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|mut r| match r.remove(0) {
            Value::Text(t) => t,
            other => format!("{other:?}"),
        })
        .collect()
}

fn open_indexes(db: &Database) -> Vec<String> {
    texts(
        db,
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND name LIKE 'humemdb_open_k_%' ORDER BY name",
    )
}

/// The plan of the SQL that Cypher `q` compiles to, as one line.
fn plan_of(db: &Database, q: &str, params: &[(&str, Value)]) -> String {
    let explain = db.explain(q, params).unwrap();
    let sql = explain
        .steps
        .iter()
        .filter(|s| s.kind == "query")
        .filter_map(|s| s.sql.clone())
        .next()
        .unwrap();
    // the values go into the text: EXPLAIN QUERY PLAN takes no binds
    let mut sql = sql;
    for (i, n) in explain.parameters.iter().enumerate().rev() {
        let v = match &params.iter().find(|(k, _)| k == n).unwrap().1 {
            Value::Integer(x) => x.to_string(),
            Value::Text(t) => format!("'{}'", t.replace('\'', "''")),
            other => panic!("{other:?}"),
        };
        sql = sql.replace(&format!("?{}", i + 1), &v);
    }
    db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|r| format!("{:?}", r[3]))
        .collect::<Vec<_>>()
        .join(" | ")
}

#[test]
fn create_index_before_or_after_the_data_makes_one_index_for_the_key() {
    let db = open();
    db.cypher(
        "CREATE INDEX person_id IF NOT EXISTS FOR (p:Person) ON (p.id)",
        &[],
    )
    .unwrap();
    for i in 0..50 {
        db.cypher(
            "CREATE (:Person {id: $i, name: 'x'})",
            &[("i", Value::Integer(i))],
        )
        .unwrap();
    }
    assert_eq!(open_indexes(&db), vec!["humemdb_open_k_id"]);
    // after the data, another label, the same key: the same index, said again without effect
    db.cypher("CREATE INDEX IF NOT EXISTS FOR (c:City) ON (c.id)", &[])
        .unwrap();
    db.cypher(
        "CREATE INDEX person_name IF NOT EXISTS FOR (p:Person) ON (p.name)",
        &[],
    )
    .unwrap();
    assert_eq!(
        open_indexes(&db),
        vec!["humemdb_open_k_id", "humemdb_open_k_name"]
    );
    let p = plan_of(
        &db,
        "MATCH (n:Person {id: $id}) RETURN n.name",
        &[("id", Value::Integer(7))],
    );
    assert!(p.contains("humemdb_open_k_id"), "{p}");
    // DROP INDEX by the name given drops it
    db.cypher("DROP INDEX person_name IF EXISTS", &[]).unwrap();
    assert_eq!(open_indexes(&db), vec!["humemdb_open_k_id"]);
}

#[test]
fn a_write_that_looks_a_node_up_makes_the_index_once_and_a_read_does_not() {
    let db = open();
    for i in 0..3 {
        db.cypher("CREATE (:Person {id: $i})", &[("i", Value::Integer(i))])
            .unwrap();
    }
    // a read before: no index is made, and the notice says how
    let r = db
        .cypher("MATCH (n:Person {id: 1}) RETURN n.id", &[])
        .unwrap();
    assert!(open_indexes(&db).is_empty());
    assert!(
        r.notices.iter().any(|n| n.contains("CREATE INDEX")),
        "{:?}",
        r.notices
    );
    db.cypher(
        "MATCH (a:Person {id: $s}), (b:Person {id: $d}) SET a.seen = 1",
        &[("s", Value::Integer(0)), ("d", Value::Integer(1))],
    )
    .unwrap();
    assert_eq!(open_indexes(&db), vec!["humemdb_open_k_id"]);
    // once it exists a read has no such notice, and the schema version stays put
    let version = |db: &Database| db.query("PRAGMA schema_version", &[]).unwrap().to_values();
    let before = version(&db);
    let r = db
        .cypher("MATCH (n:Person {id: 1}) RETURN n.id", &[])
        .unwrap();
    assert!(r.notices.iter().all(|n| !n.contains("CREATE INDEX")));
    for _ in 0..3 {
        db.cypher("MERGE (p:Person {id: 1}) SET p.n = 1", &[])
            .unwrap();
    }
    assert_eq!(version(&db), before);
    let p = plan_of(&db, "MATCH (n:Person {id: 1}) RETURN n.id", &[]);
    assert!(p.contains("humemdb_open_k_id"), "{p}");
}

#[test]
fn the_index_made_in_a_write_rolls_back_with_the_transaction() {
    let db = open();
    db.cypher("CREATE (:Person {id: 1})", &[]).unwrap();
    let r: Result<(), humemdb::Error> = db.transaction(|tx| {
        tx.cypher("MERGE (p:Person {id: 2})", &[])?;
        let inside = tx
            .query(
                "SELECT name FROM sqlite_schema WHERE name LIKE 'humemdb_open_k_%'",
                &[],
            )?
            .to_values();
        assert_eq!(inside.len(), 1);
        Err(humemdb::Error::Misuse("stop".into()))
    });
    assert!(r.is_err());
    assert!(open_indexes(&db).is_empty());
    assert_eq!(int(&db, "MATCH (p:Person) RETURN count(p)"), 1);
}

#[test]
fn keys_with_a_quote_a_dot_or_a_non_ascii_character_and_values_of_several_types() {
    let db = open();
    // a quote in a key is refused by the JSON path of the dynamic properties, with the fix
    let e = db
        .cypher("CREATE (:T {`a\"b`: 1})", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("rename it"), "{e}");
    db.cypher("CREATE (:T {`c.d`: 2, `é键`: 3, `it's`: 4, k: 1})", &[])
        .unwrap();
    db.cypher(
        "CREATE (:T {k: '1'}), (:T {k: 1.0}), (:T {k: true}), (:T {k: 1.5})",
        &[],
    )
    .unwrap();
    for key in ["c.d", "é键", "it's"] {
        let q = format!("MATCH (n:T {{`{key}`: $v}}) RETURN count(n)");
        let n = |v: i64| rows(&db, &q, &[("v", Value::Integer(v))])[0][0].clone();
        // a write that looks the key up makes its index; then the lookup finds the node
        db.cypher(
            &format!("MATCH (n:T {{`{key}`: 0}}) SET n.touched = 1"),
            &[],
        )
        .unwrap();
        let expected = match key {
            "c.d" => 2,
            "é键" => 3,
            _ => 4,
        };
        assert_eq!(n(expected), Value::Integer(1), "{key}");
        assert_eq!(n(99), Value::Integer(0), "{key}");
    }
    assert_eq!(open_indexes(&db).len(), 3, "{:?}", open_indexes(&db));
    // one key, values of several types: each finds its own node, through the index
    db.cypher("MATCH (n:T {k: 0}) SET n.touched = 1", &[])
        .unwrap();
    let count = |lit: &str| int(&db, &format!("MATCH (n:T {{k: {lit}}}) RETURN count(n)"));
    assert_eq!(
        count("1"),
        2,
        "1 and 1.0 are the same number, '1' and true are not"
    );
    assert_eq!(count("1.0"), 2);
    assert_eq!(count("'1'"), 1);
    assert_eq!(count("true"), 1);
    assert_eq!(count("1.5"), 1);
    let p = plan_of(&db, "MATCH (n:T {k: 1}) RETURN n.k", &[]);
    assert!(p.contains("humemdb_open_k_k"), "{p}");
    let p = plan_of(
        &db,
        "MATCH (n:T {k: $v}) RETURN n.k",
        &[("v", Value::Text("1".into()))],
    );
    assert!(p.contains("humemdb_open_k_k"), "{p}");
}

/// The SQLite VM steps (in hundreds) that `f` takes, counted by the progress handler.
fn hundreds_of_steps(counter: &std::sync::atomic::AtomicUsize, f: impl FnOnce()) -> usize {
    use std::sync::atomic::Ordering;
    counter.store(0, Ordering::SeqCst);
    f();
    counter.load(Ordering::SeqCst)
}

#[test]
fn a_lookup_or_merge_by_key_does_not_read_every_node_of_the_label() {
    use std::sync::{Arc, atomic::AtomicUsize, atomic::Ordering};
    let counter = Arc::new(AtomicUsize::new(0));
    let c = counter.clone();
    let mut options = Options::default().with_open_graph(true);
    options.progress = Some(humemdb::Progress {
        every: 100,
        check: Arc::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
            false
        }),
    });
    let db = Database::open_in_memory_with(options).unwrap();
    let rows_: Vec<Value> = (0..20_000)
        .map(|i| Value::Map([("id".to_owned(), Value::Integer(i))].into()))
        .collect();
    db.cypher(
        "UNWIND $rows AS row CREATE (:Person {id: row.id})",
        &[("rows", Value::List(rows_))],
    )
    .unwrap();
    db.cypher("CREATE INDEX IF NOT EXISTS FOR (p:Person) ON (p.id)", &[])
        .unwrap();
    // a scan of 20,000 rows is at least 1,600 of these; the budget is far under it
    let budget = 100;
    let merge = hundreds_of_steps(&counter, || {
        db.cypher(
            "MERGE (p:Person {id: $i}) SET p.seen = 1",
            &[("i", Value::Integer(12_345))],
        )
        .unwrap();
    });
    assert!(
        merge < budget,
        "MERGE of an existing node: {merge} hundreds of steps"
    );
    let create = hundreds_of_steps(&counter, || {
        db.cypher(
            "MERGE (p:Person {id: $i}) SET p.seen = 1",
            &[("i", Value::Integer(-1))],
        )
        .unwrap();
    });
    assert!(
        create < budget,
        "MERGE of a new node: {create} hundreds of steps"
    );
    let matched = hundreds_of_steps(&counter, || {
        db.cypher(
            "MATCH (a:Person {id: $s}), (b:Person {id: $d}) SET a.x = 1",
            &[("s", Value::Integer(5)), ("d", Value::Integer(6))],
        )
        .unwrap();
    });
    assert!(
        matched < budget,
        "MATCH ... SET: {matched} hundreds of steps"
    );
    let read = hundreds_of_steps(&counter, || {
        db.cypher("MATCH (a:Person {id: 7}) RETURN a.id", &[])
            .unwrap();
    });
    assert!(read < budget, "MATCH: {read} hundreds of steps");
    // the same shapes with no index at all are the scans that the budget rules out
    let unindexed = hundreds_of_steps(&counter, || {
        db.cypher("MATCH (a:Person {name: 'nobody'}) RETURN a.id", &[])
            .unwrap();
    });
    assert!(unindexed > 1000, "the control scan took {unindexed}");
}
