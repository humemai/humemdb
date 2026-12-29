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
    // a directory of its own, removed when the test ends, even by a failure
    struct Dir(std::path::PathBuf);
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = Dir(std::env::temp_dir().join(format!("hdb752-{}-{nanos}", std::process::id())));
    std::fs::create_dir_all(&dir.0).unwrap();
    let path = dir.0.join("g.db");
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

// ---- slice 3: relationships --------------------------------------------------------------

fn people(db: &Database, n: i64) {
    let rows_: Vec<Value> = (0..n)
        .map(|i| {
            Value::Map(
                [
                    ("id".to_owned(), Value::Integer(i)),
                    ("name".to_owned(), Value::Text(format!("n{i}"))),
                ]
                .into(),
            )
        })
        .collect();
    db.cypher(
        "UNWIND $rows AS row CREATE (:Person {id: row.id, name: row.name})",
        &[("rows", Value::List(rows_))],
    )
    .unwrap();
}

#[test]
fn relationships_with_undeclared_types_and_properties_row_by_row_and_by_unwind() {
    let db = open();
    people(&db, 6);
    db.cypher(
        "CREATE INDEX person_id IF NOT EXISTS FOR (p:Person) ON (p.id)",
        &[],
    )
    .unwrap();
    db.cypher(
        "MATCH (a:Person {id: $src}), (b:Person {id: $dst}) CREATE (a)-[:KNOWS {since: $since}]->(b)",
        &[
            ("src", Value::Integer(0)),
            ("dst", Value::Integer(1)),
            ("since", Value::Integer(2020)),
        ],
    )
    .unwrap();
    let list = Value::List(
        (1..5)
            .map(|i| {
                Value::Map(
                    [
                        ("src".to_owned(), Value::Integer(i)),
                        ("dst".to_owned(), Value::Integer(i + 1)),
                        ("since".to_owned(), Value::Integer(2000 + i)),
                    ]
                    .into(),
                )
            })
            .collect(),
    );
    db.cypher(
        "UNWIND $rows AS r MATCH (a:Person {id: r.src}), (b:Person {id: r.dst}) CREATE (a)-[:KNOWS {since: r.since}]->(b)",
        &[("rows", list)],
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH ()-[r:KNOWS]->() RETURN count(r)"), 5);
    assert_eq!(
        int(&db, "MATCH (:Person)-[k:KNOWS]->(:Person) RETURN count(k)"),
        5
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (a:Person)-[r:KNOWS]->(b:Person {id: 1}) RETURN a.id, r.since, b.name, type(r)",
            &[]
        ),
        vec![vec![
            Value::Integer(0),
            Value::Integer(2020),
            Value::Text("n1".into()),
            Value::Text("KNOWS".into())
        ]]
    );
    // the other direction, and another type does not match
    assert_eq!(
        int(
            &db,
            "MATCH (b:Person {id: 2})<-[r:KNOWS]-(a:Person) RETURN count(r)"
        ),
        1
    );
    assert_eq!(int(&db, "MATCH ()-[r:LIKES]->() RETURN count(r)"), 0);
    // a whole relationship carries its properties
    let whole = format!(
        "{:?}",
        rows(&db, "MATCH ()-[r:KNOWS {since: 2020}]->() RETURN r", &[])
    );
    assert!(whole.contains("2020") && whole.contains("KNOWS"), "{whole}");
    // two types between the same pair do not mix
    db.cypher(
        "MATCH (a:Person {id: 0}), (b:Person {id: 1}) CREATE (a)-[:LIKES {why: 'x'}]->(b)",
        &[],
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH ()-[r:KNOWS]->() RETURN count(r)"), 5);
    assert_eq!(int(&db, "MATCH ()-[r:LIKES]->() RETURN count(r)"), 1);
    assert_eq!(
        rows(&db, "MATCH ()-[r:LIKES]->() RETURN r.why", &[]),
        vec![vec![Value::Text("x".into())]]
    );
}

#[test]
fn merge_set_and_delete_of_open_relationships() {
    let db = open();
    people(&db, 4);
    for _ in 0..2 {
        db.cypher(
            "MATCH (a:Person {id: 0}), (b:Person {id: 1}) MERGE (a)-[r:KNOWS]->(b) ON CREATE SET r.since = 1 SET r.seen = 2",
            &[],
        )
        .unwrap();
    }
    assert_eq!(int(&db, "MATCH ()-[r:KNOWS]->() RETURN count(r)"), 1);
    assert_eq!(
        rows(&db, "MATCH ()-[r:KNOWS]->() RETURN r.since, r.seen", &[]),
        vec![vec![Value::Integer(1), Value::Integer(2)]]
    );
    db.cypher(
        "MATCH (:Person {id: 0})-[r:KNOWS]->() SET r.since = 5, r.extra = 'e'",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(&db, "MATCH ()-[r:KNOWS]->() RETURN r.since, r.extra", &[]),
        vec![vec![Value::Integer(5), Value::Text("e".into())]]
    );
    db.cypher(
        "MATCH (a:Person {id: 2}), (b:Person {id: 3}) CREATE (a)-[:KNOWS]->(b)",
        &[],
    )
    .unwrap();
    // a node with relationships is deleted with DETACH, and its relationships go
    db.cypher("MATCH (p:Person {id: 1}) DETACH DELETE p", &[])
        .unwrap();
    assert_eq!(int(&db, "MATCH ()-[r:KNOWS]->() RETURN count(r)"), 1);
    db.cypher("MATCH ()-[r:KNOWS]->() DELETE r", &[]).unwrap();
    assert_eq!(int(&db, "MATCH ()-[r:KNOWS]->() RETURN count(r)"), 0);
}

#[test]
fn a_type_never_written_matches_nothing_and_the_refusal_names_the_option_when_off() {
    let db = open();
    people(&db, 2);
    let r = db
        .cypher("MATCH ()-[r:NOPE]->() RETURN count(r)", &[])
        .unwrap();
    assert_eq!(r.to_values()[0][0], Value::Integer(0));
    assert!(
        r.notices.iter().any(|n| n.contains("NOPE")),
        "{:?}",
        r.notices
    );
    let off = Database::open_in_memory().unwrap();
    off.execute_batch("CREATE TABLE p(id INTEGER PRIMARY KEY)")
        .unwrap();
    let e = off
        .cypher(
            "MATCH (a:p {id: 1}), (b:p {id: 2}) CREATE (a)-[:KNOWS]->(b)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("CREATE REL TABLE"), "{e}");
    assert!(e.contains("humemdb.connect(path, open_graph=True)"), "{e}");
}

#[test]
fn paths_predicates_filters_and_undirected_reads_over_open_relationships() {
    let db = open();
    people(&db, 4);
    for (a, b, since) in [(0, 1, 5), (1, 2, 6), (2, 3, 7)] {
        db.cypher(
            "MATCH (a:Person {id: $a}), (b:Person {id: $b}) CREATE (a)-[:KNOWS {since: $s}]->(b)",
            &[
                ("a", Value::Integer(a)),
                ("b", Value::Integer(b)),
                ("s", Value::Integer(since)),
            ],
        )
        .unwrap();
    }
    let ids = |q: &str| -> Vec<Value> {
        let mut v: Vec<Value> = rows(&db, q, &[])
            .into_iter()
            .map(|mut r| r.remove(0))
            .collect();
        v.sort_by_key(|x| format!("{x:?}"));
        v
    };
    assert_eq!(
        ids("MATCH (a:Person {id: 0})-[:KNOWS*1..3]->(b:Person) RETURN b.id"),
        vec![Value::Integer(1), Value::Integer(2), Value::Integer(3)]
    );
    assert_eq!(
        ids("MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE r.since > 5 RETURN a.id"),
        vec![Value::Integer(1), Value::Integer(2)]
    );
    assert_eq!(
        ids("MATCH (a:Person) WHERE (a)-[:KNOWS]->() RETURN a.id"),
        vec![Value::Integer(0), Value::Integer(1), Value::Integer(2)]
    );
    assert_eq!(
        int(&db, "MATCH (a:Person)-[r:KNOWS]-(b:Person) RETURN count(r)"),
        6
    );
    // a pattern with no type reads the open relationships too, each with its own type
    let r = rows(
        &db,
        "MATCH (a:Person {id: 0})-[r]->(b) RETURN type(r), b.id ORDER BY b.id",
        &[],
    );
    assert!(!r.is_empty(), "{r:?}");
    assert!(
        r.iter()
            .all(|row| matches!(&row[0], Value::Text(t) if !t.is_empty())),
        "{r:?}"
    );
    db.cypher(
        "MATCH (a:Person {id: 0}), (b:Person {id: 3}) CREATE (a)-[:LIKES]->(b)",
        &[],
    )
    .unwrap();
    let r = rows(
        &db,
        "MATCH (a:Person {id: 0})-[r]->(b) RETURN type(r) AS t, b.id AS i ORDER BY i",
        &[],
    );
    assert_eq!(
        r,
        vec![
            vec![Value::Text("KNOWS".into()), Value::Integer(1)],
            vec![Value::Text("LIKES".into()), Value::Integer(3)]
        ]
    );
}

#[test]
fn a_label_declared_after_open_nodes_exist_is_read_from_both_and_a_merge_waits_for_the_move() {
    let db = open();
    db.cypher("CREATE (:Thing {id: 1, name: 'open'})", &[])
        .unwrap();
    db.cypher(
        "CREATE NODE TABLE Thing(id INT64, name STRING, PRIMARY KEY (id))",
        &[],
    )
    .unwrap();
    // a new node goes to the declared table, and a read reads both
    db.cypher("CREATE (:Thing {id: 2, name: 'declared'})", &[])
        .unwrap();
    assert_eq!(int(&db, "MATCH (n:Thing) RETURN count(n)"), 2);
    // a MERGE would read the declared table only: refused while open nodes of the label exist
    let e = db
        .cypher("MERGE (:Thing {id: 1})", &[])
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("open graph still holds") && e.contains("humemdb_open_node"),
        "{e}"
    );
    // moved by the recipe, the label is whole in the table and MERGE works
    db.execute_batch(
        "INSERT INTO \"Thing\" (id, name) SELECT json_extract(props, '$.id'), json_extract(props, '$.name') \
         FROM humemdb_open_node WHERE kind = 'Thing'; \
         DELETE FROM humemdb_open_node WHERE kind = 'Thing'",
    )
    .unwrap();
    db.cypher("MERGE (:Thing {id: 1})", &[]).unwrap();
    assert_eq!(int(&db, "MATCH (n:Thing) RETURN count(n)"), 2);
}

#[test]
fn a_constraint_on_a_label_the_open_graph_holds_keeps_both_readable() {
    let db = open();
    db.cypher("CREATE (:Thing {id: 1})", &[]).unwrap();
    db.cypher(
        "CREATE CONSTRAINT t IF NOT EXISTS FOR (n:Thing) REQUIRE n.id IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:Thing {id: 2})", &[]).unwrap();
    assert_eq!(int(&db, "MATCH (n:Thing) RETURN count(n)"), 2);
}

#[test]
fn merge_of_a_relationship_looks_only_at_its_own_type() {
    let db = open();
    db.cypher("CREATE (:P {id: 1}), (:P {id: 2})", &[]).unwrap();
    db.cypher(
        "MATCH (a:P {id: 1}), (b:P {id: 2}) CREATE (a)-[:U {w: 1}]->(b)",
        &[],
    )
    .unwrap();
    db.cypher(
        "MATCH (a:P {id: 1}), (b:P {id: 2}) MERGE (a)-[:T]->(b)",
        &[],
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH ()-[r:T]->() RETURN count(r)"), 1);
    assert_eq!(int(&db, "MATCH ()-[r:U]->() RETURN count(r)"), 1);
}

#[test]
fn a_type_named_only_in_a_map_projection_is_read() {
    let db = open();
    db.cypher("CREATE (:P {id: 1}), (:P {id: 2})", &[]).unwrap();
    db.cypher(
        "MATCH (a:P {id: 1}), (b:P {id: 2}) CREATE (a)-[:KNOWS]->(b)",
        &[],
    )
    .unwrap();
    let r = rows(
        &db,
        "MATCH (a:P {id: 1}) RETURN a {has: (a)-[:KNOWS]->()}.has",
        &[],
    );
    assert_eq!(r[0][0], Value::Boolean(true), "{r:?}");
}

#[test]
fn booleans_come_back_as_booleans_and_compare_as_booleans() {
    let db = open();
    db.cypher(
        "CREATE (:T {id: 1, flag: true, n: 1, f: 1.0, s: 'x'}), \
         (:T {id: 2, flag: false, n: 10, f: 2.5, s: 'y'}), (:T {id: 3, n: 2})",
        &[],
    )
    .unwrap();
    let one = |q: &str| rows(&db, q, &[]).remove(0).remove(0);
    assert_eq!(
        one("MATCH (n:T {id: 1}) RETURN n.flag"),
        Value::Boolean(true)
    );
    assert_eq!(
        one("MATCH (n:T {id: 2}) RETURN n.flag"),
        Value::Boolean(false)
    );
    assert_eq!(one("MATCH (n:T {id: 1}) RETURN n.n"), Value::Integer(1));
    assert_eq!(
        one("MATCH (n:T {id: 1}) RETURN n.s"),
        Value::Text("x".into())
    );
    assert_eq!(one("MATCH (n:T {id: 3}) RETURN n.flag"), Value::Null);
    assert_eq!(
        one("MATCH (n:T {id: 1}) RETURN [n.flag, n.n, n.s]"),
        Value::List(vec![
            Value::Boolean(true),
            Value::Integer(1),
            Value::Text("x".into())
        ])
    );
    let m = one("MATCH (n:T {id: 1}) RETURN {a: n.flag, b: n.n}");
    assert!(format!("{m:?}").contains("Boolean(true)"), "{m:?}");
    let p = one("MATCH (n:T {id: 1}) RETURN properties(n)");
    let text = format!("{p:?}");
    assert!(
        text.contains("Boolean(true)") && !text.contains("flag\", Integer"),
        "{text}"
    );
    // numbers keep their order, not the order of their JSON text
    let r = rows(&db, "MATCH (n:T) RETURN n.n AS k ORDER BY k", &[]);
    assert_eq!(
        r,
        vec![
            vec![Value::Integer(1)],
            vec![Value::Integer(2)],
            vec![Value::Integer(10)]
        ]
    );
    // a boolean is no number, between two open properties and against null
    assert_eq!(
        int(
            &db,
            "MATCH (n:T {id: 1}) WHERE n.flag = n.n RETURN count(n)"
        ),
        0
    );
    assert_eq!(
        int(
            &db,
            "MATCH (n:T {id: 1}) WHERE n.flag <> n.n RETURN count(n)"
        ),
        1
    );
    assert_eq!(
        int(&db, "MATCH (n:T {id: 1}) WHERE n.n = n.f RETURN count(n)"),
        1
    );
    assert_eq!(
        one("MATCH (n:T {id: 1}) RETURN n.flag = toInteger(null)"),
        Value::Null
    );
    assert_eq!(
        one("MATCH (n:T {id: 1}) RETURN n.flag <> toInteger(null)"),
        Value::Null
    );
}

#[test]
fn a_declared_table_with_dynamic_properties_returns_booleans_too() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE thing(id INTEGER PRIMARY KEY, kind TEXT, props TEXT);
         INSERT INTO thing VALUES (1, 'Thing', '{\"flag\": true, \"n\": 1}');",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (thing LABEL Thing PROPERTIES (id) DYNAMIC LABEL (kind) DYNAMIC PROPERTIES (props))",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(&db, "MATCH (n:Thing) RETURN n.flag, n.n", &[])[0],
        vec![Value::Boolean(true), Value::Integer(1)]
    );
}

#[test]
fn a_trigger_that_rewrites_an_open_relationship_is_found_on_create_and_merge() {
    for (what, sql) in [
        (
            "props",
            "UPDATE humemdb_open_edge SET props = '{}' WHERE eid = NEW.eid;",
        ),
        (
            "kind",
            "UPDATE humemdb_open_edge SET kind = 'OTHER' WHERE eid = NEW.eid;",
        ),
    ] {
        let db = open();
        db.cypher("CREATE (:P {id: 1}), (:P {id: 2})", &[]).unwrap();
        db.execute_batch(&format!(
            "CREATE TRIGGER rewrite AFTER INSERT ON humemdb_open_edge BEGIN {sql} END"
        ))
        .unwrap();
        let e = db
            .cypher(
                "MATCH (a:P {id: 1}), (b:P {id: 2}) CREATE (a)-[:T {w: 5}]->(b)",
                &[],
            )
            .unwrap_err()
            .to_string();
        assert!(e.contains("does not hold the relationship"), "{what}: {e}");
        let e = db
            .cypher(
                "MATCH (a:P {id: 1}), (b:P {id: 2}) MERGE (a)-[r:T]->(b) ON CREATE SET r.w = 5",
                &[],
            )
            .unwrap_err()
            .to_string();
        assert!(e.contains("does not hold the relationship"), "{what}: {e}");
        // nothing was left behind
        let n = db
            .query("SELECT count(*) FROM humemdb_open_edge", &[])
            .unwrap()
            .to_values();
        assert_eq!(n[0][0], Value::Integer(0), "{what}");
    }
}

#[test]
fn a_set_that_reads_an_open_property_another_row_writes_is_refused() {
    let db = open();
    db.cypher("CREATE (:P {id: 1}), (:P {id: 2})", &[]).unwrap();
    db.cypher(
        "MATCH (a:P {id: 1}), (b:P {id: 2}) CREATE (a)-[:T {x: 1}]->(b), (b)-[:T {x: 2}]->(a)",
        &[],
    )
    .unwrap();
    let e = db
        .cypher(
            "MATCH (a:P)-[r:T]->(b:P)-[s:T]->(a) SET r.x = CASE WHEN s.x > 0 THEN 1 ELSE 2 END",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("fixes no order of the rows"), "{e}");
}

#[test]
fn a_named_index_that_an_automatic_one_already_serves_can_be_dropped_by_its_name() {
    let db = open();
    db.cypher("CREATE (:Person {id: 1})", &[]).unwrap();
    // a lookup in a write made the index
    db.cypher("MERGE (:Person {id: 1})", &[]).unwrap();
    assert_eq!(open_indexes(&db), vec!["humemdb_open_k_id"]);
    db.cypher(
        "CREATE INDEX person_id IF NOT EXISTS FOR (p:Person) ON (p.id)",
        &[],
    )
    .unwrap();
    db.cypher("DROP INDEX person_id", &[]).unwrap();
    assert!(open_indexes(&db).is_empty());
}

#[test]
fn a_type_declared_after_open_relationships_exist_is_read_from_both() {
    let db = open();
    db.cypher("CREATE (:P {id: 1}), (:P {id: 2})", &[]).unwrap();
    db.cypher(
        "MATCH (a:P {id: 1}), (b:P {id: 2}) CREATE (a)-[:KNOWS {since: 1}]->(b)",
        &[],
    )
    .unwrap();
    db.cypher("CREATE NODE TABLE City(id INT64, PRIMARY KEY (id))", &[])
        .unwrap();
    db.cypher(
        "CREATE REL TABLE KNOWS(FROM City TO City, since INT64)",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:City {id: 1}), (:City {id: 2})", &[])
        .unwrap();
    db.cypher(
        "MATCH (a:City {id: 1}), (b:City {id: 2}) CREATE (a)-[:KNOWS {since: 2}]->(b)",
        &[],
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH ()-[r:KNOWS]->() RETURN count(r)"), 2);
    assert_eq!(int(&db, "MATCH (:P)-[r:KNOWS]->(:P) RETURN count(r)"), 1);
}

#[test]
fn comparisons_keep_json_null_and_json_kinds_apart() {
    let db = open();
    db.cypher("CREATE (:T {id: 1})", &[]).unwrap();
    db.execute_batch(
        "UPDATE humemdb_open_node SET props = '{\"id\": 1, \"x\": null, \"s\": \"[1]\", \"l\": [1]}'",
    )
    .unwrap();
    let one = |q: &str| rows(&db, q, &[]).remove(0).remove(0);
    assert_eq!(one("MATCH (n:T) RETURN n.x = true"), Value::Null);
    assert_eq!(one("MATCH (n:T) RETURN n.x = 1"), Value::Null);
    assert_eq!(one("MATCH (n:T) RETURN n.x <> 1"), Value::Null);
    assert_eq!(one("MATCH (n:T) RETURN n.s = n.l"), Value::Boolean(false));
    assert_eq!(one("MATCH (n:T) RETURN n.s <> n.l"), Value::Boolean(true));
    assert_eq!(int(&db, "MATCH (n:T) WHERE n.l = '[1]' RETURN count(n)"), 0);
    assert_eq!(int(&db, "MATCH (n:T) WHERE n.s = '[1]' RETURN count(n)"), 1);
}

#[test]
fn relationships_of_a_declared_and_an_open_source_read_back_whole_and_untyped_patterns_do_not_double()
 {
    let db = open();
    db.cypher("CREATE (:P {id: 1}), (:P {id: 2})", &[]).unwrap();
    db.cypher(
        "MATCH (a:P {id: 1}), (b:P {id: 2}) CREATE (a)-[:KNOWS {since: 1}]->(b)",
        &[],
    )
    .unwrap();
    db.cypher("CREATE NODE TABLE City(id INT64, PRIMARY KEY (id))", &[])
        .unwrap();
    db.cypher(
        "CREATE REL TABLE KNOWS(FROM City TO City, since INT64)",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:City {id: 1}), (:City {id: 2})", &[])
        .unwrap();
    db.cypher(
        "MATCH (a:City {id: 1}), (b:City {id: 2}) CREATE (a)-[:KNOWS {since: 2}]->(b)",
        &[],
    )
    .unwrap();
    let r = rows(
        &db,
        "MATCH ()-[r:KNOWS]->() RETURN r.since AS s ORDER BY s",
        &[],
    );
    assert_eq!(r, vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]);
    let r = rows(&db, "MATCH ()-[r:KNOWS]->() RETURN r", &[]);
    assert_eq!(r.len(), 2);
    // one pattern names a type, the other none: a row of the edge table is one relationship,
    // which one MATCH binds once (#1043), and two MATCH clauses may each bind
    assert_eq!(
        int(
            &db,
            "MATCH (a:P)-[:KNOWS]->(b:P), (c:P)-[r]->(d:P) RETURN count(r)"
        ),
        0
    );
    assert_eq!(
        int(
            &db,
            "MATCH (a:P)-[:KNOWS]->(b:P) MATCH (c:P)-[r]->(d:P) RETURN count(r)"
        ),
        1
    );
    // a pattern in ORDER BY names a type too
    let r = rows(
        &db,
        "MATCH (a:P) RETURN a.id AS id ORDER BY (a)-[:KNOWS]->() DESC, id",
        &[],
    );
    assert_eq!(r, vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]);
}

#[test]
fn distinct_and_grouping_tell_true_from_one_and_return_each_as_it_was_stored() {
    let db = open();
    db.cypher(
        "CREATE (:T {id: 1, k: true}), (:T {id: 2, k: 1}), (:T {id: 3, k: 1.0}), (:T {id: 4, k: 'x'}), (:T {id: 5, k: false}), (:T {id: 6, k: true})",
        &[],
    )
    .unwrap_or_else(|_| {
        // one statement may not mix types under a key: one node each
        for q in [
            "CREATE (:T {id: 1, k: true})",
            "CREATE (:T {id: 2, k: 1})",
            "CREATE (:T {id: 3, k: 1.0})",
            "CREATE (:T {id: 4, k: 'x'})",
            "CREATE (:T {id: 5, k: false})",
            "CREATE (:T {id: 6, k: true})",
        ] {
            db.cypher(q, &[]).unwrap();
        }
        db.cypher("RETURN 1", &[]).unwrap()
    });
    let mut d: Vec<String> = rows(&db, "MATCH (n:T) RETURN DISTINCT n.k AS k", &[])
        .into_iter()
        .map(|r| format!("{:?}", r[0]))
        .collect();
    d.sort();
    // 1 and 1.0 are one value, true and false are two more, and 'x'
    assert_eq!(d.len(), 4, "{d:?}");
    assert!(
        d.contains(&"Boolean(true)".to_string()) && d.contains(&"Boolean(false)".to_string()),
        "{d:?}"
    );
    let g = rows(&db, "MATCH (n:T) RETURN n.k AS k, count(n) AS c", &[]);
    assert_eq!(g.len(), 4, "{g:?}");
    let t = g
        .iter()
        .find(|r| r[0] == Value::Boolean(true))
        .expect("true is a group");
    assert_eq!(t[1], Value::Integer(2));
}

#[test]
fn shortest_paths_over_open_relationships_are_refused_not_answered_with_another_type() {
    let db = open();
    db.cypher("CREATE (:P {id: 1}), (:P {id: 2})", &[]).unwrap();
    db.cypher(
        "MATCH (a:P {id: 1}), (b:P {id: 2}) CREATE (a)-[:S]->(b)",
        &[],
    )
    .unwrap();
    // the search does not test the type column of the open graph's table: refused with the fix
    let e = db
        .cypher(
            "MATCH p = shortestPath((a:P {id: 1})-[:R*..4]->(b:P {id: 2})) RETURN length(p)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("CREATE REL TABLE"), "{e}");
    // a listed path with a bound is exact
    assert_eq!(
        int(
            &db,
            "MATCH p = (a:P {id: 1})-[:S*1..4]->(b:P {id: 2}) RETURN length(p)"
        ),
        1
    );
    let none = rows(
        &db,
        "MATCH p = (a:P {id: 1})-[:R*1..4]->(b:P {id: 2}) RETURN length(p)",
        &[],
    );
    assert!(none.is_empty(), "{none:?}");
}

#[test]
fn set_replace_on_an_open_entity_is_refused_and_untyped_predicates_read_open_edges() {
    let db = open();
    db.cypher("CREATE (:P {id: 1, p: 1}), (:P {id: 2})", &[])
        .unwrap();
    let e = db
        .cypher("MATCH (a:P {id: 1}) SET a = {id: 1}", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("SET n += {...}"), "{e}");
    db.cypher(
        "MATCH (a:P {id: 1}), (b:P {id: 2}) CREATE (a)-[:KNOWS]->(b)",
        &[],
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH (a:P) WHERE (a)-->() RETURN count(a)"), 1);
    assert_eq!(
        int(
            &db,
            "MATCH (a:P) WHERE a.id = 1 AND a.p = 1 RETURN count(a)"
        ),
        1
    );
}

fn mixed() -> Database {
    let db = open();
    db.cypher(
        "CREATE NODE TABLE Pet(id INT64, name STRING, PRIMARY KEY (id))",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE (:Pet {id: 1, name: 'Rex'}), (:Pet {id: 2, name: 'Tom'})",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE (:Person {id: 10, name: 'Ada'}), (:Person {id: 11, name: 'Bo'})",
        &[],
    )
    .unwrap();
    db
}

#[test]
fn a_relationship_between_a_declared_row_and_an_open_node_is_written_and_read_both_ways() {
    let db = mixed();
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS {since: 2020}]->(p)",
        &[],
    )
    .unwrap();
    db.cypher(
        "MATCH (p:Pet {id: 2}), (o:Person {id: 10}) CREATE (p)-[:OWNED_BY]->(o)",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (o:Person)-[r:OWNS]->(p:Pet) RETURN o.name, p.name, r.since",
            &[]
        ),
        vec![vec![
            Value::Text("Ada".into()),
            Value::Text("Rex".into()),
            Value::Integer(2020)
        ]]
    );
    assert_eq!(
        rows(&db, "MATCH (p:Pet)<-[:OWNS]-(o:Person) RETURN p.name", &[]),
        vec![vec![Value::Text("Rex".into())]]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (p:Pet {id: 2})-[:OWNED_BY]->(o) RETURN o.name",
            &[]
        ),
        vec![vec![Value::Text("Ada".into())]]
    );
    assert_eq!(
        int(&db, "MATCH (:Person)-[r:OWNS]->(:Pet) RETURN count(r)"),
        1
    );
}

fn t(s: &str) -> Value {
    Value::Text(s.into())
}

#[test]
fn a_mixed_relationship_is_merged_once_and_deleted_by_cypher() {
    let db = mixed();
    for _ in 0..2 {
        db.cypher(
            "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) MERGE (o)-[:OWNS]->(p)",
            &[],
        )
        .unwrap();
    }
    assert_eq!(
        int(&db, "MATCH (:Person)-[r:OWNS]->(:Pet) RETURN count(r)"),
        1
    );
    // an untyped pattern reads the mixed relationship too
    assert_eq!(int(&db, "MATCH (:Person)-[r]->(:Pet) RETURN count(r)"), 1);
    db.cypher("MATCH (:Person {id: 10})-[r:OWNS]->(:Pet) DELETE r", &[])
        .unwrap();
    assert_eq!(
        int(&db, "MATCH (:Person)-[r:OWNS]->(:Pet) RETURN count(r)"),
        0
    );
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
        &[],
    )
    .unwrap();
    db.cypher("MATCH (o:Person {id: 10}) DETACH DELETE o", &[])
        .unwrap();
    assert_eq!(int(&db, "MATCH (:Pet {id: 1}) RETURN count(*)"), 1);
    assert_eq!(int(&db, "MATCH ()-[r:OWNS]->() RETURN count(r)"), 0);
}

#[test]
fn deleting_or_replacing_the_declared_row_removes_its_mixed_relationships() {
    let db = mixed();
    for id in [1, 2] {
        db.cypher(
            &format!("MATCH (p:Pet {{id: {id}}}), (o:Person {{id: 10}}) CREATE (o)-[:OWNS]->(p)"),
            &[],
        )
        .unwrap();
    }
    assert_eq!(
        int(&db, "MATCH (:Person)-[r:OWNS]->(:Pet) RETURN count(r)"),
        2
    );
    db.execute_batch("DELETE FROM Pet WHERE id = 1").unwrap();
    assert_eq!(
        int(&db, "MATCH (:Person)-[r:OWNS]->(:Pet) RETURN count(r)"),
        1
    );
    db.execute_batch("INSERT OR REPLACE INTO Pet(id, name) VALUES (2, 'Tom2')")
        .unwrap();
    assert_eq!(
        int(&db, "MATCH (:Person)-[r:OWNS]->(:Pet) RETURN count(r)"),
        0
    );
    db.execute_batch("INSERT INTO Pet(id, name) VALUES (1, 'Back')")
        .unwrap();
    assert_eq!(int(&db, "MATCH ()-[r:OWNS]->() RETURN count(r)"), 0);
}

#[test]
fn a_key_change_of_the_declared_row_keeps_its_mixed_relationships() {
    let db = mixed();
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
        &[],
    )
    .unwrap();
    db.execute_batch("UPDATE Pet SET id = 99 WHERE id = 1")
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (:Person)-[:OWNS]->(p:Pet) RETURN p.id, p.name",
            &[]
        ),
        vec![vec![Value::Integer(99), t("Rex")]]
    );
}

#[test]
fn a_file_with_no_mixed_relationship_has_no_registry_and_no_triggers() {
    let db = mixed();
    db.execute_batch("INSERT INTO Pet(id, name) VALUES (3, 'Zed')")
        .unwrap();
    let n = |sql: &str| int_sql(&db, sql);
    assert_eq!(
        n(
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'humemdb_open_%' AND type = 'trigger'"
        ),
        0
    );
    assert_eq!(
        n("SELECT count(*) FROM sqlite_schema WHERE name = 'humemdb_open_proxy'"),
        0
    );
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
        &[],
    )
    .unwrap();
    assert_eq!(
        n("SELECT count(*) FROM sqlite_schema WHERE name LIKE 'humemdb_open_del_%'"),
        1
    );
    assert_eq!(n("SELECT count(*) FROM humemdb_open_proxy"), 1);
}

fn int_sql(db: &Database, sql: &str) -> i64 {
    match &db.query(sql, &[]).unwrap().to_values()[0][0] {
        Value::Integer(i) => *i,
        other => panic!("{other:?}"),
    }
}

#[test]
fn the_registry_rows_of_a_mixed_relationship_are_not_nodes() {
    let db = mixed();
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
        &[],
    )
    .unwrap();
    assert_eq!(
        int(&db, "MATCH (n:Person)-[r]->(m:Person) RETURN count(r)"),
        0
    );
    assert_eq!(int(&db, "MATCH (n:Person)-[r]-(m:Pet) RETURN count(r)"), 1);
}

#[test]
fn a_declared_node_with_mixed_relationships_is_detach_deleted_or_refused() {
    let db = mixed();
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
        &[],
    )
    .unwrap();
    let e = db
        .cypher("MATCH (p:Pet {id: 1}) DELETE p", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("DETACH DELETE"), "{e}");
    assert_eq!(int(&db, "MATCH (:Pet) RETURN count(*)"), 2);
    db.cypher("MATCH (p:Pet {id: 1}) DETACH DELETE p", &[])
        .unwrap();
    assert_eq!(int(&db, "MATCH (:Pet) RETURN count(*)"), 1);
    assert_eq!(int(&db, "MATCH ()-[r:OWNS]->() RETURN count(r)"), 0);
    assert_eq!(int(&db, "MATCH (:Person) RETURN count(*)"), 2);
}

#[test]
fn many_mixed_relationships_by_unwind_and_a_rollback() {
    let db = mixed();
    db.cypher(
        "UNWIND [1, 2] AS i MATCH (p:Pet {id: i}), (o:Person {id: 11}) CREATE (p)-[:OWNED_BY {n: i}]->(o)",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (p:Pet)-[r:OWNED_BY]->(o:Person) RETURN p.name, r.n ORDER BY r.n",
            &[]
        ),
        vec![
            vec![t("Rex"), Value::Integer(1)],
            vec![t("Tom"), Value::Integer(2)]
        ]
    );
    let r: Result<(), humemdb::Error> = db.transaction(|tx| {
        tx.cypher(
            "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
            &[],
        )?;
        Err(humemdb::Error::Misuse("stop".into()))
    });
    assert!(r.is_err());
    assert_eq!(int(&db, "MATCH ()-[r:OWNS]->() RETURN count(r)"), 0);
    assert_eq!(int_sql(&db, "SELECT count(*) FROM humemdb_open_proxy"), 2);
}

#[test]
fn a_table_with_a_key_of_two_columns_cannot_join_an_open_node() {
    let db = open();
    db.cypher(
        "CREATE NODE TABLE Cell(a INT64, b INT64, PRIMARY KEY (a, b))",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:Cell {a: 1, b: 2}), (:Person {id: 1})", &[])
        .unwrap();
    let e = db
        .cypher(
            "MATCH (c:Cell {a: 1, b: 2}), (o:Person {id: 1}) CREATE (o)-[:IN]->(c)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("Cell") && e.contains("key is one column") && e.contains("CREATE REL TABLE"),
        "{e}"
    );
}

#[test]
fn a_trigger_that_rewrites_a_mixed_relationship_is_found_on_create_and_merge() {
    for (what, sql) in [
        (
            "props",
            "UPDATE humemdb_open_edge SET props = '{}' WHERE eid = NEW.eid;",
        ),
        (
            "kind",
            "UPDATE humemdb_open_edge SET kind = 'OTHER' WHERE eid = NEW.eid;",
        ),
        (
            "end",
            "UPDATE humemdb_open_edge SET dst = src WHERE eid = NEW.eid;",
        ),
    ] {
        let db = mixed();
        db.execute_batch(&format!(
            "CREATE TRIGGER rewrite AFTER INSERT ON humemdb_open_edge BEGIN {sql} END"
        ))
        .unwrap();
        for q in [
            "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS {w: 5}]->(p)",
            "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) MERGE (o)-[r:OWNS]->(p) ON CREATE SET r.w = 5",
        ] {
            let e = db.cypher(q, &[]).unwrap_err().to_string();
            assert!(e.contains("does not hold the relationship"), "{what}: {e}");
        }
        assert_eq!(
            int_sql(&db, "SELECT count(*) FROM humemdb_open_edge"),
            0,
            "{what}"
        );
    }
}

#[test]
fn a_declared_insert_and_lookup_cost_the_same_with_the_option_on_when_no_mixed_relationship_exists()
{
    let ddl = "CREATE NODE TABLE Pet(id INT64, name STRING, PRIMARY KEY (id))";
    let on = open();
    let off = Database::open_in_memory().unwrap();
    for db in [&on, &off] {
        db.cypher(ddl, &[]).unwrap();
    }
    on.cypher("CREATE (:Person {id: 1})", &[]).unwrap();
    for q in [
        "CREATE (:Pet {id: 7, name: 'Rex'})",
        "MATCH (p:Pet {id: 7}) RETURN p.name",
    ] {
        let steps = |db: &Database| -> Vec<Option<String>> {
            db.explain(q, &[])
                .unwrap()
                .steps
                .into_iter()
                // the one difference: the check for a temporary table of the same name also
                // lists the open graph's node table
                .map(|s| s.sql.map(|s| s.replace(", 'humemdb_open_node'", "")))
                .collect()
        };
        assert_eq!(steps(&on), steps(&off), "{q}");
    }
    // a plain SQL insert into the table runs no trigger
    on.execute_batch("INSERT INTO Pet(id, name) VALUES (8, 'Tom')")
        .unwrap();
    assert_eq!(
        int_sql(
            &on,
            "SELECT count(*) FROM sqlite_schema WHERE type = 'trigger'"
        ),
        0
    );
}

#[test]
fn a_relationship_between_two_declared_rows_with_a_type_no_table_declares_and_set_on_a_mixed_one() {
    let db = mixed();
    db.cypher(
        "MATCH (a:Pet {id: 1}), (b:Pet {id: 2}) CREATE (a)-[:FRIEND {since: 3}]->(b)",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (a:Pet)-[r:FRIEND]->(b:Pet) RETURN a.name, b.name, r.since",
            &[]
        ),
        vec![vec![t("Rex"), t("Tom"), Value::Integer(3)]]
    );
    db.cypher(
        "MATCH (a:Pet {id: 1}), (o:Person {id: 10}) CREATE (a)-[:OWNED_BY {w: 1}]->(o)",
        &[],
    )
    .unwrap();
    db.cypher(
        "MATCH (:Pet {id: 1})-[r:OWNED_BY]->(:Person) SET r.w = 2",
        &[],
    )
    .unwrap();
    assert_eq!(
        int(&db, "MATCH (:Pet)-[r:OWNED_BY]->(:Person) RETURN r.w"),
        2
    );
    db.cypher("MATCH (:Pet {id: 1})-[r:FRIEND]->(:Pet) DELETE r", &[])
        .unwrap();
    assert_eq!(int(&db, "MATCH ()-[r:FRIEND]->() RETURN count(r)"), 0);
}

#[test]
fn an_unlabeled_end_does_not_find_the_registry_row_of_a_declared_row() {
    let db = mixed();
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
        &[],
    )
    .unwrap();
    assert_eq!(
        int(&db, "MATCH (o:Person {id: 10})-[r]->(b) RETURN count(r)"),
        1
    );
    assert_eq!(
        int(
            &db,
            "MATCH (o:Person {id: 10})-[r:OWNS]->(b) RETURN count(r)"
        ),
        1
    );
    assert_eq!(
        int(&db, "MATCH (b)<-[r]-(o:Person {id: 10}) RETURN count(r)"),
        1
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (o:Person {id: 10})-[r]->(b) RETURN labels(b)",
            &[]
        )
        .len(),
        1
    );
}

#[test]
fn declared_rows_joined_by_an_open_type_are_found_untyped_and_detach_deleted_together() {
    let db = mixed();
    db.cypher(
        "MATCH (a:Pet {id: 1}), (b:Pet {id: 2}) CREATE (a)-[:FRIEND]->(b)",
        &[],
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH (:Pet)-[r]->(:Pet) RETURN count(r)"), 1);
    let done = db
        .cypher(
            "MATCH (a:Pet {id: 1}), (b:Pet {id: 2}) DETACH DELETE a, b",
            &[],
        )
        .unwrap();
    let counters = done.counters.unwrap();
    assert_eq!(
        (counters.nodes_deleted, counters.relationships_deleted),
        (2, 1)
    );
    assert_eq!(int_sql(&db, "SELECT count(*) FROM humemdb_open_edge"), 0);
}

#[test]
fn a_write_that_reads_before_any_registry_exists_runs() {
    let db = mixed();
    db.cypher("MATCH ()-[:R]->() CREATE (:Z {id: 1})", &[])
        .unwrap();
    assert_eq!(int(&db, "MATCH (z:Z) RETURN count(z)"), 0);
}

#[test]
fn a_statement_that_reads_and_writes_a_type_before_any_registry_exists_runs() {
    for (q, expected) in [
        (
            "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) WHERE NOT (o)-[:OWNS]->(p) CREATE (o)-[:OWNS]->(p)",
            1,
        ),
        (
            "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) OPTIONAL MATCH (o)-[r:OWNS]->(p) WITH o, p, r WHERE r IS NULL CREATE (o)-[:OWNS]->(p)",
            1,
        ),
        (
            "MATCH (o:Person {id: 10})-[:OWNS]->(p:Pet) MATCH (q:Pet {id: 2}) CREATE (o)-[:OWNS]->(q)",
            0,
        ),
        (
            "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) OPTIONAL MATCH (o)-[r:OWNS]->(p) MERGE (o)-[:OWNS]->(p)",
            1,
        ),
    ] {
        let db = mixed();
        db.cypher(q, &[]).unwrap_or_else(|e| panic!("{q}: {e}"));
        // create-if-missing: the second run finds it
        let again = db.cypher(q, &[]);
        assert!(again.is_ok(), "{q}");
        let n = int(&db, "MATCH (:Person)-[r:OWNS]->(:Pet) RETURN count(r)");
        assert_eq!(n, expected, "{q}");
    }
    // a first mixed relationship that is rolled back leaves no registry and no trigger
    let db = mixed();
    let r: Result<(), humemdb::Error> = db.transaction(|tx| {
        tx.cypher(
            "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
            &[],
        )?;
        Err(humemdb::Error::Misuse("stop".into()))
    });
    assert!(r.is_err());
    assert_eq!(
        int_sql(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE name = 'humemdb_open_proxy' OR name LIKE 'humemdb_open_del_%'"
        ),
        0
    );
}

#[test]
fn a_table_that_is_dropped_and_made_again_does_not_give_its_old_relationships_to_the_new_rows() {
    let db = mixed();
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
        &[],
    )
    .unwrap();
    // a rolled back drop leaves everything
    let r: Result<(), humemdb::Error> = db.transaction(|tx| {
        tx.execute_batch("DROP TABLE Pet")?;
        Err(humemdb::Error::Misuse("stop".into()))
    });
    assert!(r.is_err());
    assert_eq!(
        int(&db, "MATCH (:Person)-[r:OWNS]->(:Pet) RETURN count(r)"),
        1
    );
    db.execute_batch(
        "DROP TABLE Pet; CREATE TABLE Pet(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO Pet VALUES (1, 'New')",
    )
    .unwrap();
    // the old relationship is not the new row's, before and after another is made
    assert_eq!(
        int(&db, "MATCH (:Person)-[r:OWNS]->(:Pet) RETURN count(r)"),
        0
    );
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 11}) CREATE (o)-[:OWNS]->(p)",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (o:Person)-[:OWNS]->(p:Pet) RETURN o.id, p.name",
            &[]
        ),
        vec![vec![Value::Integer(11), t("New")]]
    );
    assert_eq!(int_sql(&db, "SELECT count(*) FROM humemdb_open_edge"), 1);
    assert_eq!(int_sql(&db, "SELECT count(*) FROM humemdb_open_proxy"), 1);
}

#[test]
fn a_key_that_compares_without_case_still_follows_and_deletes_its_relationships() {
    let db = open();
    db.execute_batch(
        "CREATE TABLE Tag(name TEXT COLLATE NOCASE PRIMARY KEY, w INTEGER); INSERT INTO Tag VALUES ('Red', 1)",
    )
    .unwrap();
    db.cypher("CREATE (:Person {id: 1})", &[]).unwrap();
    db.cypher(
        "MATCH (g:Tag {name: 'Red'}), (o:Person {id: 1}) CREATE (o)-[:HAS]->(g)",
        &[],
    )
    .unwrap();
    db.execute_batch("UPDATE Tag SET name = 'RED'").unwrap();
    assert_eq!(
        rows(&db, "MATCH (:Person)-[:HAS]->(g:Tag) RETURN g.name", &[]),
        vec![vec![t("RED")]]
    );
    // a delete by a key of another case removes the relationships
    db.execute_batch("DELETE FROM Tag WHERE name = 'red'")
        .unwrap();
    assert_eq!(int_sql(&db, "SELECT count(*) FROM humemdb_open_edge"), 0);
    assert_eq!(int_sql(&db, "SELECT count(*) FROM humemdb_open_proxy"), 0);
}

#[test]
fn a_boolean_key_stays_a_boolean_through_with() {
    let db = open();
    db.cypher(
        "CREATE (:T {id: 1, flag: true, n: 1, s: 'x'}), (:T {id: 2, flag: false, n: 0, s: 'y'})",
        &[],
    )
    .unwrap();
    let t = Value::Boolean(true);
    let f = Value::Boolean(false);
    let one = |q: &str| rows(&db, q, &[]);
    assert_eq!(
        one("MATCH (n:T {id: 1}) WITH n.flag AS f RETURN f"),
        vec![vec![t.clone()]]
    );
    assert_eq!(
        one("MATCH (n:T {id: 2}) WITH n.flag AS f WITH f AS g WITH g AS h RETURN h"),
        vec![vec![f.clone()]]
    );
    assert_eq!(
        one("MATCH (n:T) WITH n.flag AS f, n.id AS i ORDER BY i RETURN f"),
        vec![vec![t.clone()], vec![f.clone()]]
    );
    assert_eq!(
        one("MATCH (n:T) WITH DISTINCT n.flag AS f RETURN f ORDER BY f"),
        vec![vec![f.clone()], vec![t.clone()]]
    );
    assert_eq!(
        one("MATCH (n:T) WITH n.flag AS f, count(*) AS c RETURN f, c ORDER BY f"),
        vec![
            vec![f.clone(), Value::Integer(1)],
            vec![t.clone(), Value::Integer(1)]
        ]
    );
    // a test after the WITH: true equals only true, and a number never equals a boolean
    assert_eq!(
        int(
            &db,
            "MATCH (n:T) WITH n.flag AS f WHERE f = true RETURN count(*)"
        ),
        1
    );
    assert_eq!(
        int(
            &db,
            "MATCH (n:T) WITH n.flag AS f WHERE f = false RETURN count(*)"
        ),
        1
    );
    assert_eq!(
        int(
            &db,
            "MATCH (n:T) WITH n.flag AS f WHERE f <> true RETURN count(*)"
        ),
        1
    );
    assert_eq!(
        int(
            &db,
            "MATCH (n:T) WITH n.n AS m WHERE m = true RETURN count(*)"
        ),
        0
    );
    assert_eq!(
        int(&db, "MATCH (n:T) WITH n.n AS m WHERE m = 1 RETURN count(*)"),
        1
    );
    // the other kinds of value come back as they were
    assert_eq!(
        one("MATCH (n:T {id: 1}) WITH n.n AS m, n.s AS s RETURN m, s"),
        one("MATCH (n:T {id: 1}) RETURN n.n, n.s")
    );
    assert_eq!(
        one("MATCH (n:T {id: 1}) WITH n.nope AS z RETURN z"),
        vec![vec![Value::Null]]
    );
    // 1 and 1.0 stay one value for a group and for DISTINCT, and so do a null and a missing key
    db.cypher("CREATE (:V {id: 1}), (:V {id: 2, v: null})", &[])
        .unwrap();
    assert_eq!(
        int(&db, "MATCH (n:V) WITH DISTINCT n.v AS v RETURN count(*)"),
        1
    );
    db.cypher("CREATE (:U {v: 1}), (:U {v: 1.0}), (:U {v: true})", &[])
        .unwrap();
    assert_eq!(
        int(
            &db,
            "MATCH (n:U) WITH n.v AS v, count(*) AS c ORDER BY c DESC RETURN c LIMIT 1"
        ),
        2
    );
    assert_eq!(
        int(&db, "MATCH (n:U) WITH DISTINCT n.v AS v RETURN count(*)"),
        2
    );
    // inside a list built after the WITH
    assert_eq!(
        one("MATCH (n:T) WITH n.flag AS f ORDER BY f DESC WITH collect(f) AS l RETURN l"),
        vec![vec![Value::List(vec![t.clone(), f.clone()])]]
    );
    assert_eq!(
        one("MATCH (n:T {id: 1}) WITH n.flag AS f RETURN [f, 1]"),
        vec![vec![Value::List(vec![t, Value::Integer(1)])]]
    );
}

#[test]
fn after_the_only_joined_table_is_dropped_its_relationships_and_registry_rows_are_not_read() {
    let db = mixed();
    db.cypher(
        "MATCH (p:Pet {id: 1}), (o:Person {id: 10}) CREATE (o)-[:OWNS]->(p)",
        &[],
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH (o:Person)-[r]->(p) RETURN count(r)"), 1);
    db.execute_batch("DROP TABLE Pet").unwrap();
    // the drop took the triggers; the registry row and the edge remain, and name nothing
    for q in [
        "MATCH (o:Person)-[r]->(p) RETURN count(r)",
        "MATCH (o)<-[r]-(p:Person) RETURN count(r)",
        "MATCH (o:Person)-[r:OWNS]->(p) RETURN count(r)",
    ] {
        assert_eq!(int(&db, q), 0, "{q}");
    }
    assert_eq!(int(&db, "MATCH (p:Person) RETURN count(p)"), 2);
}

#[test]
fn rows_written_in_sql_under_a_declared_label_are_read_by_the_next_statement() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("hdb752-held-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("g.db");
    let opts = || Options::default().with_open_graph(true);
    let db = Database::open_with(&path, opts()).unwrap();
    db.execute_batch("CREATE TABLE Pet(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    db.cypher("CREATE (:Pet {id: 1, name: 'Rex'})", &[])
        .unwrap();
    let count = "MATCH (p:Pet) RETURN count(p)";
    assert_eq!(int(&db, count), 1);
    // written on this connection, in SQL, with no schema change after it
    db.execute_batch(
        "INSERT INTO humemdb_open_node (kind, props) VALUES ('Pet', '{\"name\": \"Tom\"}')",
    )
    .unwrap();
    assert_eq!(int(&db, count), 2);
    // written by another connection to the same file
    let other = Database::open_with(&path, opts()).unwrap();
    other
        .execute_batch(
            "INSERT INTO humemdb_open_node (kind, props) VALUES ('Pet', '{\"name\": \"Bo\"}')",
        )
        .unwrap();
    assert_eq!(int(&db, count), 3);
    // and an edge of a type that a declared table carries
    db.execute_batch(
        "CREATE TABLE Owner(id INTEGER PRIMARY KEY); INSERT INTO Owner VALUES (1); \
         CREATE TABLE Owns(owner INTEGER REFERENCES Owner(id), pet INTEGER REFERENCES Pet(id))",
    )
    .unwrap();
    let edges = "MATCH ()-[r:Owns]->() RETURN count(r)";
    assert_eq!(int(&db, edges), 0);
    other
        .execute_batch(
            "INSERT INTO humemdb_open_edge (src, dst, kind) \
             SELECT min(nid), max(nid), 'Owns' FROM humemdb_open_node",
        )
        .unwrap();
    assert_eq!(int(&db, edges), 1);
    drop((db, other));
    let _ = std::fs::remove_dir_all(&dir);
}

// #1043: a second pattern, fixed, bounded, or walked, leaves the relationship of the typed hop
#[test]
fn a_typed_and_an_untyped_pattern_of_one_match_take_different_relationships() {
    let db = open();
    db.cypher("CREATE (:N {i: 1})", &[]).unwrap();
    db.cypher("MATCH (a:N) CREATE (a)-[:R]->(:N {i: 2})", &[])
        .unwrap();
    for query in [
        "MATCH (x:N)-[:R]->(y)-[]-(z) RETURN count(*)",
        "MATCH (x:N)-[]->(y), (a:N)-[:R]->(b) RETURN count(*)",
        "MATCH (x:N)-[:R]->(y)-[*1..2]-(z) RETURN count(*)",
        "MATCH (x:N)-[:R]->(y)-[*]-(z) RETURN count(*)",
        "MATCH (x:N)-[:R]->(y), (x)-[:R|S]->(y) RETURN count(*)",
    ] {
        assert_eq!(int(&db, query), 0, "{query}");
    }
    db.cypher("MATCH (a:N {i: 1}), (b:N {i: 2}) CREATE (a)-[:S]->(b)", &[])
        .unwrap();
    assert_eq!(int(&db, "MATCH (x:N)-[:R]->(y)-[]-(z) RETURN count(*)"), 1);
}

// #1044: the check for a row that already names a new node passes over the rows the statement
// makes itself, of any type
#[test]
fn one_create_makes_relationships_of_two_types_between_new_nodes() {
    for create in [
        "CREATE (:N)-[:R]->(:N)-[:S]->(:N)",
        "CREATE (:N)-[:R]->(:N), (:N)-[:S]->(:N)",
        "CREATE (:N)-[:R]->(:N)-[:R]->(:N)-[:S]->(:N)",
    ] {
        let db = open();
        db.cypher(create, &[]).unwrap();
        let rels = create.matches("->").count() as i64;
        assert_eq!(
            int(&db, "MATCH ()-[r]->() RETURN count(r)"),
            rels,
            "{create}"
        );
    }
}

// #1047: one relationship has one id, the typed form, whichever pattern finds it
#[test]
fn a_typed_and_an_untyped_pattern_give_a_relationship_the_same_id() {
    let db = open();
    db.cypher("CREATE (:N {i: 1})-[:R]->(:N {i: 2})", &[])
        .unwrap();
    let id = Value::Text("[\"R\",\"humemdb_open_edge\",1]".into());
    for typed in ["[r:R]", "[r:R|S]"] {
        let query = format!("MATCH ()-{typed}->() MATCH ()-[s]->() RETURN id(r), id(s), count(*)");
        assert_eq!(
            rows(&db, &query, &[]),
            vec![vec![id.clone(), id.clone(), Value::Integer(1)]],
            "{typed}"
        );
    }
    assert_eq!(
        rows(&db, "OPTIONAL MATCH (:Nothing)-[s]->() RETURN id(s)", &[]),
        vec![vec![Value::Null]]
    );
}

fn with_person() -> Database {
    let db = open();
    db.execute_batch("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
        .unwrap();
    db
}

// every way to create the node of a declared table: alone, a batch, with a relationship, a MERGE
const PERSON_WRITES: [&str; 4] = [
    "CREATE (:person {id: 1, name: 'b'})",
    "UNWIND [1] AS i CREATE (:person {id: i, name: 'b'})",
    "CREATE (:person {id: 1, name: 'b'})-[:Q]->(:N)",
    "MERGE (p:person {id: 1}) ON CREATE SET p.name = 'b'",
];

// #1048: an edge's node id is not a declared table's key
#[test]
fn a_new_row_whose_key_is_the_node_id_of_another_edge_is_created() {
    for write in PERSON_WRITES {
        // before the table has a relationship, and after
        for linked in [false, true] {
            let db = with_person();
            db.cypher("CREATE (:N)-[:R]->(:N)", &[]).unwrap();
            if linked {
                db.cypher("CREATE (:person {id: 7, name: 'a'})-[:Q]->(:N)", &[])
                    .unwrap();
            }
            db.cypher(write, &[])
                .unwrap_or_else(|e| panic!("{write}, {linked}: {e}"));
            assert_eq!(int(&db, "MATCH (p:person {id: 1}) RETURN count(p)"), 1);
        }
    }
}

// #1048, #1052: the registry can still hold a relationship under the new key,
// even when the write itself mentions no relationships.
#[test]
fn a_new_row_that_would_take_a_leftover_relationship_is_refused() {
    for write in PERSON_WRITES.into_iter().chain([
        "MATCH (n:N) CREATE (:person {id: 1, name: 'b'})",
        "UNWIND [1] AS i CREATE (:person {id: i, name: 'b'})-[:W]->(:N)",
        "MATCH (n:N) CREATE (:person {id: 1, name: 'b'})-[:Q]->(n)",
    ]) {
        for existing in [
            "CREATE (:person {id: 1, name: 'a'})-[:Q]->(:N)",
            "CREATE (:N)-[:Q]->(:person {id: 1, name: 'a'})",
        ] {
            let db = with_person();
            db.cypher(existing, &[]).unwrap();
            // a row replaced by another on a unique column fires no delete trigger when
            // `recursive_triggers` is off, as in another program that writes the file
            db.execute_batch(
                "PRAGMA recursive_triggers = OFF; \
                 INSERT OR REPLACE INTO person VALUES (2, 'a'); \
                 PRAGMA recursive_triggers = ON",
            )
            .unwrap();
            let error = db.cypher(write, &[]).unwrap_err().to_string();
            assert!(
                error.contains("would start with a relationship"),
                "{write}: {error}"
            );
            assert_eq!(int(&db, "MATCH (p:person) RETURN count(p)"), 1, "{write}");
        }
    }
}

// the registry's key has no affinity: a key column compared with it as it is would not search
// the registry's index, and each new node would read every registry row of its table
#[test]
fn the_leftover_check_searches_the_registry_by_the_key() {
    let db = with_person();
    db.cypher("CREATE (:person {id: 7, name: 'a'})-[:Q]->(:N)", &[])
        .unwrap();
    let steps = db
        .explain("CREATE (:person {id: 1, name: 'b'})-[:Q]->(:N)", &[])
        .unwrap()
        .steps;
    assert!(
        steps
            .iter()
            .filter_map(|s| s.sql.as_deref())
            .any(|q| q.contains("WHERE tbl = 'person' AND key = +n.\"id\""))
    );
    let plan = db
        .query(
            "EXPLAIN QUERY PLAN SELECT 1 FROM person AS n \
             WHERE (SELECT nid FROM humemdb_open_proxy WHERE tbl = 'person' AND key = +n.id) = 1",
            &[],
        )
        .unwrap()
        .to_values();
    assert!(format!("{plan:?}").contains("tbl=? AND key=?"), "{plan:?}");
}

// #950: the open graph's sources, one for each type, ask one question of its one edge table
#[test]
fn a_create_checks_the_edge_table_once_for_each_new_node_and_end() {
    let db = open();
    let checks = |types: &str| {
        db.explain(&format!("CREATE (:N)-[:{types}]->(:N)"), &[])
            .unwrap()
            .steps
            .iter()
            .filter_map(|s| s.sql.as_deref())
            .map(|q| q.matches("already refers to the new node").count())
            .sum::<usize>()
    };
    let one = checks("R");
    assert!(one > 0);
    assert_eq!(
        checks("R]->(:N)-[:S]->(:N)-[:T"),
        one * 2,
        "four nodes against two"
    );
}

/// A declared `Pet` table, whose rows 100 and 1 an open and, if `linked`, a registry knows: the
/// open `R` relationship has the internal node ids 1 and 2, and the row with the key 1 has no
/// relationship. With `likes`, a declared relationship table too.
fn pets(likes: bool, linked: bool) -> Database {
    let db = open();
    db.cypher("CREATE NODE TABLE Pet(id INT64, PRIMARY KEY (id))", &[])
        .unwrap();
    db.cypher("CREATE (:N)-[:R]->(:N)", &[]).unwrap();
    db.cypher("CREATE (:Pet {id: 100}), (:Pet {id: 1})", &[])
        .unwrap();
    if likes {
        db.cypher("CREATE REL TABLE LIKES(FROM Pet TO Pet)", &[])
            .unwrap();
        db.cypher(
            "MATCH (a:Pet {id: 100}) CREATE (a)-[:LIKES]->(:Pet {id: 101})",
            &[],
        )
        .unwrap();
    }
    if linked {
        db.cypher("MATCH (a:Pet {id: 100}) CREATE (a)-[:Q]->(:N)", &[])
            .unwrap();
    }
    db
}

fn relationships(db: &Database) -> i64 {
    int(db, "MATCH ()-[r]->() RETURN count(r)")
}

// #1051: an edge's node id is not a declared table's key, for a DELETE either
#[test]
fn a_declared_row_whose_key_is_the_node_id_of_another_edge_is_deleted() {
    for delete in ["DELETE", "DETACH DELETE"] {
        for likes in [false, true] {
            let db = pets(likes, true);
            let before = relationships(&db);
            db.cypher(&format!("MATCH (p:Pet {{id: 1}}) {delete} p"), &[])
                .unwrap_or_else(|e| panic!("{delete}, {likes}: {e}"));
            assert_eq!(int(&db, "MATCH (p:Pet {id: 1}) RETURN count(p)"), 0);
            assert_eq!(relationships(&db), before, "{delete}, {likes}");
        }
    }
}

// a node with a relationship stays refused, as in Neo4j, and DETACH DELETE takes its own only
#[test]
fn a_declared_row_with_a_relationship_is_deleted_by_detach_only() {
    for likes in [false, true] {
        let db = pets(likes, true);
        let before = relationships(&db);
        let own = int(&db, "MATCH (:Pet {id: 100})-[r]-() RETURN count(r)");
        assert_eq!(own, 1 + i64::from(likes));
        let error = db
            .cypher("MATCH (p:Pet {id: 100}) DELETE p", &[])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("because it still has relationships"),
            "{error}"
        );
        assert!(!error.contains("of the type :"), "{error}");
        assert_eq!(relationships(&db), before);
        db.cypher("MATCH (p:Pet {id: 100}) DETACH DELETE p", &[])
            .unwrap();
        assert_eq!(relationships(&db), before - own);
    }
}

// #1054 and the sources of the one edge table: a DELETE of a relationship, typed or not, with a
// declared relationship table, a registry, or both
#[test]
fn an_open_relationship_is_deleted_next_to_declared_tables_and_rows() {
    for likes in [false, true] {
        for linked in [false, true] {
            let q = i64::from(linked);
            let l = i64::from(likes);
            for (delete, left) in [
                ("MATCH ()-[s]->() DELETE s", 0),
                ("MATCH ()-[s:R]->() DELETE s", q + l),
                ("MATCH (:Pet)-[s]->() DELETE s", 1),
                ("MATCH (n:N) DETACH DELETE n", l),
            ] {
                let db = pets(likes, linked);
                db.cypher(delete, &[])
                    .unwrap_or_else(|e| panic!("{delete}, {likes}, {linked}: {e}"));
                assert_eq!(relationships(&db), left, "{delete}, {likes}, {linked}");
            }
        }
    }
}

// #1055: the registry is searched by the table and the key, in a read and in the triggers
#[test]
fn the_registry_is_searched_by_the_key_in_a_read_and_in_the_triggers() {
    let db = pets(false, true);
    let read = db
        .explain("MATCH (p:Pet)-[:Q]->(n) RETURN n", &[])
        .unwrap()
        .steps
        .into_iter()
        .filter_map(|s| s.sql)
        .find(|q| q.contains("WHERE tbl = 'Pet'"))
        .unwrap();
    let plan = db
        .query(&format!("EXPLAIN QUERY PLAN {read}"), &[])
        .unwrap()
        .to_values();
    let plan = format!("{plan:?}");
    assert!(plan.contains("tbl=? AND key=?"), "{plan}");
    assert!(!plan.contains("(tbl=?)"), "{plan}");
    // EXPLAIN QUERY PLAN does not show what a trigger runs, so the text is read
    for sql in texts(
        &db,
        "SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND name LIKE 'humemdb_open_%'",
    ) {
        assert!(sql.contains("key = +OLD."), "{sql}");
        assert!(!sql.contains("key = OLD."), "{sql}");
    }
}

// Neo4j deletes a relationship and its nodes in one DELETE: the row is listed under the code of
// one source of the edge table, and every other source of it must take it as listed
#[test]
fn a_relationship_and_its_nodes_are_deleted_by_one_delete() {
    for likes in [false, true] {
        for delete in [
            "MATCH (a:N)-[r:R]->(b:N) DELETE r, a, b",
            "MATCH (a:N)-[r]->(b:N) DELETE r, a, b",
            "MATCH (p:Pet)-[r:Q]->(n) DELETE r, p",
            "MATCH (p:Pet)-[r:Q]->(n) DELETE r, p, n",
        ] {
            // the Pet has a LIKES relationship too, which keeps it
            if likes && delete.contains("Pet") {
                continue;
            }
            let db = pets(likes, true);
            let before = relationships(&db);
            db.cypher(delete, &[])
                .unwrap_or_else(|e| panic!("{delete}, {likes}: {e}"));
            assert_eq!(relationships(&db), before - 1, "{delete}, {likes}");
        }
    }
}

// a CREATE that names the type gives the DELETE sources for tables that have no registry yet
#[test]
fn a_create_and_a_delete_of_one_type_run_before_there_is_a_registry() {
    // the second creates one relationship for each of the two nodes that it matched
    for (query, left) in [
        ("MATCH ()-[r:R]->() CREATE (:N)-[:R]->(:N) DELETE r", 1),
        ("MATCH (n:N) CREATE (:N)-[:R]->(:N) DETACH DELETE n", 2),
    ] {
        let db = pets(false, false);
        db.cypher(query, &[])
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        assert_eq!(relationships(&db), left, "{query}");
    }
}
