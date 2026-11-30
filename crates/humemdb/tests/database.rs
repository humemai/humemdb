//! The minimal database of #21: a file or memory, the bundled SQLite with FTS5 and vec1, SQL
//! and Cypher in one transaction, and the program cache of #131.

use std::path::PathBuf;

use humemdb::{Database, Error, Options, Value};

/// A file name in the temporary directory, removed with its WAL files when dropped.
struct TempFile(PathBuf);

impl TempFile {
    fn new(name: &str) -> TempFile {
        let p = std::env::temp_dir().join(format!("humemdb-test-{}-{name}.db", std::process::id()));
        TempFile(p)
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let mut p = self.0.clone().into_os_string();
            p.push(suffix);
            let _ = std::fs::remove_file(p);
        }
    }
}

fn one(rows: &humemdb::Rows) -> Value {
    assert_eq!(rows.rows.len(), 1, "{rows:?}");
    rows.rows[0][0].clone()
}

#[test]
fn a_file_opens_in_wal_mode_with_foreign_keys_on_the_bundled_sqlite() {
    let f = TempFile::new("open");
    let db = Database::open(&f.0).unwrap();
    assert_eq!(db.path(), Some(f.0.as_path()));
    let conn = db.connect().unwrap();
    let q = |sql: &str| one(&conn.query(sql, &[]).unwrap());
    assert_eq!(q("PRAGMA journal_mode"), Value::from("wal"));
    assert_eq!(q("PRAGMA foreign_keys"), Value::from(1));
    assert_eq!(q("PRAGMA busy_timeout"), Value::from(5000));
    assert_eq!(q("SELECT sqlite_version()"), Value::from("3.54.1"));
    assert_eq!(
        q("SELECT count(*) FROM pragma_compile_options WHERE compile_options = 'ENABLE_FTS5'"),
        Value::from(1)
    );
    // foreign keys are enforced
    conn.execute_batch(
        "CREATE TABLE a(id INTEGER PRIMARY KEY); CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INTEGER REFERENCES a(id));",
    )
    .unwrap();
    assert!(conn.execute("INSERT INTO b VALUES (1, 99)", &[]).is_err());
    drop(conn);
    // the file keeps WAL, and a second handle opens it
    let again = Database::open(&f.0).unwrap().connect().unwrap();
    assert_eq!(
        one(&again.query("SELECT count(*) FROM a", &[]).unwrap()),
        Value::from(0)
    );
}

#[test]
fn fts5_and_vec1_need_no_extension_load() {
    let db = Database::open_in_memory().unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE notes USING fts5(body);
         INSERT INTO notes(rowid, body) VALUES (1, 'the cat sat'), (2, 'a dog ran');
         CREATE VIRTUAL TABLE vecs USING vec1(vector);
         INSERT INTO vecs(rowid, vector) VALUES (1, vec1_from_json('[1, 0, 0]')),
           (2, vec1_from_json('[0, 1, 0]')), (3, vec1_from_json('[0.9, 0.1, 0]'));",
    )
    .unwrap();
    let hit = conn
        .query("SELECT rowid FROM notes WHERE notes MATCH 'dog'", &[])
        .unwrap();
    assert_eq!(one(&hit), Value::from(2));
    let near = conn
        .query(
            "SELECT rowid FROM vecs(vec1_from_json(?1), '{K: 2}') ORDER BY distance",
            &["[1, 0, 0]".into()],
        )
        .unwrap();
    let ids: Vec<Value> = near.rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(ids, vec![Value::from(1), Value::from(3)]);
    // a second connection has vec1 too
    let other = db.connect().unwrap();
    assert_eq!(
        one(&other.query("SELECT count(*) FROM vecs", &[]).unwrap()),
        Value::from(3)
    );
}

#[test]
fn connections_to_one_database_in_memory_share_it_and_two_databases_do_not() {
    let a = Database::open_in_memory().unwrap();
    let b = Database::open_in_memory().unwrap();
    assert_eq!(a.path(), None);
    a.connect()
        .unwrap()
        .execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1)")
        .unwrap();
    let seen = a.connect().unwrap().query("SELECT x FROM t", &[]).unwrap();
    assert_eq!(one(&seen), Value::from(1));
    assert!(b.connect().unwrap().query("SELECT x FROM t", &[]).is_err());
}

const SCHEMA: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE knows(src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id), PRIMARY KEY (src, dst));
INSERT INTO person VALUES (1, 'Ada'), (2, 'Grace');
INSERT INTO knows VALUES (1, 2);
";

const NAMES: &str = "MATCH (p:person) RETURN p.name AS name ORDER BY name";

fn names(conn: &humemdb::Connection) -> Vec<Value> {
    conn.cypher(NAMES, &[])
        .unwrap()
        .rows
        .into_iter()
        .map(|r| r[0].clone())
        .collect()
}

fn index_count(conn: &humemdb::Connection) -> Value {
    one(&conn
        .query(
            "SELECT count(*) FROM sqlite_schema WHERE type = 'index' AND sql LIKE '%person%'",
            &[],
        )
        .unwrap())
}

#[test]
fn cypher_reads_the_transactions_own_sql_writes_and_rollback_undoes_both() {
    let f = TempFile::new("txn");
    let db = Database::open(&f.0).unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    let other = db.connect().unwrap();

    conn.begin().unwrap();
    assert!(conn.in_transaction());
    conn.execute(
        "INSERT INTO person VALUES (?1, ?2)",
        &[3.into(), "Barbara".into()],
    )
    .unwrap();
    conn.execute("INSERT INTO knows VALUES (2, 3)", &[])
        .unwrap();
    // the Cypher read sees the uncommitted SQL rows, and follows the new relationship
    assert_eq!(
        names(&conn),
        vec!["Ada".into(), "Barbara".into(), "Grace".into()]
    );
    let friend = conn
        .cypher(
            "MATCH (a:person {name: $n})-[:knows]->(b:person) RETURN b.name AS b",
            &[("n", "Grace".into())],
        )
        .unwrap();
    assert_eq!(one(&friend), Value::from("Barbara"));
    // a Cypher schema command in the same transaction
    conn.cypher(
        "CREATE INDEX person_name IF NOT EXISTS FOR (p:person) ON (p.name)",
        &[],
    )
    .unwrap();
    assert_eq!(index_count(&conn), Value::from(1));
    // another connection sees none of it
    assert_eq!(names(&other), vec!["Ada".into(), "Grace".into()]);

    conn.rollback().unwrap();
    assert!(!conn.in_transaction());
    assert_eq!(names(&conn), vec!["Ada".into(), "Grace".into()]);
    assert_eq!(index_count(&conn), Value::from(0));
    assert_eq!(
        one(&conn
            .query(
                "SELECT count(*) FROM sqlite_schema WHERE name = 'humemdb_objects'",
                &[]
            )
            .unwrap()),
        Value::from(0)
    );

    // and commit keeps both
    conn.begin().unwrap();
    conn.execute("INSERT INTO person VALUES (3, 'Barbara')", &[])
        .unwrap();
    conn.cypher(
        "CREATE INDEX person_name IF NOT EXISTS FOR (p:person) ON (p.name)",
        &[],
    )
    .unwrap();
    conn.commit().unwrap();
    assert_eq!(
        names(&other),
        vec!["Ada".into(), "Barbara".into(), "Grace".into()]
    );
    assert_eq!(index_count(&other), Value::from(1));
    // DROP reads the record that the committed command wrote
    other.cypher("DROP INDEX person_name", &[]).unwrap();
    assert_eq!(index_count(&conn), Value::from(0));
}

#[test]
fn a_failed_cypher_statement_rolls_back_only_itself() {
    let db = Database::open_in_memory().unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    conn.begin().unwrap();
    conn.execute("INSERT INTO person VALUES (3, 'Ada')", &[])
        .unwrap();
    // a uniqueness constraint over repeated names fails as Neo4j's does
    let err = conn
        .cypher(
            "CREATE CONSTRAINT person_name IF NOT EXISTS FOR (p:person) REQUIRE p.name IS UNIQUE",
            &[],
        )
        .unwrap_err();
    match err {
        Error::Statement { code, .. } => {
            assert_eq!(code, "Neo.ClientError.Schema.ConstraintCreationFailed")
        }
        other => panic!("{other:?}"),
    }
    // the transaction and its SQL row are still there
    assert!(conn.in_transaction());
    assert_eq!(
        names(&conn),
        vec!["Ada".into(), "Ada".into(), "Grace".into()]
    );
    conn.commit().unwrap();
}

#[test]
fn errors_name_the_fix() {
    let db = Database::open_in_memory().unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    // refused by the compiler: the support matrix row and the fix
    match conn.cypher("MATCH (p:person) SET p.name = 'x'", &[]) {
        Err(Error::Refused { feature, .. }) => assert!(!feature.is_empty()),
        other => panic!("{other:?}"),
    }
    match conn.cypher("RETURN vector.similarity.cosine([1.0], [1.0]) AS s", &[]) {
        Err(Error::Refused { fix, .. }) => {
            assert!(fix.contains("db.index.vector.queryNodes"), "{fix}")
        }
        other => panic!("{other:?}"),
    }
    // an error of meaning names the fix too
    match conn.cypher(
        "CALL db.index.vector.queryNodes('nothing', 2, [1.0, 0.0]) YIELD node RETURN node",
        &[],
    ) {
        Err(Error::Cypher(humemdb_cypher::Error::Semantic(e))) => {
            assert_eq!(e.code, "IndexNotFound");
            assert!(e.message.contains("Declare it"), "{}", e.message);
        }
        other => panic!("{other:?}"),
    }
    // refused by a check step, which reads the record: the user's own index stays
    conn.execute("CREATE INDEX mine ON person(name)", &[])
        .unwrap();
    match conn.cypher("DROP INDEX mine", &[]) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "schema.drop.user");
            assert!(!fix.is_empty());
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(index_count(&conn), Value::from(1));
    // a parameter that was not given
    match conn.cypher("MATCH (p:person) WHERE p.id = $id RETURN p.name", &[]) {
        Err(Error::ParameterMissing(name)) => assert_eq!(name, "id"),
        other => panic!("{other:?}"),
    }
    // the parameter check of a LIMIT runs before any step
    match conn.cypher(
        "MATCH (p:person) RETURN p.name LIMIT $n",
        &[("n", (-1).into())],
    ) {
        Err(Error::Statement { code, message }) => {
            assert_eq!(code, "Neo.ClientError.Statement.ArgumentError");
            assert!(message.contains("negative"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    let limited = conn
        .cypher(
            "MATCH (p:person) RETURN p.name AS n ORDER BY n LIMIT $n",
            &[("n", 1.into())],
        )
        .unwrap();
    assert_eq!(one(&limited), Value::from("Ada"));
    // a label the mapping does not have matches nothing, with a notice
    let none = conn.cypher("MATCH (x:nobody) RETURN x", &[]).unwrap();
    assert!(none.rows.is_empty());
    assert_eq!(none.notices.len(), 1, "{none:?}");
}

#[test]
fn values_come_back_typed() {
    let db = Database::open_in_memory().unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    let r = conn
        .cypher(
            "MATCH (p:person {id: $id}) RETURN p, p.id = 1 AS yes, [p.id, 2] AS l, {k: 1.5} AS m",
            &[("id", 1.into())],
        )
        .unwrap();
    assert_eq!(r.columns, ["p", "yes", "l", "m"]);
    let row = &r.rows[0];
    match &row[0] {
        Value::Map(node) => {
            assert_eq!(node["name"], Value::from("Ada"));
            assert_eq!(node["_labels"], Value::List(vec!["person".into()]));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(row[1], Value::Boolean(true));
    assert_eq!(row[2], Value::List(vec![1.into(), 2.into()]));
    assert_eq!(
        row[3],
        Value::Map([("k".to_owned(), Value::from(1.5))].into_iter().collect())
    );
}

#[test]
fn the_program_cache_hits_and_a_schema_change_invalidates_it() {
    let db = Database::open_in_memory().unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    let q = "MATCH (n:thing) RETURN count(n) AS c";
    assert_eq!(one(&conn.cypher(q, &[]).unwrap()), Value::from(0));
    assert_eq!(one(&conn.cypher(q, &[]).unwrap()), Value::from(0));
    let s = db.cache_stats();
    assert_eq!((s.misses, s.hits), (1, 1), "{s:?}");
    // a second connection shares the cache
    let other = db.connect().unwrap();
    other.cypher(q, &[]).unwrap();
    assert_eq!(db.cache_stats().hits, 2);

    // a new table: the label exists now, so the statement compiles again and finds the rows
    conn.execute_batch(
        "CREATE TABLE thing(id INTEGER PRIMARY KEY); INSERT INTO thing VALUES (1), (2);",
    )
    .unwrap();
    assert_eq!(one(&conn.cypher(q, &[]).unwrap()), Value::from(2));
    let s = db.cache_stats();
    assert_eq!((s.misses, s.hits), (2, 2), "{s:?}");
    assert_eq!(one(&other.cypher(q, &[]).unwrap()), Value::from(2));
    assert_eq!(db.cache_stats().hits, 3);

    // a schema change inside a transaction is not cached: rollback takes it back
    conn.begin().unwrap();
    conn.execute_batch("DROP TABLE thing").unwrap();
    assert_eq!(one(&conn.cypher(q, &[]).unwrap()), Value::from(0));
    assert_eq!(db.cache_stats().bypasses, 1);
    conn.rollback().unwrap();
    assert_eq!(one(&conn.cypher(q, &[]).unwrap()), Value::from(2));
    // a transaction begun in SQL is tracked too
    conn.execute("BEGIN", &[]).unwrap();
    assert_eq!(one(&conn.cypher(q, &[]).unwrap()), Value::from(2));
    conn.execute_batch("CREATE TABLE other(id INTEGER PRIMARY KEY)")
        .unwrap();
    assert_eq!(one(&conn.cypher(q, &[]).unwrap()), Value::from(2));
    conn.execute("ROLLBACK", &[]).unwrap();
    let s = db.cache_stats();
    assert_eq!(s.bypasses, 2, "{s:?}");

    // the record of a schema command is part of the mapping version
    let search = "CALL db.index.fulltext.queryNodes('person_names', 'ada') YIELD node \
                  RETURN node.name AS name";
    assert!(conn.cypher(search, &[]).is_err());
    conn.cypher(
        "CREATE FULLTEXT INDEX person_names IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
        &[],
    )
    .unwrap();
    assert_eq!(one(&conn.cypher(search, &[]).unwrap()), Value::from("Ada"));
}

#[test]
fn the_cache_evicts_the_least_recently_used() {
    let mut options = Options::default();
    options.cache_entries = 2;
    let db = Database::open_in_memory_with(options).unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    for q in [
        "MATCH (p:person) RETURN p.id",
        "MATCH (p:person) RETURN p.name",
        "MATCH (p:person) RETURN p.id",
        "MATCH (p:person) RETURN count(p)",
    ] {
        conn.cypher(q, &[]).unwrap();
    }
    let s = db.cache_stats();
    assert_eq!(
        (s.misses, s.hits, s.evictions, s.entries),
        (3, 1, 1, 2),
        "{s:?}"
    );
    // `p.name` was the least recently used
    conn.cypher("MATCH (p:person) RETURN p.id", &[]).unwrap();
    assert_eq!(db.cache_stats().hits, 2);
}
