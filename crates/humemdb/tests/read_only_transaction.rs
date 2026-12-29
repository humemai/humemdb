//! The read-only transaction (#1016): one state of the database over several reads, beside
//! writers.

use std::path::{Path, PathBuf};

use humemdb::{Database, Error, Options, Value};

/// Set in the child process: the file to write one row into.
const CHILD: &str = "HUMEMDB_TEST_READ_ONLY_CHILD";

fn count(rows: humemdb::Result<humemdb::Rows>) -> Value {
    rows.unwrap().to_values()[0][0].clone()
}

/// An empty directory of its own, removed when dropped.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let p = std::env::temp_dir().join(format!("humemdb-{name}-{}", std::process::id()));
        std::fs::create_dir(&p).unwrap();
        Dir(p)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn insert(db: &Database) {
    db.execute("INSERT INTO note(body) VALUES ('new')", &[])
        .unwrap();
}

#[test]
fn a_read_only_transaction_keeps_one_state_while_others_commit() {
    if let Ok(path) = std::env::var(CHILD) {
        insert(&Database::open(path).unwrap());
        return;
    }
    let dir = Dir::new("read-only-state");
    let path = dir.path().join("a.db");
    let db = Database::open(&path).unwrap();
    db.execute("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)", &[])
        .unwrap();
    let other = Database::open(&path).unwrap();
    let sql = "SELECT count(*) FROM note";
    let cypher = "MATCH (n:note) RETURN count(*) AS n";
    let zero = Value::Integer(0);
    db.read_transaction(|tx| {
        // committed before the first read: the state is that of the start of the block
        insert(&other);
        assert_eq!(count(tx.query(sql, &[])), zero);
        assert_eq!(count(tx.cypher(cypher, &[])), zero);
        // the same handle and thread write too, and another process
        insert(&db);
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_read_only_transaction_keeps_one_state_while_others_commit",
            ])
            .env(CHILD, &path)
            .status()
            .unwrap();
        assert!(child.success());
        assert_eq!(count(tx.query(sql, &[])), zero);
        assert_eq!(count(tx.cypher(cypher, &[])), zero);
        Ok(())
    })
    .unwrap();
    assert_eq!(count(db.query(sql, &[])), Value::Integer(3));
}

#[test]
fn analyze_does_not_change_the_cache_version_of_an_open_snapshot() {
    let dir = Dir::new("read-only-analysis");
    let db = Database::open(dir.path().join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT);
                       CREATE INDEX by_body ON note(body); ANALYZE",
    )
    .unwrap();
    let query = "MATCH (n:note) RETURN count(*) AS n";
    let tx = db.begin_read().unwrap();
    assert_eq!(count(tx.cypher(query, &[])), Value::Integer(0));
    insert(&db);
    db.execute_batch("ANALYZE").unwrap();
    assert_eq!(count(db.cypher(query, &[])), Value::Integer(1));
    let before = db.cache_stats();
    assert_eq!(count(tx.cypher(query, &[])), Value::Integer(0));
    assert_eq!(db.cache_stats().bypasses, before.bypasses);
    assert_eq!(db.cache_stats().hits, before.hits + 1);
}

#[test]
fn a_read_only_transaction_refuses_writes_and_leaves_the_handle_usable() {
    let dir = Dir::new("read-only-writes");
    let db = Database::open(dir.path().join("a.db")).unwrap();
    db.execute("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)", &[])
        .unwrap();
    let tx = db.begin_read().unwrap();
    let refused = |r: humemdb::Result<()>| match r {
        Err(Error::ReadOnly(m)) => assert!(m.contains("read-only"), "{m}"),
        other => panic!("not refused: {other:?}"),
    };
    let insert_sql = "INSERT INTO note(body) VALUES ('no')";
    refused(tx.execute(insert_sql, &[]).map(drop));
    refused(tx.execute_batch(insert_sql));
    refused(tx.query(insert_sql, &[]).map(drop));
    refused(tx.query_many(insert_sql, &[vec![]]).map(drop));
    refused(
        tx.query("WITH a AS (SELECT 1) DELETE FROM note", &[])
            .map(drop),
    );
    refused(tx.query("PRAGMA query_only = OFF", &[]).map(drop));
    refused(tx.query("COMMIT", &[]).map(drop));
    refused(tx.query("/* a */ PRAGMA query_only = OFF", &[]).map(drop));
    refused(tx.declared_types("PRAGMA query_only = OFF").map(drop));
    refused(tx.cypher("CREATE (:note {body: 'no'})", &[]).map(drop));
    refused(
        tx.cypher("CREATE INDEX i IF NOT EXISTS FOR (n:note) ON (n.body)", &[])
            .map(drop),
    );
    assert!(tx.is_open());
    let commented = "-- notes\n /* all */ SELECT * FROM note";
    assert!(tx.query(commented, &[]).unwrap().is_empty());
    tx.commit().unwrap();

    let failed: humemdb::Result<()> = db.read_transaction(|_| Err(Error::Misuse("stop".into())));
    assert!(failed.is_err());
    insert(&db);
    db.read_transaction(|tx| {
        assert_eq!(tx.query("SELECT * FROM note", &[])?.len(), 1);
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_database_in_memory_has_no_read_only_transaction() {
    let db = Database::open_in_memory().unwrap();
    let refused = db.read_transaction(|_| Ok(()));
    assert!(matches!(refused, Err(Error::Misuse(m)) if m.contains("in a file")));
    db.execute("CREATE TABLE note(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
}

#[test]
fn a_block_keeps_reading_cypher_when_another_handle_adds_the_open_graph() {
    let dir = Dir::new("read-only-open-graph");
    let path = dir.path().join("a.db");
    let db = Database::open(&path).unwrap();
    db.execute(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)",
        &[],
    )
    .unwrap();
    let cypher = "MATCH (p:person) RETURN count(*) AS n";
    let tx = db.begin_read().unwrap();
    Database::open_with(&path, Options::default().with_open_graph(true)).unwrap();
    // a read of the newest state on this handle, which watches the open graph from then on
    db.cypher(cypher, &[]).unwrap();
    assert_eq!(count(tx.cypher(cypher, &[])), Value::Integer(0));
}

#[test]
fn a_read_only_transaction_says_what_is_wrong_with_a_statement() {
    let dir = Dir::new("read-only-messages");
    let db = Database::open(dir.path().join("a.db")).unwrap();
    db.execute("CREATE TABLE note(id INTEGER PRIMARY KEY)", &[])
        .unwrap();
    db.read_transaction(|tx| {
        assert!(matches!(
            tx.query("SELEC * FROM note", &[]),
            Err(Error::Sqlite(_))
        ));
        tx.query("EXPLAIN QUERY PLAN SELECT * FROM note", &[])?;
        for refused in [
            "EXPLAIN QUERY PLAN PRAGMA query_only = OFF",
            ";PRAGMA query_only = OFF",
        ] {
            assert!(matches!(tx.query(refused, &[]), Err(Error::ReadOnly(_))));
        }
        Ok(())
    })
    .unwrap();
}
