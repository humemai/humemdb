//! The smaller faults of #819 that the engine owns: a script is cut in linear time, a `PRAGMA`
//! in a script with graph statements does what the documentation says, a new `lastrowid` is
//! `None` unless a row was inserted, and a database in a folder that cannot be written says so.

use std::time::{Duration, Instant};

use humemdb::{Database, Error, Value};

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("humemdb-819-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn first(db: &Database, sql: &str) -> Value {
    db.query(sql, &[]).unwrap().to_values()[0][0].clone()
}

#[test]
fn a_script_with_a_hundred_thousand_semicolons_in_one_string_runs_in_linear_time() {
    let db = Database::open_in_memory().unwrap();
    let text = ";".repeat(100_000);
    let script = format!("CREATE TABLE t(a TEXT); INSERT INTO t VALUES ('{text}'); SELECT 1;");
    let start = Instant::now();
    db.execute_batch(&script).unwrap();
    let took = start.elapsed();
    assert!(took < Duration::from_secs(5), "took {took:?}");
    assert_eq!(
        first(&db, "SELECT length(a) FROM t"),
        Value::Integer(100_000)
    );
}

#[test]
fn a_pragma_in_a_script_with_a_graph_statement_is_run_and_ends_the_transaction() {
    let db = Database::open_in_memory().unwrap();
    // foreign keys are on; the script turns them off, as it does without a graph statement
    db.execute_batch(
        "PRAGMA foreign_keys = OFF; \
         CREATE NODE TABLE P(id INT64, PRIMARY KEY(id)); \
         CREATE TABLE q(p REFERENCES P(id)); \
         INSERT INTO q VALUES (99);",
    )
    .unwrap();
    assert_eq!(first(&db, "SELECT count(*) FROM q"), Value::Integer(1));
    assert_eq!(first(&db, "PRAGMA foreign_keys"), Value::Integer(0));
    // the same script with a plain table in place of the graph statement
    let plain = Database::open_in_memory().unwrap();
    plain
        .execute_batch(
            "PRAGMA foreign_keys = OFF; CREATE TABLE P(id INTEGER PRIMARY KEY); \
             CREATE TABLE q(p REFERENCES P(id)); INSERT INTO q VALUES (99);",
        )
        .unwrap();
    assert_eq!(first(&plain, "PRAGMA foreign_keys"), Value::Integer(0));
}

#[test]
fn a_script_with_a_graph_statement_is_still_one_transaction_before_its_pragma() {
    let db = Database::open_in_memory().unwrap();
    let failed = db.execute_batch(
        "CREATE NODE TABLE P(id INT64, PRIMARY KEY(id)); CREATE TABLE a(x); INSERT INTO nope VALUES (1);",
    );
    assert!(failed.is_err());
    // nothing of the script before the failing statement is left
    assert!(db.query("SELECT * FROM a", &[]).is_err());
}

#[test]
fn a_script_that_vacuums_or_attaches_runs_those_statements_outside_the_transaction() {
    let dir = temp_dir("vacuum");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(
        "CREATE NODE TABLE P(id INT64, PRIMARY KEY(id)); CREATE TABLE a(x); VACUUM; INSERT INTO a VALUES (1);",
    )
    .unwrap();
    assert_eq!(first(&db, "SELECT count(*) FROM a"), Value::Integer(1));
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_last_rowid_is_that_of_an_insert_of_this_statement_and_none_otherwise() {
    let db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE)",
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO t(k) VALUES (1)", &[]).unwrap();
    let inserted = db.query("INSERT INTO t(k) VALUES (2)", &[]).unwrap();
    assert_eq!(inserted.last_insert_rowid, Some(2));
    let updated = db.query("UPDATE t SET k = 7 WHERE id = 1", &[]).unwrap();
    assert_eq!(
        (updated.changes, updated.last_insert_rowid),
        (Some(1), None)
    );
    let ignored = db
        .query("INSERT OR IGNORE INTO t(k) VALUES (2)", &[])
        .unwrap();
    assert_eq!(
        (ignored.changes, ignored.last_insert_rowid),
        (Some(0), None)
    );
    let deleted = db.query("DELETE FROM t WHERE id = 1", &[]).unwrap();
    assert_eq!(deleted.last_insert_rowid, None);
    db.transaction(|tx| {
        let inserts = [vec![Value::Integer(10)], vec![Value::Integer(11)]];
        assert_eq!(
            tx.query_many("INSERT INTO t(k) VALUES (?)", &inserts)?,
            (Some(2), Some(4))
        );
        let updates = [vec![Value::Integer(10)]];
        assert_eq!(
            tx.query_many("UPDATE t SET k = k + 100 WHERE k = ?", &updates)?,
            (Some(1), None)
        );
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_transaction_runs_one_statement_again_and_again_through_the_statement_cache() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)", &[])
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 0)", &[]).unwrap();
    db.transaction(|tx| {
        for i in 0..50 {
            let changed = tx.execute(
                "UPDATE t SET v = ? WHERE id = ?",
                &[Value::Integer(i), Value::Integer(1)],
            )?;
            assert_eq!(changed, 1);
        }
        // a change of the table under the cached statement is seen by its next run
        tx.execute("ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 5", &[])?;
        tx.execute(
            "UPDATE t SET v = ? WHERE id = ?",
            &[Value::Integer(99), Value::Integer(1)],
        )?;
        // a statement that returns rows is not one to execute
        assert!(tx.execute("SELECT v FROM t", &[]).is_err());
        Ok(())
    })
    .unwrap();
    assert_eq!(first(&db, "SELECT v + w FROM t"), Value::Integer(104));
}

#[cfg(unix)]
#[test]
fn a_folder_that_cannot_be_written_gives_a_message_that_says_so() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("readonly");
    let path = dir.join("a.db");
    {
        let db = Database::open(&path).unwrap();
        db.execute("CREATE TABLE t(a)", &[]).unwrap();
    }
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let writable = std::fs::File::create(dir.join("probe")).is_ok();
    let opened = Database::open(&path);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    if !writable {
        let message = match opened {
            Err(Error::Open(m)) => m,
            Err(other) => panic!("{other:?}"),
            Ok(_) => panic!("opened a WAL database in a folder that cannot be written"),
        };
        assert!(
            message.contains("-wal")
                && message.contains("read-only")
                && message.contains("writable"),
            "{message}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_text_of_two_statements_is_refused_by_execute_and_runs_nothing() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(a)", &[]).unwrap();
    db.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
    let text = "INSERT INTO t VALUES (2); DELETE FROM t";
    let on_db = db.execute(text, &[]).unwrap_err().to_string();
    assert!(on_db.contains("Multiple statements"), "{on_db}");
    // twice, so that the second call meets the cache
    let in_tx = db
        .transaction(|tx| {
            let first = tx.execute(text, &[]).unwrap_err().to_string();
            let second = tx.execute(text, &[]).unwrap_err().to_string();
            assert_eq!(first, second);
            Ok(first)
        })
        .unwrap();
    assert_eq!(in_tx, on_db);
    assert_eq!(first(&db, "SELECT count(*) FROM t"), Value::Integer(1));
    assert_eq!(first(&db, "SELECT a FROM t"), Value::Integer(1));
}

#[test]
fn the_last_rowid_of_an_insert_behind_a_with_is_found() {
    let db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE)",
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO t(k) VALUES (1), (2), (3)", &[])
        .unwrap();
    let with = |sql: &str| db.query(sql, &[]).unwrap();
    let inserted =
        with("WITH x(v) AS (SELECT 10 UNION ALL SELECT 11) INSERT INTO t(k) SELECT v FROM x");
    assert_eq!(
        (inserted.changes, inserted.last_insert_rowid),
        (Some(2), Some(5))
    );
    let replaced =
        with("WITH x(v) AS (SELECT ')' || 'INSERT') REPLACE INTO t(id, k) SELECT 9, 99 FROM x");
    assert_eq!(
        (replaced.changes, replaced.last_insert_rowid),
        (Some(1), Some(9))
    );
    let updated =
        with("WITH x(v) AS (SELECT 1) UPDATE t SET k = k + 100 WHERE k IN (SELECT v FROM x)");
    assert_eq!(
        (updated.changes, updated.last_insert_rowid),
        (Some(1), None)
    );
    let deleted = with("WITH x(v) AS (SELECT 2) DELETE FROM t WHERE k IN (SELECT v FROM x)");
    assert_eq!(
        (deleted.changes, deleted.last_insert_rowid),
        (Some(1), None)
    );
    // a read behind a WITH stays a read: `replace()` in it is a function
    let read = with("WITH x(v) AS (SELECT 'ab') SELECT replace(v, 'a', 'b') FROM x");
    assert_eq!((read.changes, read.last_insert_rowid), (None, None));
}

#[test]
fn the_statement_of_the_hint_quotes_a_name_that_is_an_sql_keyword() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE item(id INTEGER PRIMARY KEY, k INTEGER);
         CREATE TABLE \"order\"(id INTEGER PRIMARY KEY, \"from\" INTEGER NOT NULL REFERENCES item(id), \"to\" INTEGER NOT NULL REFERENCES item(id));
         INSERT INTO item VALUES (1, 1), (2, 2);
         INSERT INTO \"order\"(\"from\", \"to\") VALUES (1, 2);",
    )
    .unwrap();
    let query = "MATCH (a:item)-[:`order`]->(b:item) RETURN a.k AS a, b.k AS b";
    let rows = db.cypher(query, &[]).unwrap();
    assert!(rows.to_values().is_empty());
    let told = rows
        .notices
        .iter()
        .find(|n| n.contains("CREATE PROPERTY GRAPH"))
        .expect("a notice with the statement");
    let statement = &told[told.find("CREATE PROPERTY GRAPH").unwrap()..];
    assert!(
        statement.contains("\"order\"") && statement.contains("\"from\""),
        "{statement}"
    );
    db.execute_batch(statement).unwrap();
    assert_eq!(
        db.cypher(query, &[]).unwrap().to_values(),
        vec![vec![Value::Integer(1), Value::Integer(2)]]
    );
}
