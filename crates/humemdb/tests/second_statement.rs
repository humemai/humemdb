//! A text with a second statement is refused before SQLite prepares any of it (#1024): SQLite
//! applies some PRAGMAs while it prepares them.

use std::path::PathBuf;

use humemdb::{Database, Error, Options, Value};

/// A database file of its own, removed when dropped.
struct File(PathBuf);

impl File {
    fn new(name: &str) -> File {
        let p = std::env::temp_dir().join(format!("humemdb-{name}-{}.db", std::process::id()));
        File(p)
    }
}

impl Drop for File {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm", "-duckdb"] {
            let mut p = self.0.clone().into_os_string();
            p.push(suffix);
            let _ = std::fs::remove_file(p);
        }
    }
}

fn value(rows: humemdb::Result<humemdb::Rows>) -> Value {
    rows.unwrap().to_values()[0][0].clone()
}

fn refused<T: std::fmt::Debug>(out: humemdb::Result<T>) {
    match out {
        Err(Error::Sqlite(e)) => assert!(e.to_string().contains("Multiple statement"), "{e}"),
        other => panic!("not refused: {other:?}"),
    }
}

const FOREIGN_KEYS: &str = "PRAGMA foreign_keys";
const LIKE: &str = "SELECT 'a' LIKE 'A'";
const OFF: &str = "SELECT 1; PRAGMA foreign_keys = OFF";
const SENSITIVE: &str = "SELECT 1; PRAGMA case_sensitive_like = ON";

#[test]
fn a_refused_second_statement_changes_nothing() {
    let file = File::new("second-statement");
    let db = Database::open(&file.0).unwrap();
    db.execute("CREATE TABLE t(x)", &[]).unwrap();
    let on = Value::Integer(1);
    for sql in [
        OFF,
        SENSITIVE,
        "PRAGMA foreign_keys = OFF; PRAGMA case_sensitive_like = ON",
        "INSERT INTO t VALUES (1); PRAGMA foreign_keys = OFF",
        ";; SELECT ';' -- ;\n ; /* ; */ PRAGMA foreign_keys = OFF;",
        "SELECT 1; \u{feff}PRAGMA foreign_keys = OFF",
        // a `;` in quoted text, then what looks like the start of a comment
        "SELECT ';--'; PRAGMA foreign_keys = OFF",
        "SELECT ';/*'; PRAGMA foreign_keys = OFF",
        // to SQLite a variable takes its parentheses with it, quotes and comment marks too
        "SELECT $a('); PRAGMA foreign_keys = OFF",
        "SELECT :a(--); PRAGMA foreign_keys = OFF",
    ] {
        refused(db.query(sql, &[]));
        refused(db.execute(sql, &[]));
        refused(db.declared_types(sql));
        assert_eq!(value(db.query(FOREIGN_KEYS, &[])), on, "{sql}");
        assert_eq!(value(db.query(LIKE, &[])), on, "{sql}");
    }
    assert_eq!(
        value(db.query("SELECT count(*) FROM t", &[])),
        Value::Integer(0)
    );
    db.transaction(|tx| {
        refused(tx.query(SENSITIVE, &[]));
        refused(tx.query_many(
            "INSERT INTO t VALUES (?); PRAGMA case_sensitive_like = ON",
            &[vec![on.clone()]],
        ));
        assert_eq!(value(tx.query(LIKE, &[])), on);
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_refused_second_statement_leaves_a_reader_as_it_was() {
    let file = File::new("second-statement-reader");
    let mut options = Options::default();
    options.readers = 1;
    let db = Database::open_with(&file.0, options).unwrap();
    db.execute("CREATE TABLE t(x)", &[]).unwrap();
    // a second thread sends the reads to the reader from now on
    let other = db.clone();
    std::thread::spawn(move || drop(other.query(LIKE, &[])))
        .join()
        .unwrap();
    refused(db.query(SENSITIVE, &[]));
    refused(db.declared_types(SENSITIVE));
    assert_eq!(value(db.query(LIKE, &[])), Value::Integer(1));
    // and the connection of a read-only block, which the next block gets again
    for _ in 0..2 {
        db.read_transaction(|tx| {
            assert_eq!(value(tx.query(LIKE, &[])), Value::Integer(1));
            refused(tx.query(SENSITIVE, &[]));
            refused(tx.declared_types(SENSITIVE));
            assert_eq!(value(tx.query(LIKE, &[])), Value::Integer(1));
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn one_statement_with_semicolons_still_runs() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x)", &[]).unwrap();
    db.execute(
        "CREATE TRIGGER twice AFTER INSERT ON t WHEN new.x = 1 BEGIN \
         INSERT INTO t VALUES (CASE WHEN 1 THEN 2 END); INSERT INTO t VALUES (';'); END; -- ;",
        &[],
    )
    .unwrap();
    db.execute("INSERT INTO t VALUES (1);", &[]).unwrap();
    for sql in [
        "SELECT count(*) FROM t;",
        "SELECT count(*) FROM t; -- done; really",
        ";SELECT count(*) FROM t;; /* ; */ ;\n",
        "SELECT count(*) AS [a;b] FROM t WHERE x <> 'c;d'",
        "SELECT count(*) FROM t; /* not closed",
    ] {
        assert_eq!(value(db.query(sql, &[])), Value::Integer(3), "{sql}");
    }
}

#[test]
fn a_statement_is_one_as_sqlite_reads_it() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x)", &[]).unwrap();
    // a byte-order mark is a blank, as in a text read from a file
    db.execute_batch(
        "\u{feff}INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); INSERT INTO t VALUES (3)",
    )
    .unwrap();
    let count = "SELECT count(*) FROM t;\u{feff}";
    assert_eq!(value(db.query(count, &[])), Value::Integer(3));
    db.execute(
        "\u{feff}CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END",
        &[],
    )
    .unwrap();
    let one = Value::Integer(1);
    assert_eq!(
        value(db.query("SELECT $a(;x)", std::slice::from_ref(&one))),
        one
    );
}
