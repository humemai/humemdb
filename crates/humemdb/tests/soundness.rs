//! Soundness cases from the review of the connection model (#19): what a block does after
//! SQLite rolled its transaction back by itself, and what a read sees of the writer's temp
//! tables.

use std::path::PathBuf;

use humemdb::{Database, Value};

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

/// The first value of a query, or its error as text.
fn first(db: &Database, sql: &str) -> Result<Value, String> {
    let rows = db.query(sql, &[]).map_err(|e| e.to_string())?;
    Ok(rows.rows[0][0].clone())
}

#[test]
fn a_statement_after_sqlite_rolled_the_block_back_is_not_committed() -> humemdb::Result<()> {
    let db = Database::open_in_memory()?;
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")?;
    let out = db.transaction(|tx| {
        tx.execute("INSERT INTO t VALUES (2)", &[])?;
        // the conflict makes SQLite roll back the whole transaction, row 2 with it
        let dup = tx.execute("INSERT OR ROLLBACK INTO t VALUES (1)", &[]);
        assert!(dup.is_err(), "the conflict is an error");
        // the block's transaction is gone: this must not run as a transaction of its own
        tx.execute("INSERT INTO t VALUES (3)", &[])?;
        Ok(())
    });
    assert!(out.is_err(), "the block failed");
    // a failed block leaves nothing behind: row 3 is not there
    assert_eq!(first(&db, "SELECT max(id) FROM t"), Ok(Value::from(1)));
    Ok(())
}

#[test]
fn a_block_that_sqlite_rolled_back_does_not_return_ok() -> humemdb::Result<()> {
    let db = Database::open_in_memory()?;
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")?;
    let out = db.transaction(|tx| {
        tx.execute("INSERT INTO t VALUES (2)", &[])?;
        // the conflict makes SQLite roll back the whole transaction, row 2 with it
        let dup = tx.execute("INSERT OR ROLLBACK INTO t VALUES (1)", &[]);
        assert!(dup.is_err(), "the conflict is an error");
        Ok(())
    });
    assert_eq!(first(&db, "SELECT count(*) FROM t"), Ok(Value::from(1)));
    assert!(out.is_err(), "row 2 was not committed, so not Ok");
    Ok(())
}

#[test]
fn a_query_reads_a_temp_table_on_a_file_as_in_memory() -> humemdb::Result<()> {
    let file = TempFile::new("soundness-temp");
    for db in [Database::open_in_memory()?, Database::open(&file.0)?] {
        db.execute("CREATE TEMP TABLE scratch(x INTEGER)", &[])?;
        db.execute("INSERT INTO scratch VALUES (7)", &[])?;
        let got = first(&db, "SELECT x FROM scratch");
        assert_eq!(got, Ok(Value::from(7)), "file: {:?}", db.path());
    }
    Ok(())
}

#[test]
fn a_temp_table_that_shadows_a_table_reads_the_same_on_a_file() -> humemdb::Result<()> {
    let file = TempFile::new("soundness-shadow");
    for db in [Database::open_in_memory()?, Database::open(&file.0)?] {
        db.execute_batch("CREATE TABLE t(v TEXT); INSERT INTO t VALUES ('main')")?;
        db.execute_batch("CREATE TEMP TABLE t(v TEXT); INSERT INTO t VALUES ('temp')")?;
        // the writer resolves `t` to the temp table, so a read after the write must too
        let got = first(&db, "SELECT v FROM t");
        assert_eq!(got, Ok(Value::from("temp")), "file: {:?}", db.path());
    }
    Ok(())
}

#[test]
fn a_query_of_last_insert_rowid_answers_for_the_writer_on_a_file() -> humemdb::Result<()> {
    let file = TempFile::new("soundness-rowid");
    for db in [Database::open_in_memory()?, Database::open(&file.0)?] {
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", &[])?;
        db.execute("INSERT INTO t VALUES (41, 'a')", &[])?;
        // the rowid of the insert is state of the writer, which a reader does not have
        let got = first(&db, "SELECT last_insert_rowid()");
        assert_eq!(got, Ok(Value::from(41)), "file: {:?}", db.path());
    }
    Ok(())
}
