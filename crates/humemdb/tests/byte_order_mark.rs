//! A text that starts with a byte-order mark (U+FEFF), as a file read as text can, runs as the
//! text without it (#1031).

use humemdb::{Database, Error, Value};

fn marked(text: &str) -> String {
    format!("\u{feff}{text}")
}

fn graph() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x)", &[])
        .unwrap();
    db
}

#[test]
fn a_read_only_transaction_reads() {
    let path = std::env::temp_dir().join(format!("humemdb-bom-{}.db", std::process::id()));
    let db = Database::open(&path).unwrap();
    db.execute("CREATE TABLE t(x)", &[]).unwrap();
    let tx = db.begin_read().unwrap();
    let rows = tx.query(&marked("SELECT 1"), &[]).unwrap();
    assert_eq!(rows.to_values(), [[Value::Integer(1)]]);
    assert!(matches!(
        tx.query(&marked("DELETE FROM t"), &[]),
        Err(Error::ReadOnly(_))
    ));
    drop(tx);
    drop(db);
    for suffix in ["", "-wal", "-shm", "-duckdb"] {
        let mut p = path.clone().into_os_string();
        p.push(suffix);
        let _ = std::fs::remove_file(p);
    }
}

#[test]
fn a_write_reports_its_count_and_row_id() {
    let db = graph();
    let insert = marked("INSERT INTO t(x) VALUES (?)");
    let one = [Value::Integer(7)];
    let rows = db.query(&insert, &one).unwrap();
    assert_eq!((rows.changes, rows.last_insert_rowid), (Some(1), Some(1)));
    let tx = db.begin().unwrap();
    let rows = tx.query(&insert, &one).unwrap();
    assert_eq!((rows.changes, rows.last_insert_rowid), (Some(1), Some(2)));
    let many = tx.query_many(&insert, &[one.to_vec(), one.to_vec()]);
    assert_eq!(many.unwrap(), (Some(2), Some(4)));
    tx.commit().unwrap();
}

#[test]
fn a_statement_of_humemdb_runs() {
    let db = graph();
    db.execute(&marked("CREATE NODE TABLE n(id INT64 PRIMARY KEY)"), &[])
        .unwrap();
    let declared = "SELECT count(*) FROM humemdb_objects WHERE kind = 'GRAPH TABLE'";
    let count = || db.query(declared, &[]).unwrap().to_values();
    assert_eq!(count(), [[Value::Integer(1)]]);
    db.query(&marked("DROP TABLE n"), &[]).unwrap();
    assert_eq!(count(), [[Value::Integer(0)]]);
    db.execute(
        &marked("CREATE VECTOR INDEX v ON t(x) WITH (metric = 'l2', dimensions = 2)"),
        &[],
    )
    .unwrap();
}

#[test]
fn a_dropped_table_takes_its_search_index_with_it() {
    let db = graph();
    db.execute(
        "CREATE VECTOR INDEX v ON t(x) WITH (metric = 'l2', dimensions = 2)",
        &[],
    )
    .unwrap();
    db.execute(&marked("DROP TABLE t"), &[]).unwrap();
    let left = db
        .query(
            "SELECT name FROM sqlite_schema WHERE name LIKE 'humemdb%' AND name NOT LIKE '%objects%'",
            &[],
        )
        .unwrap();
    assert!(left.is_empty(), "{:?}", left.to_values());
}

#[test]
fn an_error_is_the_one_of_the_text_without_the_mark() {
    let db = graph();
    for sql in ["SELECT nope FROM t", "SELEC 1", "SELECT 1; SELECT 2"] {
        let said = |sql: &str| db.query(sql, &[]).unwrap_err().to_string();
        assert_eq!(said(&marked(sql)), said(sql));
    }
    let said = |q: &str| db.cypher(q, &[]).unwrap_err().to_string();
    assert_eq!(
        said(&marked("MATCH (n:t RETURN n")),
        said("MATCH (n:t RETURN n")
    );
}

#[test]
fn cypher_reads_the_text_without_the_mark() {
    let db = graph();
    let write = marked("CREATE (:t {id: 1, x: 2})");
    let read = marked("MATCH (n:t) RETURN n.x AS x");
    db.cypher(&write, &[]).unwrap();
    let want = [[Value::Integer(2)]];
    assert_eq!(db.cypher(&read, &[]).unwrap().to_values(), want);
    db.explain(&read, &[]).unwrap();
    db.advise(&read, &[]).unwrap();
    db.advise(&marked("SELECT x FROM t WHERE x = 1"), &[])
        .unwrap();
    let tx = db.begin().unwrap();
    assert_eq!(tx.cypher(&read, &[]).unwrap().to_values(), want);
    tx.explain(&read, &[]).unwrap();
}
