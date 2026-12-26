//! Faults that a process kill cannot make (#158): a full disk, as SQLite makes it with
//! `PRAGMA max_page_count`. No root and no special file system. What must hold after each one:
//! the failed statement or block is rolled back (no half of it is present), the error says what
//! happened, the connection and the pool go on working, the file passes `integrity_check`, and the
//! indexes that triggers keep agree with their tables.

use std::path::PathBuf;

use humemdb::{Database, Value};

struct TempFile(PathBuf);

impl TempFile {
    fn new(name: &str) -> TempFile {
        TempFile(
            std::env::temp_dir().join(format!("humemdb-fault-{}-{name}.db", std::process::id())),
        )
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

fn int(db: &Database, sql: &str) -> i64 {
    match &db.query(sql, &[]).unwrap().to_values()[0][0] {
        Value::Integer(i) => *i,
        other => panic!("{sql}: {other:?}"),
    }
}

fn integrity(db: &Database) {
    let rows = db.query("PRAGMA integrity_check", &[]).unwrap();
    assert_eq!(
        rows.to_values(),
        vec![vec![Value::Text("ok".into())]],
        "{rows:?}"
    );
}

fn pad() -> Value {
    Value::Text("x".repeat(1500))
}

#[test]
fn a_full_disk_rolls_the_block_back_and_the_database_goes_on() {
    let file = TempFile::new("full-block");
    let db = Database::open(&file.0).unwrap();
    db.execute_batch(
        "CREATE TABLE ledger(id INTEGER PRIMARY KEY, pad TEXT);
         CREATE TABLE total(n INTEGER NOT NULL);
         INSERT INTO total VALUES (0);",
    )
    .unwrap();
    let pages = int(&db, "PRAGMA page_count");
    db.query(&format!("PRAGMA max_page_count = {}", pages + 12), &[])
        .unwrap();
    // each block writes a row and bumps the total, so a half block shows as a total that is not the count
    let mut acknowledged = 0;
    let mut failure = None;
    for i in 1..200 {
        let done = db.transaction(|tx| {
            tx.query(
                "INSERT INTO ledger VALUES (?, ?)",
                &[Value::Integer(i), pad()],
            )?;
            tx.query("UPDATE total SET n = n + 1", &[])?;
            Ok(())
        });
        match done {
            Ok(()) => acknowledged += 1,
            Err(e) => {
                failure = Some(e);
                break;
            }
        }
    }
    let error = failure.expect("the cap must be reached");
    assert!(
        error.to_string().to_lowercase().contains("full"),
        "the error says why: {error}"
    );
    assert!(acknowledged > 3, "some blocks fit first: {acknowledged}");
    // nothing of the failed block is there, and the total is what the ledger holds
    assert_eq!(int(&db, "SELECT count(*) FROM ledger"), acknowledged);
    assert_eq!(int(&db, "SELECT n FROM total"), acknowledged);
    integrity(&db);
    // the writer is not stuck: a read works, a block that fits works, and so does a larger cap
    db.query(&format!("PRAGMA max_page_count = {}", pages + 400), &[])
        .unwrap();
    db.transaction(|tx| {
        tx.query(
            "INSERT INTO ledger VALUES (?, ?)",
            &[Value::Integer(1000), pad()],
        )?;
        tx.query("UPDATE total SET n = n + 1", &[])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(int(&db, "SELECT count(*) FROM ledger"), acknowledged + 1);
    assert_eq!(int(&db, "SELECT n FROM total"), acknowledged + 1);
    drop(db);
    // reopened, the file holds what was acknowledged
    let db = Database::open(&file.0).unwrap();
    assert_eq!(int(&db, "SELECT count(*) FROM ledger"), acknowledged + 1);
    assert_eq!(int(&db, "SELECT n FROM total"), acknowledged + 1);
    integrity(&db);
}

fn ids(rows: &humemdb::Rows) -> Vec<i64> {
    let mut out: Vec<i64> = rows
        .to_values()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{other:?}"),
        })
        .collect();
    out.sort_unstable();
    out
}

#[test]
fn a_full_disk_leaves_the_search_indexes_equal_to_their_table() {
    let file = TempFile::new("full-indexes");
    let db = Database::open(&file.0).unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, body TEXT, embedding BLOB);")
        .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (n:doc) ON EACH [n.body]",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:doc) ON n.embedding OPTIONS \
         {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}",
        &[],
    )
    .unwrap();
    let pages = int(&db, "PRAGMA page_count");
    db.query(&format!("PRAGMA max_page_count = {}", pages + 25), &[])
        .unwrap();
    let mut acknowledged = 0;
    let mut failure = None;
    for i in 1..2000i64 {
        let body = format!("alpha beta word{i} {}", "filler ".repeat(40));
        let embedding = format!(
            "[{}, {}, 0.5, 0.25]",
            (i % 7) as f64 / 7.0,
            (i % 5) as f64 / 5.0
        );
        match db.query(
            "INSERT INTO doc VALUES (?, ?, vector_from_json(?))",
            &[Value::Integer(i), Value::Text(body), Value::Text(embedding)],
        ) {
            Ok(_) => acknowledged += 1,
            Err(e) => {
                failure = Some(e);
                break;
            }
        }
    }
    let error = failure.expect("the cap must be reached");
    assert!(error.to_string().to_lowercase().contains("full"), "{error}");
    assert!(acknowledged > 3, "{acknowledged}");
    // the cap is lifted for the checks, which write nothing
    db.query("PRAGMA max_page_count = 1000000", &[]).unwrap();
    integrity(&db);
    assert_eq!(int(&db, "SELECT count(*) FROM doc"), acknowledged);
    // the full-text table holds exactly the documents of the table
    let found = db
        .cypher(
            "CALL db.index.fulltext.queryNodes('ft', 'alpha', {limit: 100000}) YIELD node RETURN node.id AS id",
            &[],
        )
        .unwrap();
    assert_eq!(ids(&found), (1..=acknowledged).collect::<Vec<_>>());
    // and so does the vector index
    let near = db
        .cypher(
            "CALL db.index.vector.queryNodes('ve', $k, [0.5, 0.5, 0.5, 0.25]) YIELD node RETURN node.id AS id",
            &[("k", Value::Integer(100000))],
        )
        .unwrap();
    assert_eq!(ids(&near), (1..=acknowledged).collect::<Vec<_>>());
    drop(db);
    let db = Database::open(&file.0).unwrap();
    assert_eq!(int(&db, "SELECT count(*) FROM doc"), acknowledged);
    integrity(&db);
}
