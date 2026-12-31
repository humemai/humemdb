//! A vector search written as SQL does not take turns on the writer (#1318).

use std::sync::mpsc;
use std::time::Duration;

use humemdb::{Database, Value};

const NEAREST: &str =
    "SELECT id FROM doc ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 1";

fn floats(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_le_bytes()).collect())
}

fn ids(db: &Database) -> Vec<Vec<Value>> {
    asked(db, NEAREST)
}

fn asked(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql, &[floats(&[1.0, 0.0])]).unwrap().to_values()
}

#[test]
fn a_search_from_a_second_thread_does_not_wait_for_the_writer() {
    let dir = std::env::temp_dir().join(format!("humemdb-sql-threads-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB)")
        .unwrap();
    db.execute(
        "CREATE VECTOR INDEX doc_v ON doc(embedding) WITH (metric = 'cosine', dimensions = 2)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO doc VALUES (1, ?1), (2, ?2)",
        &[floats(&[1.0, 0.0]), floats(&[0.0, 1.0])],
    )
    .unwrap();
    // this thread is the first to use the handle, and keeps the writer
    assert_eq!(ids(&db), vec![vec![Value::Integer(1)]]);

    let (answered, answer) = mpsc::channel();
    db.transaction(|tx| {
        tx.execute(
            "UPDATE doc SET embedding = ?1 WHERE id = 1",
            &[floats(&[-1.0, 0.0])],
        )?;
        std::thread::scope(|scope| {
            // with a comment before it too
            scope.spawn(|| {
                for sql in [NEAREST.to_owned(), format!("/* tag */ -- tag\n{NEAREST}")] {
                    answered.send(asked(&db, &sql)).unwrap();
                }
            });
            // the other thread sees what is committed, while the writer is held here
            for _ in 0..2 {
                let found = answer.recv_timeout(Duration::from_secs(3));
                assert_eq!(
                    found.expect("the search waits for the writer"),
                    vec![vec![Value::Integer(1)]]
                );
            }
        });
        Ok(())
    })
    .unwrap();
    assert_eq!(ids(&db), vec![vec![Value::Integer(2)]]);
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
