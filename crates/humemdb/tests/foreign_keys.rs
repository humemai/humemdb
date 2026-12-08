//! Foreign keys are enforced by default (#434), as in PostgreSQL, Django, and Rails: a new write
//! that breaks one is refused with the fix. A file that already holds rows that break one still
//! opens and reads, since the setting checks new writes only.

use humemdb::{Database, Value};

#[test]
fn a_file_with_a_broken_reference_opens_and_reads_and_a_new_one_is_refused() {
    let dir = std::env::temp_dir().join(format!("humemdb-fk-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("fk.db");
    {
        let db = Database::open(&path).unwrap();
        db.execute_batch(
            "CREATE TABLE a(id INTEGER PRIMARY KEY); \
             CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INTEGER REFERENCES a(id)); \
             PRAGMA foreign_keys = OFF; INSERT INTO b VALUES (1, 99)",
        )
        .unwrap();
    }
    let db = Database::open(&path).unwrap();
    assert_eq!(
        db.query("SELECT id, a_id FROM b", &[]).unwrap().to_values(),
        vec![vec![Value::from(1), Value::from(99)]]
    );
    let err = db
        .execute("INSERT INTO b VALUES (2, 98)", &[])
        .unwrap_err()
        .to_string();
    assert!(err.contains("FOREIGN KEY constraint failed"), "{err}");
    assert!(err.contains("Write the referenced row first"), "{err}");
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
