//! A deleted row is overwritten in the file by default (`PRAGMA secure_delete = ON`).

use std::path::PathBuf;

use humemdb::{Database, Value};

const MARKER: &str = "QzDeletedMarker";

/// A database file of its own, removed when dropped.
struct File(PathBuf);

impl File {
    fn new(name: &str) -> File {
        let p = std::env::temp_dir().join(format!("humemdb-{name}-{}.db", std::process::id()));
        File(p)
    }

    /// How often the marker is in the database file or its log.
    fn markers(&self) -> usize {
        ["", "-wal"]
            .iter()
            .map(|suffix| {
                let mut p = self.0.clone().into_os_string();
                p.push(suffix);
                let bytes = std::fs::read(p).unwrap_or_default();
                bytes
                    .windows(MARKER.len())
                    .filter(|w| *w == MARKER.as_bytes())
                    .count()
            })
            .sum()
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

fn setting(db: &Database) -> Value {
    db.query("PRAGMA secure_delete", &[]).unwrap().to_values()[0][0].clone()
}

/// 200 short rows with the marker, between rows that stay.
fn table_rows(db: &Database) -> &'static str {
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT)", &[])
        .unwrap();
    db.execute(
        &format!(
            "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 2000) \
             INSERT INTO t SELECT i, iif(i % 10 = 0, '{MARKER}', 'kept') || i FROM c"
        ),
        &[],
    )
    .unwrap();
    "DELETE FROM t WHERE id % 10 = 0"
}

/// One value of several pages, full of the marker.
fn large_value(db: &Database) -> &'static str {
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT)", &[])
        .unwrap();
    db.execute(
        "INSERT INTO t VALUES (1, ?1), (2, 'kept')",
        &[Value::Text(format!("{MARKER} ").repeat(2000))],
    )
    .unwrap();
    "DELETE FROM t WHERE id = 1"
}

/// Insert, close (so the rows are in the database file), delete, close. Returns the marker counts
/// before and after the delete.
fn delete(name: &str, make: fn(&Database) -> &'static str, off: bool) -> (usize, usize) {
    let file = File::new(name);
    let db = Database::open(&file.0).unwrap();
    let sql = make(&db);
    drop(db);
    let before = file.markers();
    let db = Database::open(&file.0).unwrap();
    if off {
        db.execute_batch("PRAGMA secure_delete = OFF").unwrap();
        assert_eq!(setting(&db), Value::Integer(0));
    }
    db.execute(sql, &[]).unwrap();
    drop(db);
    (before, file.markers())
}

#[test]
fn the_default_is_on() {
    let file = File::new("secure-delete-default");
    let db = Database::open(&file.0).unwrap();
    assert_eq!(setting(&db), Value::Integer(1));
    let memory = Database::open_in_memory().unwrap();
    assert_eq!(setting(&memory), Value::Integer(1));
}

#[test]
fn a_deleted_row_is_not_in_the_file() {
    let (before, after) = delete("secure-delete-rows", table_rows, false);
    assert!(before >= 200, "{before}");
    assert_eq!(after, 0);
}

#[test]
fn a_deleted_value_of_several_pages_is_not_in_the_file() {
    let (before, after) = delete("secure-delete-large", large_value, false);
    assert!(before > 1000, "{before}");
    assert_eq!(after, 0);
}

#[test]
fn a_detach_deleted_node_is_not_in_the_file() {
    let file = File::new("secure-delete-node");
    let db = Database::open(&file.0).unwrap();
    db.cypher(
        "CREATE NODE TABLE Note(id INT64, body STRING, PRIMARY KEY(id))",
        &[],
    )
    .unwrap();
    db.cypher("CREATE REL TABLE about(FROM Note TO Note)", &[])
        .unwrap();
    db.cypher(
        "CREATE (:Note {id: 1, body: $body})-[:about]->(:Note {id: 2, body: 'kept'})",
        &[("body", Value::Text(MARKER.into()))],
    )
    .unwrap();
    drop(db);
    assert!(file.markers() > 0);
    let db = Database::open(&file.0).unwrap();
    db.cypher("MATCH (n:Note {id: 1}) DETACH DELETE n", &[])
        .unwrap();
    drop(db);
    assert_eq!(file.markers(), 0);
}

#[test]
fn a_caller_can_turn_it_off() {
    let (before, after) = delete("secure-delete-off-rows", table_rows, true);
    assert!(after > 0, "{before} {after}");
    let (before, after) = delete("secure-delete-off-large", large_value, true);
    assert!(after > 0, "{before} {after}");
}
