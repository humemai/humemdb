//! The first read after a schema change names the columns the table has now and returns all of them (#739): SQLite
//! prepares a kept statement again during its first step, so what was read from the statement before that is old.
use humemdb::{Database, Value};

const ALL: &str = "SELECT * FROM t";
const NONE: &str = "SELECT * FROM t WHERE id = 99";
const RETURNING: &str = "UPDATE t SET id = id RETURNING *";

fn ints(values: &[i64]) -> Vec<Vec<Value>> {
    vec![values.iter().map(|v| Value::Integer(*v)).collect()]
}

/// The first run of each text on `read`, after `change` ran on `write`, then once more.
fn check(read: &Database, write: &Database, change: &str, names: &[&str], row: &[i64]) {
    write.execute_batch(change).unwrap();
    for run in ["first", "second"] {
        for (sql, rows) in [(ALL, ints(row)), (NONE, vec![]), (RETURNING, ints(row))] {
            let got = read.query(sql, &[]).unwrap();
            assert_eq!(&got.columns[..], names, "{run} {sql} after {change}");
            assert_eq!(got.to_values(), rows, "{run} {sql} after {change}");
        }
    }
}

fn all_changes(read: &Database, write: &Database) {
    let made = "CREATE TABLE t (id INTEGER PRIMARY KEY, y INTEGER); INSERT INTO t VALUES (1, 2)";
    check(read, write, made, &["id", "y"], &[1, 2]);
    // more readers than one keep the statement
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| (0..50).for_each(|_| drop(read.query(ALL, &[]).unwrap())));
        }
    });
    let add = "ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 3";
    check(read, write, add, &["id", "y", "w"], &[1, 2, 3]);
    let rename = "ALTER TABLE t RENAME COLUMN y TO z";
    check(read, write, rename, &["id", "z", "w"], &[1, 2, 3]);
    let drop = "ALTER TABLE t DROP COLUMN z";
    check(read, write, drop, &["id", "w"], &[1, 3]);
}

#[test]
fn in_memory() {
    let db = Database::open_in_memory().unwrap();
    all_changes(&db, &db);
}

#[test]
fn in_a_file_through_one_handle_and_through_another() {
    let dir = std::env::temp_dir().join(format!("humemdb-alter-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let one = Database::open(dir.join("one.db")).unwrap();
    all_changes(&one, &one);
    let a = Database::open(dir.join("two.db")).unwrap();
    let b = Database::open(dir.join("two.db")).unwrap();
    all_changes(&a, &b);
    let _ = std::fs::remove_dir_all(dir);
}
