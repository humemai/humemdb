//! Durability classes (#17, #434): a file is relaxed by default, `synchronous=NORMAL`, and strict
//! only when asked, `synchronous=FULL` (plus `fullfsync` on macOS). SQLite's own default depends on how
//! it was built, so HumemDB sets the class on every connection of a file.

use humemdb::{Database, Durability, Options, Value};

struct Dir(std::path::PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let d =
            std::env::temp_dir().join(format!("humemdb-durability-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Dir(d)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn pragma(db: &Database, name: &str) -> i64 {
    match &db
        .query(&format!("PRAGMA {name}"), &[])
        .unwrap()
        .to_values()[0][0]
    {
        Value::Integer(n) => *n,
        Value::Text(t) => t.parse().unwrap(),
        other => panic!("{other:?}"),
    }
}

// SQLite's numbers: 2 is FULL and 1 is NORMAL
const FULL: i64 = 2;
const NORMAL: i64 = 1;

#[test]
fn a_file_is_relaxed_by_default_with_the_settings_of_other_sqlite_users() {
    let dir = Dir::new("default");
    let db = Database::open(dir.0.join("d.db")).unwrap();
    assert_eq!(Options::default().durability, Durability::Relaxed);
    assert_eq!(pragma(&db, "synchronous"), NORMAL);
    assert_eq!(pragma(&db, "journal_size_limit"), 67_108_864);
    assert_eq!(pragma(&db, "cache_size"), -32_768);
    assert_eq!(pragma(&db, "mmap_size"), 0);
    assert_eq!(pragma(&db, "foreign_keys"), 1);
    assert_eq!(pragma(&db, "busy_timeout"), 5000);
    assert_eq!(pragma(&db, "wal_autocheckpoint"), 1000);
}

#[test]
fn strict_is_an_explicit_setting_and_commits_all_the_same() {
    let dir = Dir::new("strict");
    let path = dir.0.join("r.db");
    {
        let db = Database::open_with(
            &path,
            Options::default().with_durability(Durability::Strict),
        )
        .unwrap();
        assert_eq!(pragma(&db, "synchronous"), FULL);
        if cfg!(target_os = "macos") {
            assert_eq!(pragma(&db, "fullfsync"), 1);
        }
        db.execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a')",
        )
        .unwrap();
    }
    // the class is a setting of the connection, not of the file: opened again without it, the
    // file is relaxed, and holds what the strict handle committed
    let db = Database::open(&path).unwrap();
    assert_eq!(pragma(&db, "synchronous"), NORMAL);
    assert_eq!(
        db.query("SELECT v FROM t", &[]).unwrap().to_values(),
        vec![vec![Value::Text("a".into())]]
    );
}
