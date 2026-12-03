//! Durability classes (#17): a file is strict by default, `synchronous=FULL` (plus `fullfsync` on
//! macOS), and relaxed only when asked, `synchronous=NORMAL`. SQLite's own default depends on how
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
fn a_file_is_strict_by_default() {
    let dir = Dir::new("default");
    let db = Database::open(dir.0.join("d.db")).unwrap();
    assert_eq!(Options::default().durability, Durability::Strict);
    assert_eq!(pragma(&db, "synchronous"), FULL);
    if cfg!(target_os = "macos") {
        assert_eq!(pragma(&db, "fullfsync"), 1);
    }
}

#[test]
fn relaxed_is_an_explicit_setting_and_commits_all_the_same() {
    let dir = Dir::new("relaxed");
    let path = dir.0.join("r.db");
    {
        let db = Database::open_with(
            &path,
            Options::default().with_durability(Durability::Relaxed),
        )
        .unwrap();
        assert_eq!(pragma(&db, "synchronous"), NORMAL);
        db.execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a')",
        )
        .unwrap();
    }
    // the class is a setting of the connection, not of the file: opened again without it, the
    // file is strict, and holds what the relaxed handle committed after a clean close
    let db = Database::open(&path).unwrap();
    assert_eq!(pragma(&db, "synchronous"), FULL);
    assert_eq!(
        db.query("SELECT v FROM t", &[]).unwrap().to_values(),
        vec![vec![Value::Text("a".into())]]
    );
}
