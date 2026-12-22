//! A `Database` keeps the file it was opened with (#816): the pool opens its later connections
//! on the same file, and refuses another file at the path instead of opening a second database.

use humemdb::{Database, Error, Value};

struct Dir(std::path::PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let d =
            std::env::temp_dir().join(format!("humemdb-identity-{name}-{}", std::process::id()));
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

#[test]
fn the_path_of_a_database_is_absolute() {
    let dir = Dir::new("absolute");
    let db = Database::open(dir.0.join("a.db")).unwrap();
    assert!(db.path().unwrap().is_absolute());
    assert!(db.file_id().is_some());
    assert!(Database::open_in_memory().unwrap().file_id().is_none());
}

#[test]
fn a_reader_of_a_deleted_file_is_refused_and_creates_nothing() {
    let dir = Dir::new("deleted");
    let path = dir.0.join("a.db");
    let db = Database::open_with(&path, humemdb::Options::default().with_checksums(false)).unwrap();
    db.execute("CREATE TABLE t(a)", &[]).unwrap();
    db.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
    // another thread has used the handle, so that its reads go to readers; enable_checksums closes
    // them, so that the next read opens a new one
    std::thread::scope(|s| {
        s.spawn(|| db.query("SELECT count(*) FROM t", &[]).unwrap())
            .join()
            .unwrap()
    });
    db.enable_checksums().unwrap();
    if std::fs::remove_file(&path).is_err() {
        // this system does not delete a file that is open
        return;
    }
    // a read from another thread than the first one runs on a reader, which opens now
    let seen = std::thread::scope(|s| {
        s.spawn(|| db.query("SELECT count(*) FROM t", &[]))
            .join()
            .unwrap()
    });
    assert!(
        matches!(&seen, Err(Error::Open(m)) if m.contains("replaced or deleted")),
        "{seen:?}"
    );
    assert!(
        !path.exists(),
        "a second database was created under the old one"
    );
}

#[test]
fn sql_text_with_a_nul_is_refused() {
    let db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(id INTEGER)", &[]).unwrap();
    db.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
    assert!(matches!(
        db.execute("DELETE FROM t\0 WHERE id = 2", &[]),
        Err(Error::Misuse(_))
    ));
    assert!(matches!(
        db.execute_batch("DELETE FROM t\0; SELECT 1"),
        Err(Error::Misuse(_))
    ));
    assert!(matches!(db.query("SELECT 1\0", &[]), Err(Error::Misuse(_))));
    assert_eq!(
        db.query("SELECT count(*) FROM t", &[]).unwrap().to_values()[0][0],
        Value::Integer(1)
    );
}
