//! The page map (#418): a file that HumemDB creates keeps, beside it, a file `FILE-pages` with
//! the checksum that each page must have, so that a page that is whole but old (a lost write, a
//! page put back from a copy of another time) is refused like a damaged one, not answered from.
//! The crash tests (`bench/crash/tests/torn.rs`) hold the 300 cases and the crash at each step;
//! these are the cases a user meets.

use humemdb::{Database, Error, Value};

struct Dir(std::path::PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let d = std::env::temp_dir().join(format!("humemdb-pagemap-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Dir(d)
    }

    fn file(&self) -> std::path::PathBuf {
        self.0.join("p.db")
    }

    fn map(&self) -> std::path::PathBuf {
        self.0.join("p.db-pages")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fill(db: &Database, from: i64, to: i64) {
    db.execute_batch("CREATE TABLE IF NOT EXISTS note(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    db.transaction(|tx| {
        for i in from..to {
            tx.execute(
                "INSERT INTO note VALUES (?1, ?2)",
                &[
                    i.into(),
                    format!("note number {i}, {}", "x".repeat(60)).into(),
                ],
            )?;
        }
        Ok(())
    })
    .unwrap();
    db.query("PRAGMA wal_checkpoint(TRUNCATE)", &[]).unwrap();
}

fn count(db: &Database) -> i64 {
    match db
        .query("SELECT count(*) FROM note", &[])
        .unwrap()
        .to_values()[0][0]
    {
        Value::Integer(i) => i,
        ref v => panic!("{v:?}"),
    }
}

#[test]
fn a_file_has_a_page_map_of_8_bytes_per_page() {
    let d = Dir::new("size");
    let db = Database::open(d.file()).unwrap();
    fill(&db, 0, 400);
    drop(db);
    let pages = std::fs::metadata(d.file()).unwrap().len() / 4096;
    assert!(pages > 8, "{pages} pages");
    assert_eq!(std::fs::metadata(d.map()).unwrap().len(), pages * 8);
    // a database in memory and a file made without checksums have none
    let plain = Dir::new("plain");
    let db = Database::open_with(
        plain.file(),
        humemdb::Options::default().with_checksums(false),
    )
    .unwrap();
    fill(&db, 0, 400);
    drop(db);
    assert!(!plain.map().exists());
}

#[test]
fn a_page_put_back_from_an_older_state_is_refused_by_name() {
    let d = Dir::new("old");
    let db = Database::open(d.file()).unwrap();
    fill(&db, 0, 200);
    drop(db);
    let old = std::fs::read(d.file()).unwrap();
    let db = Database::open(d.file()).unwrap();
    fill(&db, 200, 400);
    drop(db);
    let mut now = std::fs::read(d.file()).unwrap();
    let pages = old.len().min(now.len()) / 4096;
    let differing: Vec<usize> = (1..pages)
        .filter(|p| old[p * 4096..(p + 1) * 4096] != now[p * 4096..(p + 1) * 4096])
        .collect();
    assert!(!differing.is_empty());
    // every page that the newer commits changed, put back alone: each is refused with the map's
    // text, and none opens with a clean integrity_check
    for page in differing {
        let saved = now[page * 4096..(page + 1) * 4096].to_vec();
        now[page * 4096..(page + 1) * 4096].copy_from_slice(&old[page * 4096..(page + 1) * 4096]);
        std::fs::write(d.file(), &now).unwrap();
        let r = Database::open(d.file()).and_then(|db| db.query("PRAGMA integrity_check", &[]));
        match r {
            Err(Error::Corrupt(t)) => assert!(
                t.contains("not the one that the last write left")
                    && t.contains("Restore a backup"),
                "page {}: {t}",
                page + 1
            ),
            other => panic!("page {}: {other:?}", page + 1),
        }
        now[page * 4096..(page + 1) * 4096].copy_from_slice(&saved);
    }
    // the file as it is opens
    std::fs::write(d.file(), &now).unwrap();
    assert_eq!(count(&Database::open(d.file()).unwrap()), 400);
}

#[test]
fn a_file_with_checksums_and_no_map_is_refused_and_one_call_builds_the_map() {
    let d = Dir::new("nomap");
    let db = Database::open(d.file()).unwrap();
    fill(&db, 0, 400);
    drop(db);
    std::fs::remove_file(d.map()).unwrap();
    let r = Database::open(d.file());
    match r {
        Err(Error::Corrupt(t)) => assert!(
            t.contains("no page map") && t.contains("build_page_map"),
            "{t}"
        ),
        other => panic!("{:?}", other.map(|_| ())),
    }
    let pages = std::fs::metadata(d.file()).unwrap().len() / 4096;
    assert_eq!(Database::build_page_map(d.file()).unwrap(), pages);
    assert_eq!(std::fs::metadata(d.map()).unwrap().len(), pages * 8);
    let db = Database::open(d.file()).unwrap();
    assert_eq!(count(&db), 400);
    // and it keeps the map as it writes
    fill(&db, 400, 500);
    drop(db);
    assert_eq!(count(&Database::open(d.file()).unwrap()), 500);
}

#[test]
fn the_map_is_not_built_beside_another_connection_or_over_a_damaged_page() {
    let d = Dir::new("busy");
    let db = Database::open(d.file()).unwrap();
    fill(&db, 0, 400);
    // a connection is open: the build needs the file to itself
    let r = Database::build_page_map(d.file());
    assert!(r.is_err(), "{r:?}");
    drop(db);
    // a page that fails its own checksum is not trusted into a map
    let mut b = std::fs::read(d.file()).unwrap();
    b[3 * 4096 + 700] ^= 0x01;
    std::fs::write(d.file(), &b).unwrap();
    let r = Database::build_page_map(d.file());
    assert!(
        r.as_ref()
            .is_err_and(|e| e.to_string().contains("page 4 failed its checksum")),
        "{r:?}"
    );
}

#[test]
fn a_backup_with_vacuum_into_has_its_own_map() {
    let d = Dir::new("backup");
    let db = Database::open(d.file()).unwrap();
    fill(&db, 0, 400);
    let backup = d.0.join("backup.db");
    db.execute_batch(&format!("VACUUM INTO '{}'", backup.display()))
        .unwrap();
    drop(db);
    assert!(d.0.join("backup.db-pages").exists());
    assert_eq!(count(&Database::open(&backup).unwrap()), 400);
    // copied without its map, it is refused until the map is built
    std::fs::remove_file(d.0.join("backup.db-pages")).unwrap();
    assert!(matches!(Database::open(&backup), Err(Error::Corrupt(_))));
    Database::build_page_map(&backup).unwrap();
    assert_eq!(count(&Database::open(&backup).unwrap()), 400);
}
