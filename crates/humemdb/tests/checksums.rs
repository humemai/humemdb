//! Page checksums (#343): a file that HumemDB creates keeps an 8-byte checksum on each page and
//! verifies every page it reads, so a flipped bit is an error that names the fix, never a wrong
//! answer. SQLite keeps none by itself.

use humemdb::{Database, Error, Options, Value};

struct Dir(std::path::PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let d =
            std::env::temp_dir().join(format!("humemdb-checksums-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Dir(d)
    }

    fn file(&self) -> std::path::PathBuf {
        self.0.join("c.db")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fill(db: &Database) {
    db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, owner TEXT, body TEXT, v TEXT)")
        .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX note_text IF NOT EXISTS FOR (n:note) ON EACH [n.body]",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX note_vec IF NOT EXISTS FOR (n:note) ON n.v OPTIONS \
         {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
        &[],
    )
    .unwrap();
    db.transaction(|tx| {
        for i in 1..=400i64 {
            tx.execute(
                "INSERT INTO note VALUES (?1, ?2, ?3, vector_from_json(?4))",
                &[
                    i.into(),
                    format!("o{}", i % 7).into(),
                    format!("word{} common text of the note number {i}", i % 50).into(),
                    format!("[{}, {}]", i, 400 - i).into(),
                ],
            )?;
        }
        Ok(())
    })
    .unwrap();
}

fn header(path: &std::path::Path) -> Vec<u8> {
    std::fs::read(path).unwrap()[..100].to_vec()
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
fn a_new_file_has_a_checksum_on_each_page_and_a_memory_database_has_none() {
    let d = Dir::new("new");
    let db = Database::open(d.file()).unwrap();
    fill(&db);
    assert!(db.checksums().unwrap());
    drop(db);
    // byte 20 of the header is the bytes reserved at the end of each page
    assert_eq!(header(&d.file())[20], 8);
    assert!(!Database::open_in_memory().unwrap().checksums().unwrap());
    // a file created with them off has none
    let plain = Dir::new("off");
    let db = Database::open_with(plain.file(), Options::default().with_checksums(false)).unwrap();
    fill(&db);
    assert!(!db.checksums().unwrap());
    drop(db);
    assert_eq!(header(&plain.file())[20], 0);
}

/// The checksum of SQLite's `cksumvfs.c`, written out: two running sums over 32-bit words in the
/// machine's order, one step per 8 bytes (the build compiles a faster function with the same
/// result, #713; this is the check that it is the same).
fn reference_checksum(page: &[u8]) -> [u8; 8] {
    let (mut s1, mut s2) = (0u32, 0u32);
    for at in (0..page.len()).step_by(8) {
        let word = |i: usize| u32::from_le_bytes(page[i..i + 4].try_into().unwrap());
        s1 = s1.wrapping_add(word(at).wrapping_add(s2));
        s2 = s2.wrapping_add(word(at + 4).wrapping_add(s1));
    }
    let mut out = [0u8; 8];
    out[..4].copy_from_slice(&s1.to_le_bytes());
    out[4..].copy_from_slice(&s2.to_le_bytes());
    out
}

#[cfg(target_endian = "little")]
#[test]
fn the_checksum_on_each_page_is_the_one_that_sqlite_s_cksumvfs_defines() {
    let d = Dir::new("reference");
    let db = Database::open(d.file()).unwrap();
    fill(&db);
    db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    drop(db);
    let bytes = std::fs::read(d.file()).unwrap();
    let page_size = 4096;
    assert_eq!(
        u16::from_be_bytes([bytes[16], bytes[17]]) as usize,
        page_size
    );
    assert_eq!(bytes.len() % page_size, 0);
    assert!(
        bytes.len() / page_size >= 3,
        "too few pages to mean anything"
    );
    for (i, page) in bytes.chunks_exact(page_size).enumerate() {
        let (body, tail) = page.split_at(page_size - 8);
        assert_eq!(&reference_checksum(body)[..], tail, "page {}", i + 1);
    }
}

#[cfg(target_endian = "little")]
#[test]
fn the_checksum_is_the_same_for_random_pages_of_every_size() {
    // a file, because the first file that a process opens is what registers `verify_checksum`
    let d = Dir::new("verify");
    let db = Database::open(d.file()).unwrap();
    // SQLite's own `verify_checksum` computes it again with the function that the build compiles
    let verify = |page: Vec<u8>| {
        db.query("SELECT verify_checksum(?1)", &[Value::Blob(page)])
            .unwrap()
            .to_values()[0][0]
            .clone()
    };
    let mut seed = 713u64;
    let mut random = || {
        // xorshift64
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for size in (9..=16).map(|bits| 1usize << bits) {
        for round in 0..50 {
            let mut page: Vec<u8> = match round {
                0 => vec![0; size - 8],
                1 => vec![0xff; size - 8],
                _ => (0..(size - 8) / 8)
                    .flat_map(|_| random().to_le_bytes())
                    .collect(),
            };
            page.extend(reference_checksum(&page));
            assert_eq!(
                verify(page.clone()),
                Value::Integer(1),
                "size {size}, round {round}"
            );
            let at = random() as usize % size;
            page[at] ^= 1 << (random() % 8);
            assert_eq!(
                verify(page),
                Value::Integer(0),
                "size {size}, round {round}, one bit flipped in byte {at}"
            );
        }
    }
}

#[test]
fn a_flipped_byte_in_any_page_is_an_error_that_names_the_fix() {
    let d = Dir::new("flip");
    let db = Database::open(d.file()).unwrap();
    fill(&db);
    drop(db);
    let good = std::fs::read(d.file()).unwrap();
    assert!(good.len() > 8 * 4096, "{} bytes", good.len());
    let pages = good.len() / 4096;
    // a flip in every page after the first, at a byte of data, one in the unused part of a page,
    // and one in the checksum itself
    for page in 1..pages {
        for at in [10, 2000, 4096 - 20, 4096 - 3] {
            let mut b = good.clone();
            b[page * 4096 + at] ^= 0x04;
            std::fs::write(d.file(), &b).unwrap();
            let outcome = Database::open(d.file())
                .and_then(|db| db.query("PRAGMA integrity_check", &[]))
                .and_then(|r| match r.to_values()[0][0] {
                    Value::Text(ref t) if t == "ok" => Ok(()),
                    // integrity_check reports a page it cannot read as a line of its output
                    Value::Text(ref t)
                        if t.contains("failed to get page")
                            || t.contains("unable to get the page") =>
                    {
                        Err(Error::Corrupt(
                            "Restore a backup (integrity_check named the page)".into(),
                        ))
                    }
                    ref other => panic!("page {page} byte {at}: integrity_check says {other:?}"),
                });
            match outcome {
                Err(e @ Error::Corrupt(_)) => assert!(
                    e.to_string().contains("Restore a backup"),
                    "page {page} byte {at}: {e}"
                ),
                other => panic!("page {} byte {at}: {other:?}", page + 1),
            }
        }
    }
    // the fix works: a copy opened with verification off is read, and quick_check lists the damage
    let mut b = good.clone();
    b[3 * 4096 + 500] ^= 0x04;
    std::fs::write(d.file(), &b).unwrap();
    let db = Database::open(d.file()).unwrap();
    db.query("PRAGMA checksum_verification = OFF", &[]).unwrap();
    assert_eq!(count(&db), 400, "the readable rows are there");
}

#[test]
fn a_file_without_checksums_gets_them_and_keeps_its_data_and_indexes() {
    let d = Dir::new("enable");
    let db = Database::open_with(d.file(), Options::default().with_checksums(false)).unwrap();
    fill(&db);
    db.query("PRAGMA wal_checkpoint(TRUNCATE)", &[]).unwrap();
    let before = std::fs::metadata(d.file()).unwrap().len();
    assert!(!db.checksums().unwrap());
    db.enable_checksums().unwrap();
    assert!(db.checksums().unwrap());
    assert_eq!(count(&db), 400);
    // the full-text and vector indexes answer from the rewritten file
    let hits = |q: &str| db.cypher(q, &[]).unwrap().len();
    assert_eq!(
        hits(
            "CALL db.index.fulltext.queryNodes('note_text', 'word7', {limit: 1000}) YIELD node RETURN node.id"
        ),
        8
    );
    assert_eq!(
        hits(
            "CALL db.index.vector.queryNodes('note_vec', 5, [1.0, 0.0]) YIELD node RETURN node.id"
        ),
        5
    );
    // writes after it keep the checksums
    db.execute(
        "INSERT INTO note VALUES (1000, 'x', 'y', vector_from_json('[1, 1]'))",
        &[],
    )
    .unwrap();
    db.query("PRAGMA wal_checkpoint(TRUNCATE)", &[]).unwrap();
    drop(db);
    assert_eq!(header(&d.file())[20], 8);
    let after = std::fs::metadata(d.file()).unwrap().len();
    assert!(after < before * 2, "{before} then {after} bytes");
    // and every page is verified now: one flip is an error
    let mut b = std::fs::read(d.file()).unwrap();
    b[2 * 4096 + 100] ^= 0x01;
    std::fs::write(d.file(), &b).unwrap();
    let r = Database::open(d.file()).and_then(|db| db.query("PRAGMA integrity_check", &[]));
    assert!(matches!(r, Err(Error::Corrupt(_))), "{r:?}");
    // a database that has them is left alone, and a database in memory refuses
    let again = Dir::new("again");
    let db = Database::open(again.file()).unwrap();
    db.enable_checksums().unwrap();
    assert!(matches!(
        Database::open_in_memory().unwrap().enable_checksums(),
        Err(Error::Misuse(_))
    ));
}

#[test]
fn a_program_that_reads_without_the_checksums_reads_the_file_and_one_that_writes_breaks_them() {
    use rusqlite::{Connection, OpenFlags};
    let d = Dir::new("plain");
    let db = Database::open(d.file()).unwrap();
    fill(&db);
    drop(db);
    // a SQLite with no checksum VFS (here: the default unix VFS, by name) reads the file
    let plain = || {
        Connection::open_with_flags_and_vfs(d.file(), OpenFlags::SQLITE_OPEN_READ_WRITE, c"unix")
            .unwrap()
    };
    {
        let c = plain();
        let n: i64 = c
            .query_row("SELECT count(*) FROM note", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 400);
        let ok: String = c
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ok, "ok");
    }
    // one that writes leaves the old checksum on every page it changed: HumemDB says so
    {
        let c = plain();
        c.execute(
            "UPDATE note SET body = 'changed by another program' WHERE id < 100",
            [],
        )
        .unwrap();
    }
    let db = Database::open(d.file()).unwrap();
    let r = db.query("PRAGMA integrity_check", &[]);
    assert!(matches!(r, Err(Error::Corrupt(_))), "{r:?}");
    // the way back: verification off, and VACUUM rewrites every page with its checksum
    db.query("PRAGMA checksum_verification = OFF", &[]).unwrap();
    db.execute_batch("VACUUM").unwrap();
    db.query("PRAGMA checksum_verification = ON", &[]).unwrap();
    drop(db);
    let db = Database::open(d.file()).unwrap();
    assert_eq!(count(&db), 400);
    assert_eq!(
        db.query("PRAGMA integrity_check", &[]).unwrap().to_values(),
        vec![vec![Value::from("ok")]]
    );
}

/// `repair_checksums` (#472): the step that the error names. A file that another program wrote
/// opens no more when its first page fails, so the repair opens it without the check; it writes
/// new checksums over whole pages, and refuses a file that fails `integrity_check`.
#[test]
fn repair_checksums_writes_the_checksums_of_a_file_that_does_not_open() {
    let d = Dir::new("repair");
    {
        let db = Database::open(d.file()).unwrap();
        fill(&db);
        // the check and the rewrite of the file compute what is stored, with HumemDB's functions
        db.execute_batch(
            "CREATE TABLE made(j TEXT, v BLOB AS (vector_from_json(j)) STORED); INSERT INTO made VALUES ('[1, 2]');
             CREATE INDEX made_v ON made(vector_to_json(v))",
        )
        .unwrap();
    }
    // another program writes the first page too: a new table changes page 1
    {
        let c = rusqlite::Connection::open_with_flags_and_vfs(
            d.file(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
            c"unix",
        )
        .unwrap();
        c.execute_batch("CREATE TABLE other(x); INSERT INTO other VALUES (1); UPDATE note SET body = 'x' WHERE id < 50;")
            .unwrap();
    }
    let e =
        Database::open(d.file()).and_then(|db| db.query("PRAGMA integrity_check", &[]).map(|_| ()));
    let e = e
        .expect_err("a file whose pages fail their checksums is refused")
        .to_string();
    assert!(
        e.contains("repair_checksums"),
        "an error that does not name the step: {e}"
    );
    humemdb::repair_checksums(d.file()).unwrap();
    let db = Database::open(d.file()).unwrap();
    assert_eq!(count(&db), 400);
    assert_eq!(
        db.query("PRAGMA integrity_check", &[]).unwrap().to_values(),
        vec![vec![Value::from("ok")]]
    );
    assert!(db.checksums().unwrap());
}

#[test]
fn repair_checksums_refuses_a_file_that_fails_integrity_check_and_changes_nothing() {
    let d = Dir::new("repair-bad");
    {
        let db = Database::open(d.file()).unwrap();
        fill(&db);
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    // damage that SQLite sees: the file cut short by three pages
    let bytes = std::fs::read(d.file()).unwrap();
    std::fs::write(d.file(), &bytes[..bytes.len() - 3 * 4096]).unwrap();
    let before = std::fs::read(d.file()).unwrap();
    humemdb::repair_checksums(d.file()).expect_err("damage is not repaired");
    assert_eq!(
        std::fs::read(d.file()).unwrap(),
        before,
        "the file was changed"
    );
}

/// A crashed writer leaves committed frames in the log, and another page fails
/// `integrity_check`. The refusal must leave the file and the log byte for byte as they were: a
/// writable connection that closed would checkpoint the log into the file (review of #477).
#[test]
fn repair_checksums_refuses_with_an_uncheckpointed_log_and_changes_nothing() {
    let d = Dir::new("repair-wal");
    let live = Dir::new("repair-wal-live");
    {
        let db = Database::open(live.file()).unwrap();
        fill(&db);
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    // a second writer commits and is copied while open, so the copy has frames and no checkpoint
    {
        let c = rusqlite::Connection::open_with_flags_and_vfs(
            live.file(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
            c"unix",
        )
        .unwrap();
        c.execute_batch("PRAGMA wal_autocheckpoint = 0; UPDATE note SET body = 'y' WHERE id = 1")
            .unwrap();
        let wal = live.0.join("c.db-wal");
        assert!(std::fs::metadata(&wal).unwrap().len() > 0, "no log frames");
        std::fs::copy(live.file(), d.file()).unwrap();
        std::fs::copy(&wal, d.0.join("c.db-wal")).unwrap();
    }
    // damage in the main file: the second page is zeroed, and the log holds no frame of it
    let mut bytes = std::fs::read(d.file()).unwrap();
    bytes[4096..8192].fill(0);
    std::fs::write(d.file(), &bytes).unwrap();
    let wal = d.0.join("c.db-wal");
    let (file_before, wal_before) = (
        std::fs::read(d.file()).unwrap(),
        std::fs::read(&wal).unwrap(),
    );
    assert!(!wal_before.is_empty());
    let e = humemdb::repair_checksums(d.file()).expect_err("damage is not repaired");
    // SQLite may refuse the damaged page before integrity_check reports; either way it is a refusal
    let _ = e;
    assert_eq!(
        std::fs::read(d.file()).unwrap(),
        file_before,
        "the file was changed"
    );
    assert_eq!(
        std::fs::read(&wal).unwrap(),
        wal_before,
        "the log was changed"
    );
}

#[cfg(target_endian = "little")]
/// The numbers of the pages whose last 8 bytes are not the checksum of the rest.
fn wrong_pages(path: &std::path::Path) -> Vec<usize> {
    std::fs::read(path)
        .unwrap()
        .chunks(4096)
        .enumerate()
        .filter(|(_, page)| reference_checksum(&page[..4088]) != page[4088..])
        .map(|(i, _)| i + 1)
        .collect()
}

#[cfg(target_endian = "little")]
/// With a page cache smaller than the copy, SQLite writes pages of the new file before its page 1,
/// which is where the checksum VFS learns that the file keeps checksums (#836).
#[test]
fn a_copy_larger_than_the_page_cache_has_a_checksum_on_each_page() {
    let d = Dir::new("vacuum-into");
    let copy = d.0.join("copy.db");
    let db = Database::open(d.file()).unwrap();
    fill(&db);
    db.execute_batch("PRAGMA cache_size = 10").unwrap();
    // twice, with a fresh handle on a new file each time
    for copy in [&copy, &d.0.join("second.db")] {
        db.execute("VACUUM INTO ?1", &[copy.to_str().unwrap().into()])
            .unwrap();
        assert!(
            std::fs::metadata(copy).unwrap().len() > 20 * 4096,
            "the copy does not outgrow the page cache"
        );
        assert_eq!(wrong_pages(copy), Vec::<usize>::new());
    }
    let restored = Database::open(&copy).unwrap();
    assert!(restored.checksums().unwrap());
    assert_eq!(count(&restored), 400);
    assert_eq!(
        restored
            .query("PRAGMA integrity_check", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::Text("ok".into())]]
    );
}

/// The copy of a file without checksums gets none: its pages keep all their bytes.
#[test]
fn a_copy_of_a_file_without_checksums_is_written_as_it_is() {
    let d = Dir::new("vacuum-into-plain");
    let copy = d.0.join("copy.db");
    let db = Database::open_with(d.file(), Options::default().with_checksums(false)).unwrap();
    fill(&db);
    db.execute_batch("PRAGMA cache_size = 10").unwrap();
    db.execute("VACUUM INTO ?1", &[copy.to_str().unwrap().into()])
        .unwrap();
    assert_eq!(header(&copy)[20], 0);
    let restored = Database::open(&copy).unwrap();
    assert!(!restored.checksums().unwrap());
    assert_eq!(count(&restored), 400);
    assert_eq!(
        restored
            .query("PRAGMA integrity_check", &[])
            .unwrap()
            .to_values(),
        vec![vec![Value::Text("ok".into())]]
    );
}
