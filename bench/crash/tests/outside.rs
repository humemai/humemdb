//! An outside writer (#158): a program that writes the database file and is not HumemDB. The
//! writer here is `humemdb-crash outside`, a plain SQLite connection in a process of its own, as
//! the `sqlite3` shell is: no checksum layer, no `vec1`, no HumemDB functions, and by default no
//! recursive triggers and no foreign keys. (A plain connection inside the test process would not
//! do: HumemDB's checksum layer is the default file system of the process once it is in use.)
//! The rule: HumemDB opens the file and answers from a state a run could have left, or refuses
//! with an error that names the fix, and the fix it names works; a wrong answer is a failure.

use std::path::{Path, PathBuf};
use std::process::Command;

use humemdb::{CellRef, Database, Value};
use humemdb_crash::{FILE, Model, WorkerArgs, check, setup, worker};

const SEED: u64 = 5;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("humemdb-outside-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// A directory with a database of `n` commits of the workload, closed.
fn made(name: &str, n: i64) -> PathBuf {
    let d = dir(name);
    setup(&d.join(FILE)).unwrap();
    humemdb_crash::QUIET.store(true, std::sync::atomic::Ordering::Relaxed);
    worker(&WorkerArgs {
        dir: d.clone(),
        seed: SEED,
        stop: None,
        max: n,
        keep_going: false,
        rollback_every: 0,
        durability: humemdb::Durability::default(),
    })
    .unwrap();
    d
}

/// The outside writer's statements, run in a process of their own: its exit status is success, or
/// the error it printed.
fn outside(d: &Path, sql: &str) -> Result<(), String> {
    let o = Command::new(env!("CARGO_BIN_EXE_humemdb-crash"))
        .args(["outside", "--dir", d.to_str().unwrap(), "--sql", sql])
        .output()
        .unwrap();
    if o.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&o.stderr).trim().to_string())
    }
}

fn sum(db: &Database, sql: &str) -> Result<i64, String> {
    match db.query(sql, &[]).map_err(|e| e.to_string())?.row(0).get(0) {
        CellRef::Integer(i) => Ok(i),
        other => Err(format!("{other:?}")),
    }
}

fn model(n: i64) -> Model {
    let mut m = Model::new(SEED);
    for _ in 0..n {
        m.advance();
    }
    m
}

/// What an error that names the fix says: the checksum and the three statements.
fn names_the_fix(e: &str) -> bool {
    e.contains("damaged file") && e.contains("PRAGMA checksum_verification = OFF; VACUUM;")
}

/// The statements the error names, one at a time, on a HumemDB connection.
fn apply_the_fix(path: &Path) {
    let db = Database::open(path).unwrap();
    for sql in [
        "PRAGMA checksum_verification = OFF",
        "VACUUM",
        "PRAGMA checksum_verification = ON",
    ] {
        db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn balances(db: &Database) -> Result<(i64, i64, i64), String> {
    Ok((
        sum(db, "SELECT balance FROM acct WHERE id = 1")?,
        sum(db, "SELECT balance FROM acct WHERE id = 2")?,
        sum(db, "SELECT sum(balance) FROM acct")?,
    ))
}

#[test]
fn an_outside_write_is_refused_by_name_and_the_named_fix_keeps_its_data() {
    let d = made("write", 20);
    let path = d.join(FILE);
    let (a, b, total) = balances(&Database::open(&path).unwrap()).unwrap();
    // a write that moves 5 between two accounts, in the file, by a program that keeps no checksums
    outside(
        &d,
        "BEGIN; UPDATE acct SET balance = balance - 5 WHERE id = 1; \
         UPDATE acct SET balance = balance + 5 WHERE id = 2; COMMIT;",
    )
    .unwrap();
    {
        let db = Database::open(&path).expect("the file opens: its header is whole");
        let e = balances(&db).expect_err("a page without its checksum is not read");
        println!("an outside write, then a read: {e}");
        assert!(
            names_the_fix(&e),
            "an error that does not name the fix: {e}"
        );
    }
    apply_the_fix(&path);
    let db = Database::open(&path).unwrap();
    // the data is the outside writer's, whole, and the file is a database of HumemDB again
    assert_eq!(balances(&db), Ok((a - 5, b + 5, total)));
    drop(db);
    outside(&d, "SELECT 1").unwrap();
    std::fs::remove_dir_all(&d).unwrap();
}

#[test]
fn an_outside_rewrite_that_changes_nothing_is_not_refused_and_the_workload_goes_on() {
    // A block of the outside writer that ends with every value as it was (SQLite skips an update
    // that writes the same bytes, so it changes the values and changes them back): the pages are
    // rewritten with the bytes they had, so their checksums hold and nothing was damaged. The
    // file is the run's, with I1 to I4 and both indexes, and the workload carries on from it.
    let d = made("noop", 20);
    let path = d.join(FILE);
    outside(
        &d,
        "BEGIN; UPDATE acct SET balance = balance + 1; UPDATE acct SET balance = balance - 1; COMMIT;",
    )
    .unwrap();
    assert_eq!(check(&path, &mut model(20), 20, Some(20), true), Ok(20));
    humemdb_crash::QUIET.store(true, std::sync::atomic::Ordering::Relaxed);
    worker(&WorkerArgs {
        dir: d.clone(),
        seed: SEED,
        stop: None,
        max: 5,
        keep_going: false,
        rollback_every: 0,
        durability: humemdb::Durability::default(),
    })
    .unwrap();
    assert_eq!(check(&path, &mut model(25), 25, Some(25), true), Ok(25));
    std::fs::remove_dir_all(&d).unwrap();
}

#[test]
fn a_write_the_outside_writer_cannot_make_fails_by_name_and_leaves_the_file_whole() {
    // a table with a vector index: a plain connection has no `vec1`, so the write fails by name,
    // as a whole statement, and the file is still the run's
    let d = made("vec", 20);
    let path = d.join(FILE);
    let e = outside(
        &d,
        "INSERT INTO doc(id, body, embedding) VALUES (900, 'outside', '[1,1,1,1,1,1,1,1]');",
    )
    .expect_err("a table with a vector index cannot be written by a program without vec1");
    println!("an outside insert: {e}");
    assert!(
        e.contains("vec1"),
        "an error that does not say what is missing: {e}"
    );
    assert_eq!(check(&path, &mut model(20), 20, Some(20), true), Ok(20));
    std::fs::remove_dir_all(&d).unwrap();
}

#[test]
fn a_handle_that_is_open_meets_an_outside_write_by_name_or_with_the_files_answer() {
    let d = made("open", 20);
    let path = d.join(FILE);
    let db = Database::open(&path).unwrap();
    let (a, b, total) = balances(&db).unwrap();
    outside(
        &d,
        "BEGIN; UPDATE acct SET balance = balance - 5 WHERE id = 1; \
         UPDATE acct SET balance = balance + 5 WHERE id = 2; COMMIT;",
    )
    .unwrap();
    match balances(&db) {
        Ok(got) => assert_eq!(got, (a - 5, b + 5, total), "a stale or wrong answer"),
        Err(e) => {
            println!("an open handle after an outside write: {e}");
            assert!(
                names_the_fix(&e),
                "an error that does not name the fix: {e}"
            );
        }
    }
    drop(db);
    std::fs::remove_dir_all(&d).unwrap();
}

/// The hazard of #243 through a real outside writer: a program that writes the file with
/// `INSERT OR REPLACE` keeps SQLite's default `recursive_triggers = OFF`, so the delete of the
/// replaced row does not fire the trigger that removes its text from the full-text index. HumemDB
/// refuses the file first (the writer keeps no page checksums), the named fix works, and then the
/// stale entry is the documented one: a search finds the row for text it no longer holds, and
/// FTS5's integrity check says so. A HumemDB connection (recursive triggers on) does not leave one.
#[test]
fn an_outside_insert_or_replace_with_recursive_triggers_off_leaves_the_documented_stale_entry() {
    let search = |db: &Database, word: &str| {
        db.cypher(
            "CALL db.index.fulltext.queryNodes('note_text', $w) YIELD node RETURN node.id AS id",
            &[("w", word.into())],
        )
        .map(|r| r.to_values())
        .map_err(|e| e.to_string())
    };
    let d = dir("recursive");
    let path = d.join(FILE);
    {
        let db = Database::open(&path).unwrap();
        db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        db.cypher(
            "CREATE FULLTEXT INDEX note_text IF NOT EXISTS FOR (d:note) ON EACH [d.body]",
            &[],
        )
        .unwrap();
        db.execute("INSERT INTO note VALUES (1, 'alpha beta')", &[])
            .unwrap();
        assert_eq!(search(&db, "alpha"), Ok(vec![vec![Value::from(1)]]));
    }
    outside(
        &d,
        "PRAGMA recursive_triggers; INSERT OR REPLACE INTO note VALUES (1, 'gamma delta');",
    )
    .unwrap();
    {
        let db = Database::open(&path).expect("the file opens: its header is whole");
        let e = search(&db, "gamma").expect_err("a page without its checksum is not read");
        println!("an outside INSERT OR REPLACE, then a search: {e}");
        assert!(
            names_the_fix(&e),
            "an error that does not name the fix: {e}"
        );
    }
    apply_the_fix(&path);
    let db = Database::open(&path).unwrap();
    assert_eq!(search(&db, "gamma"), Ok(vec![vec![Value::from(1)]]));
    assert_eq!(
        search(&db, "alpha"),
        Ok(vec![vec![Value::from(1)]]),
        "documented: the row is found for text it no longer holds"
    );
    assert!(
        db.execute(
            "INSERT INTO humemdb_fts_note_text(humemdb_fts_note_text, rank) VALUES ('integrity-check', 1)",
            &[],
        )
        .is_err(),
        "FTS5's integrity check sees the stale entry"
    );
    // the same statement on a HumemDB connection leaves no stale entry
    db.execute("INSERT OR REPLACE INTO note VALUES (1, 'epsilon')", &[])
        .unwrap();
    assert_eq!(search(&db, "epsilon"), Ok(vec![vec![Value::from(1)]]));
    drop(db);
    std::fs::remove_dir_all(&d).unwrap();
}
