//! The consistency contract (#12): every query reads one committed state of the database, which
//! includes every write that had returned before the query started; inside a write transaction,
//! queries also see that transaction's own writes. No query sees part of a transaction, and a query
//! that cannot meet this returns an error and never older data.
//!
//! Each test is a way for the contract to fail: a sum that moves, a write that is not read back, a
//! delete that comes back, a batch that half commits, a copy that misses a commit.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use humemdb::{Database, Error, Value};

struct Dir(std::path::PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let d =
            std::env::temp_dir().join(format!("humemdb-consistency-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Dir(d)
    }

    fn file(&self, name: &str) -> std::path::PathBuf {
        self.0.join(name)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn int(rows: &humemdb::Rows) -> i64 {
    match &rows.to_values()[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{other:?}"),
    }
}

const ACCOUNTS: i64 = 10;
const OPENING: i64 = 100;

fn bank(db: &Database) {
    db.execute_batch("CREATE TABLE account(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)")
        .unwrap();
    for id in 0..ACCOUNTS {
        db.execute(
            "INSERT INTO account VALUES (?1, ?2)",
            &[Value::Integer(id), Value::Integer(OPENING)],
        )
        .unwrap();
    }
}

/// Threads move money between accounts, each move one transaction of two writes, while threads add
/// up the balances with SQL and with Cypher on whatever connection answers. A reader that saw half of
/// a move would see a sum off by the amount.
#[test]
fn a_sum_that_transfers_keep_constant_is_constant_for_every_reader() {
    let dir = Dir::new("sum");
    let db = Database::open(dir.file("bank.db")).unwrap();
    bank(&db);
    let total = ACCOUNTS * OPENING;
    let done = AtomicBool::new(false);
    let reads = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..3)
            .map(|w| {
                let db = &db;
                scope.spawn(move || {
                    for i in 0..150_i64 {
                        let (from, to) = ((w + i) % ACCOUNTS, (w + i * 3 + 1) % ACCOUNTS);
                        if from == to {
                            continue;
                        }
                        db.transaction(|tx| {
                            tx.execute(
                                "UPDATE account SET balance = balance - 7 WHERE id = ?1",
                                &[Value::Integer(from)],
                            )?;
                            tx.execute(
                                "UPDATE account SET balance = balance + 7 WHERE id = ?1",
                                &[Value::Integer(to)],
                            )?;
                            Ok(())
                        })
                        .unwrap();
                    }
                })
            })
            .collect();
        for r in 0..3 {
            let (db, done, reads) = (&db, &done, &reads);
            scope.spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    let sum = if r == 0 {
                        int(&db
                            .cypher("MATCH (a:account) RETURN sum(a.balance) AS s", &[])
                            .unwrap())
                    } else {
                        int(&db.query("SELECT sum(balance) FROM account", &[]).unwrap())
                    };
                    assert_eq!(sum, total, "a reader saw part of a transfer");
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        for w in writers {
            w.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
    });
    assert!(reads.load(Ordering::Relaxed) > 20, "the readers hardly ran");
    let end = db
        .query("SELECT sum(balance), count(*) FROM account", &[])
        .unwrap();
    assert_eq!(
        end.to_values()[0],
        vec![Value::Integer(total), Value::Integer(ACCOUNTS)]
    );
}

/// A write that has returned is read at once, from the handle that wrote it, from a thread that
/// starts afterwards, and from a second handle on the same file.
#[test]
fn a_write_that_returned_is_read_back_everywhere() {
    let dir = Dir::new("ryw");
    let path = dir.file("ryw.db");
    let db = Database::open(&path).unwrap();
    let other = Database::open(&path).unwrap();
    db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    for i in 1..=200_i64 {
        db.execute("INSERT INTO note VALUES (?1, 'x')", &[Value::Integer(i)])
            .unwrap();
        let count = |d: &Database| int(&d.query("SELECT count(*) FROM note", &[]).unwrap());
        assert_eq!(count(&db), i, "the writer's own handle");
        assert_eq!(count(&other), i, "a second handle on the file");
        std::thread::scope(|s| {
            assert_eq!(
                s.spawn(|| count(&db)).join().unwrap(),
                i,
                "a thread started after"
            );
        });
    }
    // and in Cypher, which reads what the SQL wrote
    let rows = db
        .cypher("MATCH (n:note) RETURN count(n) AS c", &[])
        .unwrap();
    assert_eq!(int(&rows), 200);
}

/// Inside a block the SQL and the Cypher of the block read the block's own writes, and no other
/// handle reads them before the block commits.
#[test]
fn a_block_reads_its_own_writes_and_nobody_else_does_before_it_commits() {
    let dir = Dir::new("own");
    let path = dir.file("own.db");
    let db = Database::open(&path).unwrap();
    let other = Database::open(&path).unwrap();
    db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    let rows_of = |d: &Database| int(&d.query("SELECT count(*) FROM note", &[]).unwrap());
    db.transaction(|tx| {
        tx.execute("INSERT INTO note VALUES (1, 'a')", &[])?;
        assert_eq!(int(&tx.query("SELECT count(*) FROM note", &[])?), 1);
        assert_eq!(
            int(&tx.cypher("MATCH (n:note) RETURN count(n) AS c", &[])?),
            1
        );
        assert_eq!(
            rows_of(&other),
            0,
            "another handle read an uncommitted write"
        );
        Ok(())
    })
    .unwrap();
    assert_eq!(rows_of(&other), 1);
}

/// A delete that returned stays: no later read, on any connection, finds the row again.
#[test]
fn a_delete_that_returned_stays_deleted() {
    let dir = Dir::new("delete");
    let db = Database::open(dir.file("d.db")).unwrap();
    db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    for i in 1..=100_i64 {
        db.execute("INSERT INTO note VALUES (?1, 'x')", &[Value::Integer(i)])
            .unwrap();
        db.execute("DELETE FROM note WHERE id = ?1", &[Value::Integer(i)])
            .unwrap();
        let sql = db
            .query(
                "SELECT count(*) FROM note WHERE id = ?1",
                &[Value::Integer(i)],
            )
            .unwrap();
        assert_eq!(int(&sql), 0);
        let cypher = db
            .cypher(
                "MATCH (n:note {id: $id}) RETURN count(n) AS c",
                &[("id", Value::Integer(i))],
            )
            .unwrap();
        assert_eq!(int(&cypher), 0);
    }
}

/// A batch that fails halfway leaves nothing of its first statements, whether the caller wrote the
/// block or sent several statements, and a Cypher statement that fails on its last row writes none.
#[test]
fn a_failed_batch_leaves_nothing() {
    let dir = Dir::new("batch");
    let db = Database::open(dir.file("b.db")).unwrap();
    db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO note VALUES (1, 'kept')", &[])
        .unwrap();
    let count = || int(&db.query("SELECT count(*) FROM note", &[]).unwrap());

    let failed = db.transaction(|tx| {
        tx.execute("INSERT INTO note VALUES (2, 'half')", &[])?;
        tx.execute("INSERT INTO note VALUES (1, 'duplicate')", &[])?;
        Ok(())
    });
    assert!(
        matches!(failed, Err(Error::Sqlite(_)) | Err(_)),
        "{failed:?}"
    );
    assert_eq!(count(), 1, "a block that failed left a row");

    // several statements in one text, the second of which fails
    let failed = db.execute_batch(
        "INSERT INTO note VALUES (3, 'half'); INSERT INTO note VALUES (1, 'duplicate')",
    );
    assert!(failed.is_err());
    assert_eq!(count(), 1, "a batch that failed halfway left a row");

    // Cypher: the last of several rows fails, and none is written
    let failed = db.cypher(
        "UNWIND [4, 5, 1] AS i CREATE (:note {id: i, body: 'x'})",
        &[],
    );
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(count(), 1, "a Cypher write that failed left a row");
}

/// A copy of the database made after a commit holds it: `VACUUM INTO` takes one committed state,
/// and the copy opens as a database of its own.
#[test]
fn a_backup_holds_every_commit_that_returned_before_it() {
    let dir = Dir::new("backup");
    let db = Database::open(dir.file("live.db")).unwrap();
    bank(&db);
    for _ in 0..20 {
        db.transaction(|tx| {
            tx.execute("UPDATE account SET balance = balance - 1 WHERE id = 0", &[])?;
            tx.execute("UPDATE account SET balance = balance + 1 WHERE id = 1", &[])?;
            Ok(())
        })
        .unwrap();
    }
    let backup = dir.file("backup.db");
    db.execute(
        "VACUUM INTO ?1",
        &[Value::Text(backup.to_str().unwrap().into())],
    )
    .unwrap();
    // a commit after the backup is not in it
    db.execute("UPDATE account SET balance = 0 WHERE id = 5", &[])
        .unwrap();
    let copy = Database::open(&backup).unwrap();
    let rows = copy
        .query("SELECT balance FROM account ORDER BY id", &[])
        .unwrap();
    let got: Vec<i64> = rows
        .to_values()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(n) => *n,
            o => panic!("{o:?}"),
        })
        .collect();
    let mut want = vec![OPENING; ACCOUNTS as usize];
    want[0] -= 20;
    want[1] += 20;
    assert_eq!(got, want);
    assert!(
        copy.checksums().unwrap(),
        "the copy keeps its page checksums"
    );
}
