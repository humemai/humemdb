//! A second process on the same file (#158): while one process holds a transaction block open
//! (the write lock, after `BEGIN IMMEDIATE`), another process reads, writes, or waits. The rule: a
//! reader sees the last commit and is never blocked, a writer waits for the block and then goes on,
//! or, when the block outlasts the busy timeout (`BUSY_TIMEOUT`, 5 seconds), fails with an error
//! that says the database is busy, and no change of either process is half there after either.
//!
//! The processes are real: the worker of the crash test is a second process that is told to park
//! inside its block (`--stop write.begin --at N`), or to write while the first holds one.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use humemdb::{BUSY_TIMEOUT, Database, Value};
use humemdb_crash::{FILE, Model, check, last_ack, setup};

const SEED: u64 = 11;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("humemdb-processes-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn worker(d: &Path, extra: &[&str]) -> Child {
    Command::new(env!("CARGO_BIN_EXE_humemdb-crash"))
        .args([
            "worker",
            "--dir",
            d.to_str().unwrap(),
            "--seed",
            &SEED.to_string(),
        ])
        .args(extra)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

/// Read the worker's markers until it says it is parked at a named point.
fn wait_until_parked(child: &mut Child) {
    let out = child.stdout.take().unwrap();
    for line in BufReader::new(out).lines() {
        if line.unwrap().starts_with("P ") {
            return;
        }
    }
    panic!("the worker ended without parking");
}

fn busy(e: &str) -> bool {
    let e = e.to_ascii_lowercase();
    e.contains("busy") || e.contains("locked")
}

/// A write that changes nothing in the values and needs the write lock.
const TOUCH: &str = "UPDATE acct SET balance = balance WHERE id = 1";

fn count(db: &Database, sql: &str) -> i64 {
    match db.query(sql, &[]).unwrap().to_values()[0][0] {
        Value::Integer(i) => i,
        ref v => panic!("{v:?}"),
    }
}

#[test]
fn a_process_with_a_block_open_blocks_a_writer_by_name_and_not_a_reader() {
    let d = dir("held");
    let path = d.join(FILE);
    setup(&path).unwrap();
    // the worker parks inside the block of its first commit: BEGIN IMMEDIATE is done
    let mut child = worker(&d, &["--stop", "write.begin", "--at", "1"]);
    wait_until_parked(&mut child);

    let db = Database::open(&path).unwrap();
    // a reader is not blocked and sees the last commit: nothing, the block has not committed
    let started = Instant::now();
    assert_eq!(count(&db, "SELECT count(*) FROM ledger"), 0);
    assert_eq!(count(&db, "SELECT count(*) FROM acct"), 8);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "a read waited for a block"
    );

    // a writer and a block of this process each wait for the busy timeout and fail by name
    let (a, b) = std::thread::scope(|s| {
        let write = s.spawn(|| db.execute(TOUCH, &[]).map_err(|e| e.to_string()));
        let block = s.spawn(|| {
            db.transaction(|tx| tx.execute(TOUCH, &[]))
                .map_err(|e| e.to_string())
        });
        (write.join().unwrap(), block.join().unwrap())
    });
    let waited = started.elapsed();
    for r in [&a, &b] {
        let e = r
            .as_ref()
            .expect_err("the write lock is held by another process");
        assert!(busy(e), "an error that does not say busy: {e}");
    }
    assert!(
        waited >= BUSY_TIMEOUT - Duration::from_millis(500) && waited < BUSY_TIMEOUT * 4,
        "waited {waited:?}"
    );
    // nothing of the failed writes is there, and the reader still reads
    assert_eq!(count(&db, "SELECT count(*) FROM ledger"), 0);

    // the process with the block dies; its block rolls back, and the lock is free again
    child.kill().unwrap();
    child.wait().unwrap();
    db.execute(TOUCH, &[]).unwrap();
    db.transaction(|tx| tx.execute(TOUCH, &[])).unwrap();
    drop(db);
    assert_eq!(check(&path, &mut Model::new(SEED), 0, Some(0), true), Ok(0));
    std::fs::remove_dir_all(&d).unwrap();
}

#[test]
fn a_writer_waits_for_a_block_of_another_process_and_then_goes_on() {
    let d = dir("waits");
    let path = d.join(FILE);
    setup(&path).unwrap();
    let db = Database::open(&path).unwrap();
    let (held, release) = std::sync::mpsc::channel::<()>();
    let (parent, child_result) = std::thread::scope(|s| {
        // this process holds a block for a second and a half
        let hold = s.spawn(|| {
            db.transaction(|tx| {
                tx.execute(TOUCH, &[])?;
                held.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(1500));
                Ok(())
            })
            .map_err(|e| e.to_string())
        });
        release.recv().unwrap();
        // the worker is a second process: its first commit waits for the lock, then it writes
        let started = Instant::now();
        let out = worker(&d, &["--max", "3"]).wait_with_output().unwrap();
        let waited = started.elapsed();
        (hold.join().unwrap(), (out, waited))
    });
    parent.expect("the block of this process commits");
    let (out, waited) = child_result;
    assert!(
        out.status.success(),
        "the worker failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(waited < BUSY_TIMEOUT, "waited {waited:?}");
    assert_eq!(last_ack(&d).unwrap(), 3);
    drop(db);
    assert_eq!(check(&path, &mut Model::new(SEED), 3, Some(3), true), Ok(3));
    std::fs::remove_dir_all(&d).unwrap();
}

#[test]
fn a_block_that_outlasts_the_busy_timeout_makes_the_other_process_fail_by_name() {
    let d = dir("outlasts");
    let path = d.join(FILE);
    setup(&path).unwrap();
    let db = Database::open(&path).unwrap();
    let (held, release) = std::sync::mpsc::channel::<()>();
    // Timing diagnostics (#446): when the block starts and ends, when the worker is spawned, when its
    // first commit is acknowledged (side log polled every 2 ms) and when it exits, all as offsets from
    // the start of the block. Printed with --nocapture, on every platform.
    let t0 = Instant::now();
    let ms = |t: Instant| t.duration_since(t0).as_millis() as i64;
    let stop = std::sync::atomic::AtomicBool::new(false);
    let (parent, out, block_end, spawned, first_ack, exited) = std::thread::scope(|s| {
        let hold = s.spawn(|| {
            let r = db
                .transaction(|tx| {
                    tx.execute(TOUCH, &[])?;
                    held.send(()).unwrap();
                    std::thread::sleep(BUSY_TIMEOUT + Duration::from_secs(3));
                    Ok(())
                })
                .map_err(|e| e.to_string());
            (r, Instant::now())
        });
        release.recv().unwrap();
        let spawned = Instant::now();
        let child = worker(&d, &["--max", "3"]);
        let poll = s.spawn(|| {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                if last_ack(&d).unwrap_or(0) > 0 {
                    return Some(Instant::now());
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            None
        });
        let out = child.wait_with_output().unwrap();
        let exited = Instant::now();
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let first_ack = poll.join().unwrap();
        let (parent, block_end) = hold.join().unwrap();
        (parent, out, block_end, spawned, first_ack, exited)
    });
    println!(
        "#446 timing (ms from the start of the test): worker spawned {}, first commit acknowledged {}, \
         worker exited {} (success: {}), block ended {}, busy timeout {}",
        ms(spawned),
        first_ack.map_or("never".to_string(), |t| ms(t).to_string()),
        ms(exited),
        out.status.success(),
        ms(block_end),
        BUSY_TIMEOUT.as_millis()
    );
    parent.expect("the block of this process commits whole");
    assert!(
        !out.status.success(),
        "the worker wrote through a held lock: stdout {}, stderr {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(busy(&stderr), "an error that does not say busy: {stderr}");
    // the worker acknowledged nothing, and nothing of it is in the file
    assert_eq!(last_ack(&d).unwrap(), 0);
    drop(db);
    assert_eq!(check(&path, &mut Model::new(SEED), 0, Some(0), true), Ok(0));
    std::fs::remove_dir_all(&d).unwrap();
}
