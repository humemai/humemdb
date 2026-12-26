//! Damaged files and a restored backup (#158): what a database does when its file or its log is
//! cut, flipped, or put back from an older copy, with no root and no special file system. The rule:
//! open and answer from a state that a run of the workload could have left, or refuse; a wrong
//! answer is a failure. SQLite keeps a checksum for every frame of the write-ahead log and none for
//! a page of the database file, so the two files are held to different rules, and the test says
//! which is which:
//!
//! - the log (any cut, any flipped byte, a wrong header): the database opens at the last commit
//!   whose frames are whole, a consistent prefix of the workload;
//! - the database file cut short or with a wrong header: refused, with SQLite's error;
//! - the database file with a byte flipped in a page: SQLite alone keeps no checksum of a page, and
//!   18 of 300 flips gave a wrong answer with a clean `integrity_check` (#343). A file that HumemDB
//!   creates keeps an 8-byte checksum on each page (SQLite's `cksumvfs`), so every flip is refused,
//!   with an error that says to restore a backup, and the test requires it;
//! - a backup restored over the file: the database is the backup, a consistent prefix.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use humemdb::{CellRef, Database, Durability};
use humemdb_crash::{FILE, Model, QUIET, Rng, WorkerArgs, check, last_ack, setup, worker};

const SEED: u64 = 7;
const PAGE: usize = 4096;
/// The worker checkpoints (and truncates the log) after every 16th commit.
const CHECKPOINTED: i64 = 32;
const KILLED_AT: i64 = 39;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("humemdb-damage-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

fn run(d: &Path, max: i64) {
    QUIET.store(true, std::sync::atomic::Ordering::Relaxed);
    worker(&WorkerArgs {
        dir: d.to_path_buf(),
        seed: SEED,
        stop: None,
        max,
        keep_going: false,
        rollback_every: 0,
        durability: Durability::default(),
    })
    .unwrap();
}

/// The last commit that the file holds, or why it cannot be read.
fn present(path: &Path) -> Result<i64, String> {
    let db = Database::open(path).map_err(|e| e.to_string())?;
    match db.query("SELECT coalesce(max(seq), 0) FROM ledger", &[]) {
        Ok(r) => match r.row(0).get(0) {
            CellRef::Integer(i) => Ok(i),
            other => Err(format!("{other:?}")),
        },
        Err(e) => Err(e.to_string()),
    }
}

/// What `integrity_check` says of a page that failed its checksum.
const UNREAD: &str = "unable to get the page. error code=8202";

/// The file after the damage: a consistent prefix of the workload (the commits present, with
/// their rows, balances, and indexes) or a refusal; anything else is the error of `check`.
enum Outcome {
    Refused(String),
    Consistent(i64),
    Wrong { present: i64, why: String },
}

fn outcome(path: &Path) -> Outcome {
    let n = match present(path) {
        Ok(n) => n,
        Err(e) => return Outcome::Refused(e),
    };
    let mut model = Model::new(SEED);
    for _ in 0..n {
        model.advance();
    }
    match check(path, &mut model, 0, None, true) {
        Ok(_) => Outcome::Consistent(n),
        // a header that says the file is newer than this SQLite writes: it opens to read, and the
        // first write is refused by name
        Err(e) if e.contains("readonly database") => Outcome::Refused(e),
        // SQLite found the structure broken while it read it, and said so
        Err(e) if e.contains("malformed") || e.contains("corrupt") => Outcome::Refused(e),
        // a page that failed its checksum: the database says the file is damaged, and why
        Err(e) if e.contains("damaged file") => Outcome::Refused(e),
        // nothing but integrity_check reads the page (the empty index on a vector column), and it
        // names the page
        Err(e) if e.contains(UNREAD) => Outcome::Refused(e),
        Err(e) => Outcome::Wrong { present: n, why: e },
    }
}

/// A database killed with commits 33 to 39 in its log: the file, the log, and the number of acked
/// commits. The worker is a process that parks at the start of commit 40 and is killed there.
fn killed_with_a_log(name: &str) -> (PathBuf, Vec<u8>, Vec<u8>) {
    killed_at(name, KILLED_AT)
}

/// The same, killed after `at` acked commits (33 or more, so the log is not empty).
fn killed_at(name: &str, at: i64) -> (PathBuf, Vec<u8>, Vec<u8>) {
    let d = dir(name);
    setup(&d.join(FILE)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_humemdb-crash"))
        .args([
            "worker",
            "--dir",
            d.to_str().unwrap(),
            "--seed",
            &SEED.to_string(),
        ])
        .args(["--stop", "write.begin", "--at", &(at + 1).to_string()])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    for _ in 0..1200 {
        if last_ack(&d).unwrap() >= at {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(
        last_ack(&d).unwrap(),
        at,
        "the worker did not reach its point"
    );
    child.kill().unwrap();
    child.wait().unwrap();
    let log = fs::read(d.join(format!("{FILE}-wal"))).expect("a killed worker leaves its log");
    let file = fs::read(d.join(FILE)).unwrap();
    (d, file, log)
}

#[test]
fn a_damaged_log_gives_a_consistent_prefix_and_never_a_wrong_answer() {
    let (d, file, log) = killed_with_a_log("log");
    let path = d.join(FILE);
    let frame = 24 + PAGE;
    let frames = (log.len() - 32) / frame;
    assert!(frames > 20, "{frames} frames of commits 33 to {KILLED_AT}");
    let try_log = |what: &str, damaged: &[u8], at_least: i64| {
        let _ = fs::remove_file(d.join(format!("{FILE}-shm")));
        fs::write(&path, &file).unwrap();
        fs::write(d.join(format!("{FILE}-wal")), damaged).unwrap();
        match outcome(&path) {
            Outcome::Consistent(n) => {
                assert!(
                    (CHECKPOINTED..=KILLED_AT).contains(&n) && n >= at_least,
                    "{what}: {n} commits, at least {at_least} expected"
                );
                n
            }
            Outcome::Refused(e) => panic!("{what}: refused ({e}); the log is not the file"),
            Outcome::Wrong { present, why } => {
                panic!("{what}: wrong with {present} commits: {why}")
            }
        }
    };
    // the whole log, then the log cut at frames and inside frames
    assert_eq!(try_log("intact", &log, KILLED_AT), KILLED_AT);
    let mut recovered = Vec::new();
    for k in [0, 1, frames / 3, frames / 2, frames - 1] {
        recovered.push(try_log(
            "cut at a frame",
            &log[..32 + k * frame],
            CHECKPOINTED,
        ));
        recovered.push(try_log(
            "cut inside a frame",
            &log[..32 + k * frame + 100],
            CHECKPOINTED,
        ));
    }
    // a byte flipped in a frame: the commits before it survive and the ones after it are lost
    let mut rng = Rng::new(SEED);
    for _ in 0..40 {
        let mut damaged = log.clone();
        let at = 32 + rng.below((frames * frame) as u64) as usize;
        damaged[at] ^= 1 << rng.below(8);
        recovered.push(try_log("a flipped byte in a frame", &damaged, CHECKPOINTED));
    }
    // the header of the log: its magic, a salt, its checksum, and the whole log zeroed or empty
    for at in [0, 3, 8, 12, 16, 24, 28] {
        let mut damaged = log.clone();
        damaged[at] ^= 0x40;
        assert_eq!(
            try_log("a flipped byte in the header", &damaged, CHECKPOINTED),
            CHECKPOINTED
        );
    }
    assert_eq!(
        try_log("a zeroed log", &vec![0u8; log.len()], CHECKPOINTED),
        CHECKPOINTED
    );
    assert_eq!(try_log("an empty log", &[], CHECKPOINTED), CHECKPOINTED);
    // the damage cost commits, and it cost different numbers of them
    assert!(recovered.iter().any(|&n| n < KILLED_AT), "{recovered:?}");
    assert!(recovered.iter().any(|&n| n > CHECKPOINTED), "{recovered:?}");
    fs::remove_dir_all(&d).unwrap();
}

#[test]
fn a_database_file_cut_short_or_with_a_wrong_header_is_refused() {
    let d = dir("cut");
    setup(&d.join(FILE)).unwrap();
    run(&d, 60);
    let path = d.join(FILE);
    let good = fs::read(&path).unwrap();
    assert_eq!(good.len() % PAGE, 0);
    // a file that ends inside a page, or loses pages: SQLite reads a short file as damaged
    let mut lens: Vec<usize> = vec![
        good.len() - 1,
        good.len() - 2,
        good.len() - 8,
        good.len() - 9,
        good.len() - 100,
        good.len() - PAGE / 2,
        good.len() - PAGE + 1,
        good.len() - PAGE,
        good.len() - PAGE - 1,
        good.len() / 2,
        PAGE,
        100,
    ];
    // and every cut that ends inside the last page of a file whose pages all hold data
    lens.extend((1..PAGE).step_by(37).map(|k| good.len() - k));
    let mut silent = Vec::new();
    for len in lens {
        fs::write(&path, &good[..len]).unwrap();
        match outcome(&path) {
            Outcome::Refused(_) => {}
            Outcome::Consistent(60) => silent.push((len, "consistent with all commits")),
            Outcome::Consistent(_) => silent.push((len, "consistent with fewer commits")),
            Outcome::Wrong { .. } => silent.push((len, "wrong")),
        }
    }
    println!("cuts that were not refused: {silent:?}");
    // a cut that takes only the checksum of the last page (its last 8 bytes) leaves every byte of
    // data: SQLite reads the short page as zero-filled and does not verify it, and nothing is lost
    for (len, what) in &silent {
        assert!(
            *len + 8 >= good.len() && *what == "consistent with all commits",
            "a cut file of {len} bytes of {} opened: {what}",
            good.len()
        );
    }
    // an empty file is a new database: its tables are gone, which the first query says
    fs::write(&path, []).unwrap();
    assert!(matches!(outcome(&path), Outcome::Refused(e) if e.contains("no such table")));
    // the header: the magic string, the page size, the format numbers
    for at in [0, 5, 15, 16, 17, 18, 19, 20, 21] {
        let mut b = good.clone();
        b[at] ^= 0xff;
        fs::write(&path, &b).unwrap();
        match outcome(&path) {
            Outcome::Refused(_) => {}
            Outcome::Consistent(n) if (16..=21).contains(&at) || at == 5 => {
                // a byte that SQLite does not read (the version fields it ignores) changes nothing
                assert_eq!(n, 60);
            }
            Outcome::Consistent(n) => panic!("header byte {at} flipped: opened with {n} commits"),
            Outcome::Wrong { why, .. } => panic!("header byte {at} flipped: {why}"),
        }
    }
    fs::remove_dir_all(&d).unwrap();
}

#[test]
fn a_flipped_byte_in_a_page_is_refused_by_name() {
    let d = dir("flip");
    setup(&d.join(FILE)).unwrap();
    run(&d, 60);
    let path = d.join(FILE);
    let good = fs::read(&path).unwrap();
    let mut rng = Rng::new(SEED);
    let (mut named, mut other, mut silent) = (0, 0, 0);
    let flips = 300;
    for _ in 0..flips {
        let mut b = good.clone();
        let at = PAGE + rng.below((good.len() - PAGE) as u64) as usize;
        b[at] ^= 1 << rng.below(8);
        fs::write(&path, &b).unwrap();
        match outcome(&path) {
            // every page is checksummed, so every flip is a refusal that says what to do: a flip in
            // the unused part of a page is refused too, since the page is damaged
            Outcome::Refused(e) if e.contains("Restore a backup") || e.contains(UNREAD) => {
                named += 1
            }
            Outcome::Refused(e) => {
                println!("refused without the fix, flip at {at}: {e}");
                other += 1
            }
            Outcome::Consistent(n) => {
                panic!("a flipped byte at {at} gave {n} commits and a clean check")
            }
            Outcome::Wrong { why, .. } => {
                println!("wrong answer, flip at {at}: {}", &why[..why.len().min(200)]);
                silent += 1
            }
        }
    }
    println!(
        "{flips} flipped bytes: {named} refused with the fix, {other} refused without it, {silent} wrong"
    );
    assert_eq!((silent, other, named), (0, 0, flips), "see the lines above");
    fs::remove_dir_all(&d).unwrap();
}

#[test]
fn a_backup_put_back_is_a_consistent_prefix() {
    let d = dir("restore");
    setup(&d.join(FILE)).unwrap();
    run(&d, 8);
    let backup = fs::read(d.join(FILE)).unwrap();
    assert!(
        !d.join(format!("{FILE}-wal")).exists(),
        "a closed database has no log"
    );
    run(&d, 30);
    assert_eq!(present(&d.join(FILE)), Ok(38));
    // the file as the backup was, with no log and no shared memory of the newer state
    fs::write(d.join(FILE), &backup).unwrap();
    for ext in ["-wal", "-shm"] {
        let _ = fs::remove_file(d.join(format!("{FILE}{ext}")));
    }
    let mut model = Model::new(SEED);
    for _ in 0..8 {
        model.advance();
    }
    assert_eq!(check(&d.join(FILE), &mut model, 8, Some(8), true), Ok(8));
    // and the workload goes on from it, writing commits 9 on again as a new history
    run(&d, 5);
    assert_eq!(
        present(&d.join(FILE)),
        Ok(13),
        "the worker numbers from the ledger"
    );
    fs::remove_dir_all(&d).unwrap();
}

#[test]
fn a_backup_put_back_beside_the_log_of_a_newer_state() {
    // A file as an older close left it (8 to 31 commits), with beside it the log of a worker that
    // was killed after commit 33 to 39 (the log of the commits since the checkpoint at 32). The
    // log is whole and its frames match its own header, so SQLite replays it onto pages that are
    // older than the ones it was written over. Where that gives a wrong answer it is the limit
    // of #415 (a page that is whole but old); the test records every outcome and requires that
    // none is a wrong answer that `check` finds.
    let mut wrong = Vec::new();
    let mut seen = std::collections::BTreeMap::new();
    for at in [33_i64, 34, 36, 39] {
        let (d, _file, log) = killed_at(&format!("restore-log-k{at}"), at);
        println!(
            "log of {at}: {} frames",
            (log.len().saturating_sub(32)) / (PAGE + 24)
        );
        for n in [0_i64, 8, 16, 24, 31] {
            let b = dir(&format!("restore-log-b{at}-{n}"));
            setup(&b.join(FILE)).unwrap();
            run(&b, n);
            let backup = fs::read(b.join(FILE)).unwrap();
            fs::write(d.join(FILE), &backup).unwrap();
            let _ = fs::remove_file(d.join(format!("{FILE}-shm")));
            let what = match outcome(&d.join(FILE)) {
                Outcome::Refused(_) => "refused".to_string(),
                Outcome::Consistent(c) => format!("consistent at {c}"),
                Outcome::Wrong { present, why } => {
                    wrong.push(format!("log of {at}, backup of {n}: at {present}: {why}"));
                    "WRONG".to_string()
                }
            };
            println!("log of {at}, backup of {n} commits: {what}");
            *seen.entry(what).or_insert(0_u32) += 1;
            fs::remove_dir_all(&b).unwrap();
            // the open above replayed and truncated the log: put it back for the next backup
            fs::write(d.join(format!("{FILE}-wal")), &log).unwrap();
        }
        fs::remove_dir_all(&d).unwrap();
    }
    println!("{seen:?}");
    assert!(
        wrong.is_empty(),
        "{} wrong answers: {wrong:#?}",
        wrong.len()
    );
}
