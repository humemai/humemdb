//! The analytical copy under faults (#158, I5 and I6 of `docs/research/crash-testing.md`): a kill
//! or an I/O error at each named point of a build, a catch-up, a log trim and the swap of the
//! copy, and damage to the copy's files. The rule, defined first: after any of them, the next
//! read through the copy gives exactly SQLite's answer (a replay of the acknowledged commits on a
//! plain in-memory SQLite), or the copy is refused by name, and then, with the refusing file
//! moved away as the error says, the answer is SQLite's. A wrong answer, a lost SQLite commit,
//! or a copy that stays unreadable is a failure.
//!
//! Run with `cargo test -p humemdb-crash --features analytics --test copy`.
//! `HUMEMDB_COPY_KEEP` (a directory) keeps the cases of the run for a look, `HUMEMDB_COPY_POINTS`
//! (a comma list of points) narrows the kill test to them.
#![cfg(feature = "analytics")]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use humemdb::Database;
use humemdb::failpoints::COPY_POINTS;
use humemdb_crash::FILE;
use humemdb_crash::copy::{ROUNDS, Read, read, round, side_files};

const DDL: &str = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, v INTEGER, tag TEXT);\
                   CREATE TABLE note (a INTEGER, b TEXT)";

fn root(name: &str) -> PathBuf {
    let base = std::env::var_os("HUMEMDB_COPY_KEEP")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("humemdb-copy-{}", std::process::id()))
        });
    let dir = base.join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct Ran {
    status: std::process::ExitStatus,
    lines: Vec<String>,
}

fn run(dir: &Path, spec: &str) -> Ran {
    let out = Command::new(env!("CARGO_BIN_EXE_humemdb-crash"))
        .args(["copy", "--dir"])
        .arg(dir)
        .env("HUMEMDB_FAILPOINT", spec)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .expect("the worker starts");
    Ran {
        status: out.status,
        lines: String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(str::to_owned)
            .collect(),
    }
}

fn acked(lines: &[String]) -> usize {
    lines
        .iter()
        .filter_map(|l| l.strip_prefix("C ")?.parse().ok())
        .max()
        .unwrap_or(0)
}

/// Reopen `dir` and bring it to the end of the workload from `k` acknowledged rounds, every read
/// through the copy agreeing with SQLite. Whether the first read was refused.
fn recover(dir: &Path, k: usize) -> Result<bool, String> {
    let mut refused = false;
    {
        let db = Database::open(dir.join(FILE)).map_err(|e| format!("reopen: {e}"))?;
        let check = db
            .query("PRAGMA integrity_check", &[])
            .map_err(|e| e.to_string())?;
        if check.to_values() != vec![vec![humemdb::Value::Text("ok".into())]] {
            return Err(format!("integrity_check: {:?}", check.to_values()));
        }
        match read(&db, k)? {
            Read::Same => {}
            Read::Refused(why) => {
                refused = true;
                if !why.contains("Move or delete it") {
                    return Err(format!("a refusal that does not say how to go on: {why}"));
                }
            }
        }
    }
    if refused {
        for f in side_files(dir) {
            let _ = std::fs::remove_file(f);
        }
    }
    let db = Database::open(dir.join(FILE)).map_err(|e| format!("reopen 2: {e}"))?;
    if read(&db, k)? != Read::Same {
        return Err("the copy was refused again after its files were moved away".into());
    }
    for r in k + 1..=ROUNDS.len() {
        round(&db, r)?;
        if read(&db, r)? != Read::Same {
            return Err(format!("round {r}: the copy was refused"));
        }
    }
    Ok(refused)
}

fn total_hits(root: &Path, point: &str) -> u64 {
    let dir = root.join("count");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let ran = run(&dir, &format!("{point}:error:{}", u64::MAX));
    assert!(
        ran.status.success(),
        "{point}: counting run failed: {:?}",
        ran.lines
    );
    ran.lines
        .iter()
        .find_map(|l| l.strip_prefix("H "))
        .unwrap_or_else(|| panic!("{point}: no H line in {:?}", ran.lines))
        .parse()
        .unwrap()
}

/// One case; the first read after it was refused (true) or the same as SQLite's (false).
fn one(root: &Path, name: &str, point: &str, action: &str, nth: u64) -> Result<bool, String> {
    let dir = root.join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let ran = run(&dir, &format!("{point}:{action}:{nth}"));
    if ran.lines.iter().any(|l| l.starts_with("X ")) {
        return Err(format!("a wrong answer inside the worker: {:?}", ran.lines));
    }
    let k = acked(&ran.lines);
    if action == "abort" {
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            if ran.status.signal() != Some(9) {
                return Err(format!(
                    "the worker did not die by SIGKILL: {:?}",
                    ran.status
                ));
            }
        }
        #[cfg(not(unix))]
        if ran.status.success() {
            return Err("the worker did not fail".into());
        }
        if k == 0 {
            return Err("no commit acknowledged before the point".into());
        }
    } else {
        if !ran.status.success() || k != ROUNDS.len() {
            return Err(format!(
                "the worker did not go on after the error: {:?}",
                ran.lines
            ));
        }
        // one read fails, and every later read through the same handle agrees (the last round
        // has none after it: the reopen below reads it)
        let errors: Vec<usize> = (0..ran.lines.len())
            .filter(|&i| ran.lines[i].starts_with("E "))
            .collect();
        let ok = errors.len() <= 1
            && errors.first().is_none_or(|&i| {
                ran.lines[i].starts_with(&format!("E {} ", ROUNDS.len()))
                    || ran.lines[i..].iter().any(|l| l.starts_with("R "))
            });
        if !ok {
            return Err(format!(
                "the handle did not read again after one error: {:?}",
                ran.lines
            ));
        }
    }
    recover(&dir, k)
}

#[test]
fn a_kill_or_an_error_at_each_point_of_the_copy_leaves_sqlites_answer() {
    let base = root("points");
    let mut failures = Vec::new();
    let mut table = Vec::new();
    // `HUMEMDB_COPY_POINTS` (a comma list) narrows the run to some points, for a look at one
    let only = std::env::var("HUMEMDB_COPY_POINTS").ok();
    for point in COPY_POINTS {
        if only
            .as_deref()
            .is_some_and(|o| !o.split(',').any(|p| p == point))
        {
            continue;
        }
        let total = total_hits(&base, point);
        assert!(total > 0, "{point} is never reached by the workload");
        let (mut tried, mut refused) = (0, 0);
        for action in ["abort", "error"] {
            for nth in 1..=total {
                let name = format!("{point}-{action}-{nth}");
                tried += 1;
                match one(&base, &name, point, action, nth) {
                    Ok(r) => refused += usize::from(r),
                    Err(e) => failures.push(format!("{name}: {e}")),
                }
            }
        }
        table.push(format!(
            "POINT {point} hits={total} tried={tried} refused_first_read={refused}"
        ));
    }
    for l in &table {
        println!("{l}");
    }
    println!("FAILURES {}", failures.len());
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A directory with `k` rounds done, each read through the copy, and the database closed.
fn prepared(name: &str, k: usize) -> PathBuf {
    let dir = root(name);
    let db = Database::open(dir.join(FILE)).unwrap();
    db.execute_batch(DDL).unwrap();
    for r in 1..=k {
        round(&db, r).unwrap();
        assert_eq!(read(&db, r).unwrap(), Read::Same);
    }
    dir
}

fn copy_side(from: &Path, to: &Path) {
    let _ = std::fs::create_dir_all(to);
    for f in side_files(from) {
        if f.exists() {
            std::fs::copy(&f, to.join(f.file_name().unwrap())).unwrap();
        }
    }
}

fn put_side(from: &Path, dir: &Path) {
    for f in side_files(dir) {
        let _ = std::fs::remove_file(f);
    }
    for f in side_files(from) {
        if f.exists() {
            std::fs::copy(&f, dir.join(f.file_name().unwrap())).unwrap();
        }
    }
}

#[test]
fn a_deleted_side_file_is_built_again() {
    for (name, gone) in [
        ("del-main", vec!["-duckdb"]),
        (
            "del-main-wal-lock",
            vec!["-duckdb", "-duckdb.wal", "-duckdb.lock"],
        ),
        ("del-lock", vec!["-duckdb.lock"]),
    ] {
        let dir = prepared(name, 6);
        for s in &gone {
            let _ = std::fs::remove_file(dir.join(format!("{FILE}{s}")));
        }
        assert!(
            !recover(&dir, 6).unwrap(),
            "{name}: a deleted copy is rebuilt, not refused"
        );
        assert!(
            dir.join(format!("{FILE}-duckdb")).exists(),
            "{name}: no copy built"
        );
    }
}

#[test]
fn the_log_of_a_deleted_side_file_is_not_replayed_onto_the_new_one() {
    // a kill inside a catch-up leaves the copy's own log with a transaction that never committed
    let base = root("stale-wal");
    let ran = run(&base, "consumer.mid_apply:abort:2");
    let k = acked(&ran.lines);
    assert!(k >= 2);
    std::fs::remove_file(base.join(format!("{FILE}-duckdb"))).unwrap();
    assert!(
        base.join(format!("{FILE}-duckdb.wal")).exists(),
        "the kill left no log beside the copy: the case does not test what it says"
    );
    assert!(
        !recover(&base, k).unwrap(),
        "the stale log of a deleted copy must not make the next read fail"
    );
}

#[test]
fn a_truncated_side_file_is_refused_or_rebuilt_never_wrong() {
    let probe = prepared("trunc-probe", 6);
    let len = std::fs::metadata(probe.join(format!("{FILE}-duckdb")))
        .unwrap()
        .len();
    println!("side file of {len} bytes");
    let mut refused = 0;
    let cuts = [
        0,
        1,
        4096,
        8192,
        12288,
        len / 4,
        len / 2,
        len - 262_144,
        len - 4096,
        len - 1,
    ];
    for cut in cuts {
        let dir = prepared(&format!("trunc-{cut}"), 6);
        let file = dir.join(format!("{FILE}-duckdb"));
        std::fs::OpenOptions::new()
            .write(true)
            .open(&file)
            .unwrap()
            .set_len(cut)
            .unwrap();
        let r = recover(&dir, 6).unwrap_or_else(|e| panic!("cut at {cut} of {len}: {e}"));
        refused += usize::from(r);
        println!(
            "cut at {cut} of {len}: {}",
            if r {
                "refused, then rebuilt"
            } else {
                "same as SQLite"
            }
        );
    }
    println!("TRUNCATED tried={} refused={refused}", cuts.len());
}

#[test]
fn a_side_file_from_an_older_state_beside_a_newer_database() {
    // with the log trimmed past the old position, the copy must be rebuilt
    let dir = prepared("old-trimmed", 5);
    let old = dir.join("old");
    copy_side(&dir, &old);
    {
        let db = Database::open(dir.join(FILE)).unwrap();
        for r in 6..=7 {
            round(&db, r).unwrap();
            assert_eq!(read(&db, r).unwrap(), Read::Same);
        }
    }
    put_side(&old, &dir);
    assert!(!recover(&dir, 7).unwrap());

    // with the log untrimmed (the later commits were never read), the copy catches up
    let dir = prepared("old-untrimmed", 5);
    let old = dir.join("old");
    copy_side(&dir, &old);
    {
        let db = Database::open(dir.join(FILE)).unwrap();
        for r in 6..=7 {
            round(&db, r).unwrap();
        }
    }
    put_side(&old, &dir);
    assert!(!recover(&dir, 7).unwrap());

    // from before a change of schema
    let dir = prepared("old-schema", 3);
    let old = dir.join("old");
    copy_side(&dir, &old);
    {
        let db = Database::open(dir.join(FILE)).unwrap();
        for r in 4..=7 {
            round(&db, r).unwrap();
            assert_eq!(read(&db, r).unwrap(), Read::Same);
        }
    }
    put_side(&old, &dir);
    assert!(!recover(&dir, 7).unwrap());
}

/// A known limit, found here and not fixed (#723): the copy knows SQLite by an epoch and a log
/// position, and a backup of the SQLite file has the same epoch, so once new writes carry the log
/// past the copy's position the copy is taken for current and answers from the newer state. The
/// test says what must hold, and is an expected failure.
#[test]
#[should_panic(expected = "answered after an older file was put back")]
fn an_older_sqlite_file_put_back_beside_a_newer_copy_and_written_past_its_position() {
    let dir = prepared("older-sqlite", 5);
    let backup = dir.join(format!("{FILE}.backup"));
    std::fs::copy(dir.join(FILE), &backup).unwrap();
    {
        let db = Database::open(dir.join(FILE)).unwrap();
        for r in 6..=8 {
            round(&db, r).unwrap();
            assert_eq!(read(&db, r).unwrap(), Read::Same);
        }
    }
    std::fs::copy(&backup, dir.join(FILE)).unwrap();
    // other writes than the copy saw, more of them than its position, before any read
    let db = Database::open(dir.join(FILE)).unwrap();
    for i in 0..60 {
        db.execute(
            "INSERT INTO ledger (v, tag) VALUES (?1, 'q')",
            &[(1000 + i).into()],
        )
        .unwrap();
    }
    drop(db);
    let db = Database::open(dir.join(FILE)).unwrap();
    let q = "SELECT count(*), sum(v) FROM ledger";
    let sqlite = db.query(q, &[]).unwrap().to_values();
    let copy = db.analytical_internal(q, &[]).map(|r| r.to_values());
    println!("sqlite {sqlite:?} copy {copy:?}");
    assert_eq!(
        copy.unwrap(),
        sqlite,
        "the copy of a newer state answered after an older file was put back"
    );
}
