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
        // a kill between creating the staging file and writing its mark leaves nothing that the next build refuses (#787)
        if point == "rebuild.after_create" && refused > 0 {
            failures.push(format!(
                "{point}: {refused} kills left a file that the next build refused"
            ));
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

/// SQLite's log position (the last log entry ever written).
fn log_position(db: &Database) -> i64 {
    match db
        .query(
            "SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'humemdb_analytics_log'), 0)",
            &[],
        )
        .unwrap()
        .to_values()[0][0]
    {
        humemdb::Value::Integer(n) => n,
        ref v => panic!("{v:?}"),
    }
}

fn add_rows(db: &Database, n: i64) {
    for i in 0..n {
        db.execute(
            "INSERT INTO ledger (v, tag) VALUES (?1, 'q')",
            &[(1000 + i).into()],
        )
        .unwrap();
    }
}

/// The copy's answer equals SQLite's, on a query over the whole ledger.
fn copy_equals_sqlite(db: &Database, what: &str) {
    let q = "SELECT count(*), sum(v) FROM ledger";
    let sqlite = db.query(q, &[]).unwrap().to_values();
    let copy = db.analytical_internal(q, &[]).map(|r| r.to_values());
    println!("{what}: sqlite {sqlite:?} copy {copy:?}");
    assert_eq!(
        copy.unwrap(),
        sqlite,
        "{what}: the copy of a newer state answered after an older file was put back"
    );
}

/// #723: an older SQLite file put back beside a newer copy, then written past the copy's log
/// position before any analytical read. The token that SQLite's state table and the copy share
/// changes with each catch-up, so the backup's token is not the copy's and the copy is rebuilt.
/// Fewer, as many and more writes than the copy's position: all three give SQLite's answer.
#[test]
fn an_older_sqlite_file_put_back_beside_a_newer_copy_and_written_past_its_position() {
    for (name, extra) in [("fewer", -3i64), ("equal", 0), ("more", 52)] {
        let dir = prepared(&format!("older-sqlite-{name}"), 5);
        let backup = dir.join(format!("{FILE}.backup"));
        std::fs::copy(dir.join(FILE), &backup).unwrap();
        let (low, high) = {
            let db = Database::open(dir.join(FILE)).unwrap();
            let low = log_position(&db);
            for r in 6..=8 {
                round(&db, r).unwrap();
                assert_eq!(read(&db, r).unwrap(), Read::Same);
            }
            (low, log_position(&db))
        };
        std::fs::copy(&backup, dir.join(FILE)).unwrap();
        // other writes than the copy saw, before any read
        let db = Database::open(dir.join(FILE)).unwrap();
        add_rows(&db, (high - low + extra).max(1));
        drop(db);
        let db = Database::open(dir.join(FILE)).unwrap();
        copy_equals_sqlite(&db, name);
    }
}

#[cfg(unix)]
fn copy_inode(dir: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(dir.join(format!("{FILE}-duckdb")))
        .unwrap()
        .ino()
}

/// A normal run of writes, reads and reopens builds the copy once and then only catches it up: the
/// file of the copy stays the same file (a rebuild renames a new one over it).
#[cfg(unix)]
#[test]
fn writes_reads_and_reopens_cause_no_rebuild() {
    let dir = prepared("no-extra-rebuild", 4);
    let ino = copy_inode(&dir);
    for r in 5..=8 {
        let db = Database::open(dir.join(FILE)).unwrap();
        round(&db, r).unwrap();
        assert_eq!(read(&db, r).unwrap(), Read::Same);
        assert_eq!(copy_inode(&dir), ino, "round {r}: the copy was rebuilt");
    }
    // more writes than the reads saw, then a read
    let db = Database::open(dir.join(FILE)).unwrap();
    add_rows(&db, 30);
    copy_equals_sqlite(&db, "after more rows");
    assert_eq!(copy_inode(&dir), ino, "the copy was rebuilt");
}

/// A kill between the commit of the token in SQLite and the commit of the copy (and at the other
/// points of a catch-up and a trim): the next read is SQLite's answer, and the copy is caught up,
/// not rebuilt.
#[cfg(unix)]
#[test]
fn a_kill_between_the_two_commits_gives_the_right_answer_without_a_rebuild() {
    for point in [
        "consumer.mid_apply",
        "consumer.before_commit",
        "consumer.after_apply",
        "log.mid_truncate",
        "log.after_truncate",
    ] {
        let dir = root(&format!("between-{point}"));
        let ran = run(&dir, &format!("{point}:abort:1"));
        assert!(!ran.status.success(), "{point}: the worker was not killed");
        let k = acked(&ran.lines);
        assert!(k > 0, "{point}: {:?}", ran.lines);
        let ino = copy_inode(&dir);
        {
            let db = Database::open(dir.join(FILE)).unwrap();
            assert_eq!(read(&db, k).unwrap(), Read::Same, "{point}");
        }
        assert_eq!(copy_inode(&dir), ino, "{point}: the copy was rebuilt");
        assert!(!recover(&dir, k).unwrap());
    }
}

/// A backup taken in the window itself (SQLite holds a token that the copy has not committed yet),
/// put back after the copy has moved on, is not trusted either.
#[test]
fn a_backup_taken_between_the_two_commits_is_not_trusted_later() {
    let dir = root("backup-in-window");
    let ran = run(&dir, "consumer.before_commit:abort:1");
    assert!(!ran.status.success(), "the worker was not killed");
    let k = acked(&ran.lines);
    assert!((1..3).contains(&k), "{:?}", ran.lines);
    // opened and closed once, so that SQLite's log of the killed worker is in the file
    drop(Database::open(dir.join(FILE)).unwrap());
    let backup = dir.join(format!("{FILE}.backup"));
    std::fs::copy(dir.join(FILE), &backup).unwrap();
    let (low, high) = {
        let db = Database::open(dir.join(FILE)).unwrap();
        let low = log_position(&db);
        // up to round 3: round 4 changes the schema, which a copy of another schema is rebuilt for
        for r in k + 1..=3 {
            round(&db, r).unwrap();
            assert_eq!(read(&db, r).unwrap(), Read::Same);
        }
        (low, log_position(&db))
    };
    std::fs::copy(&backup, dir.join(FILE)).unwrap();
    // exactly as many writes as the copy's position: it looks current, with nothing pending
    let db = Database::open(dir.join(FILE)).unwrap();
    add_rows(&db, (high - low).max(1));
    drop(db);
    let db = Database::open(dir.join(FILE)).unwrap();
    copy_equals_sqlite(&db, "backup in the window");
}

/// The database and its copy copied together keep working as a pair: the two are told apart by
/// what they hold, not by where they are.
#[cfg(unix)]
#[test]
fn a_database_and_its_copy_copied_together_stay_a_pair() {
    let dir = prepared("pair", 5);
    let twin = dir.join("twin");
    std::fs::create_dir_all(&twin).unwrap();
    std::fs::copy(dir.join(FILE), twin.join(FILE)).unwrap();
    copy_side(&dir, &twin);
    let ino = copy_inode(&twin);
    let db = Database::open(twin.join(FILE)).unwrap();
    round(&db, 6).unwrap();
    assert_eq!(read(&db, 6).unwrap(), Read::Same);
    assert_eq!(copy_inode(&twin), ino, "the copied pair was rebuilt");
}

/// #856: DuckDB names the log of `a?b.db`'s copy `a.wal?b.db-duckdb`. A kill while the copy is built or caught up
/// leaves such a log, and it must not stay, nor be replayed onto a copy built after the one it belongs to is gone.
#[cfg(unix)]
#[test]
fn a_kill_leaves_no_old_log_beside_a_database_with_a_question_mark_in_its_name() {
    const NAME: &str = "a?b.db";
    for (point, nth, log, delete_copy) in [
        ("rebuild.mid", 2, "a.wal?b.db-duckdb.building", false),
        ("consumer.mid_apply", 2, "a.wal?b.db-duckdb", true),
    ] {
        let dir = root(&format!("question-{point}"));
        let status = Command::new(env!("CARGO_BIN_EXE_humemdb-crash"))
            .args(["copy", "--dir"])
            .arg(&dir)
            .env("HUMEMDB_FAILPOINT", format!("{point}:abort:{nth}"))
            .env("HUMEMDB_COPY_FILE", NAME)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .expect("the worker starts");
        assert!(
            !status.status.success(),
            "{point}: the worker was not killed"
        );
        let k = acked(
            &String::from_utf8_lossy(&status.stdout)
                .lines()
                .map(str::to_owned)
                .collect::<Vec<_>>(),
        );
        assert!(k > 0, "{point}");
        assert!(
            dir.join(log).exists(),
            "{point}: the kill left no {log}: the case does not test what it says"
        );
        if delete_copy {
            std::fs::remove_file(dir.join(format!("{NAME}-duckdb"))).unwrap();
        }
        {
            let db = Database::open(dir.join(NAME)).unwrap();
            assert_eq!(read(&db, k).unwrap(), Read::Same, "{point}");
        }
        let left: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.contains(".wal?"))
            .collect();
        assert!(left.is_empty(), "{point}: {left:?}");
    }
}
