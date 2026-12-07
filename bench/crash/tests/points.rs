//! The named points inside the crate (#158): the cargo feature `failpoints` of `humemdb` puts a
//! point at the begin of a block, before each statement in a block, between the steps of a Cypher
//! write program, before and after the `COMMIT`, around a rollback, and around a
//! `wal_checkpoint` (`crates/humemdb/src/failpoints.rs`). For each point and each hit of it in a
//! run of the worker, this test starts the worker as a process with `HUMEMDB_FAILPOINT` set, and
//! checks what it must leave.
//!
//! - `abort`: the process ends at the point (`SIGKILL` to itself, no destructor). Reopened, the file passes
//!   `check` (I1 to I4, both indexes, every acknowledged commit present), and holds exactly the
//!   commits acknowledged, plus the one in flight only at `tx.after_commit`, after the `COMMIT`
//!   and before `transaction` returned.
//! - `error`: the call fails once with an I/O error and the process lives. The worker reports
//!   the failed block (`F`), reads the ledger and the rows again through the same handle, and
//!   goes on: the block must be rolled back whole, so the next block takes the same number
//!   (`B n` after `F n`), except after the `COMMIT` where the commit is in the file but was not
//!   acknowledged (the next block takes `n + 1`, and the side log has no `n`). The worker runs to
//!   its end, every later commit passes the worker's own asserts, and the file passes `check`.
//!
//! The points `map.entry`, `map.before_sync` and `map.after_sync` are inside the checkpoint, in the
//! page map of the checksum VFS (#418): before an entry of a page is written, before the map is
//! synced (ahead of the sync of the database file), and after. An abort at each leaves a file that
//! opens with no false refusal and every acknowledged commit; an error fails the checkpoint, and
//! the log still holds what it did not write.
//!
//! The worker rolls back every 5th block on purpose, so that the rollback points are reached.
//! Run with `cargo test -p humemdb-crash --features failpoints --test points`.
//! `HUMEMDB_POINTS_SEED` (workload and sample), `HUMEMDB_POINTS_ATTEMPTS` (blocks per run, 22), `HUMEMDB_POINTS_SAMPLE` (hits tried per point and
//! action, 0 for all, the default; the first three, the last three, and a seeded sample between), and
//! `HUMEMDB_POINTS_KEEP` (where a failing case keeps its directory) change the run. A failure
//! prints the seed, the point, the action, and the hit number, which reproduce it.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use humemdb::failpoints::POINTS;
use humemdb_crash::{ACKS, FILE, MAP, Model, Rng, check, last_ack, setup};

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Blocks per run (`HUMEMDB_POINTS_ATTEMPTS`): past the checkpoint of commit 16, with every 5th
/// rolled back on purpose.
fn attempts() -> i64 {
    env("HUMEMDB_POINTS_ATTEMPTS", 22)
}

const ROLLBACK_EVERY: i64 = 5;

struct Ran {
    status: std::process::ExitStatus,
    lines: Vec<String>,
}

fn run(dir: &Path, seed: u64, spec: &str) -> Ran {
    let out = Command::new(env!("CARGO_BIN_EXE_humemdb-crash"))
        .args(["worker", "--dir"])
        .arg(dir)
        .args([
            "--seed",
            &seed.to_string(),
            "--max",
            &attempts().to_string(),
        ])
        .args([
            "--keep-going",
            "--rollback-every",
            &ROLLBACK_EVERY.to_string(),
        ])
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

/// A new directory with a copy of the database that `setup` made once: the schema, the accounts,
/// and both indexes cost more than a run of the worker.
fn fresh(root: &Path, name: &str) -> PathBuf {
    let template = root.join("template");
    if !template.join(FILE).exists() {
        std::fs::create_dir_all(&template).unwrap();
        setup(&template.join(FILE)).expect("setup");
        // closed by `setup`, so the log is gone and the file is the whole database
        assert!(
            std::fs::metadata(template.join(format!("{FILE}-wal"))).is_ok_and(|m| m.len() == 0)
                || !template.join(format!("{FILE}-wal")).exists(),
            "setup left a log"
        );
    }
    let dir = root.join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::copy(template.join(FILE), dir.join(FILE)).unwrap();
    std::fs::copy(template.join(MAP), dir.join(MAP)).unwrap();
    dir
}

/// The hits of `point` that one run of the worker makes, from the `H` line of a run that never
/// reaches its hit.
fn total_hits(root: &Path, seed: u64, point: &str) -> u64 {
    let dir = fresh(root, "count");
    let ran = run(&dir, seed, &format!("{point}:error:{}", u64::MAX));
    assert!(
        ran.status.success(),
        "{point}: the counting run failed: {ran:?}",
        ran = ran.lines
    );
    let h = ran
        .lines
        .iter()
        .find_map(|l| l.strip_prefix("H "))
        .unwrap_or_else(|| panic!("{point}: no H line in {:?}", ran.lines));
    h.parse().unwrap()
}

fn sample(total: u64, size: u64, rng: &mut Rng) -> Vec<u64> {
    if size == 0 || total <= size {
        return (1..=total).collect();
    }
    let mut picked: BTreeSet<u64> = (1..=3).chain(total - 2..=total).collect();
    while (picked.len() as u64) < size {
        picked.insert(1 + rng.below(total));
    }
    picked.into_iter().collect()
}

/// One case; `Err` says what broke.
fn one(
    root: &Path,
    name: &str,
    seed: u64,
    point: &str,
    action: &str,
    nth: u64,
) -> Result<(), String> {
    let dir = fresh(root, name);
    let ran = run(&dir, seed, &format!("{point}:{action}:{nth}"));
    let path = dir.join(FILE);
    let acked = last_ack(&dir)?;
    let mut model = Model::new(seed);
    let present = check(&path, &mut model, acked, None, true)?;
    if action == "abort" {
        use std::os::unix::process::ExitStatusExt;
        if ran.status.signal() != Some(9) {
            return Err(format!("the worker did not abort: {:?}", ran.status));
        }
        let want = acked + i64::from(point == "tx.after_commit");
        if present != want {
            return Err(format!(
                "after an abort at {point} the file holds commits to {present}, expected {want} \
                 (acknowledged {acked})"
            ));
        }
        return Ok(());
    }
    // error: the worker lives and runs its blocks to the end
    if !ran.status.success() || ran.lines.last().map(String::as_str) != Some("E") {
        return Err(format!(
            "the worker did not finish: {:?} {:?}",
            ran.status, ran.lines
        ));
    }
    let failed = ran
        .lines
        .iter()
        .filter(|l| l.starts_with("F ") && !l.starts_with("F checkpoint"))
        .count() as i64;
    let acks: BTreeSet<i64> = std::fs::read_to_string(dir.join(ACKS))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.parse().ok())
        .collect();
    // the block after a failed one: the same number when the failed one is rolled back whole
    // (nothing of it is in the file, and the handle knows), the next one after a commit that
    // happened and was reported failed
    // the block after a failed block n takes n again: nothing of the failed one is in the file,
    // and the handle knows. Only after the COMMIT does it take n + 1: the commit is in the file
    // and was not acknowledged (exactly one such block, and the side log has no n)
    let mut failure: Option<i64> = None;
    let mut in_file_after_error = 0;
    for l in &ran.lines {
        if let Some(n) = l.strip_prefix("B ").and_then(|n| n.parse::<i64>().ok()) {
            if let Some(f) = failure.take() {
                if n == f + 1 && point == "tx.after_commit" && !acks.contains(&f) && present >= f {
                    in_file_after_error += 1;
                } else if n != f {
                    return Err(format!("block {n} began after block {f} failed"));
                }
            }
        } else if let Some(n) = l.strip_prefix("F ").and_then(|r| r.parse::<i64>().ok()) {
            failure = Some(n);
        }
    }
    // a failure in the last block of the run has no block after it
    if let Some(f) = failure {
        in_file_after_error +=
            i64::from(point == "tx.after_commit" && !acks.contains(&f) && present >= f);
    }
    // the 4 blocks that roll back on purpose fail; the injected error is one more block that
    // fails, except at the rollback points (it fails inside the rollback of a failed block) and
    // where it falls in a block that rolls back on purpose
    let deliberate = attempts() / ROLLBACK_EVERY;
    // the points of the page map are inside a checkpoint, which an error fails like the points
    // around it
    let in_checkpoint = point.starts_with("checkpoint") || point.starts_with("map.");
    let spare = i64::from(!point.ends_with("rollback") && !in_checkpoint);
    let bad = if point == "tx.after_commit" {
        failed != deliberate + 1
    } else {
        failed < deliberate || failed > deliberate + spare
    };
    if bad {
        return Err(format!(
            "{failed} blocks failed, {deliberate} on purpose: {:?}",
            ran.lines
        ));
    }
    // (a map point can also be hit by the checkpoint that closing the database makes, whose
    // failure nothing reports: the log stays, and the next open does it again)
    if point.starts_with("checkpoint") && !ran.lines.iter().any(|l| l.starts_with("F checkpoint")) {
        return Err(format!(
            "the failed checkpoint was not reported: {:?}",
            ran.lines
        ));
    }
    if point == "tx.after_commit" && in_file_after_error != 1 {
        return Err(format!(
            "a commit reported failed must be in the file and not acknowledged, found {in_file_after_error}"
        ));
    }
    // every commit present was acknowledged, except the one that was reported failed
    let unacked = (1..=present).filter(|n| !acks.contains(n)).count();
    if unacked != usize::from(point == "tx.after_commit") {
        return Err(format!(
            "{unacked} commits present without an acknowledgement"
        ));
    }
    Ok(())
}

#[test]
fn a_fault_at_a_named_point_leaves_a_consistent_file_and_a_truthful_handle() {
    let seed: u64 = env("HUMEMDB_POINTS_SEED", 158);
    let size: u64 = env("HUMEMDB_POINTS_SAMPLE", 0);
    let root = std::env::var_os("HUMEMDB_POINTS_KEEP")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("humemdb-points-{}", std::process::id()))
        });
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let mut rng = Rng::new(seed);
    let mut cases = Vec::new();
    for point in POINTS {
        let total = total_hits(&root, seed, point);
        println!("{point}: {total} hits per run");
        assert!(total > 0, "{point} is never reached by the workload");
        for action in ["abort", "error"] {
            for nth in sample(total, size, &mut rng) {
                cases.push((point, action, nth, total));
            }
        }
    }
    // the cases take turns on as many threads as the machine has cores
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failures = std::sync::Mutex::new(Vec::new());
    let threads = std::thread::available_parallelism().map_or(2, |n| n.get());
    std::thread::scope(|scope| {
        for t in 0..threads {
            let (cases, next, failures, root) = (&cases, &next, &failures, &root);
            scope.spawn(move || {
                let name = format!("case-{t}");
                loop {
                    let i = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let Some(&(point, action, nth, total)) = cases.get(i) else {
                        break;
                    };
                    if let Err(e) = one(root, &name, seed, point, action, nth) {
                        let kept = root.join(format!("fail-{point}-{action}-{nth}"));
                        let _ = std::fs::rename(root.join(&name), &kept);
                        failures.lock().unwrap().push(format!(
                            "seed {seed}, {point}:{action}:{nth} of {total}: {e} (kept {})",
                            kept.display()
                        ));
                    }
                }
            });
        }
    });
    let failures = failures.into_inner().unwrap();
    println!("{} cases, {} failed", cases.len(), failures.len());
    assert!(failures.is_empty(), "{failures:#?}");
    std::fs::remove_dir_all(&root).unwrap();
}
