//! Torn, lost, and stale writes at random places, from a fixed seed set (#158). `damage.rs` holds
//! the files to their rules at chosen places (a cut at a frame, 40 flipped bytes, 300 flipped bytes
//! of the database file); this test picks the kind and the place from a seed, and covers what a
//! power cut or a bad disk leaves at sector size: the log cut at any byte, the log cut and then
//! followed by garbage, zeroed or garbage sectors anywhere in it, a sector copied over another,
//! the last frame torn at a sector, and, in the database file, a zeroed or garbage sector, the
//! file cut at a page, and a page put back from an older state (a lost write: its checksum is
//! good). The rules, defined first:
//!
//! - damage to the log: the database opens at the last commit whose frames are whole, a consistent
//!   prefix of the workload (I1 to I4, both indexes, the commits from the last checkpoint up),
//!   never a refusal and never a wrong answer;
//! - damage to the database file: refused, with an error, or opened at a consistent prefix; a
//!   wrong answer is a failure.
//!
//! `HUMEMDB_TORN_CASES` (default 300), `HUMEMDB_TORN_SEED`, and `HUMEMDB_TORN_KEEP` (where a failing
//! case keeps its files) change the run. A failure prints the seed, the case, and the damage.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use humemdb::{CellRef, Database, Durability};
use humemdb_crash::{FILE, Model, QUIET, Rng, WorkerArgs, check, last_ack, setup, worker};

const PAGE: usize = 4096;
const SECTOR: usize = 512;
const WORKLOAD: u64 = 7;
const CHECKPOINTED: i64 = 32;
const KILLED_AT: i64 = 39;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn run(d: &Path, max: i64) {
    QUIET.store(true, std::sync::atomic::Ordering::Relaxed);
    worker(&WorkerArgs {
        dir: d.to_path_buf(),
        seed: WORKLOAD,
        stop: None,
        max,
        keep_going: false,
        rollback_every: 0,
        durability: Durability::default(),
    })
    .unwrap();
}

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

enum Outcome {
    Refused(String),
    Consistent(i64),
    Wrong(String),
}

/// What a damaged file does: a refusal, a consistent prefix of the workload, or a wrong answer.
fn outcome(path: &Path) -> Outcome {
    let n = match present(path) {
        Ok(n) => n,
        Err(e) => return Outcome::Refused(e),
    };
    let mut model = Model::new(WORKLOAD);
    for _ in 0..n {
        model.advance();
    }
    match check(path, &mut model, 0, None, true) {
        Ok(_) => Outcome::Consistent(n),
        Err(e)
            if e.contains("readonly database")
                || e.contains("malformed")
                || e.contains("corrupt")
                || e.contains("damaged file")
                // integrity_check names a page that failed its checksum
                || e.contains("unable to get the page")
                // FTS5 cannot read its tables, which a cut took away
                || e.contains("vtable constructor failed") =>
        {
            Outcome::Refused(e)
        }
        Err(e) => Outcome::Wrong(format!("{n} commits: {e}")),
    }
}

/// The worker is killed at the start of commit 40: its file at checkpoint 32, and its log holding
/// commits 33 to 39. `old` is the file as it was at the checkpoint of commit 16.
fn killed_with_a_log(d: &Path) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    setup(&d.join(FILE)).unwrap();
    run(d, 16);
    let old = fs::read(d.join(FILE)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_humemdb-crash"))
        .args(["worker", "--dir", d.to_str().unwrap()])
        .args(["--seed", &WORKLOAD.to_string()])
        .args([
            "--stop",
            "write.begin",
            "--at",
            &(KILLED_AT + 1).to_string(),
        ])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    for _ in 0..1200 {
        if last_ack(d).unwrap() >= KILLED_AT {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(
        last_ack(d).unwrap(),
        KILLED_AT,
        "the worker did not reach its point"
    );
    child.kill().unwrap();
    child.wait().unwrap();
    let log = fs::read(d.join(format!("{FILE}-wal"))).expect("a killed worker leaves its log");
    (fs::read(d.join(FILE)).unwrap(), log, old)
}

fn garbage(rng: &mut Rng, n: usize) -> Vec<u8> {
    (0..n).map(|_| rng.next_u64() as u8).collect()
}

/// One damage: the kind (also whether it is to the log), what it did in words, the new log and
/// the new file.
fn damage(
    rng: &mut Rng,
    file: &[u8],
    log: &[u8],
    old: &[u8],
    stale_page_without_log: bool,
) -> (&'static str, bool, String, Vec<u8>, Vec<u8>) {
    let (mut f, mut l) = (file.to_vec(), log.to_vec());
    let sectors = |len: usize| len / SECTOR;
    let frame = 24 + PAGE;
    let kind = [
        "log cut at a byte",
        "log cut, then garbage",
        "log sectors zeroed",
        "log sectors garbage",
        "log sector copied over another",
        "log last frame torn at a sector",
        "file sector zeroed",
        "file sector garbage",
        "file cut at a page",
        "file page put back from an older state",
        "file page put back, log empty",
    ][if stale_page_without_log {
        10
    } else {
        rng.below(10) as usize
    }];
    let what = match kind {
        "log cut at a byte" => {
            let at = rng.below(l.len() as u64) as usize;
            l.truncate(at);
            format!("cut at byte {at} of {}", log.len())
        }
        "log cut, then garbage" => {
            let at = rng.below(l.len() as u64) as usize;
            l.truncate(at);
            let n = 1 + rng.below(3 * SECTOR as u64) as usize;
            l.extend(garbage(rng, n));
            format!("cut at byte {at}, then {n} garbage bytes")
        }
        "log sectors zeroed" | "log sectors garbage" => {
            let (first, n) = (
                rng.below(sectors(l.len()) as u64) as usize,
                1 + rng.below(4) as usize,
            );
            for s in first..(first + n).min(sectors(l.len())) {
                let bytes = if kind.ends_with("zeroed") {
                    vec![0; SECTOR]
                } else {
                    garbage(rng, SECTOR)
                };
                l[s * SECTOR..(s + 1) * SECTOR].copy_from_slice(&bytes);
            }
            format!("{n} sectors from sector {first}")
        }
        "log sector copied over another" => {
            let (a, b) = (
                rng.below(sectors(l.len()) as u64) as usize,
                rng.below(sectors(l.len()) as u64) as usize,
            );
            let copy = l[a * SECTOR..(a + 1) * SECTOR].to_vec();
            l[b * SECTOR..(b + 1) * SECTOR].copy_from_slice(&copy);
            format!("sector {a} copied over sector {b}")
        }
        "log last frame torn at a sector" => {
            let last = (l.len() - 32) / frame - 1;
            let keep = rng.below((frame / SECTOR) as u64 + 1) as usize;
            let start = 32 + last * frame + keep * SECTOR;
            let end = (32 + (last + 1) * frame).min(l.len());
            if start < end {
                l[start..end].fill(0);
            }
            format!("frame {last}, first {keep} sectors kept")
        }
        "file sector zeroed" | "file sector garbage" => {
            let s = rng.below(sectors(f.len()) as u64) as usize;
            let bytes = if kind.ends_with("zeroed") {
                vec![0; SECTOR]
            } else {
                garbage(rng, SECTOR)
            };
            f[s * SECTOR..(s + 1) * SECTOR].copy_from_slice(&bytes);
            format!("sector {s} of {}", sectors(f.len()))
        }
        "file cut at a page" => {
            let pages = f.len() / PAGE;
            let keep = 1 + rng.below(pages as u64 - 1) as usize;
            f.truncate(keep * PAGE);
            format!("{keep} of {pages} pages kept")
        }
        _ => {
            if kind.ends_with("log empty") {
                // the log is gone (the file as a checkpoint left it), so no frame hides the page
                l.clear();
            }
            // a page that differs from the older state: one that the commits since then changed
            let pages = old.len().min(f.len()) / PAGE;
            let differing: Vec<usize> = (1..pages)
                .filter(|p| old[p * PAGE..(p + 1) * PAGE] != f[p * PAGE..(p + 1) * PAGE])
                .collect();
            let p = differing[rng.below(differing.len() as u64) as usize];
            f[p * PAGE..(p + 1) * PAGE].copy_from_slice(&old[p * PAGE..(p + 1) * PAGE]);
            format!(
                "page {p} of {pages} from the file at commit 16 (one of {} that differ)",
                differing.len()
            )
        }
    };
    (kind, kind.starts_with("log"), what, f, l)
}

fn sweep(stale_page_without_log: bool) {
    let cases: u64 = env("HUMEMDB_TORN_CASES", 300);
    let seed: u64 = env("HUMEMDB_TORN_SEED", 158);
    let root = std::env::var_os("HUMEMDB_TORN_KEEP")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!(
                "humemdb-torn-{}-{}",
                std::process::id(),
                stale_page_without_log
            ))
        });
    let _ = fs::remove_dir_all(&root);
    let d = root.join("work");
    fs::create_dir_all(&d).unwrap();
    let (file, log, old) = killed_with_a_log(&d);
    let path = d.join(FILE);
    let mut rng = Rng::new(seed);
    let mut failures = Vec::new();
    let mut tally = std::collections::BTreeMap::<&str, [u32; 3]>::new();
    for case in 0..cases {
        let (kind, to_log, what, f, l) =
            damage(&mut rng, &file, &log, &old, stale_page_without_log);
        let _ = fs::remove_file(d.join(format!("{FILE}-shm")));
        fs::write(&path, &f).unwrap();
        fs::write(d.join(format!("{FILE}-wal")), &l).unwrap();
        let t = tally.entry(kind).or_default();
        let verdict = match outcome(&path) {
            Outcome::Consistent(n) if !to_log || (CHECKPOINTED..=KILLED_AT).contains(&n) => {
                t[0] += 1;
                None
            }
            Outcome::Consistent(n) => Some(format!(
                "{n} commits, not between {CHECKPOINTED} and {KILLED_AT}"
            )),
            Outcome::Refused(e) if !to_log => {
                t[1] += 1;
                let _ = e;
                None
            }
            Outcome::Refused(e) => Some(format!("refused, but the log is not the file: {e}")),
            Outcome::Wrong(e) => Some(format!("wrong: {}", &e[..e.len().min(300)])),
        };
        if let Some(why) = verdict {
            t[2] += 1;
            let keep = root.join(format!("fail-{seed}-{case}"));
            fs::create_dir_all(&keep).unwrap();
            fs::write(keep.join(FILE), &f).unwrap();
            fs::write(keep.join(format!("{FILE}-wal")), &l).unwrap();
            failures.push(format!(
                "seed {seed}, case {case}, {kind} ({what}): {why} (kept {})",
                keep.display()
            ));
        }
    }
    println!("kind: consistent / refused / failed");
    for (kind, [ok, refused, bad]) in &tally {
        println!("  {kind}: {ok} / {refused} / {bad}");
    }
    // The failure copies are kept for an unexpected failure, or when HUMEMDB_TORN_KEEP names the
    // folder. The stale-page sweep fails by design, so its copies are not kept unless asked.
    let keep_all = std::env::var_os("HUMEMDB_TORN_KEEP").is_some();
    if failures.is_empty() || (stale_page_without_log && !keep_all) {
        fs::remove_dir_all(&root).unwrap();
    }
    assert!(
        failures.is_empty(),
        "{} of {cases} cases failed: {failures:#?}",
        failures.len()
    );
}

#[test]
fn damage_at_random_places_is_a_consistent_prefix_or_a_refusal_never_a_wrong_answer() {
    sweep(false);
}

/// A page put back from an older state keeps its checksum (the checksum is of the page, not of
/// its version), and with no log newer than it, nothing in the file says it is old: the database
/// answers from it, sometimes with a clean `integrity_check`. The rule above is broken, so the
/// test is an expected failure and a documented limit (#415, #422): SQLite and its `cksumvfs` do not
/// detect it, and HumemDB does not add a check.
#[test]
#[should_panic(expected = "cases failed")]
fn a_page_put_back_from_an_older_state_is_not_yet_found() {
    sweep(true);
}
