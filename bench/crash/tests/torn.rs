//! Torn, lost, and stale writes at random places, from a fixed seed set (#158). `damage.rs` holds
//! the files to their rules at chosen places (a cut at a frame, 40 flipped bytes, 300 flipped bytes
//! of the database file); this test picks the kind and the place from a seed, and covers what a
//! power cut or a bad disk leaves at sector size: the log cut at any byte, the log cut and then
//! followed by garbage, zeroed or garbage sectors anywhere in it, a sector copied over another,
//! the last frame torn at a sector, and, in the database file, a zeroed or garbage sector, the
//! file cut at a page, and a page put back from an older state (a lost write: its checksum is
//! good), and in the page map beside the database file (#418), zeroed or garbage entries, the
//! map cut, the map gone, and the map of another time. The rules, defined first:
//!
//! - damage to the log: the database opens at the last commit whose frames are whole, a consistent
//!   prefix of the workload (I1 to I4, both indexes, the commits from the last checkpoint up),
//!   never a refusal and never a wrong answer;
//! - damage to the database file or to its page map: refused, with an error, or opened at a
//!   consistent prefix; a wrong answer is a failure;
//! - a page put back from an older state (the file as a checkpoint left it, no log to hide it):
//!   refused by the page map, with its own text, never a wrong answer (#415, #418).
//!
//! `HUMEMDB_TORN_CASES` (default 300), `HUMEMDB_TORN_SEED`, and `HUMEMDB_TORN_KEEP` (where a failing
//! case keeps its files) change the run. A failure prints the seed, the case, and the damage.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use humemdb::{CellRef, Database};
use humemdb_crash::{FILE, MAP, Model, QUIET, Rng, WorkerArgs, check, last_ack, setup, worker};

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
                || e.contains("damaged file") =>
        {
            Outcome::Refused(e)
        }
        Err(e) => Outcome::Wrong(format!("{n} commits: {e}")),
    }
}

/// What the worker left, and the older state: the files of one moment.
struct Killed {
    file: Vec<u8>,
    log: Vec<u8>,
    map: Vec<u8>,
    /// The file and its page map as they were at the checkpoint of commit 16.
    old: Vec<u8>,
    old_map: Vec<u8>,
}

/// The worker is killed at the start of commit 40: its file at checkpoint 32, and its log holding
/// commits 33 to 39.
fn killed_with_a_log(d: &Path) -> Killed {
    setup(&d.join(FILE)).unwrap();
    run(d, 16);
    let old = fs::read(d.join(FILE)).unwrap();
    let old_map = fs::read(d.join(MAP)).unwrap();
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
    Killed {
        file: fs::read(d.join(FILE)).unwrap(),
        log,
        map: fs::read(d.join(MAP)).unwrap(),
        old,
        old_map,
    }
}

fn garbage(rng: &mut Rng, n: usize) -> Vec<u8> {
    (0..n).map(|_| rng.next_u64() as u8).collect()
}

/// What a sweep damages.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// The log or the database file, at a place picked from the seed.
    Random,
    /// One page of the file put back from the older state, with no log.
    StalePage,
    /// The page map beside the file.
    Map,
}

/// One damage: the kind (also whether it is to the log), what it did in words, the new log, the
/// new file, and the new page map.
struct Damaged {
    kind: &'static str,
    to_log: bool,
    what: String,
    file: Vec<u8>,
    log: Vec<u8>,
    map: Vec<u8>,
}

fn damage(rng: &mut Rng, k: &Killed, mode: Mode) -> Damaged {
    let (file, log, old) = (&k.file, &k.log, &k.old);
    let (mut f, mut l, mut m) = (file.to_vec(), log.to_vec(), k.map.clone());
    let sectors = |len: usize| len / SECTOR;
    let frame = 24 + PAGE;
    let kind = if mode == Mode::Map {
        [
            "map entries zeroed",
            "map entries garbage",
            "map cut at a byte",
            "map gone",
            "map of another time",
        ][rng.below(5) as usize]
    } else {
        [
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
        ][if mode == Mode::StalePage {
            10
        } else {
            rng.below(10) as usize
        }]
    };
    let what = match kind {
        "map entries zeroed" | "map entries garbage" => {
            let (first, n) = (
                rng.below(m.len() as u64 / 8) as usize,
                1 + rng.below(6) as usize,
            );
            for e in first..(first + n).min(m.len() / 8) {
                let bytes = if kind.ends_with("zeroed") {
                    vec![0; 8]
                } else {
                    garbage(rng, 8)
                };
                m[e * 8..e * 8 + 8].copy_from_slice(&bytes);
            }
            format!("{n} entries from entry {first} of {}", m.len() / 8)
        }
        "map cut at a byte" => {
            let at = rng.below(m.len() as u64) as usize;
            m.truncate(at);
            format!("cut at byte {at} of {}", k.map.len())
        }
        "map gone" => {
            m.clear();
            "the file is not there".to_owned()
        }
        "map of another time" => {
            m = k.old_map.clone();
            "the map as it was at the checkpoint of commit 16".to_owned()
        }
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
    Damaged {
        kind,
        to_log: kind.starts_with("log"),
        what,
        file: f,
        log: l,
        map: m,
    }
}

fn sweep(mode: Mode) {
    let cases: u64 = env("HUMEMDB_TORN_CASES", 300);
    let seed: u64 = env("HUMEMDB_TORN_SEED", 158);
    let root = std::env::var_os("HUMEMDB_TORN_KEEP")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!(
                "humemdb-torn-{}-{}",
                std::process::id(),
                mode as u8
            ))
        });
    let _ = fs::remove_dir_all(&root);
    let d = root.join("work");
    fs::create_dir_all(&d).unwrap();
    let killed = killed_with_a_log(&d);
    let path = d.join(FILE);
    let map = d.join(MAP);
    let mut rng = Rng::new(seed);
    let mut failures = Vec::new();
    let mut tally = std::collections::BTreeMap::<&str, [u32; 3]>::new();
    for case in 0..cases {
        let x = damage(&mut rng, &killed, mode);
        let (kind, to_log) = (x.kind, x.to_log);
        let _ = fs::remove_file(d.join(format!("{FILE}-shm")));
        fs::write(&path, &x.file).unwrap();
        fs::write(d.join(format!("{FILE}-wal")), &x.log).unwrap();
        if kind == "map gone" {
            let _ = fs::remove_file(&map);
        } else {
            fs::write(&map, &x.map).unwrap();
        }
        let t = tally.entry(kind).or_default();
        let verdict = match outcome(&path) {
            Outcome::Consistent(n) if !to_log || (CHECKPOINTED..=KILLED_AT).contains(&n) => {
                t[0] += 1;
                None
            }
            Outcome::Consistent(n) => Some(format!(
                "{n} commits, not between {CHECKPOINTED} and {KILLED_AT}"
            )),
            // a page that is whole and old is refused by the page map with its own text
            Outcome::Refused(e) if mode == Mode::StalePage && !e.contains(NOT_THE_LAST_WRITE) => {
                Some(format!("refused, but not by the page map: {e}"))
            }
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
            fs::write(keep.join(FILE), &x.file).unwrap();
            fs::write(keep.join(format!("{FILE}-wal")), &x.log).unwrap();
            fs::write(keep.join(MAP), &x.map).unwrap();
            failures.push(format!(
                "seed {seed}, case {case}, {kind} ({}): {why} (kept {})",
                x.what,
                keep.display()
            ));
        }
    }
    println!("kind: consistent / refused / failed");
    for (kind, [ok, refused, bad]) in &tally {
        println!("  {kind}: {ok} / {refused} / {bad}");
    }
    assert!(
        failures.is_empty(),
        "{} of {cases} cases failed: {failures:#?}",
        failures.len()
    );
    if mode == Mode::StalePage {
        // the page map refuses every one of them: integrity_check reads every page
        let refused: u32 = tally.values().map(|t| t[1]).sum();
        assert_eq!(u64::from(refused), cases, "every stale page is refused");
    }
    fs::remove_dir_all(&root).unwrap();
}

/// What the refusal by the page map says (`Error::Corrupt`, shown as "damaged file: ...").
const NOT_THE_LAST_WRITE: &str = "is not the one that the last write left";

#[test]
fn damage_at_random_places_is_a_consistent_prefix_or_a_refusal_never_a_wrong_answer() {
    sweep(Mode::Random);
}

/// A page put back from an older state keeps its checksum (the checksum is of the page, not of
/// its version), and with no log newer than it, nothing in the page says it is old. The page map
/// beside the file holds the checksum that the last checkpoint wrote for the page, so the page is
/// refused, with the map's own text (#415, #418). 300 cases of seed 158: all refused.
#[test]
fn a_page_put_back_from_an_older_state_is_refused() {
    sweep(Mode::StalePage);
}

/// Damage to the page map is a refusal or a consistent prefix, never a wrong answer: an entry
/// that is zero, garbage, cut off, gone, or from another time does not match its page.
#[test]
fn damage_to_the_page_map_is_a_refusal_or_a_consistent_prefix_never_a_wrong_answer() {
    sweep(Mode::Map);
}

/// A database file beside the page map of another time (the map of checkpoint 16 beside the file
/// of checkpoint 32, no log) is refused wherever the two differ, and `integrity_check` reads
/// every page; a file beside its own map opens.
#[test]
fn a_database_beside_a_page_map_of_another_time_is_refused() {
    let root = std::env::temp_dir().join(format!("humemdb-torn-map-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let d = root.join("work");
    fs::create_dir_all(&d).unwrap();
    let killed = killed_with_a_log(&d);
    let path = d.join(FILE);
    let _ = fs::remove_file(d.join(format!("{FILE}-shm")));
    fs::write(&path, &killed.file).unwrap();
    fs::write(d.join(format!("{FILE}-wal")), []).unwrap();
    fs::write(d.join(MAP), &killed.old_map).unwrap();
    match outcome(&path) {
        Outcome::Refused(e) => assert!(e.contains(NOT_THE_LAST_WRITE), "{e}"),
        Outcome::Consistent(n) => panic!("opened with {n} commits"),
        Outcome::Wrong(e) => panic!("{e}"),
    }
    // its own map: the file opens, and the log is gone, so it holds the commits to 32
    let _ = fs::remove_file(d.join(format!("{FILE}-shm")));
    fs::write(&path, &killed.file).unwrap();
    fs::write(d.join(format!("{FILE}-wal")), []).unwrap();
    fs::write(d.join(MAP), &killed.map).unwrap();
    assert!(matches!(outcome(&path), Outcome::Consistent(CHECKPOINTED)));
    fs::remove_dir_all(&root).unwrap();
}
