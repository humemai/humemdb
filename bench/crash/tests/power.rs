//! The power-cut run of CI (#158): the workload of the crash test, ended by a cut at a chosen
//! write or sync of the database file or the log, then the files rewritten to what a disk could
//! hold (the synced image plus a subset of the later sectors, `src/cut.rs`), then the invariants
//! of `check`. `HUMEMDB_POWER_CUTS` and `HUMEMDB_POWER_SEED` change the size and the seed.
//!
//! The shim is process-global, so the tests of this file take turns.

use humemdb::Durability;
use humemdb_crash::cut::{self, Cut};
use humemdb_crash::{
    FILE, Model, QUIET, Rng, WorkerArgs, check, check_relaxed, last_ack, setup, worker,
};

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Commits per run: past one checkpoint (every 16).
const COMMITS: i64 = 20;

fn run_worker(dir: &std::path::Path, seed: u64, durability: Durability) -> Result<(), String> {
    let args = WorkerArgs {
        dir: dir.to_path_buf(),
        seed,
        stop: None,
        max: COMMITS,
        keep_going: false,
        rollback_every: 0,
        durability,
    };
    // a thread, so that a panic is a result and not the end of the test
    std::thread::spawn(move || worker(&args))
        .join()
        .unwrap_or_else(|_| Err("the worker panicked".into()))
}

static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct Outcome {
    dir: std::path::PathBuf,
    cut_runs: usize,
    modes: std::collections::BTreeMap<&'static str, usize>,
    failure: Option<String>,
    /// Relaxed: the most acknowledged commits that one cut lost, and the runs that lost any.
    lost_most: i64,
    lost_runs: usize,
}

/// `cuts` runs of the workload, each ended by a cut at a random write or sync, each followed by
/// the checks. Stops at the first failure.
fn power_loop(name: &str, cuts: u64, seed: u64, lying: bool, durability: Durability) -> Outcome {
    QUIET.store(true, std::sync::atomic::Ordering::Relaxed);
    cut::install();
    cut::lie_about_sync(false);
    let dir = std::env::temp_dir().join(format!("humemdb-power-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(FILE);
    cut::arm(None);
    setup(&path).unwrap();
    // setup closed its connections: every write was synced or is part of the file now
    cut::power_cut(0).unwrap();

    // one run to the end measures the writes and syncs of a run
    cut::arm(None);
    run_worker(&dir, seed, durability).unwrap();
    let per_run = cut::ops();
    assert!(
        per_run > 20,
        "a run of {COMMITS} commits made {per_run} file operations"
    );
    cut::power_cut(1).unwrap();
    let mut model = Model::new(seed);
    check(&path, &mut model, last_ack(&dir).unwrap(), None, true).unwrap();

    cut::lie_about_sync(lying);
    let mut rng = Rng::new(seed);
    let mut out = Outcome {
        dir: dir.clone(),
        cut_runs: 0,
        modes: Default::default(),
        failure: None,
        lost_most: 0,
        lost_runs: 0,
    };
    for round in 0..cuts {
        let at = 1 + rng.below(per_run);
        cut::arm(Some(at));
        let result = run_worker(&dir, seed, durability);
        let died = cut::is_dead();
        let applied: Cut = cut::power_cut(rng.next_u64()).unwrap();
        *out.modes.entry(applied.mode).or_insert(0) += 1;
        out.cut_runs += usize::from(died);
        let acked = last_ack(&dir).unwrap();
        if let Err(e) = &result {
            assert!(died, "round {round}: the worker failed without a cut: {e}");
        }
        let checked = match durability {
            // no acknowledged commit is lost, whatever the cut
            Durability::Strict => check(&path, &mut model, acked, None, round % 10 == 0),
            // the commits of this run since the last sync of the log may be lost, at most the
            // commits of one run; the file and every other invariant hold as in strict
            Durability::Relaxed => {
                let r = check_relaxed(&path, &mut model, acked, round % 10 == 0, COMMITS);
                if let Ok(present) = r {
                    out.lost_most = out.lost_most.max((acked - present).max(0));
                    out.lost_runs += usize::from(present < acked);
                }
                r.map(|_| 0)
            }
        };
        if let Err(e) = checked {
            out.failure = Some(format!(
                "round {round}, cut at operation {at} of {per_run}, {applied:?}, acked {acked}: {e}"
            ));
            break;
        }
    }
    cut::lie_about_sync(false);
    out
}

#[test]
fn strict_no_power_cut_loses_an_acknowledged_commit_or_breaks_the_file() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let cuts: u64 = env("HUMEMDB_POWER_CUTS", 60);
    let seed: u64 = env("HUMEMDB_POWER_SEED", 158);
    let out = power_loop("honest", cuts, seed, false, Durability::Strict);
    println!(
        "{} of {cuts} runs were cut; modes {:?}",
        out.cut_runs, out.modes
    );
    assert!(
        out.failure.is_none(),
        "kept {}: {:?}",
        out.dir.display(),
        out.failure
    );
    assert!(
        out.cut_runs * 2 > cuts as usize,
        "most runs must reach the cut"
    );
    std::fs::remove_dir_all(&out.dir).unwrap();
}

/// The relaxed promise (#434): after any power cut the file passes `integrity_check`, the
/// commits present are a prefix, none that an earlier check saw is gone, no transaction is partly
/// present, and the indexes agree; the newest commits may be missing, never more than the
/// commits of the run that was cut.
#[test]
fn relaxed_no_power_cut_breaks_the_file_and_the_loss_is_bounded() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let cuts: u64 = env("HUMEMDB_POWER_CUTS", 60);
    let seed: u64 = env("HUMEMDB_POWER_SEED", 158);
    let out = power_loop("relaxed", cuts, seed, false, Durability::Relaxed);
    println!(
        "{} of {cuts} runs were cut; modes {:?}; {} runs lost acknowledged commits, at most {}",
        out.cut_runs, out.modes, out.lost_runs, out.lost_most
    );
    assert!(
        out.failure.is_none(),
        "kept {}: {:?}",
        out.dir.display(),
        out.failure
    );
    assert!(
        out.cut_runs * 2 > cuts as usize,
        "most runs must reach the cut"
    );
    std::fs::remove_dir_all(&out.dir).unwrap();
}

/// The checks bite: on a disk that reports its syncs done and keeps the data in a cache, a cut
/// loses acknowledged commits, and the first check after it says so.
#[test]
fn a_disk_that_lies_about_sync_is_caught() {
    let _turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let out = power_loop("lying", 30, 158, true, Durability::Strict);
    let failure = out.failure.expect("a lying disk must fail a check");
    assert!(
        failure.contains("I2: acknowledged commit")
            || failure.contains("I1: ")
            || failure.contains("I3: ")
            || failure.contains("I4: "),
        "{failure}"
    );
    println!("{failure}");
    std::fs::remove_dir_all(&out.dir).unwrap();
}
