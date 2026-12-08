//! A failed `fsync` that loses its pages (#158). Linux reports an error from `fsync` and marks the
//! dirty pages clean, so the process still reads what it wrote, a later `fsync` reports success,
//! and the data was never on the disk (PostgreSQL's "fsyncgate", 2018). The shim (`src/cut.rs`,
//! `fail_syncs` with `forget`) does the same to the database file and the log.
//!
//! Expected behaviour, defined before the run: a commit whose sync failed returns an error and
//! is not acknowledged. The same handle goes on. After a power cut, every acknowledged commit is
//! present, the commits are a prefix of the order, no transaction is partly present, the indexes
//! agree with their tables, and `integrity_check` passes (I1 to I4, I2 strict). The commit that
//! failed may be present or not.
//!
//! `HUMEMDB_FSYNC_RUNS` and `HUMEMDB_FSYNC_SEED` change the size and the seed; a failure prints the
//! seed, the round, and the sync, and keeps the directory (`HUMEMDB_FSYNC_KEEP`). The shim is
//! process-global, so this file has one test.

use std::sync::atomic::Ordering;

use humemdb::Durability;
use humemdb_crash::cut;
use humemdb_crash::{FAILED, FILE, Model, QUIET, Rng, WorkerArgs, check, last_ack, setup, worker};

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

const COMMITS: i64 = 20;

fn run_worker(dir: &std::path::Path, seed: u64) -> Result<(), String> {
    let args = WorkerArgs {
        dir: dir.to_path_buf(),
        seed,
        stop: None,
        max: COMMITS,
        keep_going: true,
        rollback_every: 0,
        durability: Durability::Strict,
    };
    std::thread::spawn(move || worker(&args))
        .join()
        .unwrap_or_else(|_| Err("the worker panicked".into()))
}

#[test]
fn a_failed_sync_that_loses_its_pages_never_loses_an_acknowledged_commit() {
    QUIET.store(true, Ordering::Relaxed);
    cut::install();
    let runs: u64 = env("HUMEMDB_FSYNC_RUNS", 60);
    let seed: u64 = env("HUMEMDB_FSYNC_SEED", 158);
    let dir = std::env::var_os("HUMEMDB_FSYNC_KEEP")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("humemdb-fsyncgate-{}", std::process::id()))
        });
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(FILE);
    cut::arm(None);
    setup(&path).unwrap();
    cut::power_cut(0).unwrap();

    cut::arm(None);
    run_worker(&dir, seed).unwrap();
    let (per_run, _) = cut::syncs();
    cut::power_cut(1).unwrap();
    let mut model = Model::new(seed);
    check(&path, &mut model, last_ack(&dir).unwrap(), None, true).unwrap();

    let mut rng = Rng::new(seed);
    let (mut hit_runs, mut reported, mut forgotten) = (0, 0, 0);
    let mut failure = None;
    for round in 0..runs {
        let at = 1 + rng.below(per_run);
        let count = 1 + rng.below(3);
        cut::arm(None);
        cut::fail_syncs(at, count, true);
        FAILED.store(0, Ordering::Relaxed);
        let result = run_worker(&dir, seed);
        let (_, failed_syncs) = cut::syncs();
        hit_runs += usize::from(failed_syncs > 0);
        let applied = cut::power_cut(rng.next_u64()).unwrap();
        reported += FAILED.load(Ordering::Relaxed);
        forgotten += applied.forgotten;
        let acked = last_ack(&dir).unwrap();
        let what = format!(
            "seed {seed}, round {round}, {count} failed sync(s) from sync {at} of {per_run} \
             ({failed_syncs} failed), {} commits or checkpoints reported failed, cut {applied:?}, \
             acked {acked}",
            FAILED.load(Ordering::Relaxed)
        );
        if let Err(e) = result {
            failure = Some(format!("{what}: the worker ended: {e}"));
            break;
        }
        if let Err(e) = check(&path, &mut model, acked, None, round % 10 == 0) {
            failure = Some(format!("{what}: {e}"));
            break;
        }
    }
    println!(
        "{hit_runs} of {runs} runs had a failed sync that lost its pages ({forgotten} writes the process read and the disk never got); {reported} commits or \
         checkpoints reported failed"
    );
    assert!(failure.is_none(), "kept {}: {failure:?}", dir.display());
    assert!(
        forgotten > 0,
        "the model lost no write: the test shows nothing"
    );
    assert!(
        reported > 0,
        "no commit failed: the errors must reach the caller"
    );
    assert!(
        hit_runs * 2 > runs as usize,
        "most runs must reach their failed sync"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}
