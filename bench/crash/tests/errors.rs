//! The I/O-error run of CI (#158): the workload of the crash test with a write, a sync, or a
//! truncation of the database file or the log that fails with an I/O error while the process
//! lives (`src/cut.rs`). A failed commit is reported to the caller and the same `Database` goes
//! on: the worker reads the ledger and the rows again through its own handle after each failure,
//! so a handle whose view differs from the file shows up at once (the next commit asserts on
//! it). Half of the runs then end in a power cut, so that what the failed operations left in the
//! files is also reopened as a disk would keep it. After each run the invariants of `check`.
//! `HUMEMDB_ERROR_RUNS` and `HUMEMDB_ERROR_SEED` change the size and the seed.
//!
//! The shim is process-global, so this file has one test.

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
fn an_io_error_fails_the_commit_and_nothing_else() {
    QUIET.store(true, Ordering::Relaxed);
    cut::install();
    let runs: u64 = env("HUMEMDB_ERROR_RUNS", 60);
    let seed: u64 = env("HUMEMDB_ERROR_SEED", 158);
    let dir = std::env::temp_dir().join(format!("humemdb-errors-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(FILE);
    cut::arm(None);
    setup(&path).unwrap();
    cut::power_cut(0).unwrap();

    cut::arm(None);
    run_worker(&dir, seed).unwrap();
    let per_run = cut::ops();
    cut::power_cut(1).unwrap();
    let mut model = Model::new(seed);
    check(&path, &mut model, last_ack(&dir).unwrap(), None, true).unwrap();

    let mut rng = Rng::new(seed);
    let (mut failed_runs, mut cuts_after, mut reported) = (0, 0, 0);
    let mut failure = None;
    for round in 0..runs {
        let at = 1 + rng.below(per_run);
        // a single error, or a few in a row (a disk that goes away and comes back)
        let count = if rng.below(3) == 0 {
            1 + rng.below(6)
        } else {
            1
        };
        let partial = rng.below(2) == 0;
        cut::arm(None);
        cut::fail(at, count, partial);
        FAILED.store(0, Ordering::Relaxed);
        let result = run_worker(&dir, seed);
        let hit = cut::failed();
        failed_runs += usize::from(hit > 0);
        // half of the runs end in a power cut, with the error's leavings in the files
        let applied = if round % 2 == 1 {
            cuts_after += 1;
            Some(cut::power_cut(rng.next_u64()).unwrap())
        } else {
            cut::arm(None);
            None
        };
        reported += FAILED.load(Ordering::Relaxed);
        let acked = last_ack(&dir).unwrap();
        let what = format!(
            "round {round}, {count} error(s) from operation {at} of {per_run}, partial {partial}, \
             {hit} failed, {} commits or checkpoints reported failed, cut {applied:?}, acked {acked}",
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
        "{failed_runs} of {runs} runs had an error; {reported} commits or checkpoints failed; \
         {cuts_after} runs ended in a power cut"
    );
    assert!(failure.is_none(), "kept {}: {failure:?}", dir.display());
    assert!(
        reported > 0,
        "no commit failed: the errors must reach the caller"
    );
    assert!(
        failed_runs * 2 > runs as usize,
        "most runs must reach their error"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}
