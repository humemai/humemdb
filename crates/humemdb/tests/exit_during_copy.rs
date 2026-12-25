//! A process that ends while the background thread builds or catches up the DuckDB copy (#777): it must exit
//! normally, not with a segmentation fault from DuckDB's global objects being destroyed under that thread.
//! Each case runs a helper process (this binary, started again with `HUMEMDB_EXIT_CASE` set), which
//! starts the background work and ends right away: by returning from `main` with the database dropped, with
//! the handle leaked (a script that never closes), or by `std::process::exit` with the handle open.
//! It has a `main` of its own (`harness = false`): the test harness runs every test on a thread of its own, and a
//! program ends on its main thread.

use humemdb::{Database, Engine};
use std::path::PathBuf;
use std::process::Command;

const AGG: &str = "SELECT grp, count(*), max(amount) FROM big GROUP BY grp ORDER BY grp";

#[cfg(not(windows))]
unsafe extern "C" {
    fn atexit(cb: extern "C" fn()) -> std::os::raw::c_int;
    fn _exit(code: std::os::raw::c_int) -> !;
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("humemdb-exit-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn table(db: &Database, n: i64) {
    db.execute_batch("CREATE TABLE big (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL)")
        .unwrap();
    db.execute(
        &format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {n}) \
             INSERT INTO big (grp, amount) SELECT x % 7, x * 0.5 FROM c"
        ),
        &[],
    )
    .unwrap();
}

/// The helper: start the background work named by `case` ("build" or "catchup", then "-return", "-forget" or
/// "-exit") and end.
fn helper(case: &str) {
    let dir = PathBuf::from(std::env::var("HUMEMDB_EXIT_DIR").unwrap());
    let db = Database::open(dir.join("h.db")).unwrap();
    table(&db, 600_000);
    if case.starts_with("catchup") {
        // a copy that is built, then 55,000 changes behind: the second read starts the catch-up
        let built = db
            .query_on("SELECT count(*) FROM big", &[], Engine::DuckDb)
            .unwrap();
        assert_eq!(built.engine, Engine::DuckDb, "{}", built.reason);
        db.execute("UPDATE big SET amount = amount + 1 WHERE id <= 55000", &[])
            .unwrap();
    }
    // the first read only adds to the sum, and the second starts the work (#861)
    db.set_route_observing(false);
    db.query_routed(AGG, &[]).unwrap();
    if case.contains("-late-") {
        db.copy_build_probe().hold_at_second_page();
    }
    let started = db.query_routed(AGG, &[]).unwrap();
    assert_eq!(started.engine, Engine::Sqlite, "{}", started.reason);
    assert_eq!(db.copy_builds_started(), 1, "{}", started.reason);
    let ending = |db: Option<Database>| {
        // the time at which the process starts to end, read by the parent
        let ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        println!("ENDING {ns}");
        drop(db);
    };
    #[cfg(not(windows))]
    if case.contains("-late-") {
        // DuckDB builds some C++ statics late, and they are destroyed before an `atexit` function registered earlier
        // runs. This function stands for such a destructor: registered last, while the build is known to run, it ends
        // the process with 42 when the thread is still there.
        extern "C" fn late_static() {
            if humemdb::copy_threads() > 0 {
                unsafe { _exit(42) };
            }
        }
        let probe = db.copy_build_probe();
        probe.wait_parked();
        assert_eq!(unsafe { atexit(late_static) }, 0);
        probe.release();
    }
    if case.ends_with("-forget") {
        ending(None);
        std::mem::forget(db);
    } else if case.ends_with("-exit") {
        ending(None);
        std::process::exit(0);
    } else {
        // the close of the last handle is inside the time that is measured
        ending(Some(db));
    }
}

fn run_cases(case: &str, runs: usize) {
    let exe = std::env::current_exe().unwrap();
    let dir = scratch(case);
    let mut slowest = std::time::Duration::ZERO;
    for n in 0..runs {
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let out = Command::new(&exe)
            .env("HUMEMDB_EXIT_CASE", case)
            .env("HUMEMDB_EXIT_DIR", &dir)
            // the shadow mode of the soak (#651) builds the copy inside the read, so no background work would be running
            .env_remove("HUMEMDB_SHADOW")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{case}, run {n}: {:?}\n{}\n{}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        // how long ending took: from the helper's mark to the end of the process, which waits for the copy thread
        let text = String::from_utf8_lossy(&out.stdout);
        let ns: u128 = text
            .lines()
            .find_map(|l| l.split_once("ENDING ").map(|(_, v)| v))
            .and_then(|v| v.trim().parse().ok())
            .expect("the helper printed no ENDING mark");
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        slowest = slowest.max(std::time::Duration::from_nanos((now - ns) as u64));
    }
    println!("{case}: the slowest end of {runs} runs took {slowest:?}");
    assert!(
        slowest < std::time::Duration::from_secs(6),
        "{case}: ending waited {slowest:?}"
    );
    // the file the last helper left is a database that opens, and its copy is usable or rebuilt
    let db = Database::open(dir.join("h.db")).unwrap();
    let mut got = db.query_routed(AGG, &[]).unwrap();
    for _ in 0..600 {
        if got.engine == Engine::DuckDb {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        got = db.query_routed(AGG, &[]).unwrap();
    }
    assert_eq!(got.engine, Engine::DuckDb, "{case}: {}", got.reason);
    let want = db.query_on(AGG, &[], Engine::Sqlite).unwrap();
    // not their `Debug` text, which says which engine answered
    assert_eq!(
        (&got.rows.columns, got.rows.to_values()),
        (&want.rows.columns, want.rows.to_values()),
        "{case}"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

fn runs() -> usize {
    std::env::var("HUMEMDB_EXIT_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10)
}

/// Every way to end, during a build and during a catch-up. "build-late" also checks that the thread is gone before
/// the first destructor of a C++ static runs, whenever DuckDB built that static.
const CASES: &[&str] = &[
    "build-return",
    "build-forget",
    "build-exit",
    "catchup-return",
    "catchup-forget",
    "catchup-exit",
    #[cfg(not(windows))]
    "build-late-forget",
    #[cfg(not(windows))]
    "build-late-exit",
];

fn main() {
    if let Ok(case) = std::env::var("HUMEMDB_EXIT_CASE") {
        return helper(&case);
    }
    // the cases run side by side, as the tests of a harness do; a panic in one fails the program
    std::thread::scope(|s| {
        for case in CASES {
            s.spawn(|| run_cases(case, runs()));
        }
    });
}
