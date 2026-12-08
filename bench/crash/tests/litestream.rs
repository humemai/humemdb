//! Litestream beside the library (#158): the official Litestream binary replicates a HumemDB file
//! to a directory while the crash workload writes it, then a restore from the replica is held to
//! the rules of the other crash tests. The test needs the binary: set `HUMEMDB_LITESTREAM` to its
//! path (the CI job `litestream` in ci.yml downloads the pinned release and checks its SHA-256);
//! without it the test prints that it did not run and passes.
//!
//! Rules: (1) a Litestream process on the file never makes the library lose an acknowledged
//! commit, and what the library reads is the workload's state with no refusal; (2) the replica
//! restores to a file that holds every commit (read by a plain SQLite program in a process of
//! its own); (3) opening the restored file with HumemDB is refused by name, since a restore writes
//! every page without its checksum, and the error names `repair_checksums`; (4) that call repairs
//! the file, which then opens and holds all 40 commits (humemdb#472).

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use humemdb::Database;
use humemdb_crash::{FILE, Model, WorkerArgs, check, setup, worker};

const SEED: u64 = 7;
const COMMITS: i64 = 40;

fn binary() -> Option<PathBuf> {
    std::env::var_os("HUMEMDB_LITESTREAM").map(PathBuf::from)
}

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("humemdb-litestream-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn model(n: i64) -> Model {
    let mut m = Model::new(SEED);
    for _ in 0..n {
        m.advance();
    }
    m
}

/// The error that names the fix, `repair_checksums`.
fn names_the_fix(e: &str) -> bool {
    e.contains("damaged file") && e.contains("repair_checksums")
}

/// A plain SQLite program in a process of its own (as the `sqlite3` shell is) runs `sql`; the
/// statements here fail by name when a check does not hold.
fn outside(d: &Path, sql: &str) -> Result<(), String> {
    let o = Command::new(env!("CARGO_BIN_EXE_humemdb-crash"))
        .args(["outside", "--dir", d.to_str().unwrap(), "--sql", sql])
        .output()
        .unwrap();
    if o.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&o.stderr).trim().to_string())
    }
}

/// Bounded wait until the replica directory holds a file (the first snapshot), failing when
/// Litestream exits first or 30 seconds pass, so the workload always runs with replication live.
fn wait_for_first_snapshot(replica: &Path, child: &mut std::process::Child) {
    fn has_file(p: &Path) -> bool {
        std::fs::read_dir(p).is_ok_and(|rd| {
            rd.flatten().any(|e| {
                let q = e.path();
                if q.is_dir() { has_file(&q) } else { true }
            })
        })
    }
    for _ in 0..300 {
        if let Some(st) = child.try_wait().unwrap() {
            panic!("litestream exited before its first snapshot: {st}");
        }
        if has_file(replica) {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("litestream wrote no snapshot within 30 seconds");
}

/// Stops and reaps Litestream and removes the scratch directories when the test ends, also when
/// it panics.
struct Cleanup(Option<std::process::Child>, Vec<PathBuf>);

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
        for d in &self.1 {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

#[test]
fn litestream_beside_the_library_loses_no_commit_and_its_replica_restores() {
    let Some(ls) = binary() else {
        println!("HUMEMDB_LITESTREAM is not set: the Litestream test did not run");
        return;
    };
    let d = dir("replicate");
    let path = d.join(FILE);
    let replica = d.join("replica");
    setup(&path).unwrap();
    let child = Command::new(&ls)
        .arg("replicate")
        .arg(&path)
        .arg(format!("file://{}", replica.display()))
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start litestream");
    let mut guard = Cleanup(Some(child), vec![d.clone()]);
    wait_for_first_snapshot(&replica, guard.0.as_mut().unwrap()); // replication runs during the workload
    humemdb_crash::QUIET.store(true, std::sync::atomic::Ordering::Relaxed);
    worker(&WorkerArgs {
        dir: d.clone(),
        seed: SEED,
        stop: None,
        max: COMMITS,
        keep_going: false,
        rollback_every: 0,
        durability: humemdb::Durability::default(),
    })
    .unwrap();
    // the library's own file, with Litestream still attached
    let own = check(&path, &mut Model::new(SEED), COMMITS, Some(COMMITS), true);
    println!("the file with Litestream attached: {own:?}");
    std::thread::sleep(Duration::from_secs(3)); // it syncs the last commits
    let child = guard.0.take().unwrap();
    let pid = child.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let out = child.wait_with_output().unwrap();
    let log = String::from_utf8_lossy(&out.stderr).to_string();
    println!("litestream exited with {:?}", out.status.code());
    assert_eq!(
        own,
        Ok(COMMITS),
        "a commit was lost or the file is wrong: {log}"
    );
    // a restore from the replica, into a directory of its own
    let r = dir("restored");
    guard.1.push(r.clone());
    let restored = r.join(FILE);
    let st = Command::new(&ls)
        .args(["restore", "-o"])
        .arg(&restored)
        .arg(format!("file://{}", replica.display()))
        .output()
        .unwrap();
    assert!(
        st.status.success(),
        "restore failed: {}",
        String::from_utf8_lossy(&st.stderr)
    );
    // every commit is in the restored file, and so is its state: the statement fails when the
    // ledger, the documents, or the balances differ from the workload's model after COMMITS
    let want = model(COMMITS);
    let balances = want
        .balances
        .iter()
        .map(|b| b.to_string())
        .collect::<Vec<_>>()
        .join(",");
    outside(
        &r,
        &format!(
            "SELECT load_extension('no-such-library') WHERE (SELECT count(*) FROM ledger) <> {COMMITS} \
             OR (SELECT count(*) FROM doc) <> {} \
             OR (SELECT group_concat(balance) FROM (SELECT balance FROM acct ORDER BY id)) <> '{balances}';",
            want.docs.len()
        ),
    )
    .expect("the restored file holds every commit and its state");
    // HumemDB refuses it by name, and the fix that the error names runs (humemdb#472)
    match Database::open(&restored) {
        Ok(_) => panic!("the restored file opens: a restore writes pages without their checksums"),
        Err(e) => {
            println!("the restored file: {e}");
            assert!(
                names_the_fix(&e.to_string()),
                "an error that does not name the fix: {e}"
            );
        }
    }
    humemdb::repair_checksums(&restored).expect("repair_checksums on the restored file");
    let again = check(
        &restored,
        &mut Model::new(SEED),
        COMMITS,
        Some(COMMITS),
        true,
    );
    assert_eq!(
        again,
        Ok(COMMITS),
        "the repaired file does not hold all {COMMITS} commits"
    );
}
