//! The short crash run of CI (#18): a fixed seed and 140 kills, 20 in each of the seven kill
//! classes, against the crate as built. `HUMEMDB_CRASH_KILLS` and `HUMEMDB_CRASH_SEED` change
//! the size and the seed; the long mode is `cargo run --release -p humemdb-crash -- run`
//! (`docs/research/crash-testing.md`).

use humemdb::{Database, Durability, Value};
use humemdb_crash::{
    ACKS, CLASSES, Config, FILE, FTS, Model, VEC, WorkerArgs, check, last_ack, open_acks, run,
    setup, worker,
};
use std::io::Write;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
fn no_kill_loses_an_acknowledged_commit_or_breaks_search_relaxed() {
    kills_in(Durability::Relaxed);
}

/// A process kill loses no acknowledged commit in the strict class either.
#[test]
fn no_kill_loses_an_acknowledged_commit_or_breaks_search_strict() {
    kills_in(Durability::Strict);
}

fn kills_in(durability: Durability) {
    let kills = env("HUMEMDB_CRASH_KILLS", 20 * CLASSES.len());
    let seed = env("HUMEMDB_CRASH_SEED", 18u64);
    let dir = std::env::temp_dir().join(format!(
        "humemdb-crash-test-{}-{}",
        durability.name(),
        std::process::id()
    ));
    let report = run(&Config {
        seed,
        kills,
        dir: dir.clone(),
        worker: env!("CARGO_BIN_EXE_humemdb-crash").into(),
        sweep_every: 50,
        durability,
    })
    .unwrap();
    println!(
        "{}",
        serde_json::to_string_pretty(&report.to_json()).unwrap()
    );
    assert!(
        report.failures.is_empty(),
        "kept {}: {:#?}",
        dir.display(),
        report.failures
    );
    // every worker died by the driver's SIGKILL, in every class
    assert_eq!((report.kills, report.exited), (kills, 0));
    assert_eq!(report.landed.len(), CLASSES.len().min(kills));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A kill can cut a line of the side log (seed 53098172002003: `8` of `8580`, at a page boundary of
/// the file). The next line is not glued to the part, which would read as a commit that never was.
#[test]
fn a_line_of_the_side_log_cut_by_a_kill_is_dropped() {
    let dir = std::env::temp_dir().join(format!("humemdb-crash-acks-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(ACKS);
    for (left, then) in [
        ("8578\n8579\n8", "8578\n8579\n8581\n"),
        ("8578\n8579\n8580", "8578\n8579\n8581\n"),
        ("8578\n8579\n", "8578\n8579\n8581\n"),
        ("8", "8581\n"),
        ("", "8581\n"),
    ] {
        std::fs::write(&path, left).unwrap();
        open_acks(&dir).unwrap().write_all(b"8581\n").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), then, "{left:?}");
        assert_eq!(last_ack(&dir).unwrap(), 8581);
    }
    std::fs::remove_file(&path).unwrap();
    open_acks(&dir).unwrap().write_all(b"1\n").unwrap();
    assert_eq!(last_ack(&dir).unwrap(), 1);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The checks bite: each change a crash could leave, made by hand on a good file, fails its
/// check, and the file passes again once the change is undone.
#[test]
fn each_check_fails_on_the_damage_it_is_for() {
    let dir = std::env::temp_dir().join(format!("humemdb-crash-damage-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(FILE);
    setup(&path).unwrap();
    let seed = 5;
    worker(&WorkerArgs {
        dir: dir.clone(),
        seed,
        stop: None,
        max: 40,
        keep_going: false,
        rollback_every: 0,
        durability: Durability::default(),
    })
    .unwrap();
    let passes = || {
        assert_eq!(
            check(&path, &mut Model::new(seed), 40, Some(40), true),
            Ok(40)
        )
    };
    let fails = |acked: i64, want: &[&str]| {
        let got = check(&path, &mut Model::new(seed), acked, None, true).unwrap_err();
        assert!(
            want.iter().any(|w| got.contains(w)),
            "{want:?} not in {got:?}"
        );
    };
    passes();
    let db = Database::open(&path).unwrap();
    let row = db
        .query(
            "SELECT id, body, vec1_to_json(embedding) FROM doc ORDER BY id LIMIT 1",
            &[],
        )
        .unwrap()
        .to_values()
        .remove(0);
    let (id, body, embedding) = (row[0].clone(), row[1].clone(), row[2].clone());
    let run = |sql: &str, params: &[Value]| {
        db.execute(sql, params).unwrap();
    };

    // a vector missing from the index
    run(
        &format!("DELETE FROM {VEC} WHERE rowid = ?1"),
        std::slice::from_ref(&id),
    );
    fails(40, &["vector search for the vector of row"]);
    run(
        &format!("INSERT INTO {VEC}(rowid, vector) VALUES (?1, vec1_from_json(?2))"),
        &[id.clone(), embedding],
    );
    // a text missing from the full-text index (PRAGMA integrity_check may see it first)
    run(
        &format!("INSERT INTO {FTS}({FTS}, rowid, body) VALUES ('delete', ?1, ?2)"),
        &[id.clone(), body.clone()],
    );
    fails(40, &["FTS5 integrity-check", "I1: integrity_check"]);
    run(
        &format!("INSERT INTO {FTS}(rowid, body) VALUES (?1, ?2)"),
        &[id.clone(), body.clone()],
    );
    // half of a transfer
    run("UPDATE acct SET balance = balance + 1 WHERE id = 1", &[]);
    fails(40, &["I4: balances"]);
    run("UPDATE acct SET balance = balance - 1 WHERE id = 1", &[]);
    // a row write without its ledger row
    run(
        "UPDATE doc SET body = 'half' WHERE id = ?1",
        std::slice::from_ref(&id),
    );
    fails(40, &["I4: "]);
    run("UPDATE doc SET body = ?2 WHERE id = ?1", &[id, body]);
    // an acknowledged commit that is not there
    fails(41, &["I2: acknowledged commit 41 is missing"]);
    passes();
    // a hole in the commit order
    run("DELETE FROM ledger WHERE seq = 5", &[]);
    fails(40, &["I3: "]);
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
