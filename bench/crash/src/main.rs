//! The crash test of HumemDB (#18): `run` is the driver, `worker` the process it kills.
//! See the crate documentation (`src/lib.rs`) and `docs/research/crash-testing.md`.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use humemdb::Durability;
use humemdb_crash::{Config, WorkerArgs, run, worker};

const USAGE: &str = "usage:
  humemdb-crash run [--seed N] [--kills N] [--dir PATH] [--sweep-every N] [--durability strict|relaxed] [--keep]
      kill a worker N times (default 1000) and check the invariants after each kill; prints a
      JSON report and exits 1 when an invariant fails, keeping the directory. The seed defaults
      to the clock and is in the report; --dir defaults to a new directory under the system
      temporary directory, removed after a passing run unless --keep. The worker opens the file
      with the class (default relaxed); a process kill loses no acknowledged commit in either.
  humemdb-crash worker --dir PATH --seed N [--stop POINT --at COMMIT] [--max N] [--keep-going] [--rollback-every N] [--durability strict|relaxed]
      the process the driver starts and kills; --keep-going counts a failed commit and goes on,
      --rollback-every makes every Nth block end in a rollback (the failpoints test, #158)
  humemdb-crash outside --dir PATH --sql STATEMENTS
      a writer that is not HumemDB (#158): a plain SQLite connection, as the sqlite3 shell is, in
      a process of its own; runs the statements on the database file of the directory and exits 1
      with SQLite's error when one fails";

fn flag<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map(String::as_str)
}

fn number<T: std::str::FromStr>(args: &[String], name: &str) -> Result<Option<T>, String> {
    flag(args, name)
        .map(|v| v.parse().map_err(|_| format!("{name} {v}: not a number")))
        .transpose()
}

fn durability(args: &[String]) -> Result<Durability, String> {
    match flag(args, "--durability") {
        None | Some("relaxed") => Ok(Durability::Relaxed),
        Some("strict") => Ok(Durability::Strict),
        Some(other) => Err(format!("--durability {other}: write strict or relaxed")),
    }
}

fn worker_main(args: &[String]) -> Result<ExitCode, String> {
    let dir = flag(args, "--dir").ok_or("--dir is required")?;
    let seed = number(args, "--seed")?.ok_or("--seed is required")?;
    let stop = match (flag(args, "--stop"), number(args, "--at")?) {
        (Some(p), Some(at)) => Some((p.to_owned(), at)),
        (None, None) => None,
        _ => return Err("--stop and --at go together".into()),
    };
    let max = number(args, "--max")?.unwrap_or(1_000_000);
    let rollback_every = number(args, "--rollback-every")?.unwrap_or(0);
    let durability = durability(args)?;
    worker(&WorkerArgs {
        dir: dir.into(),
        seed,
        stop,
        max,
        keep_going: args.iter().any(|a| a == "--keep-going"),
        rollback_every,
        durability,
    })?;
    Ok(ExitCode::SUCCESS)
}

fn run_main(args: &[String]) -> Result<ExitCode, String> {
    let seed = match number(args, "--seed")? {
        Some(s) => s,
        None => SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos() as u64,
    };
    let dir: PathBuf = match flag(args, "--dir") {
        Some(d) => d.into(),
        None => std::env::temp_dir().join(format!("humemdb-crash-{seed}")),
    };
    let config = Config {
        seed,
        kills: number(args, "--kills")?.unwrap_or(1000),
        dir: dir.clone(),
        worker: std::env::current_exe().map_err(|e| e.to_string())?,
        sweep_every: number(args, "--sweep-every")?.unwrap_or(50),
        durability: durability(args)?,
    };
    let report = run(&config)?;
    let json = serde_json::to_string_pretty(&report.to_json()).map_err(|e| e.to_string())?;
    println!("{json}");
    if !report.failures.is_empty() {
        eprintln!("kept {}", dir.display());
        return Ok(ExitCode::FAILURE);
    }
    if !args.iter().any(|a| a == "--keep") {
        std::fs::remove_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    Ok(ExitCode::SUCCESS)
}

/// The writer that is not HumemDB: no checksum layer, no `vec1`, no HumemDB functions.
fn outside_main(args: &[String]) -> Result<ExitCode, String> {
    let dir = PathBuf::from(flag(args, "--dir").ok_or("--dir is required")?);
    let sql = flag(args, "--sql").ok_or("--sql is required")?;
    let conn =
        rusqlite::Connection::open(dir.join(humemdb_crash::FILE)).map_err(|e| e.to_string())?;
    match conn.execute_batch(sql) {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(e) => {
            eprintln!("outside: {e}");
            Ok(ExitCode::from(1))
        }
    }
}

/// The analytical-copy worker (#158): rounds of one commit each, a read through the copy after each.
#[cfg(feature = "analytics")]
fn copy_main(args: &[String]) -> Result<ExitCode, String> {
    let dir = PathBuf::from(flag(args, "--dir").ok_or("--dir is required")?);
    let rounds = number(args, "--rounds")?.unwrap_or(humemdb_crash::copy::ROUNDS.len());
    humemdb_crash::copy::worker(&dir, rounds)?;
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let out = match args.first().map(String::as_str) {
        Some("worker") => worker_main(&args[1..]),
        Some("outside") => outside_main(&args[1..]),
        #[cfg(feature = "analytics")]
        Some("copy") => copy_main(&args[1..]),
        Some("run") => run_main(&args[1..]),
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    out.unwrap_or_else(|e| {
        eprintln!("humemdb-crash: {e}");
        ExitCode::from(2)
    })
}
