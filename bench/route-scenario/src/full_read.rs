//! The full read of humemdb#985: a `SELECT` without filter, grouping, sort, or join, on SQLite and on the DuckDB copy.
//!
//! `full-read <narrow|mixed|long> <rows> <reps> <work.db> <out.jsonl>`
//!
//! One process per table and size. It loads the table, builds the copy with a first forced read, and then times each
//! read of the table with the engines alternating (`Database::query_on`, the engine forced). A sample is the time of
//! the call, which returns every row, plus one pass that reads every value. Count and checksum (independent of the
//! order of the rows) are taken outside the timer, on every sample. One JSON line per read and engine.
use humemdb::{CellRef, Database, Engine, Rows};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::hint::black_box;
use std::io::Write;
use std::time::Instant;

type R<T> = Result<T, Box<dyn std::error::Error>>;

const WARMUPS: usize = 2;

/// The statement that makes a table, the one that fills it, and its reads by name.
type Table = (
    &'static str,
    &'static str,
    &'static [(&'static str, &'static str)],
);

/// The table, how it is filled (`?` is the number of rows), and its reads. `full_read.py` holds the same text.
fn table(name: &str) -> R<Table> {
    Ok(match name {
        "narrow" => (
            "CREATE TABLE narrow(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
            "INSERT INTO narrow SELECT n, n * 7919 % 100003, n * 104729 % 1000003 FROM seq",
            &[("all", "SELECT * FROM narrow")],
        ),
        "mixed" => (
            "CREATE TABLE mixed(id INTEGER PRIMARY KEY, i1 INTEGER, i2 INTEGER, i3 INTEGER, r1 REAL, r2 REAL, \
             r3 REAL, s1 TEXT, s2 TEXT, s3 TEXT)",
            "INSERT INTO mixed SELECT n, n * 7919 % 100003, n * 104729 % 1000003, n % 10, n / 7.0, n * 0.25, \
             (n * 31 % 1000) / 1000.0, 'user-' || (n % 5000), 'item number ' || n, \
             CASE WHEN n % 7 = 0 THEN NULL ELSE 'tag' || (n % 20) END FROM seq",
            &[
                ("all", "SELECT * FROM mixed"),
                ("one", "SELECT i1 FROM mixed"),
            ],
        ),
        "long" => (
            "CREATE TABLE long(id INTEGER PRIMARY KEY, body TEXT)",
            "INSERT INTO long SELECT n, hex(randomblob(500)) FROM seq",
            &[
                ("all", "SELECT * FROM long"),
                ("one", "SELECT id FROM long"),
            ],
        ),
        other => return Err(format!("table `{other}`: narrow, mixed, or long").into()),
    })
}

/// Every value read once.
fn consume(rows: &Rows) {
    let mut seen = 0u64;
    for row in rows.iter() {
        for cell in row.iter() {
            seen = seen.wrapping_add(match cell {
                CellRef::Integer(i) => i as u64,
                CellRef::Real(f) => f.to_bits(),
                CellRef::Text(s) => {
                    s.len() as u64 + u64::from(s.as_bytes().first().copied().unwrap_or(0))
                }
                _ => 1,
            });
        }
    }
    black_box(seen);
}

fn checksum(rows: &Rows) -> u64 {
    rows.iter().fold(0u64, |sum, row| {
        let mut h = DefaultHasher::new();
        for cell in row.iter() {
            match cell {
                CellRef::Null => 0u8.hash(&mut h),
                CellRef::Integer(i) => (1u8, i).hash(&mut h),
                CellRef::Real(f) => (2u8, f.to_bits()).hash(&mut h),
                CellRef::Text(s) => (3u8, s).hash(&mut h),
                other => (4u8, format!("{other:?}")).hash(&mut h),
            }
        }
        sum.wrapping_add(h.finish())
    })
}

/// One read on the engine asked for: nanoseconds, rows, checksum. An error when another engine answered.
fn sample(db: &Database, sql: &str, engine: Engine) -> R<(u64, usize, u64)> {
    let start = Instant::now();
    let routed = db.query_on(sql, &[], engine)?;
    consume(&routed.rows);
    let ns = start.elapsed().as_nanos() as u64;
    if routed.engine != engine {
        return Err(format!(
            "`{sql}`: asked {engine:?}, got {:?}: {}",
            routed.engine, routed.reason
        )
        .into());
    }
    Ok((ns, routed.rows.len(), checksum(&routed.rows)))
}

fn peak_rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        })
        .unwrap_or(0)
}

fn main() -> R<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [name, rows, reps, path, out] = args.as_slice() else {
        return Err("full-read <narrow|mixed|long> <rows> <reps> <work.db> <out.jsonl>".into());
    };
    let (rows, reps): (usize, usize) = (rows.parse()?, reps.parse()?);
    let (create, fill, reads) = table(name)?;
    let files = ["", "-wal", "-shm", "-duckdb", "-duckdb.wal", "-duckdb.lock"];
    for f in files {
        let _ = std::fs::remove_file(format!("{path}{f}"));
    }
    let mut out = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out)?;
    let db = Database::open(path)?;
    db.execute_batch(create)?;
    db.execute_batch(&format!(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < {rows}) {fill}"
    ))?;
    let start = Instant::now();
    sample(&db, reads[0].1, Engine::DuckDb)?;
    let build_and_first_read_ns = start.elapsed().as_nanos() as u64;
    let threads = db
        .analytical_internal("SELECT current_setting('threads')", &[])?
        .to_values()[0][0]
        .to_json();
    let size = |f: &str| {
        std::fs::metadata(format!("{path}{f}"))
            .map(|m| m.len())
            .unwrap_or(0)
    };
    let engines = [(Engine::Sqlite, "sqlite"), (Engine::DuckDb, "duckdb")];
    for (read, sql) in reads {
        let mut ns = [Vec::new(), Vec::new()];
        let mut seen = [(0, 0), (0, 0)];
        let mut first = None;
        for rep in 0..WARMUPS + reps {
            // the engine that goes first changes with every repetition
            for turn in 0..2 {
                let e = (rep + turn) % 2;
                let (t, n, sum) = sample(&db, sql, engines[e].0)?;
                let want = *first.get_or_insert((n, sum));
                if n != rows || (n, sum) != want {
                    return Err(format!(
                        "ROWS DIFFER: `{sql}` on {}: {n} rows, sum {sum:016x}, {want:?}",
                        engines[e].1
                    )
                    .into());
                }
                seen[e] = (n, sum);
                if rep >= WARMUPS {
                    ns[e].push(t);
                }
            }
        }
        for (e, (_, engine)) in engines.iter().enumerate() {
            writeln!(
                out,
                "{{\"api\":\"rust\",\"table\":\"{name}\",\"read\":\"{read}\",\"rows\":{rows},\"engine\":\"{engine}\",\
                 \"ns\":{:?},\"count\":{},\"checksum\":\"{:016x}\",\"duckdb_threads\":{threads},\
                 \"build_and_first_read_ns\":{build_and_first_read_ns},\"sqlite_bytes\":{},\"copy_bytes\":{},\
                 \"peak_rss_kib\":{}}}",
                ns[e],
                seen[e].0,
                seen[e].1,
                size("") + size("-wal"),
                size("-duckdb") + size("-duckdb.wal"),
                peak_rss_kib(),
            )?;
        }
    }
    drop(db);
    for f in files {
        let _ = std::fs::remove_file(format!("{path}{f}"));
    }
    Ok(())
}
