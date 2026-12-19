//! The cost of the engine choice on a small lookup (humemdb#616): `query_routed` against plain SQLite.
//!
//! The marks (#616, comment 7851434054): a small lookup with the engine choice at most 10% slower than
//! plain SQLite, or at most 1 us slower. A read that stays on SQLite must not pay for any sync step.
//!
//! Usage: route-lookup <work-dir> <rows> <out.jsonl> <reps> <pending,pending,...> <reader-threads,...>
//!
//! For every number of pending changes (inserts the copy has not taken in, never caught up here, since the
//! lookup stays on SQLite) and every number of reader threads, each repetition from a fresh copy of both files
//! and a freshly opened handle, one line per arm:
//!   `routed_first`  the very first `query_routed` of the handle (the long path, nothing remembered);
//!   `sqlite`        `query_on(Sqlite)`, plain SQLite, per call;
//!   `routed`        `query_routed`, per call, after the first (the text is remembered when the build remembers);
//!   `routed_long`   `query_routed` with the memory switched off (window 0): what every call cost before;
//!   `sqlite_inline`, `routed_inline`, `routed_inline_long`  the same three with the id written into the SQL
//!                   (`... WHERE id = 12345`, a new text on every call).
//! Per arm: `n` calls over all threads, `p50_ns`, `p99_ns`. Every answer is checked against SQLite's.

use humemdb::{Database, Engine, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

type R<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const LOOKUP: &str = "SELECT amount FROM facts WHERE id = ?";
const INLINE: &str = "SELECT amount FROM facts WHERE id = ";
/// Calls per thread and arm.
const CALLS: i64 = 20_000;

fn sidecar(file: &Path) -> PathBuf {
    let mut n = file.as_os_str().to_owned();
    n.push("-duckdb");
    PathBuf::from(n)
}

fn remove_db(file: &Path) {
    let s = sidecar(file);
    for p in [
        file.to_owned(),
        PathBuf::from(format!("{}-wal", file.display())),
        PathBuf::from(format!("{}-shm", file.display())),
        s.clone(),
        PathBuf::from(format!("{}.wal", s.display())),
        PathBuf::from(format!("{}.lock", s.display())),
    ] {
        let _ = std::fs::remove_file(p);
    }
}

fn copy_db(from: &Path, to: &Path) -> R<()> {
    remove_db(to);
    for suffix in ["", "-duckdb", "-duckdb.wal"] {
        let src = format!("{}{suffix}", from.display());
        if Path::new(&src).exists() {
            std::fs::copy(src, format!("{}{suffix}", to.display()))?;
        }
    }
    Ok(())
}

fn pct(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() - 1) as f64 * q).round() as usize]
}

/// `threads` threads, each `CALLS` calls of `f` on ids spread over the table; the sorted latencies.
type Call<'a> = &'a (dyn Fn(i64) -> R<humemdb::Routed> + Sync);
type Verify<'a> = &'a (dyn Fn(i64, &humemdb::Routed) -> R<()> + Sync);

fn run(threads: usize, rows: i64, f: Call, verify: Verify) -> R<Vec<f64>> {
    let out = std::thread::scope(|s| -> R<Vec<f64>> {
        let hs: Vec<_> = (0..threads)
            .map(|k| {
                s.spawn(move || -> R<Vec<f64>> {
                    let mut v = Vec::with_capacity(CALLS as usize);
                    for i in 0..CALLS {
                        let id = 1 + ((i * 7919 + k as i64 * 104_729) % rows);
                        let t = Instant::now();
                        let got = f(id)?;
                        v.push(t.elapsed().as_nanos() as f64);
                        // the answer is checked outside the timed interval
                        verify(id, &got)?;
                    }
                    Ok(v)
                })
            })
            .collect();
        let mut all = Vec::new();
        for h in hs {
            all.extend(h.join().map_err(|_| "a thread panicked")??);
        }
        Ok(all)
    })?;
    let mut v = out;
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    Ok(v)
}

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() != 7 {
        return Err(
            "usage: route-lookup <work-dir> <rows> <out.jsonl> <reps> <pending,...> <threads,...>"
                .into(),
        );
    }
    let work = PathBuf::from(&a[1]);
    let rows: i64 = a[2].parse()?;
    let mut out = std::fs::File::create(&a[3])?;
    let reps: usize = a[4].parse()?;
    let levels: Vec<i64> = a[5].split(',').map(str::parse).collect::<Result<_, _>>()?;
    let threads: Vec<usize> = a[6].split(',').map(str::parse).collect::<Result<_, _>>()?;
    std::fs::create_dir_all(&work)?;
    let (base, cell) = (work.join("base.db"), work.join("cell.db"));
    remove_db(&base);
    let mut line = |kind: &str, fields: &str| -> R<()> {
        writeln!(out, "{{\"kind\":\"{kind}\",\"rows\":{rows},{fields}}}")?;
        out.flush()?;
        Ok(())
    };
    {
        let db = Database::open(&base)?;
        db.execute(
            "CREATE TABLE facts (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL, tag TEXT, code INTEGER UNIQUE)",
            &[],
        )?;
        db.execute(
            &format!(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {rows}) \
                 INSERT INTO facts SELECT x, x % 1000, x * 0.5, 't' || (x % 977), x FROM c"
            ),
            &[],
        )?;
        // the first read with the copy forced builds it, with the log triggers
        db.query_on(
            "SELECT count(*), sum(amount) FROM facts",
            &[],
            Engine::DuckDb,
        )?;
    }
    for &k in &levels {
        for &t in &threads {
            for rep in 1..=reps {
                copy_db(&base, &cell)?;
                let db = Database::open(&cell)?;
                if k > 0 {
                    db.execute(
                        &format!(
                            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {k}) \
                             INSERT INTO facts SELECT {rows} + x, x % 1000, x * 0.5, 't', {rows} + x FROM c"
                        ),
                        &[],
                    )?;
                }
                let head = format!("\"pending\":{k},\"threads\":{t},\"rep\":{rep}");
                // the first call of the handle, then the second
                let t0 = Instant::now();
                let first = db.query_routed(LOOKUP, &[Value::Integer(7)])?;
                let first_ns = t0.elapsed().as_nanos() as f64;
                if first.engine != Engine::Sqlite
                    || first.rows.to_values() != vec![vec![Value::Real(3.5)]]
                {
                    return Err(
                        format!("the lookup ran on {:?}: {}", first.engine, first.reason).into(),
                    );
                }
                line(
                    "routed_first",
                    &format!("{head},\"n\":1,\"p50_ns\":{first_ns:.0},\"p99_ns\":{first_ns:.0}"),
                )?;
                let verify = |id: i64, got: &humemdb::Routed| -> R<()> {
                    let want = if id > rows {
                        (id - rows) as f64 * 0.5
                    } else {
                        id as f64 * 0.5
                    };
                    if got.engine != Engine::Sqlite
                        || got.rows.to_values() != vec![vec![Value::Real(want)]]
                    {
                        return Err(format!(
                            "lookup {id}: {:?} {:?}",
                            got.engine,
                            got.rows.to_values()
                        )
                        .into());
                    }
                    Ok(())
                };
                // the arms alternate in this order, so that none always runs on a warmer cache
                let arms = [
                    "sqlite",
                    "routed",
                    "routed_long",
                    "sqlite_inline",
                    "routed_inline",
                    "routed_inline_long",
                    "sqlite",
                    "routed",
                    "sqlite_inline",
                    "routed_inline",
                ];
                for arm in arms {
                    let e = if arm.starts_with("sqlite") {
                        Engine::Sqlite
                    } else {
                        Engine::DuckDb
                    };
                    let inline = arm.contains("inline");
                    db.set_route_window(if arm.ends_with("_long") {
                        Duration::ZERO
                    } else {
                        Duration::from_secs(1)
                    });
                    let call = |id: i64| -> R<humemdb::Routed> {
                        // only the inline arms build a text: an allocation in the others would make both
                        // engines look slower, and the share between them smaller than it is
                        let (text, bound);
                        let (sql, params): (&str, &[Value]) = if inline {
                            text = format!("{INLINE}{id}");
                            (text.as_str(), &[])
                        } else {
                            bound = [Value::Integer(id)];
                            (LOOKUP, &bound[..])
                        };
                        Ok(if e == Engine::Sqlite {
                            db.query_on(sql, params, Engine::Sqlite)?
                        } else {
                            db.query_routed(sql, params)?
                        })
                    };
                    let v = run(t, rows, &call, &verify)?;
                    line(
                        arm,
                        &format!(
                            "{head},\"n\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0},\"long_paths\":{}",
                            v.len(),
                            pct(&v, 0.5),
                            pct(&v, 0.99),
                            db.route_long_paths()
                        ),
                    )?;
                }
                drop(db);
                remove_db(&cell);
            }
        }
    }
    remove_db(&base);
    line("done", "\"ok\":true")?;
    Ok(())
}
