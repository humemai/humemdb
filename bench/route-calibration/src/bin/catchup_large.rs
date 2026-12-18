//! The price of a LARGE catch-up of the DuckDB copy (humemdb#688), next to the price of a full rebuild.
//!
//! The cost rule (`crates/humemdb/src/worth.rs`, `CATCHUP_*`) was fitted at 5 and 500 pending changes; no run has
//! measured more than 4,349. This binary measures only the catch-up, at the pending counts it is given, for inserts and
//! for updates, on a table of the given number of rows, each cell from a fresh copy of both files, and the rebuild of the
//! copy at the same size. While a catch-up runs, a second thread writes one row at a time and records how long each write
//! waited (the catch-up holds a read snapshot, and the log trim after it takes the writer lease).
//!
//! Usage: catchup-large <work-dir> <rows> <insert|update|mix|both> <out.jsonl> <reps> <pending,pending,...> <duckdb-threads>
//!
//! Lines (one JSON object each): `table` (the schema), `rebuild` (one per repetition: ns of the first DuckDB read with no
//! copy), `writer_idle` (write latency with nothing running), `writer_plain` and `writer_logged` (1000 single-row inserts with no copy, then with the copy and its log triggers held), `lookup` (a primary-key read: plain SQLite against `query_routed`, 1000 changes pending, so a read that stays on SQLite shows any sync step it pays), `catchup` (op, pending, rep: `first_ns` of the first DuckDB
//! read with `pending` changes waiting, `second_ns` of the same read straight after, `catchup_ns` their difference;
//! the writer thread's `writes`, `p50_ns`, `p99_ns`, `max_ns`), and `done` (peak RSS). Every `catchup` line checks that the
//! log held exactly `pending` entries before and none after, and that the answer is the one SQLite gives.
//! Nothing here is a constant of the rule: it writes numbers, and changes no `worth.rs`.

use humemdb::{Database, Engine, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

type R<T> = Result<T, Box<dyn std::error::Error>>;

// sum of a REAL column: the copy takes `sum` of an INTEGER column only when SQLite cannot overflow, and a read it refuses runs on SQLite
const Q: &str = "SELECT count(*), sum(amount) FROM facts";

fn int(db: &Database, sql: &str) -> R<i64> {
    match db.query_on(sql, &[], Engine::Sqlite)?.rows.to_values()[0][0] {
        Value::Integer(n) => Ok(n),
        ref v => Err(format!("{sql}: {v:?}").into()),
    }
}

fn answer(db: &Database, engine: Engine) -> R<Vec<Vec<Value>>> {
    let r = db.query_on(Q, &[], engine)?;
    if r.engine != engine {
        return Err(format!(
            "the read ran on {:?}, not {engine:?}: {}",
            r.engine, r.reason
        )
        .into());
    }
    Ok(r.rows.to_values())
}

fn timed_duck(db: &Database) -> R<(f64, Vec<Vec<Value>>)> {
    let t = Instant::now();
    let r = answer(db, Engine::DuckDb)?;
    Ok((t.elapsed().as_nanos() as f64, r))
}

fn sidecar(file: &Path) -> PathBuf {
    let mut n = file.as_os_str().to_owned();
    n.push("-duckdb");
    PathBuf::from(n)
}

fn remove_copy(file: &Path) {
    let s = sidecar(file);
    for p in [
        s.clone(),
        PathBuf::from(format!("{}.wal", s.display())),
        PathBuf::from(format!("{}.lock", s.display())),
        PathBuf::from(format!("{}.building", s.display())),
    ] {
        let _ = std::fs::remove_file(p);
    }
}

fn remove_db(file: &Path) {
    remove_copy(file);
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", file.display()));
    }
}

fn copy_db(from: &Path, to: &Path) -> R<()> {
    remove_db(to);
    for suffix in ["", "-duckdb", "-duckdb.wal"] {
        let src = format!("{}{suffix}", from.display());
        if std::path::Path::new(&src).exists() {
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

fn peak_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        })
        .unwrap_or(0)
}

fn threads_of(db: &Database) -> R<String> {
    Ok(format!(
        "{:?}",
        db.analytical_internal("SELECT current_setting('threads')", &[])?
            .to_values()[0][0]
    ))
}

/// `k` changes of one kind, in one transaction (the triggers log one entry per row).
fn write(db: &Database, op: &str, rows: i64, k: i64) -> R<()> {
    let sql = match op {
        "insert" => format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {k}) \
             INSERT INTO facts SELECT {rows} + x, x % 1000, x * 0.5, 't' || (x % 977), {rows} + x FROM c"
        ),
        // the first k rows by rowid: a value that changes, so the copy really reads them again
        "update" => format!("UPDATE facts SET amount = amount + 1 WHERE id <= {k}"),
        // a third each of deletes (the first rows), updates (the next rows) and inserts, one transaction: the log holds
        // 3 * (k / 3) entries, in the order of a trace that mixes the three
        "mix" => {
            let a = k / 3;
            db.execute_batch(&format!(
                "BEGIN; DELETE FROM facts WHERE id <= {a}; UPDATE facts SET amount = amount + 1 WHERE id > {a} AND id <= {}; \
                 WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {a}) \
                 INSERT INTO facts SELECT {rows} + x, x % 1000, x * 0.5, 't' || (x % 977), {rows} + x FROM c; COMMIT",
                2 * a
            ))?;
            return Ok(());
        }
        _ => return Err(format!("unknown op {op}").into()),
    };
    db.execute(&sql, &[])?;
    Ok(())
}

fn log_entries(db: &Database) -> R<i64> {
    int(db, "SELECT count(*) FROM humemdb_analytics_log")
}

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() != 8 {
        return Err("usage: catchup-large <work-dir> <rows> <insert|update|mix|both> <out.jsonl> <reps> <pending,...> <duckdb-threads>".into());
    }
    let work = PathBuf::from(&a[1]);
    let rows: i64 = a[2].parse()?;
    let ops: Vec<&str> = match a[3].as_str() {
        "both" => vec!["insert", "update", "mix"],
        "insert" => vec!["insert"],
        "update" => vec!["update"],
        "mix" => vec!["mix"],
        o => return Err(format!("unknown op {o}").into()),
    };
    let mut out = std::fs::File::create(&a[4])?;
    let reps: usize = a[5].parse()?;
    let levels: Vec<i64> = a[6].split(',').map(str::parse).collect::<Result<_, _>>()?;
    let want: u32 = a[7].parse()?;
    std::fs::create_dir_all(&work)?;
    let base = work.join("base.db");
    let cell = work.join("cell.db");
    remove_db(&base);
    let mut line = |kind: &str, fields: &str| -> R<()> {
        writeln!(
            out,
            "{{\"kind\":\"{kind}\",\"rows\":{rows},\"duckdb_threads_asked\":{want},{fields}}}"
        )?;
        out.flush()?;
        Ok(())
    };

    // the table: a unique column besides the key, because a table with a unique index is the case in which the copy also
    // counts the rows of both sides on every read (analytics.rs, `counts_agree`)
    {
        let db = Database::open(&base)?;
        db.execute(
            "CREATE TABLE facts (id INTEGER PRIMARY KEY, grp INTEGER, amount REAL, tag TEXT, code INTEGER UNIQUE)",
            &[],
        )?;
        db.execute(
            "CREATE TABLE IF NOT EXISTS humemdb_probe (id INTEGER PRIMARY KEY, probe_n INTEGER)",
            &[],
        )?;
        db.execute(
            &format!(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {rows}) \
                 INSERT INTO facts SELECT x, x % 1000, x * 0.5, 't' || (x % 977), x FROM c"
            ),
            &[],
        )?;
        line(
            "table",
            "\"schema\":\"facts(id INTEGER PRIMARY KEY, grp INTEGER, amount REAL, tag TEXT, code INTEGER UNIQUE)\"",
        )?;
    }
    // the plain-write arm needs a file that no analytical read has opened (the triggers live in its schema)
    let plain = work.join("plain.db");
    remove_db(&plain);
    std::fs::copy(&base, &plain)?;
    // the full rebuild of the copy at this size: nothing on disk, the first DuckDB read builds it
    for rep in 1..=reps {
        remove_copy(&base);
        let db = Database::open(&base)?;
        let (ns, _) = timed_duck(&db)?;
        line(
            "rebuild",
            &format!(
                "\"rep\":{rep},\"ns\":{ns:.0},\"duckdb_threads\":\"{}\"",
                threads_of(&db)?
            ),
        )?;
    }

    // a catch-up from a fresh copy of both files, each repetition
    for op in &ops {
        for &k in &levels {
            for rep in 1..=reps {
                copy_db(&base, &cell)?;
                let db = Database::open(&cell)?;
                db.analytical_internal(&format!("SET threads = {want}"), &[])?;
                let threads = threads_of(&db)?;
                if log_entries(&db)? != 0 {
                    return Err("the fresh copy has log entries".into());
                }
                write(&db, op, rows, k)?;
                let logged = log_entries(&db)?;
                let expect = if *op == "mix" { k / 3 * 3 } else { k };
                if logged != expect {
                    return Err(
                        format!("{op} {k}: the log holds {logged} entries, not {expect}").into(),
                    );
                }
                // writer: one row at a time, with a pause, so a wait on the writer lease shows as one slow write
                let stop = AtomicBool::new(false);
                let (first, second, lat) = std::thread::scope(|s| -> R<(f64, f64, Vec<f64>)> {
                    let w = s.spawn(|| -> Vec<f64> {
                        let mut v = Vec::new();
                        let mut i = 0i64;
                        // one write at least, before `stop` is looked at: a short cell must still have a sample
                        loop {
                            i += 1;
                            let t = Instant::now();
                            let r = db.execute(
                                "INSERT INTO humemdb_probe (probe_n) VALUES (?)",
                                &[Value::Integer(i)],
                            );
                            let ns = t.elapsed().as_nanos() as f64;
                            if r.is_ok() {
                                v.push(ns);
                            }
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        v
                    });
                    let r = (|| -> R<(f64, f64)> {
                        let (first, got) = timed_duck(&db)?;
                        let (second, again) = timed_duck(&db)?;
                        let want_rows = if *op == "insert" { rows + k } else { rows };
                        // (mix: as many deleted as inserted)
                        if got[0][0] != Value::Integer(want_rows) || got != again {
                            return Err(format!(
                                "{op} {k}: the copy answers {got:?}, expected {want_rows} rows"
                            )
                            .into());
                        }
                        Ok((first, second))
                    })();
                    stop.store(true, Ordering::Relaxed);
                    let lat = w.join().map_err(|_| "the writer thread panicked")?;
                    let (first, second) = r?;
                    Ok((first, second, lat))
                })?;
                let sqlite = answer(&db, Engine::Sqlite)?;
                if sqlite != answer(&db, Engine::DuckDb)? {
                    return Err(
                        format!("{op} {k}: the copy and SQLite differ after the catch-up").into(),
                    );
                }
                let left = log_entries(&db)?;
                let mut sorted = lat.clone();
                sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
                line(
                    "catchup",
                    &format!(
                        "\"op\":\"{op}\",\"pending\":{k},\"logged\":{logged},\"rep\":{rep},\"duckdb_threads\":\"{threads}\",\"first_ns\":{first:.0},\"second_ns\":{second:.0},\"catchup_ns\":{:.0},\"log_left\":{left},\"writes\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0},\"max_ns\":{:.0}",
                        first - second,
                        sorted.len(),
                        pct(&sorted, 0.5),
                        pct(&sorted, 0.99),
                        pct(&sorted, 1.0),
                    ),
                )?;
                drop(db);
                remove_db(&cell);
            }
        }
    }
    // the writer with nothing running, for the comparison
    {
        copy_db(&base, &cell)?;
        let db = Database::open(&cell)?;
        let mut v = Vec::new();
        for i in 0..300 {
            let t = Instant::now();
            db.execute(
                "INSERT INTO humemdb_probe (probe_n) VALUES (?)",
                &[Value::Integer(i)],
            )?;
            v.push(t.elapsed().as_nanos() as f64);
            std::thread::sleep(Duration::from_millis(1));
        }
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        line(
            "writer_idle",
            &format!(
                "\"writes\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0},\"max_ns\":{:.0}",
                v.len(),
                pct(&v, 0.5),
                pct(&v, 0.99),
                pct(&v, 1.0)
            ),
        )?;
        drop(db);
        remove_db(&cell);
    }
    // what the change log costs the writer: the same single-row inserts with no copy (no triggers, plain SQLite
    // behaviour) and with the copy held (three triggers log every change), one transaction each
    let inserts = |db: &Database, from: i64| -> R<Vec<f64>> {
        let mut v = Vec::new();
        for i in 0..1000 {
            let id = from + i;
            let t = Instant::now();
            db.execute(
                "INSERT INTO facts VALUES (?, 1, 1.0, 'w', ?)",
                &[Value::Integer(id), Value::Integer(id)],
            )?;
            v.push(t.elapsed().as_nanos() as f64);
        }
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        Ok(v)
    };
    {
        let db = Database::open(&plain)?;
        if log_entries(&db).is_ok() {
            return Err("the plain file has the change log: not a baseline".into());
        }
        let v = inserts(&db, rows + 5_000_000)?;
        line(
            "writer_plain",
            &format!(
                "\"writes\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0},\"max_ns\":{:.0}",
                v.len(),
                pct(&v, 0.5),
                pct(&v, 0.99),
                pct(&v, 1.0)
            ),
        )?;
        drop(db);
        remove_db(&plain);
    }
    {
        copy_db(&base, &cell)?;
        let db = Database::open(&cell)?;
        answer(&db, Engine::DuckDb)?; // opens the copy and its triggers: nothing pending
        let v = inserts(&db, rows + 5_000_000)?;
        line(
            "writer_logged",
            &format!(
                "\"writes\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0},\"max_ns\":{:.0},\"log_entries\":{}",
                v.len(),
                pct(&v, 0.5),
                pct(&v, 0.99),
                pct(&v, 1.0),
                log_entries(&db)?
            ),
        )?;
        // a lookup that stays on SQLite, with 1000 changes pending on the copy: plain SQLite against the engine choice
        let sql = "SELECT amount FROM facts WHERE id = ?";
        let (mut s, mut r) = (Vec::new(), Vec::new());
        let mut engine = String::new();
        for i in 0..3000i64 {
            let p = [Value::Integer(1 + (i * 7919) % rows)];
            let t = Instant::now();
            db.query_on(sql, &p, Engine::Sqlite)?;
            s.push(t.elapsed().as_nanos() as f64);
            let t = Instant::now();
            let got = db.query_routed(sql, &p)?;
            r.push(t.elapsed().as_nanos() as f64);
            engine = format!("{:?}", got.engine);
        }
        s.sort_by(|a, b| a.partial_cmp(b).unwrap());
        r.sort_by(|a, b| a.partial_cmp(b).unwrap());
        line(
            "lookup",
            &format!(
                "\"pending\":{},\"engine\":\"{engine}\",\"sqlite_p50_ns\":{:.0},\"sqlite_p99_ns\":{:.0},\"routed_p50_ns\":{:.0},\"routed_p99_ns\":{:.0},\"copy_pending_after\":{}",
                1000,
                pct(&s, 0.5),
                pct(&s, 0.99),
                pct(&r, 0.5),
                pct(&r, 0.99),
                log_entries(&db)?
            ),
        )?;
        drop(db);
        remove_db(&cell);
    }
    remove_db(&base);
    line("done", &format!("\"peak_rss_kib\":{}", peak_kib()))?;
    Ok(())
}
