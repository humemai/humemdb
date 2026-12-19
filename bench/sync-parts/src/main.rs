//! Where the fixed cost of a read answered from the DuckDB copy goes (humemdb#695, first box): the parts of the sync step
//! and of the DuckDB side of one call, at a number of rows, with nothing pending and with changes pending.
//!
//! Usage: sync-parts <work-dir> <rows> <out.jsonl> <reps> <pending,...> <calls>
//!   pending   changes waiting on the copy before each timed call, as a comma list; 0 means none (the `held` arm)
//!   calls     timed calls per repetition and arm (after 20 untimed ones)
//!
//! The file: `person(id, name, age, grp, amount)` with `rows` rows and `knows(src, dst)` with one edge per person, as in
//! `bench/route-cost`, so the copy has two tables with a unique index. Each repetition starts from a fresh copy of the files
//! and a freshly opened handle. A timed call is `SELECT 1` on the copy (`query_on(DuckDb)`). Before it, `pending` rows of
//! `person` are rewritten with the value they have (the log gets one entry each, every answer stays the same), untimed.
//!
//! The parts are timed inside the library by the feature `bench-parts` (`Database::bench_parts_take`): empty inline functions
//! in the released build. The leaves never nest; `total` is the whole of the library's call. Lines:
//!   parts   `{pending, part, n, p50_ns, p99_ns, mean_ns, rebuilt}` one per leaf part, plus `total` (the library's whole call),
//!           `unaccounted` (per call: total minus the sum of the leaves), `wall` (the call as the harness sees it) and `outside`
//!           (per call: wall minus total, the routing and the result copy before and after the library's call).
//!           `rebuilt` is the number of calls of the arm that took the rebuild path (an arm of pending changes must have none).
//! The means of the leaves plus the mean of `unaccounted` equal the mean of `total`; summarize.py says how large the share
//! that no stamp covers is.

use humemdb::{Database, Engine, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

type R<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const WARMUP: usize = 20;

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

fn fixture(base: &Path, rows: i64) -> R<()> {
    remove_db(base);
    let db = Database::open(base)?;
    db.execute_batch(
        "CREATE TABLE person (id INTEGER PRIMARY KEY, name TEXT, age INTEGER, grp INTEGER, amount REAL);
         CREATE TABLE knows (src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), PRIMARY KEY (src, dst));",
    )?;
    db.execute(
        &format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {rows}) \
             INSERT INTO person SELECT x, 'n' || x, x % 90, x % 1000, x * 0.5 FROM c"
        ),
        &[],
    )?;
    // one edge per person; 7919 is prime and does not divide the row counts used, so dst is a permutation
    db.execute(
        &format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {rows}) \
             INSERT INTO knows SELECT x, (x * 7919) % {rows} + 1 FROM c"
        ),
        &[],
    )?;
    // the first read with the copy forced builds it, with the log triggers
    db.query_on("SELECT count(*) FROM person", &[], Engine::DuckDb)?;
    Ok(())
}

fn pct(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() - 1) as f64 * q).round() as usize]
}

fn sorted(mut v: Vec<f64>) -> Vec<f64> {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v
}

struct Out(std::fs::File);

impl Out {
    fn line(&mut self, kind: &str, rows: i64, rep: usize, fields: &str) -> R<()> {
        writeln!(
            self.0,
            "{{\"kind\":\"{kind}\",\"rows\":{rows},\"rep\":{rep},{fields}}}"
        )?;
        self.0.flush()?;
        Ok(())
    }
}

fn one(db: &Database, pending: i64) -> R<(Vec<u64>, u64)> {
    if pending > 0 {
        db.execute(
            &format!("UPDATE person SET amount = amount WHERE id <= {pending}"),
            &[],
        )?;
    }
    let _ = Database::bench_parts_take();
    let t = Instant::now();
    let r = db.query_on("SELECT 1", &[], Engine::DuckDb)?;
    let wall = t.elapsed().as_nanos() as u64;
    let parts = Database::bench_parts_take();
    if r.rows.len() != 1 || r.rows.to_values() != vec![vec![Value::Integer(1)]] {
        return Err("SELECT 1 did not answer 1".into());
    }
    Ok((parts, wall))
}

fn arm(db: &Database, rows: i64, rep: usize, pending: i64, calls: usize, out: &mut Out) -> R<()> {
    let names = Database::bench_parts_names();
    let total_slot = names.len() - 1;
    let rebuild_slot = names
        .iter()
        .position(|n| *n == "rebuild")
        .ok_or("no rebuild slot")?;
    for _ in 0..WARMUP {
        one(db, pending)?;
    }
    let mut parts: Vec<Vec<u64>> = Vec::with_capacity(calls);
    let mut walls: Vec<u64> = Vec::with_capacity(calls);
    for _ in 0..calls {
        let (p, w) = one(db, pending)?;
        if p[total_slot] == 0 {
            return Err("the library timed nothing: the call did not reach the copy".into());
        }
        parts.push(p);
        walls.push(w);
    }
    let rebuilt = parts.iter().filter(|p| p[rebuild_slot] > 0).count();
    let mut emit = |name: &str, v: Vec<f64>| -> R<()> {
        let mean = v.iter().sum::<f64>() / v.len() as f64;
        let s = sorted(v);
        out.line(
            "parts",
            rows,
            rep,
            &format!(
                "\"pending\":{pending},\"part\":\"{name}\",\"n\":{},\"p50_ns\":{:.0},\"p99_ns\":{:.0},\"mean_ns\":{:.0},\"rebuilt\":{rebuilt}",
                s.len(),
                pct(&s, 0.5),
                pct(&s, 0.99),
                mean
            ),
        )
    };
    for (i, name) in names.iter().enumerate() {
        emit(name, parts.iter().map(|p| p[i] as f64).collect())?;
    }
    emit(
        "unaccounted",
        parts
            .iter()
            .map(|p| p[total_slot] as f64 - p[..total_slot].iter().sum::<u64>() as f64)
            .collect(),
    )?;
    emit("wall", walls.iter().map(|w| *w as f64).collect())?;
    emit(
        "outside",
        parts
            .iter()
            .zip(&walls)
            .map(|(p, w)| *w as f64 - p[total_slot] as f64)
            .collect(),
    )?;
    Ok(())
}

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() != 7 {
        return Err(
            "usage: sync-parts <work-dir> <rows> <out.jsonl> <reps> <pending,...> <calls>".into(),
        );
    }
    let work = PathBuf::from(&a[1]);
    let rows: i64 = a[2].parse()?;
    let mut out = Out(std::fs::File::create(&a[3])?);
    let reps: usize = a[4].parse()?;
    let pending: Vec<i64> = a[5].split(',').map(str::parse).collect::<Result<_, _>>()?;
    let calls: usize = a[6].parse()?;
    if pending.iter().any(|&k| k < 0 || k > rows) {
        return Err("every pending count must be between 0 and the number of rows".into());
    }
    std::fs::create_dir_all(&work)?;
    let (base, cell) = (work.join("base.db"), work.join("cell.db"));
    fixture(&base, rows)?;
    for rep in 1..=reps {
        for &k in &pending {
            copy_db(&base, &cell)?;
            let db = Database::open(&cell)?;
            arm(&db, rows, rep, k, calls, &mut out)?;
            drop(db);
            remove_db(&cell);
        }
    }
    remove_db(&base);
    out.line("done", rows, 0, "\"ok\":true")?;
    Ok(())
}
