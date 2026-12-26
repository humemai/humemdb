//! The overhead of `humemdb-cypher` against hand-written SQL for the same question on the same
//! SQLite tables (issue #96). For each statement it measures the compile time and its peak
//! allocation, and for each side (compiled, hand-written) the SQLite plan, the program length,
//! the run-time counters, the memory high-water mark, the pages read cold and warm, and the
//! execution time, both sides interleaved on one connection. One JSON object per line.
//!
//! It also times each side end to end, query in and results out (owner rule of 2026-12-01 on
//! #96): compile (the compiled side only), prepare and bind, then step every row and turn it
//! into owned values. Each part is timed inside the same run, so the parts add up to the whole.
//! The compiled side is every step of its program, the `Check` steps and then the query, as
//! `humemdb` runs them (#224): everything measured for a side covers all of its statements.
//! Per workload it records the load time and the file size, per part the peak RSS.
//!
//! With `--warm 1` (#131) it measures only the end-to-end time of each pair, with the compiled
//! side through `humemdb`'s `Database::cypher()`, which runs a read on one of the handle's
//! read-only connections, and whose cache of compiled programs is warmed by one untimed call
//! per statement; the hand-written side is the same as in the cold arm. It records the cache's hits and misses around the timed calls and
//! fails when a timed call does not hit.
//!
//! Usage: `humemdb-overhead --part <part> --out <file.jsonl> [--budget-ms N] [--dir D]
//! [--commit SHA] [--aa 1] [--warm 1]`, with part one of conformance, tpch-small, tpch-large,
//! ldbc-small, ldbc-large, labels-small, labels-large, or the same with `-tiny` for a smoke run.
//! The rules, the method, and the results are in docs/research/cypher-overhead.md.

mod workloads;

use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

use humemdb_conformance::Suite;
use humemdb_conformance::cypher::{Adapted, adapt, parameter_types};
use humemdb_cypher::plan::Bind;
use humemdb_cypher::{Dialect, Options, Step, compile_with_types};
use rusqlite::types::{Value as Sql, ValueRef};
use rusqlite::{Connection, Statement, StatementStatus, ffi};
use serde_json::{Value, json};

use workloads::{Pair, Workload};

// Every Rust allocation is counted, so the peak of one `compile` call can be read. SQLite
// allocates through its own allocator and is read through `sqlite3_status64` instead.
struct Counting;

static CUR: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static TOTAL: AtomicUsize = AtomicUsize::new(0);
static COUNT: AtomicUsize = AtomicUsize::new(0);

fn grew(by: usize) {
    let now = CUR.fetch_add(by, Relaxed) + by;
    PEAK.fetch_max(now, Relaxed);
    TOTAL.fetch_add(by, Relaxed);
    COUNT.fetch_add(1, Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            grew(l.size());
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        CUR.fetch_sub(l.size(), Relaxed);
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, l, new) };
        if !q.is_null() {
            if new >= l.size() {
                grew(new - l.size());
            } else {
                CUR.fetch_sub(l.size() - new, Relaxed);
                COUNT.fetch_add(1, Relaxed);
            }
        }
        q
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

struct Config {
    part: String,
    out: PathBuf,
    dir: PathBuf,
    budget_ns: u64,
    commit: String,
    /// The A/A check of a timed study: the hand-written SQL stands in for the compiled side.
    aa: bool,
    /// The warm arm of a timed study (#131): end to end only, the compiled side through the
    /// `Database` API with its cache of compiled programs warmed.
    warm: bool,
}

fn args() -> Result<Config, String> {
    let mut c = Config {
        part: String::new(),
        out: PathBuf::from("overhead.jsonl"),
        dir: std::env::temp_dir(),
        budget_ns: 300_000_000,
        commit: String::new(),
        aa: false,
        warm: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        let v = it.next().ok_or(format!("{a} needs a value"))?;
        match a.as_str() {
            "--part" => c.part = v,
            "--out" => c.out = v.into(),
            "--dir" => c.dir = v.into(),
            "--budget-ms" => c.budget_ns = v.parse::<u64>().map_err(|e| e.to_string())? * 1_000_000,
            "--commit" => c.commit = v,
            "--aa" => c.aa = v == "1",
            "--warm" => c.warm = v == "1",
            _ => return Err(format!("unknown argument {a}")),
        }
    }
    if c.part.is_empty() {
        return Err("--part is required".into());
    }
    if c.aa && c.warm {
        return Err("--aa and --warm are separate arms".into());
    }
    Ok(c)
}

fn summary(mut ns: Vec<u64>) -> Value {
    if ns.is_empty() {
        return Value::Null;
    }
    ns.sort_unstable();
    let q = |p: f64| ns[((ns.len() - 1) as f64 * p).round() as usize];
    json!({"n": ns.len(), "median": q(0.5), "p10": q(0.1), "p90": q(0.9), "min": ns[0], "max": ns[ns.len() - 1]})
}

fn to_sql(v: &Value, as_json: bool) -> Sql {
    if as_json {
        return Sql::Text(v.to_string());
    }
    match v {
        Value::Null => Sql::Null,
        Value::Bool(b) => Sql::Integer(i64::from(*b)),
        Value::Number(n) => n
            .as_i64()
            .map_or_else(|| Sql::Real(n.as_f64().unwrap_or(f64::NAN)), Sql::Integer),
        Value::String(s) => Sql::Text(s.clone()),
        v => Sql::Text(v.to_string()),
    }
}

/// How a side gets its values: by position (the compiled program) or by `$name` (hand SQL).
enum Binds {
    Positional(Vec<Sql>),
    Named(Value),
}

fn bind(st: &mut Statement<'_>, b: &Binds) -> rusqlite::Result<()> {
    match b {
        Binds::Positional(v) => {
            for (i, x) in v.iter().enumerate() {
                st.raw_bind_parameter(i + 1, x)?;
            }
        }
        Binds::Named(p) => {
            for i in 1..=st.parameter_count() {
                let name = st
                    .parameter_name(i)
                    .map(|n| n[1..].to_owned())
                    .unwrap_or_default();
                let v = to_sql(p.get(&name).unwrap_or(&Value::Null), false);
                st.raw_bind_parameter(i, v)?;
            }
        }
    }
    Ok(())
}

fn render(v: ValueRef<'_>) -> String {
    match v {
        ValueRef::Null => "null".into(),
        ValueRef::Integer(i) => i.to_string(),
        // 1 and 1.0 are the same row here; the conformance suite judges types
        ValueRef::Real(f) if f.fract() == 0.0 && f.abs() < 1e15 => (f as i64).to_string(),
        ValueRef::Real(f) => format!("{f:.9e}"),
        ValueRef::Text(t) => String::from_utf8_lossy(t).into_owned(),
        ValueRef::Blob(b) => format!("{b:?}"),
    }
}

/// Run to the end. With `keep`, return the rows rendered as text, sorted (a multiset).
fn drain(st: &mut Statement<'_>, keep: bool) -> rusqlite::Result<(usize, Vec<String>)> {
    let cols = st.column_count();
    let mut rows = st.raw_query();
    let (mut n, mut out) = (0, Vec::new());
    while let Some(row) = rows.next()? {
        n += 1;
        let mut line = Vec::with_capacity(cols);
        for i in 0..cols {
            let v = row.get_ref(i)?;
            if keep {
                line.push(render(v));
            } else {
                std::hint::black_box(v);
            }
        }
        if keep {
            out.push(line.join("\u{1f}"));
        }
    }
    out.sort();
    Ok((n, out))
}

fn digest(rows: &[String]) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for r in rows {
        for b in r.bytes().chain(*b"\n") {
            h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
        }
    }
    format!("{h:016x}")
}

/// A read as the harness runs it: the `Check` steps of a compiled program, then its query. The
/// hand-written side is a query alone.
struct Read {
    checks: Vec<(String, Binds)>,
    sql: String,
    binds: Binds,
}

/// The statements of a [`Read`], prepared and bound.
struct Prepared<'c> {
    checks: Vec<Statement<'c>>,
    query: Statement<'c>,
}

impl Read {
    fn hand(sql: &str, params: &Value) -> Read {
        Read {
            checks: Vec::new(),
            sql: sql.to_owned(),
            binds: Binds::Named(params.clone()),
        }
    }

    /// Every statement in the order it runs: the checks, then the query.
    fn statements(&self) -> impl Iterator<Item = (&str, &Binds)> {
        let checks = self.checks.iter().map(|(s, b)| (s.as_str(), b));
        checks.chain([(self.sql.as_str(), &self.binds)])
    }

    fn check_sql(&self) -> Vec<&str> {
        self.checks.iter().map(|(s, _)| s.as_str()).collect()
    }

    fn prepare<'c>(&self, db: &'c Connection) -> rusqlite::Result<Prepared<'c>> {
        let one = |sql: &str, b: &Binds| -> rusqlite::Result<Statement<'c>> {
            let mut st = db.prepare(sql)?;
            bind(&mut st, b)?;
            Ok(st)
        };
        Ok(Prepared {
            checks: self
                .checks
                .iter()
                .map(|(s, b)| one(s, b))
                .collect::<rusqlite::Result<_>>()?,
            query: one(&self.sql, &self.binds)?,
        })
    }
}

impl<'c> Prepared<'c> {
    /// Run the checks in order, as `Database::cypher()` does on every call (it keeps no result
    /// of a check): each is stepped once, and a row stops the statement with that row's error.
    fn check(&mut self) -> rusqlite::Result<()> {
        for st in &mut self.checks {
            if let Some(r) = st.raw_query().next()? {
                let (code, message): (String, String) = (r.get(0)?, r.get(1)?);
                return Err(rusqlite::Error::InvalidParameterName(format!(
                    "a check step stopped the statement: {code}: {message}"
                )));
            }
        }
        Ok(())
    }

    fn all(&self) -> impl Iterator<Item = &Statement<'c>> {
        self.checks.iter().chain([&self.query])
    }

    /// A statement counter, summed over the statements.
    fn status(&self, s: StatementStatus) -> i64 {
        self.all().map(|st| i64::from(st.get_status(s))).sum()
    }
}

/// Page cache hits and misses of a connection since the last reset.
fn pages(db: &Connection, reset: bool) -> (i64, i64) {
    let mut out = [0i64; 2];
    for (i, op) in [
        ffi::SQLITE_DBSTATUS_CACHE_HIT,
        ffi::SQLITE_DBSTATUS_CACHE_MISS,
    ]
    .into_iter()
    .enumerate()
    {
        let (mut cur, mut hi) = (0, 0);
        // SAFETY: the handle is live for the borrow of `db`, and the out-pointers are locals.
        unsafe { ffi::sqlite3_db_status(db.handle(), op, &mut cur, &mut hi, i32::from(reset)) };
        out[i] = i64::from(cur);
    }
    (out[0], out[1])
}

/// SQLite's memory in use, and its high-water mark (reset to the current value on request).
fn memory(reset: bool) -> (i64, i64) {
    let (mut cur, mut hi) = (0i64, 0i64);
    // SAFETY: the out-pointers are locals.
    unsafe {
        ffi::sqlite3_status64(
            ffi::SQLITE_STATUS_MEMORY_USED,
            &mut cur,
            &mut hi,
            i32::from(reset),
        )
    };
    (cur, hi)
}

fn open(path: &Path) -> rusqlite::Result<Connection> {
    let db = Connection::open(path)?;
    // the functions the compiled SQL calls, and those of the vector index, as HumemDB registers them on its connections
    humemdb_conformance::register_functions(&db)?;
    humemdb_vector::register(&db, humemdb_vector::COMPARE_UP_TO)?;
    db.execute_batch("PRAGMA foreign_keys = ON;")?;
    Ok(db)
}

fn build(dir: &Path, w: &Workload) -> rusqlite::Result<PathBuf> {
    let path = dir.join(format!("humemdb-overhead-{}.sqlite", w.name));
    let _ = std::fs::remove_file(&path);
    let db = Connection::open(&path)?;
    // a fixture may write its vectors with vector_from_json
    humemdb_vector::register(&db, humemdb_vector::COMPARE_UP_TO)?;
    // loaded in any order, then checked as a whole
    db.execute_batch("PRAGMA foreign_keys = OFF;")?;
    db.execute_batch(&w.schema)?;
    workloads::fill(&db, &w.fill)?;
    let broken: i64 = db.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
        r.get(0)
    })?;
    if broken > 0 {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "{}: {broken} rows break a foreign key",
            w.name
        )));
    }
    Ok(path)
}

/// Everything about one side except its execution time, over all of its statements: times,
/// pages, and counters are of the checks and the query together; rows and digest, of the query.
fn side(db: &Connection, file: &Path, read: &Read) -> rusqlite::Result<Value> {
    let mut prep = Vec::new();
    let t0 = Instant::now();
    while prep.len() < 20 || (prep.len() < 500 && t0.elapsed().as_millis() < 50) {
        let t = Instant::now();
        let st = read
            .statements()
            .map(|(sql, _)| db.prepare(sql))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        prep.push(t.elapsed().as_nanos() as u64);
        drop(st);
    }
    let (mut plan, mut ops) = (Vec::new(), 0);
    for (sql, b) in read.statements() {
        let mut st = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        bind(&mut st, b)?;
        let mut rows = st.raw_query();
        while let Some(r) = rows.next()? {
            let (id, parent, detail): (i64, i64, String) = (r.get(0)?, r.get(1)?, r.get(3)?);
            plan.push(format!("{id}|{parent}|{detail}"));
        }
        let mut st = db.prepare(&format!("EXPLAIN {sql}"))?;
        bind(&mut st, b)?;
        ops += drain(&mut st, false)?.0;
    }
    let cold = {
        let c = open(file)?;
        let mut p = read.prepare(&c)?;
        pages(&c, true);
        p.check()?;
        drain(&mut p.query, false)?;
        pages(&c, true)
    };
    let mut p = read.prepare(db)?;
    for _ in 0..2 {
        p.check()?;
        drain(&mut p.query, false)?;
    }
    let counters = [
        StatementStatus::VmStep,
        StatementStatus::FullscanStep,
        StatementStatus::Sort,
        StatementStatus::AutoIndex,
    ];
    for st in p.all() {
        for s in counters {
            st.reset_status(s);
        }
    }
    pages(db, true);
    let (base, _) = memory(true);
    p.check()?;
    let (rows, kept) = drain(&mut p.query, true)?;
    let (_, high) = memory(false);
    let warm = pages(db, true);
    Ok(json!({
        "sql": read.sql,
        "checks": read.check_sql(),
        "prepare_ns": summary(prep),
        "plan": plan,
        "program_ops": ops,
        "vm_steps": p.status(StatementStatus::VmStep),
        "fullscan_steps": p.status(StatementStatus::FullscanStep),
        "sorts": p.status(StatementStatus::Sort),
        "autoindexes": p.status(StatementStatus::AutoIndex),
        "statement_bytes": p.status(StatementStatus::MemUsed),
        "memory_peak_bytes": high - base,
        "pages_warm": warm.0 + warm.1,
        "pages_cold_read": cold.1,
        "pages_cold_total": cold.0 + cold.1,
        "rows": rows,
        "digest": digest(&kept),
    }))
}

fn time_one(p: &mut Prepared<'_>) -> rusqlite::Result<u64> {
    let t = Instant::now();
    p.check()?;
    drain(&mut p.query, false)?;
    Ok(t.elapsed().as_nanos() as u64)
}

/// Execution times of both sides, interleaved (ABAB, then BABA) within the budget.
fn timing(
    db: &Connection,
    a: &Read,
    b: Option<&Read>,
    budget_ns: u64,
) -> rusqlite::Result<(Vec<u64>, Vec<u64>)> {
    let mut sa = a.prepare(db)?;
    let mut sb = b.map(|r| r.prepare(db)).transpose()?;
    let mut one = time_one(&mut sa)?;
    if let Some(s) = sb.as_mut() {
        one += time_one(s)?;
    }
    let n = (budget_ns / one.max(1)).clamp(5, 1000);
    let (mut ta, mut tb) = (Vec::new(), Vec::new());
    for i in 0..n {
        let hand_first = i % 2 == 1;
        if hand_first && let Some(s) = sb.as_mut() {
            tb.push(time_one(s)?);
        }
        ta.push(time_one(&mut sa)?);
        if !hand_first && let Some(s) = sb.as_mut() {
            tb.push(time_one(s)?);
        }
    }
    Ok((ta, tb))
}

/// Step to the end and turn every row into owned values, as a caller receives its results.
fn collect(st: &mut Statement<'_>) -> rusqlite::Result<Vec<Vec<Sql>>> {
    let cols = st.column_count();
    let mut rows = st.raw_query();
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let mut line = Vec::with_capacity(cols);
        for i in 0..cols {
            line.push(row.get::<_, Sql>(i)?);
        }
        out.push(line);
    }
    Ok(out)
}

/// What one side of the end-to-end timing starts from: Cypher to compile, SQL as written, or
/// Cypher through the `Database` API and its cache of compiled programs (the warm arm).
enum Source<'a> {
    Cypher(&'a str, &'a Adapted, &'a Value),
    Sql(&'a Read),
    Database(
        &'a humemdb::Database,
        &'a str,
        &'a [(&'a str, humemdb::Value)],
    ),
}

/// The steps of a compiled read with the values of their binds: any `Check` steps, then the
/// `Query`.
fn read_of(steps: &[Step], params: &Value) -> Result<Read, String> {
    let values = |binds: &[Bind]| {
        let one = |b: &Bind| to_sql(params.get(&b.parameter).unwrap_or(&Value::Null), b.json);
        Binds::Positional(binds.iter().map(one).collect())
    };
    let Some((Step::Query { sql, binds }, before)) = steps.split_last() else {
        return Err("no query step".into());
    };
    let checks = before
        .iter()
        .map(|s| match s {
            Step::Check { sql, binds } => Ok((sql.clone(), values(binds))),
            other => Err(format!("a step the harness does not run: {other:?}")),
        })
        .collect::<Result<_, String>>()?;
    Ok(Read {
        checks,
        sql: sql.clone(),
        binds: values(binds),
    })
}

/// Compile a statement to the steps a caller runs.
fn compile_once(q: &str, ad: &Adapted, params: &Value) -> Result<Read, String> {
    let types = parameter_types(params);
    let program = compile_with_types(q, &ad.mapping, Dialect::Sqlite, &Options::default(), &types)
        .map_err(|e| e.to_string())?;
    read_of(&program.steps, params)
}

/// The four times of one end-to-end run: whole, compile, prepare and bind, step and results.
#[derive(Default)]
struct E2e {
    total: Vec<u64>,
    compile: Vec<u64>,
    prepare: Vec<u64>,
    run: Vec<u64>,
}

impl E2e {
    fn record(self, compiled: bool) -> Value {
        json!({
            "e2e_ns": summary(self.total),
            "e2e_compile_ns": if compiled { summary(self.compile) } else { Value::Null },
            "e2e_prepare_ns": summary(self.prepare),
            "e2e_run_ns": summary(self.run),
        })
    }
}

fn e2e_one(db: &Connection, src: &Source<'_>, acc: &mut E2e) -> Result<u64, String> {
    let err = |e: rusqlite::Error| e.to_string();
    if let Source::Database(hdb, q, params) = src {
        // one call: a reader from the handle's pool, savepoint, cache lookup, binds, step,
        // rows to owned values; no parts
        let t0 = Instant::now();
        let rows = hdb.cypher(q, params).map_err(|e| e.to_string())?;
        let ns = t0.elapsed().as_nanos() as u64;
        drop(std::hint::black_box(rows));
        acc.total.push(ns);
        return Ok(ns);
    }
    let t0 = Instant::now();
    let owned;
    let read = match src {
        Source::Cypher(q, ad, params) => {
            owned = compile_once(q, ad, params)?;
            &owned
        }
        Source::Sql(read) => *read,
        Source::Database(..) => unreachable!("timed above"),
    };
    let t1 = Instant::now();
    let mut p = read.prepare(db).map_err(err)?;
    let t2 = Instant::now();
    p.check().map_err(err)?;
    let rows = collect(&mut p.query).map_err(err)?;
    drop(p);
    let t3 = Instant::now();
    drop(std::hint::black_box(rows));
    let ns = |a: Instant, b: Instant| (b - a).as_nanos() as u64;
    acc.compile.push(ns(t0, t1));
    acc.prepare.push(ns(t1, t2));
    acc.run.push(ns(t2, t3));
    acc.total.push(ns(t0, t3));
    Ok(ns(t0, t3))
}

/// End-to-end times of both sides, interleaved (ABAB, then BABA), within half the budget.
fn e2e_timing(
    db: &Connection,
    a: &Source<'_>,
    b: Option<&Source<'_>>,
    budget_ns: u64,
) -> Result<(E2e, E2e), String> {
    let (mut ta, mut tb) = (E2e::default(), E2e::default());
    let mut one = e2e_one(db, a, &mut E2e::default())?;
    if let Some(s) = b {
        one += e2e_one(db, s, &mut E2e::default())?;
    }
    let n = (budget_ns / 2 / one.max(1)).clamp(5, 1000);
    for i in 0..n {
        let hand_first = i % 2 == 1;
        if hand_first && let Some(s) = b {
            e2e_one(db, s, &mut tb)?;
        }
        e2e_one(db, a, &mut ta)?;
        if !hand_first && let Some(s) = b {
            e2e_one(db, s, &mut tb)?;
        }
    }
    Ok((ta, tb))
}

/// The process's peak resident set (VmHWM), in KiB.
fn peak_rss_kib() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|l| {
            l.strip_prefix("VmHWM:")
                .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
        })
}

struct Compiled {
    read: Read,
    record: Value,
}

fn compile_side(q: &str, ad: &Adapted, params: &Value, budget_ns: u64) -> Result<Compiled, Value> {
    let opts = Options::default();
    let types = parameter_types(params);
    let go = || compile_with_types(q, &ad.mapping, Dialect::Sqlite, &opts, &types);
    let program = match go() {
        Ok(p) => p,
        Err(e) => return Err(json!({"ok": false, "error": e.to_string()})),
    };
    let read = match read_of(&program.steps, params) {
        Ok(r) => r,
        Err(e) => return Err(json!({"ok": false, "error": e})),
    };
    for _ in 0..3 {
        std::hint::black_box(go().ok());
    }
    let (mut times, t0) = (Vec::new(), Instant::now());
    while times.len() < 20
        || (times.len() < 2000 && (t0.elapsed().as_nanos() as u64) < budget_ns / 2)
    {
        let t = Instant::now();
        let p = go();
        times.push(t.elapsed().as_nanos() as u64);
        drop(std::hint::black_box(p));
    }
    let base = CUR.load(Relaxed);
    PEAK.store(base, Relaxed);
    let (total0, count0) = (TOTAL.load(Relaxed), COUNT.load(Relaxed));
    let p = go();
    let (peak, total, count) = (
        PEAK.load(Relaxed) - base,
        TOTAL.load(Relaxed) - total0,
        COUNT.load(Relaxed) - count0,
    );
    drop(p);
    Ok(Compiled {
        read,
        record: json!({
            "ok": true,
            "compile_ns": summary(times),
            "compile_peak_bytes": peak,
            "compile_alloc_bytes": total,
            "compile_allocs": count,
            "steps": program.steps.len(),
            "notes": program.notes.len(),
        }),
    })
}

/// The A/B cases with hand-written SQL where nothing can be compared. Any other such pair that is
/// missing fails the report.
const NOT_COMPARED: [&str; 8] = [
    // the hand-written SQL does not run on these fixtures: no `pow` in the bundled SQLite, and
    // names that are not in the schema
    "num.arithmetic",
    "unknown.label",
    "unknown.type",
    "unknown.property",
    // humemdb-cypher refuses the Cypher
    "type.cross",
    "var.long_chain",
    "var.rel_list",
    "var.unbounded",
];

struct Ctx<'a> {
    cfg: &'a Config,
    out: BufWriter<File>,
}

/// The warm arm's handle on a workload's file: a `Database` with the workload's own mapping
/// declared, so that it compiles the same SQL as the cold arm. Its reads run on its readers.
struct Warm {
    db: humemdb::Database,
}

impl Warm {
    fn open(file: &Path, ad: &Adapted) -> Result<Warm, String> {
        let options = humemdb::Options::with_mapping(ad.mapping.clone());
        let db = humemdb::Database::open_with(file, options).map_err(|e| e.to_string())?;
        Ok(Warm { db })
    }
}

/// Remove a workload's file, and the WAL files that the warm arm's `Database` adds.
fn remove_db(file: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let mut f = file.as_os_str().to_owned();
        f.push(suffix);
        let _ = std::fs::remove_file(f);
    }
}

fn stats_json(s: &humemdb::CacheStats) -> Value {
    json!({"hits": s.hits, "misses": s.misses, "evictions": s.evictions, "bypasses": s.bypasses})
}

/// The warm arm for one pair: the answer check of the cold arm, one untimed `cypher()` call
/// that compiles and caches the statement, then both sides end to end, interleaved.
fn measure_warm(
    cx: &mut Ctx<'_>,
    mut rec: Value,
    w: &Warm,
    db: &Connection,
    ad: &Adapted,
    p: &Pair,
) -> Result<(), String> {
    rec["warm"] = json!(true);
    let Some(hand) = p.hand.as_deref() else {
        return Ok(());
    };
    let write =
        |cx: &mut Ctx<'_>, rec: &Value| writeln!(cx.out, "{rec}").map_err(|e| e.to_string());
    let read = match compile_once(&p.cypher, ad, &p.params) {
        Ok(x) => x,
        Err(e) => {
            rec["compiled"] = json!({"ok": false, "error": e});
            return write(cx, &rec);
        }
    };
    let by_hand = Read::hand(hand, &p.params);
    let answer = |read: &Read| -> Result<(usize, String), String> {
        let mut s = read.prepare(db).map_err(|e| e.to_string())?;
        s.check().map_err(|e| e.to_string())?;
        let (n, rows) = drain(&mut s.query, true).map_err(|e| format!("{e} in {}", read.sql))?;
        Ok((n, digest(&rows)))
    };
    let params: Vec<(&str, humemdb::Value)> = p
        .params
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, v)| (k.as_str(), database_value(v)))
        .collect();
    let before = w.db.cache_stats();
    let first = w.db.cypher(&p.cypher, &params);
    let warmed = w.db.cache_stats();
    let (c, h) = (answer(&read), answer(&by_hand));
    let (sql, checks) = (read.sql.as_str(), read.check_sql());
    let (c, h, first) = match (c, h, first) {
        (Ok(c), Ok(h), Ok(f)) => (c, h, f),
        (c, h, f) => {
            rec["compiled"] = json!({"ok": true, "sql": sql, "run_error": c.err(),
                                     "database_error": f.err().map(|e| e.to_string())});
            rec["hand"] = json!({"sql": hand, "run_error": h.err()});
            return write(cx, &rec);
        }
    };
    // the cold arm's check (the compiled SQL's rows against the hand-written rows), and the
    // number of rows that `cypher()` returned
    let database_rows = first.len();
    drop(first);
    rec["rows_match"] = json!(c.1 == h.1 && database_rows == h.0);
    let warmup =
        json!({"hits": warmed.hits - before.hits, "misses": warmed.misses - before.misses});
    if rec["rows_match"] != json!(true) {
        rec["compiled"] = json!({"ok": true, "sql": sql, "checks": checks, "rows": c.0,
                                 "digest": c.1, "database_rows": database_rows,
                                 "cache_warmup": warmup});
        rec["hand"] = json!({"sql": hand, "rows": h.0, "digest": h.1});
        return write(cx, &rec);
    }
    let a = Source::Database(&w.db, &p.cypher, &params);
    let b = Source::Sql(&by_hand);
    let (ea, eb) = e2e_timing(db, &a, Some(&b), cx.cfg.budget_ns)?;
    let after = w.db.cache_stats();
    // the probe call that sizes the rounds, and the timed calls
    let timed = ea.total.len() as u64;
    let cache = json!({"warmup": warmup, "calls": timed + 1, "timed_calls": timed,
                       "during": {"hits": after.hits - warmed.hits, "misses": after.misses - warmed.misses,
                                  "evictions": after.evictions - warmed.evictions,
                                  "bypasses": after.bypasses - warmed.bypasses},
                       "database": stats_json(&after)});
    let mut r = json!({"ok": true, "sql": sql, "checks": checks, "rows": c.0, "digest": c.1,
                       "cache": cache});
    for (k, v) in ea.record(false).as_object().into_iter().flatten() {
        r[k] = v.clone();
    }
    let mut hr = json!({"sql": hand, "rows": h.0, "digest": h.1});
    for (k, v) in eb.record(false).as_object().into_iter().flatten() {
        hr[k] = v.clone();
    }
    rec["compiled"] = r;
    rec["hand"] = hr;
    write(cx, &rec)?;
    let during = &rec["compiled"]["cache"]["during"];
    if during["misses"] != json!(0) || during["hits"] != json!(timed + 1) {
        return Err(format!(
            "{} ({workload}): not every timed call hit the cache: {during}",
            p.id,
            workload = rec["workload"]
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn measure(
    cx: &mut Ctx<'_>,
    workload: &str,
    db: &Connection,
    file: &Path,
    ad: &Adapted,
    p: &Pair,
    execute: bool,
    group: &str,
    warm: Option<&Warm>,
) -> Result<(), String> {
    let budget = cx.cfg.budget_ns;
    let mut rec = json!({
        "kind": "statement", "part": cx.cfg.part, "workload": workload, "group": group,
        "id": p.id, "cypher": p.cypher, "params": p.params,
        // set before anything is measured: report.py fails when such a pair is not compared
        "expected": execute && p.hand.is_some() && !NOT_COMPARED.contains(&p.id.as_str()),
    });
    if let Some(w) = warm {
        // the warm arm measures the pairs that the cold arm runs, and nothing else
        return if execute {
            measure_warm(cx, rec, w, db, ad, p)
        } else {
            Ok(())
        };
    }
    let compiled = compile_side(&p.cypher, ad, &p.params, budget);
    let err = |e: rusqlite::Error| e.to_string();
    match compiled {
        Err(r) => rec["compiled"] = r,
        Ok(c) if !execute => rec["compiled"] = c.record,
        Ok(mut c) => {
            if cx.cfg.aa
                && let Some(h) = &p.hand
            {
                c.read = Read::hand(h, &p.params);
                rec["aa"] = json!(true);
            }
            let mut r = c.record;
            match side(db, file, &c.read) {
                Ok(s) => r["run"] = s,
                Err(e) => r["run_error"] = json!(format!("{e} in {}", c.read.sql)),
            }
            let hand = p.hand.as_deref().and_then(|sql| {
                let read = Read::hand(sql, &p.params);
                match side(db, file, &read) {
                    Ok(s) => Some((read, s)),
                    Err(e) => {
                        rec["hand"] = json!({"sql": sql, "run_error": e.to_string()});
                        None
                    }
                }
            });
            if r.get("run").is_some() {
                let other = hand.as_ref().map(|(read, _)| read);
                let (ta, tb) = timing(db, &c.read, other, budget).map_err(err)?;
                r["exec_ns"] = summary(ta);
                // end to end: in the A/A arm the compiled side is the hand SQL, with no compile
                let aa = rec.get("aa").is_some();
                let a = if aa {
                    Source::Sql(&c.read)
                } else {
                    Source::Cypher(&p.cypher, ad, &p.params)
                };
                let other = hand.as_ref().map(|(read, _)| Source::Sql(read));
                let (ea, eb) = e2e_timing(db, &a, other.as_ref(), budget)?;
                for (k, v) in ea.record(!aa).as_object().into_iter().flatten() {
                    r[k] = v.clone();
                }
                if let Some((_, mut h)) = hand {
                    h["exec_ns"] = summary(tb);
                    for (k, v) in eb.record(false).as_object().into_iter().flatten() {
                        h[k] = v.clone();
                    }
                    rec["rows_match"] = json!(h["digest"] == r["run"]["digest"]);
                    rec["hand"] = h;
                }
            }
            rec["compiled"] = r;
        }
    }
    writeln!(cx.out, "{rec}").map_err(|e| e.to_string())
}

fn run_workload(cx: &mut Ctx<'_>, w: &Workload) -> Result<(), String> {
    let t = Instant::now();
    let file = build(&cx.cfg.dir, w).map_err(|e| format!("{}: {e}", w.name))?;
    let load = t.elapsed();
    let bytes = std::fs::metadata(&file).map(|m| m.len()).unwrap_or(0);
    eprintln!("{}: built {bytes} bytes in {load:?}", w.name);
    let mut ad = adapt(&w.mapping);
    // opened first: the `Database` puts the file in WAL mode, which both sides then read
    let warm = if cx.cfg.warm {
        Some(Warm::open(&file, &ad)?)
    } else {
        None
    };
    let db = open(&file).map_err(|e| e.to_string())?;
    // the facts of each table, as HumemDB reads them before it compiles (#432)
    humemdb_conformance::cypher::prepare(&mut ad, &db).map_err(|e| format!("{e:?}"))?;
    writeln!(
        cx.out,
        "{}",
        json!({"kind": "workload", "part": cx.cfg.part, "workload": w.name, "file_bytes": bytes,
               "load_ns": load.as_nanos() as u64,
               "left_out_labels": ad.left_out_labels, "left_out_types": ad.left_out_types})
    )
    .map_err(|e| e.to_string())?;
    for p in &w.pairs {
        measure(cx, &w.name, &db, &file, &ad, p, true, "", warm.as_ref())?;
    }
    drop(db);
    drop(warm);
    remove_db(&file);
    Ok(())
}

/// The conformance cases: every statement is compiled and timed; a statement that Neo4j
/// answered is also run, and paired with hand-written SQL where there is one.
fn run_conformance(cx: &mut Ctx<'_>) -> Result<(), String> {
    let ab_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/research/experiments/graph-ab/results/raw/cases.json");
    let ab: Value =
        serde_json::from_str(&std::fs::read_to_string(ab_path).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    let ab_sql = |id: &str| -> Option<String> {
        ab["cases"].as_array()?.iter().find(|c| c["id"] == id)?["sql"][0][0]
            .as_str()
            .map(str::to_owned)
    };
    for suite in Suite::all()? {
        for (name, fx) in &suite.fixtures {
            // search is not a version 0 read with a hand-written pair
            if suite.name == "search" {
                continue;
            }
            let w = Workload {
                name: format!("{}-{name}", suite.name),
                // with the indexes that a comparison of a temporal column asks for
                schema: format!(
                    "{}\n{}",
                    fx.schema,
                    humemdb_conformance::cypher::temporal_indexes(&fx.mapping)
                ),
                fill: workloads::Fill::Sql(fx.data.clone()),
                mapping: fx.mapping.clone(),
                pairs: Vec::new(),
            };
            let file = build(&cx.cfg.dir, &w).map_err(|e| e.to_string())?;
            let ad = adapt(&fx.mapping);
            let warm = if cx.cfg.warm {
                Some(Warm::open(&file, &ad)?)
            } else {
                None
            };
            let db = open(&file).map_err(|e| e.to_string())?;
            for case in suite.cases.iter().filter(|c| &c.fixture == name) {
                let hand = if suite.name == "graph-ab" {
                    ab_sql(&case.id)
                } else {
                    workloads::agent_hand(&case.id).map(str::to_owned)
                };
                let p = Pair {
                    id: case.id.clone(),
                    cypher: case.statement.clone(),
                    params: case.params.clone(),
                    hand,
                };
                let answered = matches!(case.expected, humemdb_conformance::Expected::Rows { .. });
                let workload = format!("{}/{name}", suite.name);
                measure(
                    cx,
                    &workload,
                    &db,
                    &file,
                    &ad,
                    &p,
                    answered,
                    &case.group,
                    warm.as_ref(),
                )?;
            }
            drop(db);
            drop(warm);
            remove_db(&file);
        }
    }
    Ok(())
}

fn main() -> Result<(), String> {
    let cfg = args()?;
    let out = BufWriter::new(File::create(&cfg.out).map_err(|e| e.to_string())?);
    let mut cx = Ctx { cfg: &cfg, out };
    let probe = Connection::open_in_memory().map_err(|e| e.to_string())?;
    let version: String = probe
        .query_row("SELECT sqlite_version()", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    let cpu = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("model name"))
                .map(|l| l.split(':').nth(1).unwrap_or("").trim().to_owned())
        })
        .unwrap_or_default();
    let mut run = json!({"kind": "run", "part": cfg.part, "commit": cfg.commit, "sqlite_version": version,
           "humemdb_cypher": env!("CARGO_PKG_VERSION"), "cpu": cpu,
           "threads": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
           "budget_ms": cfg.budget_ns / 1_000_000,
           "profile": if cfg!(debug_assertions) { "debug" } else { "release" }});
    if cfg.warm {
        run["warm"] = json!(true);
    }
    writeln!(cx.out, "{run}").map_err(|e| e.to_string())?;
    let (kind, size) = cfg.part.split_once('-').unwrap_or((cfg.part.as_str(), ""));
    let scale = match size {
        "tiny" => 0.05,
        "small" => 1.0,
        "large" => 10.0,
        _ => 0.0,
    };
    match kind {
        "conformance" => run_conformance(&mut cx)?,
        "tpch" if scale > 0.0 => run_workload(&mut cx, &workloads::tpch(size, scale))?,
        "ldbc" if scale > 0.0 => run_workload(&mut cx, &workloads::ldbc(size, scale))?,
        "labels" if scale > 0.0 => {
            let rows = (20_000.0 * scale) as usize;
            for n in [1, 2, 4, 8] {
                run_workload(&mut cx, &workloads::labels(size, n, rows))?;
            }
        }
        _ => return Err(format!("unknown part {}", cfg.part)),
    }
    writeln!(
        cx.out,
        "{}",
        json!({"kind": "process", "part": cfg.part, "peak_rss_kib": peak_rss_kib()})
    )
    .map_err(|e| e.to_string())?;
    cx.out.flush().map_err(|e| e.to_string())
}

/// A parameter in the conformance cases' tagged JSON as the `Database` API takes it.
fn database_value(v: &Value) -> humemdb::Value {
    let tagged = |tag: &str| v.get(tag).and_then(Value::as_str).map(str::to_owned);
    if let Some(s) = tagged("$date") {
        humemdb::Value::Date(s)
    } else if let Some(s) = tagged("$datetime").or_else(|| tagged("$localdatetime")) {
        humemdb::Value::DateTime(s)
    } else if let Some(items) = v.as_array() {
        humemdb::Value::List(items.iter().map(database_value).collect())
    } else {
        humemdb::Value::from_json(v.clone())
    }
}
