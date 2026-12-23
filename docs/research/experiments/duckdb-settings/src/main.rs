//! What the DuckDB copy costs while it is built and caught up, under the settings in the environment (issue #839).
//!
//! `duckdb-settings gen <db> <rows>` makes the table. `duckdb-settings run <db> <rows>` opens it and prints one JSON
//! line per phase: an idle window, the first build of the copy, a catch-up after each size of `BENCH_CHANGES`, and five
//! grouping queries. Build and catch-up run on HumemDB's background thread, as the automatic choice runs them, while
//! one thread writes single rows and another reads single rows by key. Linux only (`/proc`, cgroup v2).
//!
//! The settings are read by HumemDB itself (feature `failpoints`): `HUMEMDB_TEST_DUCKDB_THREADS`,
//! `HUMEMDB_TEST_DUCKDB_MEMORY_LIMIT`, `HUMEMDB_TEST_DUCKDB_ASYNC_THREADS`; unset is DuckDB's default.

use std::os::unix::fs::MetadataExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use humemdb::{Database, Engine, Value};
use serde_json::{Map, Value as J, json};

/// One write every 5 ms and one read every 1 ms, each a closed loop: a stall is one long sample, not many.
const WRITE_EVERY: Duration = Duration::from_millis(5);
const READ_EVERY: Duration = Duration::from_millis(1);
/// Coprime to every row count used (a prime): `x * STEP % rows` visits distinct rows, spread over the table.
const STEP: i64 = 7919;

const QUERIES: [(&str, &str); 5] = [
    (
        "by-kind",
        "SELECT kind, count(*), sum(importance), avg(score) FROM memory GROUP BY kind ORDER BY kind",
    ),
    (
        "by-agent",
        "SELECT agent, count(*), avg(importance) FROM memory GROUP BY agent ORDER BY agent",
    ),
    (
        "by-source-filtered",
        "SELECT source, sum(access_count), min(created_at), max(created_at) FROM memory WHERE importance > 0.5 \
         GROUP BY source ORDER BY source",
    ),
    (
        "by-session-top",
        "SELECT session, count(*), max(score) FROM memory GROUP BY session ORDER BY count(*) DESC, session LIMIT 10",
    ),
    // as many groups as rows: the one that needs memory
    (
        "by-content-top",
        "SELECT content, count(*) FROM memory GROUP BY content ORDER BY count(*) DESC, content LIMIT 10",
    ),
];

/// The values of a new row whose id is the SQL expression `x`.
fn row_sql(x: &str) -> String {
    format!(
        "{x}, 'agent-' || ({x} * 31 % 100), CASE WHEN {x} % 17 = 0 THEN NULL ELSE {x} / 100 END, \
         CASE {x} % 5 WHEN 0 THEN 'fact' WHEN 1 THEN 'event' WHEN 2 THEN 'preference' WHEN 3 THEN 'task' END, \
         CASE WHEN {x} % 23 = 0 THEN NULL ELSE 'observation ' || {x} || ': the agent noted the outcome of task ' || \
         ({x} % 997) || ' and what to try next' END, \
         CASE WHEN {x} % 11 = 0 THEN NULL ELSE ({x} * 37 % 1000) / 1000.0 END, \
         CASE WHEN {x} % 13 = 0 THEN NULL ELSE ({x} * 53 % 10007) / 100.0 END, {x} % 29, \
         CASE {x} % 3 WHEN 0 THEN 'chat' WHEN 1 THEN 'tool' END, \
         datetime(1735689600 + {x} % 31536000, 'unixepoch')"
    )
}

/// A recursive table `c(x)` of `0..n`.
fn series(n: i64) -> String {
    format!(
        "WITH RECURSIVE c(x) AS (SELECT 0 WHERE {n} > 0 UNION ALL SELECT x + 1 FROM c WHERE x < {n} - 1)"
    )
}

fn generate(path: &str, rows: i64) {
    let db = Database::open(path).expect("open");
    db.execute_batch(
        "CREATE TABLE memory (id INTEGER PRIMARY KEY, agent TEXT NOT NULL, session INTEGER, kind TEXT, content TEXT, \
         importance REAL, score REAL, access_count INTEGER, source TEXT, created_at TEXT)",
    )
    .expect("create");
    db.execute(
        &format!(
            "INSERT INTO memory {} SELECT {} FROM c",
            series(rows),
            row_sql("(x + 1)")
        ),
        &[],
    )
    .expect("insert");
    db.execute_batch("CREATE INDEX memory_agent ON memory (agent, created_at)")
        .expect("index");
}

/// Change `n` rows: four fifths updated (spread over the table), one fifth appended.
fn change(db: &Database, rows: i64, n: i64, offset: i64) {
    let updates = (n * 4 / 5).min(rows);
    db.execute(
        &format!(
            "UPDATE memory SET access_count = coalesce(access_count, 0) + 1, score = coalesce(score, 0) + 1.0 \
             WHERE id IN ({} SELECT 1 + (x * {STEP} + {offset}) % {rows} FROM c)",
            series(updates)
        ),
        &[],
    )
    .expect("update");
    let top = db.query("SELECT max(id) FROM memory", &[]).expect("max");
    let top = match top.get(0).map(|r| r.get(0).to_value()) {
        Some(Value::Integer(i)) => i,
        other => panic!("max(id): {other:?}"),
    };
    db.execute(
        &format!(
            "INSERT INTO memory {} SELECT {} FROM c",
            series(n - updates),
            row_sql(&format!("({top} + x + 1)"))
        ),
        &[],
    )
    .expect("append");
}

fn status_kb(key: &str) -> i64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix(key)?.split_whitespace().next()?.parse().ok())
        })
        .unwrap_or(-1)
}

/// User and system time of the process, ms (100 ticks a second).
fn cpu_ms() -> i64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let after = s.rsplit(')').next().unwrap_or_default();
    let f: Vec<&str> = after.split_whitespace().collect();
    let tick = |i: usize| f.get(i).and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
    (tick(11) + tick(12)) * 10
}

fn cgroup(file: &str) -> Option<String> {
    let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let dir = own.lines().find_map(|l| l.strip_prefix("0::"))?;
    let text = std::fs::read_to_string(format!("/sys/fs/cgroup{dir}/{file}")).ok()?;
    Some(text.trim().replace('\n', " "))
}

/// The peak of resident memory and threads over one phase.
struct Watch {
    stop: std::sync::Arc<AtomicBool>,
    threads: std::sync::Arc<AtomicU64>,
    sampler: std::thread::JoinHandle<()>,
    started: Instant,
    cpu: i64,
    rss: i64,
}

impl Watch {
    fn start() -> Watch {
        // resets VmHWM
        let _ = std::fs::write("/proc/self/clear_refs", "5");
        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let threads = std::sync::Arc::new(AtomicU64::new(0));
        let (s, t) = (stop.clone(), threads.clone());
        let sampler = std::thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                t.fetch_max(status_kb("Threads:").max(0) as u64, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(2));
            }
        });
        Watch {
            stop,
            threads,
            sampler,
            rss: status_kb("VmRSS:"),
            cpu: cpu_ms(),
            started: Instant::now(),
        }
    }

    fn end(self, row: &mut Map<String, J>) {
        let wall = self.started.elapsed().as_secs_f64() * 1e3;
        let cpu = cpu_ms() - self.cpu;
        self.threads
            .fetch_max(status_kb("Threads:").max(0) as u64, Ordering::Relaxed);
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.sampler.join();
        row.insert("wall_ms".into(), json!(wall));
        row.insert("cpu_ms".into(), json!(cpu));
        row.insert("rss_start_kb".into(), json!(self.rss));
        row.insert("rss_peak_kb".into(), json!(status_kb("VmHWM:")));
        row.insert(
            "threads_peak".into(),
            json!(self.threads.load(Ordering::Relaxed)),
        );
    }
}

fn percentiles(row: &mut Map<String, J>, name: &str, mut us: Vec<f64>, errors: u64) {
    us.sort_by(f64::total_cmp);
    let at = |p: usize| us.get((us.len().saturating_sub(1)) * p / 100).copied();
    row.insert(
        name.into(),
        json!({"n": us.len(), "p50_us": at(50), "p99_us": at(99), "max_us": at(100), "errors": errors}),
    );
}

/// Run `work` while one thread writes single rows and another reads them; the result of `work`, and the row.
fn under_load<T>(db: &Database, rows: i64, work: impl FnOnce() -> T) -> (T, Map<String, J>) {
    let stop = AtomicBool::new(false);
    let ready = std::sync::Barrier::new(3);
    let load = |every: Duration, seed: u64, write: bool| {
        let (stop, ready) = (&stop, &ready);
        move || {
            let (mut times, mut errors, mut state) = (Vec::new(), 0u64, seed);
            ready.wait();
            while !stop.load(Ordering::Relaxed) {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                let id = [Value::Integer(1 + ((state >> 33) % rows as u64) as i64)];
                let at = Instant::now();
                let ok = if write {
                    db.execute(
                        "UPDATE memory SET access_count = coalesce(access_count, 0) + 1 WHERE id = ?1",
                        &id,
                    )
                    .is_ok_and(|n| n == 1)
                } else {
                    db.query("SELECT content, importance FROM memory WHERE id = ?1", &id)
                        .is_ok_and(|r| r.iter().count() == 1)
                };
                times.push(at.elapsed().as_secs_f64() * 1e6);
                errors += u64::from(!ok);
                std::thread::sleep(every);
            }
            (times, errors)
        }
    };
    std::thread::scope(|s| {
        let writer = s.spawn(load(WRITE_EVERY, 1, true));
        let reader = s.spawn(load(READ_EVERY, 2, false));
        ready.wait();
        let watch = Watch::start();
        let out = work();
        let mut row = Map::new();
        watch.end(&mut row);
        stop.store(true, Ordering::Relaxed);
        for (name, thread) in [("write", writer), ("read", reader)] {
            let (times, errors) = thread.join().expect("load thread");
            percentiles(&mut row, name, times, errors);
        }
        (out, row)
    })
}

struct Out {
    tags: Map<String, J>,
}

impl Out {
    fn line(&self, phase: &str, mut row: Map<String, J>) {
        row.extend(self.tags.clone());
        row.insert("phase".into(), json!(phase));
        println!("{}", J::Object(row));
    }
}

fn copy_file(db: &str) -> Option<(u64, u64)> {
    std::fs::metadata(format!("{db}-duckdb"))
        .ok()
        .map(|m| (m.ino(), m.len()))
}

fn run(path: &str, rows: i64) {
    let env = |k: &str| std::env::var(k).ok();
    let mut tags = Map::new();
    for (key, var) in [
        ("arm", "BENCH_ARM"),
        ("cap", "BENCH_CAP"),
        ("round", "BENCH_ROUND"),
    ] {
        tags.insert(key.into(), json!(env(var).unwrap_or_default()));
    }
    tags.insert("rows".into(), json!(rows));
    let out = Out { tags };
    let idle = Duration::from_secs_f64(
        env("BENCH_IDLE_S").map_or(5.0, |v| v.parse().expect("BENCH_IDLE_S")),
    );
    let changes: Vec<i64> = env("BENCH_CHANGES")
        .unwrap_or_else(|| "1000,100000,1000000".into())
        .split(',')
        .map(|v| v.parse().expect("BENCH_CHANGES"))
        .collect();

    let db = Database::open(path).expect("open");
    let mut row = Map::new();
    for var in [
        "HUMEMDB_TEST_DUCKDB_THREADS",
        "HUMEMDB_TEST_DUCKDB_MEMORY_LIMIT",
        "HUMEMDB_TEST_DUCKDB_ASYNC_THREADS",
    ] {
        row.insert(var.into(), json!(env(var)));
    }
    row.insert("cgroup_memory_max".into(), json!(cgroup("memory.max")));
    row.insert("cgroup_cpu_max".into(), json!(cgroup("cpu.max")));
    row.insert(
        "parallelism".into(),
        json!(std::thread::available_parallelism().map_or(0, |n| n.get())),
    );
    row.insert("rss_kb".into(), json!(status_kb("VmRSS:")));
    row.insert("threads".into(), json!(status_kb("Threads:")));
    out.line("start", row);

    let ((), row) = under_load(&db, rows, || std::thread::sleep(idle));
    out.line("idle", row);

    let work = |name: &str, changed: i64| -> bool {
        let before = copy_file(path);
        let (result, mut row) = under_load(&db, rows, || db.work_on_copy());
        let after = copy_file(path);
        row.insert("ok".into(), json!(result.is_ok()));
        row.insert(
            "error".into(),
            json!(result.as_ref().err().map(|e| e.to_string())),
        );
        row.insert("changed".into(), json!(changed));
        // a rebuild renames a new file over the copy, a catch-up writes the old one
        let how = match (before, after) {
            (_, None) => "no copy",
            (Some(b), Some(a)) if b.0 == a.0 => "caught up",
            _ => "built",
        };
        row.insert("copy".into(), json!(how));
        row.insert("copy_bytes".into(), json!(after.map(|a| a.1)));
        out.line(name, row);
        result.is_ok()
    };

    let built = work("build", 0);
    if built {
        // what DuckDB says it runs with (the copy is current, so this builds nothing)
        let settings = db.analytical_internal(
            "SELECT current_setting('threads'), current_setting('memory_limit'), current_setting('async_threads')",
            &[],
        );
        let mut row = Map::new();
        row.insert(
            "duckdb".into(),
            json!(match settings {
                Ok(r) => format!("{:?}", r.to_values()),
                Err(e) => e.to_string(),
            }),
        );
        out.line("effective", row);
        for (i, n) in changes.iter().enumerate() {
            // bring the copy up to date first (the load of the last phase changed rows), untimed
            let drained = db.work_on_copy();
            let at = Instant::now();
            change(&db, rows, *n, i as i64 + 1);
            let mut row = Map::new();
            row.insert("changed".into(), json!(n));
            row.insert("apply_ms".into(), json!(at.elapsed().as_secs_f64() * 1e3));
            row.insert(
                "drain_error".into(),
                json!(drained.err().map(|e| e.to_string())),
            );
            out.line("change", row);
            work(&format!("catchup-{i}"), *n);
        }
    }

    // the rows that the load of the last catch-up changed, so that no query below pays for them
    if built {
        let drained = db.work_on_copy();
        let mut row = Map::new();
        row.insert("error".into(), json!(drained.err().map(|e| e.to_string())));
        out.line("drain", row);
    }

    for (name, sql) in QUERIES {
        let watch = Watch::start();
        let (mut ms, mut answer) = (Vec::new(), Map::new());
        // without a copy every forced read tries a whole build again: once is enough
        for _ in 0..if built { 4 } else { 1 } {
            let at = Instant::now();
            let routed = db.query_on(sql, &[], Engine::DuckDb);
            ms.push(at.elapsed().as_secs_f64() * 1e3);
            match routed {
                Ok(r) => {
                    answer.insert("engine".into(), json!(format!("{:?}", r.engine)));
                    answer.insert("reason".into(), json!(r.reason));
                    answer.insert("result_rows".into(), json!(r.rows.iter().count()));
                }
                Err(e) => {
                    answer.insert("error".into(), json!(e.to_string()));
                }
            }
        }
        watch.end(&mut answer);
        answer.insert("query".into(), json!(name));
        answer.insert("ms".into(), json!(ms));
        let at = Instant::now();
        let lite = db.query_on(sql, &[], Engine::Sqlite);
        answer.insert("sqlite_ms".into(), json!(at.elapsed().as_secs_f64() * 1e3));
        answer.insert(
            "sqlite_rows".into(),
            json!(lite.ok().map(|r| r.rows.iter().count())),
        );
        out.line("query", answer);
        // and what a caller of `query` gets: the fail-over when the copy cannot answer
        let at = Instant::now();
        let routed = db.query_routed(sql, &[]);
        let mut row = Map::new();
        row.insert("query".into(), json!(name));
        row.insert("wall_ms".into(), json!(at.elapsed().as_secs_f64() * 1e3));
        match routed {
            Ok(r) => {
                row.insert("engine".into(), json!(format!("{:?}", r.engine)));
                row.insert("reason".into(), json!(r.reason));
                row.insert("result_rows".into(), json!(r.rows.iter().count()));
            }
            Err(e) => {
                row.insert("error".into(), json!(e.to_string()));
            }
        }
        out.line("routed", row);
    }

    let mut row = Map::new();
    row.insert("cgroup_memory_peak".into(), json!(cgroup("memory.peak")));
    row.insert(
        "cgroup_memory_events".into(),
        json!(cgroup("memory.events")),
    );
    row.insert(
        "db_bytes".into(),
        json!(std::fs::metadata(path).map(|m| m.len()).ok()),
    );
    row.insert("copy_bytes".into(), json!(copy_file(path).map(|c| c.1)));
    out.line("done", row);
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let rows = || args[2].parse().expect("rows");
    match args.first().map(String::as_str) {
        Some("gen") if args.len() == 3 => generate(&args[1], rows()),
        Some("run") if args.len() == 3 => run(&args[1], rows()),
        _ => {
            eprintln!("usage: duckdb-settings gen|run <db> <rows>");
            std::process::exit(2);
        }
    }
}
