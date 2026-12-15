//! Calibration study of `Database::query`'s automatic choice of engine (humemdb#616).
//!
//! One process measures one fixture file (`make_fixture.py` of `bench/duckdb-rebuild`) and writes one
//! JSON object per line: the cost terms of the W2 rule each with its own constant (`kind: "const"`),
//! the raw points the catch-up line is fitted from (`kind: "catchup"`: `summarize.py` derives
//! `catchup_fixed` and `catchup_per_change`, the binary writes no constant for them), and one `cell` per statement and number of pending changes with
//! SQLite's time, the copy's time (catch-up included), the time of `query_routed`, and the engine the
//! rule picked. `summarize.py` turns the lines into the tables (how often the rule picks the faster
//! engine, regret against always-SQLite, always-DuckDB and the oracle).
//!
//! Usage: route-calibration <fixture.db> <tpch|memories> <label> <out.jsonl> <reps> <pending,pending,...> <duckdb-threads>
//!
//! The fixture is changed (a `route_scratch` table, writes): pass a disposable copy, never the only
//! file (`run.sh` and `smoke.sh` copy it first). DuckDB's thread
//! count is set with its own `SET threads` on the copy's connection (no core pinning); the value read
//! back with `current_setting('threads')` is written into every line.

use humemdb::{Database, Engine, Value};
use std::time::Instant;

type R<T> = Result<T, Box<dyn std::error::Error>>;

struct Stmt {
    class: &'static str,
    name: &'static str,
    sql: String,
    params: Vec<Value>,
}

fn st(class: &'static str, name: &'static str, sql: &str, params: Vec<Value>) -> Stmt {
    Stmt {
        class,
        name,
        sql: sql.into(),
        params,
    }
}

fn int(db: &Database, sql: &str) -> R<i64> {
    match db.query_on(sql, &[], Engine::Sqlite)?.rows.to_values()[0][0] {
        Value::Integer(n) => Ok(n),
        ref v => Err(format!("{sql}: {v:?}").into()),
    }
}

fn statements(db: &Database, kind: &str) -> R<Vec<Stmt>> {
    let i = Value::Integer;
    Ok(match kind {
        "tpch" => {
            let orders = int(db, "SELECT count(*) FROM orders")?;
            let mid = int(
                db,
                &format!(
                    "SELECT o_orderkey FROM orders LIMIT 1 OFFSET {}",
                    orders / 2
                ),
            )?;
            let top = int(db, "SELECT max(o_orderkey) FROM orders")?;
            let cust = int(db, "SELECT max(c_custkey) FROM customer")?;
            vec![
                st(
                    "point",
                    "orders-by-key",
                    "SELECT o_totalprice FROM orders WHERE o_orderkey = ?",
                    vec![i(mid)],
                ),
                st(
                    "point",
                    "lineitems-of-order",
                    "SELECT l_quantity, l_extendedprice FROM lineitem WHERE l_orderkey = ?",
                    vec![i(mid)],
                ),
                st(
                    "point",
                    "customer-by-key",
                    "SELECT c_name FROM customer WHERE c_custkey = ?",
                    vec![i(cust / 2)],
                ),
                st(
                    "range-small",
                    "orders-1k-keys",
                    "SELECT count(*), sum(o_totalprice) FROM orders WHERE o_orderkey BETWEEN ? AND ?",
                    vec![i(mid), i(mid + 1000)],
                ),
                st(
                    "range-large",
                    "orders-quarter",
                    "SELECT count(*), sum(o_totalprice) FROM orders WHERE o_orderkey < ?",
                    vec![i(top / 4)],
                ),
                st(
                    "range-large",
                    "lineitem-quarter",
                    "SELECT count(*), sum(l_extendedprice) FROM lineitem WHERE l_orderkey < ?",
                    vec![i(top / 4)],
                ),
                st(
                    "agg-small",
                    "region-count",
                    "SELECT count(*) FROM region",
                    vec![],
                ),
                st(
                    "agg-small",
                    "nation-by-region",
                    "SELECT n_regionkey, count(*) FROM nation GROUP BY n_regionkey ORDER BY 1",
                    vec![],
                ),
                st(
                    "agg-small",
                    "customer-mean",
                    "SELECT count(*), avg(c_acctbal) FROM customer",
                    vec![],
                ),
                st(
                    "agg-large",
                    "lineitem-count",
                    "SELECT count(*) FROM lineitem",
                    vec![],
                ),
                st(
                    "agg-large",
                    "q1-like",
                    "SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice), avg(l_discount), count(*) FROM lineitem WHERE l_shipdate <= '1998-09-02' GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus",
                    vec![],
                ),
                st(
                    "agg-large",
                    "q6-like",
                    "SELECT count(*), sum(l_extendedprice) FROM lineitem WHERE l_quantity < 24",
                    vec![],
                ),
                st(
                    "join",
                    "orders-lineitem",
                    "SELECT o_orderpriority, count(*) FROM orders o JOIN lineitem l ON l.l_orderkey = o.o_orderkey WHERE l.l_quantity > 45 GROUP BY o_orderpriority ORDER BY 1",
                    vec![],
                ),
            ]
        }
        "memories" => {
            let n = int(db, "SELECT count(*) FROM memories")?;
            let sess = int(
                db,
                &format!("SELECT session_id FROM memories WHERE id = {}", n / 2),
            )?;
            let ts = int(db, &format!("SELECT ts FROM memories WHERE id = {}", n / 2))?;
            vec![
                st(
                    "point",
                    "memory-by-id",
                    "SELECT kind, importance FROM memories WHERE id = ?",
                    vec![i(n / 2)],
                ),
                st(
                    "point",
                    "session-count",
                    "SELECT count(*) FROM memories WHERE session_id = ?",
                    vec![i(sess)],
                ),
                st(
                    "range-small",
                    "session-window",
                    "SELECT count(*), avg(importance) FROM memories WHERE session_id = ? AND ts BETWEEN ? AND ?",
                    vec![i(sess), i(ts - 1_000_000), i(ts + 1_000_000)],
                ),
                st(
                    "range-large",
                    "newest-quarter",
                    "SELECT count(*), avg(importance) FROM memories WHERE id > ?",
                    vec![i(n - n / 4)],
                ),
                st(
                    "agg-large",
                    "mem-count",
                    "SELECT count(*) FROM memories",
                    vec![],
                ),
                st(
                    "agg-large",
                    "mem-agent-kind",
                    "SELECT agent_id, kind, count(*), avg(importance) FROM memories GROUP BY agent_id, kind ORDER BY agent_id, kind",
                    vec![],
                ),
                st(
                    "agg-large",
                    "mem-important",
                    "SELECT agent_id, count(*) FROM memories WHERE id > ? GROUP BY agent_id ORDER BY 1",
                    vec![i(n / 2)],
                ),
            ]
        }
        other => return Err(format!("kind must be tpch or memories, got {other}").into()),
    })
}

fn ns(f: impl FnOnce() -> R<usize>) -> R<(f64, usize)> {
    let t = Instant::now();
    let rows = f()?;
    Ok((t.elapsed().as_nanos() as f64, rows))
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

/// `k` more changes in the log, in one transaction (the triggers log one entry per row).
fn write(db: &Database, k: i64) -> R<()> {
    if k > 0 {
        db.execute(
            &format!("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {k}) INSERT INTO route_scratch (v) SELECT x FROM c"),
            &[],
        )?;
    }
    Ok(())
}

struct Out {
    file: std::fs::File,
    label: String,
    threads: String,
}

impl Out {
    fn line(&mut self, kind: &str, fields: &str) -> R<()> {
        use std::io::Write;
        writeln!(
            self.file,
            "{{\"kind\":\"{kind}\",\"fixture\":\"{}\",\"duckdb_threads\":{},{fields}}}",
            self.label, self.threads
        )?;
        Ok(())
    }
    fn constant(&mut self, term: &str, value: f64, unit: &str, how: &str) -> R<()> {
        self.line(
            "const",
            &format!(
                "\"term\":\"{term}\",\"value\":{value:.3},\"unit\":\"{unit}\",\"how\":\"{how}\""
            ),
        )
    }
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

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() != 8 {
        return Err("usage: route-calibration <fixture.db> <tpch|memories> <label> <out.jsonl> <reps> <pending,...> <duckdb-threads>".into());
    }
    let (path, kind, label, reps) = (&a[1], a[2].as_str(), a[3].clone(), a[5].parse::<usize>()?);
    let levels: Vec<i64> = a[6].split(',').map(str::parse).collect::<Result<_, _>>()?;
    let db = Database::open(path)?;
    db.execute(
        "CREATE TABLE IF NOT EXISTS route_scratch (id INTEGER PRIMARY KEY, v INTEGER)",
        &[],
    )?;
    let stmts = statements(&db, kind)?;
    let table = if kind == "tpch" {
        "lineitem"
    } else {
        "memories"
    };
    let rows = int(&db, &format!("SELECT count(*) FROM {table}"))? as f64;
    let pk = stmts[0].clone_sql();

    // the writes without the triggers: the copy has never been asked for
    let write_one = |db: &Database, n: usize| -> R<f64> {
        let mut t = Vec::new();
        for _ in 0..n {
            t.push(
                ns(|| {
                    db.execute("INSERT INTO route_scratch (v) VALUES (1)", &[])?;
                    Ok(0)
                })?
                .0,
            );
        }
        Ok(median(t))
    };
    let plain = write_one(&db, 200)?;
    // first question: builds the copy (not timed as a term; the cold rebuild is bench/duckdb-rebuild's)
    let built = db.query_on(&stmts[0].sql, &stmts[0].params, Engine::DuckDb)?;
    // DuckDB's own setting, on the copy's connection; the value read back is what every line records
    let want: u32 = a[7].parse()?;
    db.analytical_internal(&format!("SET threads = {want}"), &[])?;
    let threads = match db
        .analytical_internal("SELECT current_setting('threads')", &[])?
        .to_values()[0][0]
        .clone()
    {
        Value::Integer(n) => n.to_string(),
        v => format!("\"{v:?}\""),
    };
    let mut out = Out {
        file: std::fs::File::create(&a[4])?,
        label,
        threads,
    };
    out.line(
        "note",
        &format!("\"copy_engine_first_call\":\"{:?}\"", built.engine),
    )?;
    let (sql_size, duck_size) = (
        std::fs::metadata(path)?.len() as f64,
        std::fs::metadata(format!("{path}-duckdb"))
            .map(|m| m.len())
            .unwrap_or(0) as f64,
    );

    // trigger cost per write, disk, memory: fixed costs of turning the feature on (W2 budget), not terms of the rule
    let with = write_one(&db, 200)?;
    out.constant(
        "write_without_triggers",
        plain,
        "ns per one-row transaction",
        "median of 200 before the copy exists",
    )?;
    out.constant(
        "write_with_triggers",
        with,
        "ns per one-row transaction",
        "median of 200 after the copy exists",
    )?;
    out.constant(
        "copy_disk_share",
        duck_size / sql_size,
        "ratio of file sizes",
        "DuckDB file over SQLite file",
    )?;

    // terms of the rule, each measured alone, copy fresh
    let sq = |db: &Database, s: &Stmt| {
        ns(|| Ok(db.query_on(&s.sql, &s.params, Engine::Sqlite)?.rows.len()))
    };
    let du = |db: &Database, s: &Stmt| {
        ns(|| Ok(db.query_on(&s.sql, &s.params, Engine::DuckDb)?.rows.len()))
    };
    // a measurement that is DuckDB's time: a statement that fell back to SQLite is an error, never a number
    let duck_only = |db: &Database, s: &Stmt| {
        ns(|| {
            let r = db.query_on(&s.sql, &s.params, Engine::DuckDb)?;
            if r.engine != Engine::DuckDb {
                return Err(format!("`{}` ran on SQLite, not DuckDB: {}", s.name, r.reason).into());
            }
            Ok(r.rows.len())
        })
    };
    let med = |f: &dyn Fn() -> R<(f64, usize)>| -> R<f64> {
        let mut v = Vec::new();
        for _ in 0..reps.max(1) {
            v.push(f()?.0);
        }
        Ok(median(v))
    };
    let by_name = |n: &str| stmts.iter().find(|s| s.name == n).expect("statement");
    let (point, scan, covered, tiny) = if kind == "tpch" {
        (
            by_name("orders-by-key"),
            by_name("q6-like"),
            by_name("lineitem-count"),
            Some(by_name("region-count")),
        )
    } else {
        (
            by_name("memory-by-id"),
            // a full-table aggregate: a range on the key would touch only part of the rows, and the
            // constant divides by all of them
            by_name("mem-agent-kind"),
            by_name("mem-count"),
            None,
        )
    };
    // the write measurement above left changes pending: take them in, untimed and engine-checked, so
    // that no constant below contains a catch-up (the catch-up has its own measurement)
    duck_only(&db, tiny.unwrap_or(point))?;
    out.constant(
        "sqlite_fixed",
        med(&|| sq(&db, point))?,
        "ns",
        "a primary-key lookup, one row",
    )?;
    out.constant(
        "sqlite_per_row",
        med(&|| sq(&db, scan))? / rows,
        "ns per row",
        "an aggregate that scans the whole big table",
    )?;
    out.constant(
        "sqlite_per_covered_row",
        med(&|| sq(&db, covered))? / rows,
        "ns per row",
        "count(*) inside a covering index",
    )?;
    let duck_fixed = match tiny {
        Some(s) => med(&|| duck_only(&db, s))?,
        None => f64::NAN,
    };
    if duck_fixed.is_finite() {
        out.constant(
            "duckdb_fixed",
            duck_fixed,
            "ns",
            "count(*) of the 5-row table, copy fresh: prepare, connection, null order, rows back",
        )?;
    }
    let big = med(&|| duck_only(&db, scan))?;
    let fixed_for_rows = if duck_fixed.is_finite() {
        duck_fixed
    } else {
        med(&|| duck_only(&db, point))?
    };
    out.constant(
        "duckdb_per_row",
        (big - fixed_for_rows).max(0.0) / rows,
        "ns per row",
        "the same aggregate on the copy, fixed cost taken off",
    )?;

    // catch-up: k pending changes, then the smallest statement on the copy; a line through the points is the fit
    let probe = tiny.unwrap_or(point);
    for k in [1, 10, 100, 1_000, 10_000, 100_000] {
        let mut t = Vec::new();
        for _ in 0..reps.clamp(1, 3) {
            write(&db, k)?;
            t.push(duck_only(&db, probe)?.0);
        }
        out.line(
            "catchup",
            &format!("\"changes\":{k},\"ns\":{:.0}", median(t)),
        )?;
    }
    // the router's own time on a statement that stays on SQLite (a lookup), beside always-SQLite
    let (mut warm_s, mut warm_r, mut cold_r, mut cold_s) = (vec![], vec![], vec![], vec![]);
    for i in 0..300 {
        warm_s.push(ns(|| Ok(db.query_on(&pk.0, &pk.1, Engine::Sqlite)?.rows.len()))?.0);
        warm_r.push(ns(|| Ok(db.query_routed(&pk.0, &pk.1)?.rows.len()))?.0);
        // a new text each time: the plan cache of the router cannot help
        let fresh = format!("{} AND {i} = {i}", pk.0);
        cold_s.push(ns(|| Ok(db.query_on(&fresh, &pk.1, Engine::Sqlite)?.rows.len()))?.0);
        cold_r.push(ns(|| Ok(db.query_routed(&fresh, &pk.1)?.rows.len()))?.0);
    }
    let routed = db.query_routed(&pk.0, &pk.1)?;
    out.line(
        "note",
        &format!("\"lookup_engine\":\"{:?}\"", routed.engine),
    )?;
    out.constant(
        "router_overhead_warm",
        median(warm_r) - median(warm_s),
        "ns per read that stays on SQLite",
        "query_routed minus query_on(Sqlite), the same lookup, plan cached",
    )?;
    out.constant(
        "router_overhead_cold",
        median(cold_r) - median(cold_s),
        "ns per read that stays on SQLite",
        "a new statement text each time",
    )?;

    // cells: the rule against both engines, with k changes pending at the start of each arm
    for s in &stmts {
        for &k in &levels {
            let eligible = db.query_on(&s.sql, &s.params, Engine::DuckDb)?.engine == Engine::DuckDb;
            // one policy for the three arms: `reps` samples, the smallest of them, and before every
            // sample a fresh copy with exactly k changes pending (an earlier sample cannot have taken them)
            let arm = |f: &dyn Fn() -> R<(f64, Engine)>| -> R<(f64, Engine)> {
                let (mut best, mut engine) = (f64::INFINITY, None);
                for _ in 0..reps.max(1) {
                    // preparation must really sync the copy: a fallback would leave k pending and
                    // write(k) would then make 2k
                    duck_only(&db, probe)?;
                    write(&db, k)?;
                    let (t, e) = f()?;
                    if t < best {
                        (best, engine) = (t, Some(e));
                    }
                }
                Ok((best, engine.expect("at least one sample")))
            };
            // SQLite does not catch up, DuckDB catches up first, the rule does what it decides
            let (t_sqlite, _) = arm(&|| {
                let (t, _) = sq(&db, s)?;
                Ok((t, Engine::Sqlite))
            })?;
            let (t_duck, _) = arm(&|| {
                let (t, _) = du(&db, s)?;
                Ok((t, Engine::DuckDb))
            })?;
            let (t_rule, rule_engine) = arm(&|| {
                let t = Instant::now();
                let r = db.query_routed(&s.sql, &s.params)?;
                Ok((t.elapsed().as_nanos() as f64, r.engine))
            })?;
            out.line("cell", &format!(
                "\"class\":\"{}\",\"statement\":\"{}\",\"pending\":{k},\"sqlite_ns\":{t_sqlite:.0},\"duckdb_ns\":{t_duck:.0},\"rule_ns\":{t_rule:.0},\"rule_engine\":\"{:?}\",\"duckdb_eligible\":{eligible}",
                s.class, s.name, rule_engine
            ))?;
        }
    }
    out.line(
        "memory",
        &format!(
            "\"peak_rss_kib\":{},\"sqlite_bytes\":{sql_size:.0},\"duckdb_bytes\":{duck_size:.0}",
            peak_kib()
        ),
    )?;
    // scored rows: a run with no cell is not a result
    let cells = stmts.len() * levels.len();
    out.line("done", &format!("\"cells\":{cells}"))?;
    Ok(())
}

impl Stmt {
    fn clone_sql(&self) -> (String, Vec<Value>) {
        (self.sql.clone(), self.params.clone())
    }
}
