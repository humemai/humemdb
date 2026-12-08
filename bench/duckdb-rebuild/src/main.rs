//! Cold rebuild of a DuckDB analytical copy from a SQLite file (humemdb#22).
//!
//! Reads every table of a SQLite file through humemdb's own connection (`Database::query`, a page of
//! rows at a time by rowid), appends the rows to a fresh DuckDB file, then asks the first analytical
//! question of the case and stops the clock at its answer. One process is one measurement, so the
//! peak resident memory of the process (`VmHWM`) belongs to one rebuild.
//!
//! Usage: duckdb-rebuild <sqlite-file> <fresh-duckdb-file> <memories|tpch> <result.json> [threads]
//!
//! Phases (milliseconds): `open` (humemdb opens the SQLite file), `schema` (list the tables and create
//! them in DuckDB), `copy:<table>` (read, convert, append, flush), `answer` (the first analytical
//! query, fetched), then after the clock has stopped `checkpoint` (the DuckDB file written to disk).
//! `to_answer_ms` is the sum of the first four kinds of phase, measured as one interval.

use duckdb::types::Value as DValue;
use duckdb::{Config, Connection, appender_params_from_iter};
use humemdb::{CellRef, Database, Value};
use std::fmt::Write as _;
use std::path::Path;
use std::time::Instant;

type R<T> = Result<T, Box<dyn std::error::Error>>;

const PAGE: i64 = 50_000;

/// The first analytical question of each case: the aggregate of the W2 workload (analytics-path.md)
/// and TPC-H Q1.
fn question(case: &str) -> R<&'static str> {
    Ok(match case {
        "memories" => {
            "SELECT agent_id, kind, count(*) AS n, avg(importance) AS mean_importance \
             FROM memories GROUP BY agent_id, kind ORDER BY agent_id, kind"
        }
        "tpch" => {
            "SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice), \
             sum(l_extendedprice * (1 - l_discount)), sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)), \
             avg(l_quantity), avg(l_extendedprice), avg(l_discount), count(*) \
             FROM lineitem WHERE l_shipdate <= DATE '1998-09-02' \
             GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus"
        }
        _ => return Err(format!("case must be memories or tpch, got {case}").into()),
    })
}

/// The peak resident set of this process so far, in KiB (`VmHWM` of /proc/self/status).
fn peak_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmHWM:"))
                .and_then(|v| v.split_whitespace().next().map(str::to_owned))
        })
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn size(path: &str) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn duck_type(declared: &str) -> &'static str {
    let d = declared.to_ascii_uppercase();
    if d.contains("INT") {
        "BIGINT"
    } else if d.contains("REAL") || d.contains("FLOA") || d.contains("DOUB") {
        "DOUBLE"
    } else if d == "DATE" {
        "DATE"
    } else {
        "VARCHAR"
    }
}

fn convert(c: CellRef<'_>) -> DValue {
    match c {
        CellRef::Null => DValue::Null,
        CellRef::Integer(i) => DValue::BigInt(i),
        CellRef::Real(f) => DValue::Double(f),
        CellRef::Text(s) | CellRef::Date(s) | CellRef::DateTime(s) => DValue::Text(s.to_owned()),
        CellRef::Boolean(b) => DValue::Boolean(b),
        other => DValue::Text(format!("{other:?}")),
    }
}

fn main() -> R<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 5 {
        return Err("usage: duckdb-rebuild <sqlite-file> <fresh-duckdb-file> <memories|tpch> <result.json> [threads]".into());
    }
    let (src, dst, case, out) = (&a[1], &a[2], a[3].as_str(), &a[4]);
    let threads: usize = match a.get(5) {
        Some(t) => t.parse()?,
        None => std::thread::available_parallelism()?.get(),
    };
    let sql_answer = question(case)?;
    for f in [dst.to_string(), format!("{dst}.wal")] {
        if Path::new(&f).exists() {
            return Err(format!("{f} exists: a cold rebuild starts from nothing").into());
        }
    }
    let baseline_kib = peak_kib();
    let mut phases: Vec<(String, f64, u64)> = Vec::new();
    let mut tables: Vec<(String, u64)> = Vec::new();
    let t_start = Instant::now();
    let mut lap = Instant::now();
    let mark = |name: &str, lap: &mut Instant, phases: &mut Vec<(String, f64, u64)>| {
        phases.push((
            name.to_owned(),
            lap.elapsed().as_secs_f64() * 1e3,
            peak_kib(),
        ));
        *lap = Instant::now();
    };

    let db = Database::open(src)?;
    mark("open", &mut lap, &mut phases);

    let duck =
        Connection::open_with_flags(dst, Config::default().threads(i64::try_from(threads)?)?)?;
    let names: Vec<String> = db
        .query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name",
            &[],
        )?
        .iter()
        .map(|r| match r.get(0) {
            CellRef::Text(s) => s.to_owned(),
            _ => String::new(),
        })
        .collect();
    let mut columns: Vec<Vec<String>> = Vec::new();
    for t in &names {
        let info = db.query(&format!("PRAGMA table_info(\"{t}\")"), &[])?;
        let mut defs = Vec::new();
        let mut cols = Vec::new();
        for r in &info {
            let (CellRef::Text(n), CellRef::Text(ty)) = (r.get(1), r.get(2)) else {
                return Err(format!("table_info of {t} has an unexpected shape").into());
            };
            defs.push(format!("\"{n}\" {}", duck_type(ty)));
            cols.push(format!("\"{n}\""));
        }
        duck.execute_batch(&format!("CREATE TABLE \"{t}\" ({})", defs.join(", ")))?;
        columns.push(cols);
    }
    mark("schema", &mut lap, &mut phases);

    for (t, cols) in names.iter().zip(&columns) {
        let select = format!(
            "SELECT rowid, {} FROM \"{t}\" WHERE rowid > ? ORDER BY rowid LIMIT {PAGE}",
            cols.join(", ")
        );
        let mut app = duck.appender(t)?;
        let (mut last, mut n) = (i64::MIN, 0u64);
        loop {
            let rows = db.query(&select, &[Value::Integer(last)])?;
            if rows.is_empty() {
                break;
            }
            for r in &rows {
                let CellRef::Integer(id) = r.get(0) else {
                    return Err("rowid is not an integer".into());
                };
                last = id;
                app.append_row(appender_params_from_iter(r.iter().skip(1).map(convert)))?;
            }
            n += rows.len() as u64;
        }
        app.flush()?;
        drop(app);
        tables.push((t.clone(), n));
        mark(&format!("copy:{t}"), &mut lap, &mut phases);
    }

    let mut answer = String::new();
    let mut answer_rows = 0u64;
    {
        let mut st = duck.prepare(sql_answer)?;
        let mut rs = st.query([])?;
        while let Some(row) = rs.next()? {
            answer_rows += 1;
            if answer_rows <= 3 {
                let _ = write!(answer, "{:?};", row.get::<_, DValue>(0)?);
            }
        }
    }
    mark("answer", &mut lap, &mut phases);
    let to_answer_ms = t_start.elapsed().as_secs_f64() * 1e3;

    // After the clock: the same question again (warm), then the file written to disk.
    let t = Instant::now();
    {
        let mut st = duck.prepare(sql_answer)?;
        let mut rs = st.query([])?;
        while rs.next()?.is_some() {}
    }
    let second_ms = t.elapsed().as_secs_f64() * 1e3;
    // The copy is whole: every table has as many rows in DuckDB as in SQLite, and as were appended.
    for (t, n) in &tables {
        let in_duck: i64 =
            duck.query_row(&format!("SELECT count(*) FROM \"{t}\""), [], |r| r.get(0))?;
        let CellRef::Integer(in_sqlite) = db
            .query(&format!("SELECT count(*) FROM \"{t}\""), &[])?
            .row(0)
            .get(0)
        else {
            return Err("count(*) is not an integer".into());
        };
        if in_duck != in_sqlite || in_duck as u64 != *n {
            return Err(
                format!("{t}: appended {n}, DuckDB has {in_duck}, SQLite has {in_sqlite}").into(),
            );
        }
    }
    let version: String = duck.query_row("SELECT version()", [], |r| r.get(0))?;
    let mem_limit: String =
        duck.query_row("SELECT current_setting('memory_limit')", [], |r| r.get(0))?;
    let before = (size(dst), size(&format!("{dst}.wal")));
    let t = Instant::now();
    duck.execute_batch("CHECKPOINT")?;
    let checkpoint_ms = t.elapsed().as_secs_f64() * 1e3;
    let after = (size(dst), size(&format!("{dst}.wal")));
    drop(duck);
    let src_bytes = size(src);

    let mut j = String::new();
    // The share of the SQLite file that was in the page cache at the start, from the caller (null if not given).
    let cold = std::env::var("REBUILD_COLD_PCT")
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .map_or("null".to_owned(), |v| format!("{v}"));
    let _ = write!(
        j,
        "{{\"case\":\"{case}\",\"duckdb\":\"{version}\",\"threads\":{threads},\"memory_limit\":\"{mem_limit}\",\
         \"cold_resident_pages_pct\":{cold},\"to_answer_ms\":{to_answer_ms:.1},\"second_answer_ms\":{second_ms:.2},\"checkpoint_ms\":{checkpoint_ms:.1},\
         \"answer_rows\":{answer_rows},\"answer_head\":\"{}\",\
         \"peak_rss_kib\":{},\"rss_kib_at_start\":{baseline_kib},\
         \"sqlite_bytes\":{src_bytes},\"duckdb_bytes_before_checkpoint\":{},\"duckdb_wal_bytes_before_checkpoint\":{},\
         \"duckdb_bytes\":{},\"duckdb_wal_bytes\":{},\"tables\":{{",
        answer.replace('"', "'"),
        peak_kib(),
        before.0,
        before.1,
        after.0,
        after.1
    );
    for (i, (t, n)) in tables.iter().enumerate() {
        let _ = write!(j, "{}\"{t}\":{n}", if i > 0 { "," } else { "" });
    }
    j.push_str("},\"phases\":[");
    for (i, (n, ms, kib)) in phases.iter().enumerate() {
        let _ = write!(
            j,
            "{}{{\"phase\":\"{n}\",\"ms\":{ms:.1},\"peak_rss_kib\":{kib}}}",
            if i > 0 { "," } else { "" }
        );
    }
    j.push_str("]}\n");
    std::fs::write(out, j)?;
    Ok(())
}
