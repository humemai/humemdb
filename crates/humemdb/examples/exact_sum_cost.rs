//! The cost of the exact `sum` and `avg` of a REAL column, and the exact `avg` of an INTEGER column, against
//! DuckDB's own (humemai/humemdb#678), inside the DuckDB that HumemDB bundles, where the functions live.
//! Prints JSON lines. The data is deterministic.
//!
//! `cargo run --release -p humemdb --example exact_sum_cost --features analytics -- [rows]` (rows by default
//! 10,000,000; a smoke run uses 20,000). Not for a laptop: a timed run is queued on a host (bench/exact-sum-cost).

use std::time::Instant;

use humemdb::BenchDuck;
use serde_json::json;

const REPEATS: usize = 7;

fn emit(v: serde_json::Value) {
    println!("{v}");
}

fn run(con: &BenchDuck, sql: &str) -> Result<usize, String> {
    let mut st = con.prepare(sql).map_err(|e| e.to_string())?;
    let mut rows = st.query([]).map_err(|e| e.to_string())?;
    let mut n = 0;
    while rows.next().map_err(|e| e.to_string())?.is_some() {
        n += 1;
    }
    Ok(n)
}

fn main() {
    let rows: u64 = std::env::args()
        .nth(1)
        .map_or(10_000_000, |a| a.parse().expect("rows"));
    let check_rows = rows.min(1_000_000);
    let con = BenchDuck::open(None, false, None).expect("open DuckDB");
    emit(
        json!({"kind": "versions", "duckdb": con.query_row("SELECT version()", [], |r| r.get::<_, String>(0)).unwrap(),
        "sqlite": rusqlite::version(), "rows": rows}),
    );
    // REAL values of two decimals from -500,000 to 500,000, INTEGER values from -5e8 to 5e8 (their partial sums
    // fit in 64 bits), 1% NULL, 1,000 groups
    con.execute_batch(&format!(
        "CREATE TABLE t AS SELECT i AS id, i % 1000 AS g, \
         CASE WHEN hash(i) % 100 = 0 THEN NULL ELSE (hash(i) % 100000001)::DOUBLE / 100.0 - 500000.0 END AS x, \
         CASE WHEN hash(i + 7) % 100 = 0 THEN NULL ELSE (hash(i + 7) % 1000000001)::BIGINT - 500000000 END AS k \
         FROM range({rows}) r(i)"
    ))
    .expect("data");

    // the exact functions give SQLite's bits (or raise) on the first rows
    let lite = rusqlite::Connection::open_in_memory().unwrap();
    lite.execute_batch("CREATE TABLE t (id INTEGER, x REAL, k INTEGER)")
        .unwrap();
    {
        let mut ins = lite.prepare("INSERT INTO t VALUES (?, ?, ?)").unwrap();
        let mut st = con
            .prepare(&format!(
                "SELECT id, x, k FROM t WHERE id < {check_rows} ORDER BY id"
            ))
            .unwrap();
        let mut r = st.query([]).unwrap();
        lite.execute_batch("BEGIN").unwrap();
        while let Some(row) = r.next().unwrap() {
            ins.execute(rusqlite::params![
                row.get::<_, i64>(0).unwrap(),
                row.get::<_, Option<f64>>(1).unwrap(),
                row.get::<_, Option<i64>>(2).unwrap()
            ])
            .unwrap();
        }
        lite.execute_batch("COMMIT").unwrap();
    }
    let want: (f64, f64, f64) = lite
        .query_row("SELECT sum(x), avg(x), avg(k) FROM t", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    let bits = |sql: &str| -> serde_json::Value {
        match con.query_row(&format!("{sql} FROM t WHERE id < {check_rows}"), [], |r| {
            r.get::<_, f64>(0)
        }) {
            Ok(v) => json!(v.to_bits()),
            Err(e) => json!(format!("raised: {e}")),
        }
    };
    let same = |sql: &str, w: f64| bits(sql) == json!(w.to_bits());
    emit(json!({"kind": "check", "rows": check_rows,
        "sum_exact_same_bits": same("SELECT humemdb_sum_real(x)", want.0),
        "avg_exact_same_bits": same("SELECT humemdb_avg_real(x)", want.1),
        "avg_int_exact_same_bits": same("SELECT humemdb_avg_int(k)", want.2),
        "sum_plain_same_bits": same("SELECT sum(x)", want.0),
        "sum_fsum_same_bits": same("SELECT fsum(x)", want.0),
        "avg_plain_same_bits": same("SELECT avg(x)", want.1),
        "avg_fsum_same_bits": same("SELECT fsum(x) / count(x)", want.1)}));

    let forms: [(&str, &str, &str); 9] = [
        ("real_sum", "sum", "sum(x)"),
        ("real_sum", "fsum", "fsum(x)"),
        ("real_sum", "exact", "humemdb_sum_real(x)"),
        ("real_avg", "avg", "avg(x)"),
        ("real_avg", "fsum", "fsum(x) / count(x)"),
        ("real_avg", "exact", "humemdb_avg_real(x)"),
        ("int_avg", "avg", "avg(k)"),
        (
            "int_avg",
            "case_guard",
            "(CASE WHEN (count(k) = 0 OR CAST(count(k) AS HUGEINT) * greatest(CAST(max(k) AS HUGEINT), -CAST(min(k) AS HUGEINT)) <= 9223372036854775807) THEN CAST(CAST(sum(k) AS BIGINT) AS DOUBLE) / count(k) ELSE error('no') END)",
        ),
        ("int_avg", "exact", "humemdb_avg_int(k)"),
    ];
    for threads in [1, 4] {
        con.execute_batch(&format!("SET threads = {threads}"))
            .unwrap();
        for (shape, sql) in [
            ("whole", "SELECT {f} FROM t"),
            ("grouped", "SELECT g, {f} FROM t GROUP BY g"),
        ] {
            for (what, name, form) in forms {
                let q = sql.replace("{f}", form);
                let first = run(&con, &q);
                let mut ns = Vec::new();
                for _ in 0..REPEATS {
                    let t0 = Instant::now();
                    let _ = run(&con, &q);
                    ns.push(t0.elapsed().as_nanos() as u64);
                }
                let mut sorted = ns.clone();
                sorted.sort_unstable();
                emit(
                    json!({"kind": "time", "threads": threads, "shape": shape, "what": what, "form": name,
                    "median_ns": sorted[REPEATS / 2], "min_ns": sorted[0], "ns": ns,
                    "raised": first.err()}),
                );
            }
        }
    }
    emit(json!({"kind": "done"}));
}
