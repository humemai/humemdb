//! Smoke of the analytical copy (#22, feature `analytics`): a few TPC-H-style aggregates over
//! synthetic data, through `Database::analytical_internal` and through DuckDB alone on the same rows,
//! with the ratio of their times printed. It runs in CI on a shared runner and in a dev build, so
//! the numbers are a check that the path works and costs about what DuckDB costs, not a figure: no
//! threshold, nothing is recorded from it.
//!
//! `cargo run -p humemdb --example analytics_smoke --features analytics -- [rows]`  (rows: 4 or more, 200000 by default)

use duckdb::{Connection as Duck, appender_params_from_iter, types::Value as D};
use humemdb::{Database, Value};
use std::time::Instant;

const QUERIES: [(&str, &str); 3] = [
    (
        "q1 pricing summary",
        "SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice), \
         sum(l_extendedprice * (1 - l_discount)), avg(l_discount), count(*) \
         FROM lineitem WHERE l_shipdate <= DATE '1998-09-02' \
         GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus",
    ),
    (
        "q6 forecast revenue",
        "SELECT sum(l_extendedprice * l_discount) FROM lineitem \
         WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' \
         AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24",
    ),
    (
        "q4-like order priorities",
        "SELECT o_priority, count(*), sum(l_extendedprice) FROM orders \
         JOIN lineitem ON l_orderkey = o_orderkey GROUP BY o_priority ORDER BY o_priority",
    ),
];

struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

type Lineitem = (i64, f64, f64, f64, &'static str, &'static str, String);

fn lineitems(rows: usize, orders: usize) -> Vec<Lineitem> {
    let mut g = Lcg(42);
    (0..rows)
        .map(|_| {
            let day = 8_035 + g.next(2_500); // 1992-01 to 1998-11
            (
                1 + g.next(orders as u64) as i64,
                (1 + g.next(50)) as f64,
                (900 + g.next(100_000)) as f64 / 10.0,
                g.next(11) as f64 / 100.0,
                ["A", "N", "R"][g.next(3) as usize],
                ["F", "O"][g.next(2) as usize],
                date(day as i64),
            )
        })
        .collect()
}

fn date(days: i64) -> String {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    format!("{:04}-{m:02}-{d:02}", yoe + era * 400 + i64::from(m <= 2))
}

fn median_ms(mut f: impl FnMut()) -> f64 {
    let mut t: Vec<f64> = (0..5)
        .map(|_| {
            let s = Instant::now();
            f();
            s.elapsed().as_secs_f64() * 1e3
        })
        .collect();
    t.sort_by(f64::total_cmp);
    t[2]
}

/// A directory made for this run (`create_dir` fails when the name is taken), removed when dropped.
struct Workspace(std::path::PathBuf);

impl Workspace {
    fn new() -> std::io::Result<Workspace> {
        let base = std::env::temp_dir();
        for n in 0..100u32 {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.subsec_nanos());
            let dir = base.join(format!(
                "humemdb-analytics-smoke-{}-{nanos}-{n}",
                std::process::id()
            ));
            match std::fs::create_dir(&dir) {
                Ok(()) => return Ok(Workspace(dir)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
        }
        Err(std::io::Error::other("no free name for the workspace"))
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A result cell, for comparing the two engines: text, or a number.
#[derive(Debug)]
enum Cell {
    Text(String),
    Num(f64),
}

fn ours_cell(v: &Value) -> Cell {
    match v {
        Value::Integer(i) => Cell::Num(*i as f64),
        Value::Real(f) => Cell::Num(*f),
        Value::Text(s) | Value::Date(s) => Cell::Text(s.clone()),
        other => Cell::Text(format!("{other:?}")),
    }
}

fn theirs_cell(v: D) -> Cell {
    match v {
        D::BigInt(i) => Cell::Num(i as f64),
        D::HugeInt(i) => Cell::Num(i as f64),
        D::Double(f) => Cell::Num(f),
        D::Text(s) => Cell::Text(s),
        other => Cell::Text(format!("{other:?}")),
    }
}

fn same(a: &Cell, b: &Cell) -> bool {
    match (a, b) {
        (Cell::Num(x), Cell::Num(y)) => (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0),
        (Cell::Text(x), Cell::Text(y)) => x == y,
        _ => false,
    }
}

/// Every cell of every row of a DuckDB result.
fn raw_cells(raw: &Duck, sql: &str) -> Result<Vec<Vec<Cell>>, duckdb::Error> {
    let mut st = raw.prepare(sql)?;
    let mut rs = st.query([])?;
    let width = rs.as_ref().map_or(0, |s| s.column_count());
    let mut out = Vec::new();
    while let Some(r) = rs.next()? {
        out.push(
            (0..width)
                .map(|i| r.get::<_, D>(i).map(theirs_cell))
                .collect::<Result<_, _>>()?,
        );
    }
    Ok(out)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let rows: usize = std::env::args().nth(1).map_or(Ok(200_000), |a| a.parse())?;
    if rows < 4 {
        return Err(
            "rows must be 4 or more: a fourth of them are the orders that line items belong to"
                .into(),
        );
    }
    let orders = rows / 4;
    let data = lineitems(rows, orders);
    let dir = Workspace::new()?;
    let schema = "CREATE TABLE orders (o_orderkey INTEGER PRIMARY KEY, o_priority TEXT);
        CREATE TABLE lineitem (l_orderkey INTEGER, l_quantity REAL, l_extendedprice REAL, \
         l_discount REAL, l_returnflag TEXT, l_linestatus TEXT, l_shipdate DATE);";
    let priority = |k: usize| format!("{}-P", 1 + k % 5);

    let db = Database::open(dir.0.join("smoke.db"))?;
    db.execute_batch(schema)?;
    db.transaction(|tx| {
        for k in 1..=orders {
            tx.execute(
                "INSERT INTO orders VALUES (?1, ?2)",
                &[Value::Integer(k as i64), priority(k).into()],
            )?;
        }
        for r in &data {
            tx.execute(
                "INSERT INTO lineitem VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                &[
                    r.0.into(),
                    Value::Real(r.1),
                    Value::Real(r.2),
                    Value::Real(r.3),
                    r.4.into(),
                    r.5.into(),
                    Value::Date(r.6.clone()),
                ],
            )?;
        }
        Ok(())
    })?;

    let raw = Duck::open_in_memory()?;
    raw.execute_batch(
        &schema
            .replace("INTEGER PRIMARY KEY", "INTEGER")
            .replace("TEXT", "VARCHAR")
            .replace("REAL", "DOUBLE"),
    )?;
    {
        let mut a = raw.appender("orders")?;
        for k in 1..=orders {
            a.append_row(appender_params_from_iter([
                D::BigInt(k as i64),
                D::Text(priority(k)),
            ]))?;
        }
        let mut a = raw.appender("lineitem")?;
        for r in &data {
            a.append_row(appender_params_from_iter([
                D::BigInt(r.0),
                D::Double(r.1),
                D::Double(r.2),
                D::Double(r.3),
                D::Text(r.4.into()),
                D::Text(r.5.into()),
                D::Text(r.6.clone()),
            ]))?;
        }
    }

    let first = Instant::now();
    db.analytical_internal("SELECT count(*) FROM lineitem", &[])?;
    println!(
        "first call (triggers, copy built from SQLite, {rows} rows of lineitem): {:.0} ms",
        first.elapsed().as_secs_f64() * 1e3
    );
    println!(
        "{:<28} {:>12} {:>12} {:>7}",
        "query", "humemdb ms", "duckdb ms", "ratio"
    );
    for (name, sql) in QUERIES {
        let ours = db.analytical_internal(sql, &[])?.to_values();
        let theirs = raw_cells(&raw, sql)?;
        assert_eq!(ours.len(), theirs.len(), "{name}: row counts differ");
        for (ro, rt) in ours.iter().zip(&theirs) {
            assert_eq!(ro.len(), rt.len(), "{name}: widths differ");
            for (o, t) in ro.iter().zip(rt) {
                assert!(same(&ours_cell(o), t), "{name}: {o:?} against {t:?}");
            }
        }
        let a = median_ms(|| drop(db.analytical_internal(sql, &[]).unwrap()));
        let b = median_ms(|| drop(raw_cells(&raw, sql).unwrap()));
        println!("{name:<28} {a:>12.2} {b:>12.2} {:>6.2}x", a / b);
    }
    // writes, then the call that catches up: the wait the notes call the catch-up
    db.execute_batch("UPDATE lineitem SET l_discount = l_discount / 2 WHERE rowid % 1000 = 0")?;
    let t = Instant::now();
    db.analytical_internal(QUERIES[0].1, &[])?;
    println!(
        "q1 after {} changed rows: {:.2} ms (catch-up included)",
        rows / 1000,
        t.elapsed().as_secs_f64() * 1e3
    );
    drop(db);
    Ok(())
}
