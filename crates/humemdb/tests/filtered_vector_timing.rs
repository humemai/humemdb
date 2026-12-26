//! The timing half of filtered vector search (#160): the time of the two plans of
//! `SEARCH ... WHERE` on the vector index, at the shares of rows that pass the filter, and
//! the crossover that `Options::search_scan_up_to` (1,000 rows when the study was written) is
//! meant to sit at.
//!
//! The plans are forced through the option: `search_scan_up_to = i64::MAX` ranks the rows the
//! filter selects (the scan), `0` ranks the index and keeps the first that pass (the index). The
//! vector note measured the crossover at 1,000 rows on 99,000 vectors of 768 dimensions; this
//! reads it from the statement the user writes, through the engine. The pre-registration is
//! bench/filtered-vector-timing/README.md: its rules are written before any run.
//!
//! One database file is built once (the same generated vectors as `filtered_vector_recall.rs`,
//! with the filter column random and independent of the vector), then reopened for each arm in
//! the order scan, index, index, scan, so that a drift of the host shows as a difference between
//! the two rounds of one plan. Each round warms the page cache with one untimed pass and then
//! times every query at every share once, one call at a time, no other work in the process. A
//! validation pass (untimed) checks that both plans return as many rows, and that the index finds at
//! least 90% of the rows of the scan, which is exact. Ignored by default (it builds a file of about a gigabyte at the full size):
//!
//! `HUMEMDB_FVT_ROWS=99000 HUMEMDB_FVT_OUT=out.json cargo test --release -p humemdb --test
//! filtered_vector_timing -- --ignored --nocapture`
//!
//! The smoke run (CI, `filtered-vector-timing.yml`) uses 2,000 rows and 10 queries and reads no
//! time: it checks that the kit runs, that the plans agree, and that the file it writes parses.

mod filtered_vector;

use filtered_vector::{DIM, Rng, blob, vectors};
use humemdb::{Database, Options, Value};
use std::time::Instant;

const K: i64 = 10;
const BUCKETS: i64 = 1000;
/// Shares of the rows that pass the filter. At 99,000 rows: 99, 495, 990, 1,980, 4,950, 9,900, and
/// 49,500, and 99,000 rows, so the threshold under test, 1,000, sits between the third and the fourth.
const SHARES: [f64; 8] = [0.001, 0.005, 0.01, 0.02, 0.05, 0.10, 0.50, 1.0];
const ROUNDS: [&str; 4] = ["scan", "index", "index", "scan"];

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map(|v| v.parse().unwrap_or_else(|_| panic!("{name} is a number")))
        .unwrap_or(default)
}

const SEARCH: &str = "MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $q WHERE m.bucket < $b LIMIT 10) \
                      SCORE AS s RETURN m.id AS id, s ORDER BY s DESC, id";

fn call(db: &Database, q: &[f32], limit: i64) -> Vec<i64> {
    let q = Value::List(q.iter().map(|x| Value::Real(*x as f64)).collect());
    db.cypher(SEARCH, &[("q", q), ("b", limit.into())])
        .unwrap()
        .to_values()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{other:?}"),
        })
        .collect()
}

fn median(v: &mut [f64]) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

#[test]
#[ignore = "builds a database of 768-dimension vectors: run with --release -- --ignored (see the header)"]
fn the_two_plans_of_a_filtered_search_cross_where_the_threshold_says() {
    let n = env_usize("HUMEMDB_FVT_ROWS", 2_000);
    let nq = env_usize("HUMEMDB_FVT_QUERIES", 10);
    let timed = std::env::var("HUMEMDB_FVT_TIMED").is_ok_and(|v| v == "1");
    let (data, queries) = vectors(n, nq);
    let mut rng = Rng(7);
    let mut bucket: Vec<i64> = (0..n as i64).map(|i| i % BUCKETS).collect();
    for i in (1..n).rev() {
        bucket.swap(i, (rng.next() * (i + 1) as f64) as usize % (i + 1));
    }

    let dir = std::env::var_os("HUMEMDB_FVT_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("humemdb-fvt-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("fvt.db");
    {
        let db = Database::open(&file).unwrap();
        db.execute(
            "CREATE TABLE memory(id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, embedding BLOB NOT NULL)",
            &[],
        )
        .unwrap();
        db.execute("CREATE INDEX memory_bucket ON memory(bucket)", &[])
            .unwrap();
        db.cypher(
            &format!(
                "CREATE VECTOR INDEX mem_vec IF NOT EXISTS FOR (m:memory) ON m.embedding OPTIONS \
                 {{indexConfig: {{`vector.dimensions`: {DIM}, `vector.similarity_function`: 'cosine'}}}}"
            ),
            &[],
        )
        .unwrap();
        db.transaction(|tx| {
            for (i, v) in data.iter().enumerate() {
                tx.execute(
                    "INSERT INTO memory VALUES (?1, ?2, ?3)",
                    &[(i as i64 + 1).into(), bucket[i].into(), blob(v).into()],
                )?;
            }
            Ok(())
        })
        .unwrap();
    }
    let limits: Vec<i64> = SHARES
        .iter()
        .map(|s| (s * BUCKETS as f64).round() as i64)
        .collect();
    let passing: Vec<usize> = limits
        .iter()
        .map(|l| bucket.iter().filter(|b| **b < *l).count())
        .collect();
    let open = |plan: &str| {
        let up_to = if plan == "scan" { i64::MAX } else { 0 };
        Database::open_with(&file, Options::default().with_search_scan_up_to(up_to)).unwrap()
    };

    // validation: k rows when k pass, and the index finds what the exact scan finds
    let mut answers: Vec<Vec<Vec<i64>>> = Vec::new();
    for plan in ["scan", "index"] {
        let db = open(plan);
        answers.push(
            limits
                .iter()
                .flat_map(|l| queries.iter().map(|q| call(&db, q, *l)).collect::<Vec<_>>())
                .collect(),
        );
    }
    let (mut wanted, mut found) = (0, 0);
    for (i, (scan, index)) in answers[0].iter().zip(&answers[1]).enumerate() {
        let rows = (K as usize).min(passing[i / nq]);
        assert_eq!(
            (scan.len(), index.len()),
            (rows, rows),
            "k rows pass, k rows come back"
        );
        wanted += rows;
        found += scan.iter().filter(|id| index.contains(id)).count();
    }
    assert!(
        found * 10 >= wanted * 9,
        "the index finds {found} of the {wanted} rows"
    );

    // rounds: per round and share, the median of the per-query times, in microseconds
    let mut rounds: Vec<(String, Vec<f64>)> = Vec::new();
    let mut scored = 0usize; // timed calls that returned rows: a run that reads nothing shows here
    for plan in ROUNDS {
        let db = open(plan);
        for l in &limits {
            for q in &queries {
                call(&db, q, *l); // warm-up, untimed
            }
        }
        let mut per_share = Vec::new();
        for l in &limits {
            let mut t: Vec<f64> = queries
                .iter()
                .map(|q| {
                    let t0 = Instant::now();
                    let got = call(&db, q, *l);
                    let us = t0.elapsed().as_secs_f64() * 1e6;
                    scored += usize::from(!std::hint::black_box(got).is_empty());
                    us
                })
                .collect();
            per_share.push(median(&mut t));
        }
        rounds.push((plan.to_owned(), per_share));
    }
    let _ = std::fs::remove_dir_all(&dir);

    let mut out = String::from("{\n");
    out += &format!(
        "  \"rows\": {n}, \"queries\": {nq}, \"dim\": {DIM}, \"k\": {K}, \"timed\": {timed}, \"scored\": {scored},\n  \"shares\": {:?},\n  \"rows_passing\": {:?},\n  \"rounds\": [\n",
        SHARES, passing
    );
    for (i, (plan, t)) in rounds.iter().enumerate() {
        out += &format!(
            "    {{\"plan\": \"{plan}\", \"median_us\": {:?}}}{}\n",
            t,
            if i + 1 < rounds.len() { "," } else { "" }
        );
    }
    out += "  ]\n}\n";
    println!("{out}");
    if let Some(p) = std::env::var_os("HUMEMDB_FVT_OUT") {
        std::fs::write(p, &out).unwrap();
    }
}
