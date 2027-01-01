//! What the index of a traversal costs one bulk insert of edges (#510). Run by hand:
//! `cargo test --release -p humemdb --test traversal_index_timing -- --ignored --nocapture`
//! and read the table it prints. The file is on disk, the insert is one statement in one
//! transaction, and each variant starts from the same tables.

use std::time::Instant;

use humemdb::{Database, Value};

const PEOPLE: i64 = 100_000;
const EDGES: i64 = 1_000_000;
const REPS: usize = 5;

const TABLES: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, city_id INTEGER);
CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), since INTEGER,
                   PRIMARY KEY (src, dst));
";

fn run(dir: &std::path::Path, with: bool, rep: usize) -> (f64, i64) {
    let path = dir.join(format!(
        "{}-{rep}.db",
        if with { "with" } else { "without" }
    ));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch(TABLES).unwrap();
    db.execute_batch(&format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {PEOPLE})
         INSERT INTO person SELECT i, 'p' || i, i % 1000 FROM n"
    ))
    .unwrap();
    if with {
        // the index that the notice of the inferred mapping names
        db.execute("CREATE INDEX knows_dst_src ON knows(dst, src)", &[])
            .unwrap();
    }
    let start = Instant::now();
    db.execute_batch(&format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {EDGES})
         INSERT OR IGNORE INTO knows SELECT (i * 7919) % {PEOPLE} + 1, (i * 104729 + i / 3) % {PEOPLE} + 1, i FROM n"
    ))
    .unwrap();
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let rows = db
        .query("SELECT count(*) FROM knows", &[])
        .unwrap()
        .to_values();
    let Value::Integer(count) = rows[0][0] else {
        panic!()
    };
    (ms, count)
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

#[test]
#[ignore = "timing, run by hand"]
fn one_bulk_insert_of_edges_with_and_without_the_traversal_indexes() {
    let dir = std::path::PathBuf::from(std::env::var("HOME").unwrap())
        .join("build-scratch/hdb510-results/db");
    std::fs::create_dir_all(&dir).unwrap();
    let mut out = Vec::new();
    for with in [false, true] {
        let runs: Vec<(f64, i64)> = (0..REPS).map(|r| run(&dir, with, r)).collect();
        let rows = runs[0].1;
        out.push((with, median(runs.iter().map(|r| r.0).collect()), rows));
    }
    println!("| variant | edges inserted | median ms of {REPS} |\n|---|---|---|");
    for (with, ms, rows) in &out {
        println!(
            "| {} | {rows} | {ms:.0} |",
            if *with {
                "with the traversal index"
            } else {
                "without"
            }
        );
    }
    println!("| cost of the index | | {:.2}x |", out[1].1 / out[0].1);
}
