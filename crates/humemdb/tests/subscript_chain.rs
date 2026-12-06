//! A chain of subscripts with a string key is answered at once (#406): the type of the base was
//! computed twice for each subscript, so `n` subscripts took `2^n` steps.

use humemdb::{Database, Options};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// A fixture of the conformance suites, with its declared mapping.
fn fixture(path: &str) -> Database {
    let dir = format!(
        "{}/../humemdb-conformance/fixtures/{path}",
        env!("CARGO_MANIFEST_DIR")
    );
    let read = |f: &str| std::fs::read_to_string(format!("{dir}/{f}")).unwrap();
    let mapping: serde_json::Value = serde_json::from_str(&read("mapping.json")).unwrap();
    let ad = humemdb_conformance::cypher::adapt(&mapping);
    let db = Database::open_in_memory_with(Options::with_mapping(ad.mapping)).unwrap();
    db.execute_batch(&read("schema.sql")).unwrap();
    db.execute_batch(&read("data.sql")).unwrap();
    db
}

/// The statement of the soak finding, with `n` subscripts.
fn chain(n: usize) -> String {
    format!("RETURN true IN ['x']{} AS x", "['x']".repeat(n))
}

/// Seconds to answer `query`, on a thread that is given 30 seconds.
fn secs(query: String) -> f64 {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let t = Instant::now();
        let r = fixture("graph-ab/toy").cypher(&query, &[]);
        let _ = tx.send((r.is_ok() || r.is_err(), t.elapsed().as_secs_f64()));
    });
    rx.recv_timeout(Duration::from_secs(30))
        .expect("the statement did not finish in 30 seconds")
        .1
}

#[test]
fn a_long_chain_of_string_subscripts_answers_at_once() {
    for n in [4, 22, 34, 60] {
        let s = secs(chain(n));
        assert!(s < 5.0, "{n} subscripts took {s} s");
    }
}

/// `cargo test -- --ignored --nocapture` prints the table of the issue.
#[test]
#[ignore]
fn table() {
    let rows = std::env::var("ROWS").unwrap_or_else(|_| "10,16,20,24,34,200".into());
    for n in rows.split(',').map(|n| n.parse::<usize>().unwrap()) {
        println!("ROW {n} {:.3}", secs(chain(n)));
    }
}
