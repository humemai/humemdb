//! The read-error run of CI (#158): every read of the database file or the log, one at a time,
//! fails with an I/O error while a fresh `Database` opens the file and answers a set of queries
//! (SQL, Cypher, full-text search, vector search), and each answer must be an error or exactly the
//! answer of the run without a fault. A silent wrong answer, an empty result for a read that
//! failed, is what this looks for. `HUMEMDB_READ_ERRORS` sets how many reads fail in a row.
//!
//! The shim is process-global, so this file has one test.

use std::sync::atomic::Ordering;

use humemdb::{Database, Durability, Value};
use humemdb_crash::cut;
use humemdb_crash::{FILE, QUIET, WorkerArgs, setup, worker};

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// SQL and Cypher, as `(language, text)`.
const QUERIES: [(&str, &str); 9] = [
    ("sql", "SELECT count(*), sum(balance) FROM acct"),
    ("sql", "SELECT seq, op, doc FROM ledger ORDER BY seq"),
    ("sql", "SELECT id, body, embedding FROM doc ORDER BY id"),
    (
        "sql",
        "SELECT rowid FROM humemdb_fts_doc_text WHERE humemdb_fts_doc_text MATCH 'w7' ORDER BY rowid",
    ),
    (
        "sql",
        "SELECT rowid, distance FROM humemdb_vector_search('doc_vec', vector_from_json('[0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]'), 10) ORDER BY distance, rowid",
    ),
    (
        "cypher",
        "MATCH (a:acct) RETURN a.id AS id, a.balance AS balance ORDER BY id",
    ),
    (
        "cypher",
        "MATCH (d:doc) RETURN count(d) AS n, max(d.id) AS last",
    ),
    (
        "cypher",
        "CALL db.index.fulltext.queryNodes('doc_text', 'w7', {limit: 1000}) YIELD node, score RETURN node.id AS id ORDER BY id",
    ),
    (
        "cypher",
        "CALL db.index.vector.queryNodes('doc_vec', 10, [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]) YIELD node, score RETURN node.id AS id ORDER BY score, id",
    ),
];

fn answer(db: &Database, language: &str, text: &str) -> Result<Vec<Vec<Value>>, String> {
    let rows = if language == "sql" {
        db.query(text, &[])
    } else {
        db.cypher(text, &[])
    };
    rows.map(|r| r.to_values()).map_err(|e| e.to_string())
}

#[test]
fn a_read_error_is_an_error_and_never_a_wrong_answer() {
    QUIET.store(true, Ordering::Relaxed);
    cut::install();
    let width: u64 = env("HUMEMDB_READ_ERRORS", 1);
    let dir = std::env::temp_dir().join(format!("humemdb-reads-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(FILE);
    cut::arm(None);
    setup(&path).unwrap();
    worker(&WorkerArgs {
        dir: dir.clone(),
        seed: 158,
        stop: None,
        max: 1500,
        keep_going: false,
        rollback_every: 0,
        durability: Durability::default(),
    })
    .unwrap();

    // the answers without a fault, and how many reads a fresh handle makes to give them
    cut::arm(None);
    let truth: Vec<Vec<Vec<Value>>> = {
        let db = Database::open(&path).unwrap();
        QUERIES
            .iter()
            .map(|(l, q)| answer(&db, l, q).unwrap_or_else(|e| panic!("{q}: {e}")))
            .collect()
    };
    let (total, _) = cut::reads();
    assert!(total > 10, "a fresh handle read {total} times");
    for (t, (_, q)) in truth.iter().zip(QUERIES) {
        assert!(
            !t.is_empty(),
            "the query returns nothing without a fault: {q}"
        );
    }

    let (mut errors, mut answers) = (0, 0);
    let mut wrong = Vec::new();
    for at in 1..=total {
        cut::arm(None);
        cut::fail_reads(at, width);
        match Database::open(&path) {
            Err(_) => errors += 1,
            Ok(db) => {
                for ((language, text), want) in QUERIES.iter().zip(&truth) {
                    match answer(&db, language, text) {
                        Err(_) => errors += 1,
                        Ok(got) if got == *want => answers += 1,
                        Ok(got) => wrong.push(format!(
                            "read {at} of {total} failed; {text}: {} rows, the run without a fault gave {}",
                            got.len(),
                            want.len()
                        )),
                    }
                }
            }
        }
    }
    println!(
        "{total} reads, each failed in turn: {errors} errors, {answers} correct answers, {} wrong",
        wrong.len()
    );
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(errors > 0, "no read error reached a caller");
    std::fs::remove_dir_all(&dir).unwrap();
}
