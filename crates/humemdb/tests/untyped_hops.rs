//! A chain of untyped hops whose last hop cannot match (#399) is answered at once: the planner
//! visits a state that has no way to match once, and not once for each way to reach it.

use humemdb::{Database, Error, Options};
use std::sync::mpsc;
use std::time::Duration;

/// The `toy` fixture of the conformance suites, with its declared mapping (`Person`, `City`, and
/// `KNOWS` from a person to a person).
fn toy() -> Database {
    let dir = format!(
        "{}/../humemdb-conformance/fixtures/graph-ab/toy",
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

/// The rows of `query`, or the refusal, on a thread that is given 30 seconds: 36 hops took
/// longer than the age of the machine before the fix.
fn run(query: String) -> Result<usize, Error> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(toy().cypher(&query, &[]).map(|r| r.to_values().len()));
    });
    rx.recv_timeout(Duration::from_secs(30))
        .expect("the statement did not finish in 30 seconds")
}

#[test]
fn a_long_chain_whose_last_hop_cannot_match_answers_at_once() {
    for hops in [4, 22, 35, 60] {
        let chain = "(p)- ".repeat(hops);
        // a person has no KNOWS to a city: the last hop has no way to match
        let optional = format!(
            "MATCH (p:Person) OPTIONAL MATCH {chain}(p)-[:KNOWS]->(q:City) RETURN p.id AS p, q.id AS q"
        );
        assert_eq!(run(optional).unwrap(), 6, "{hops} hops, OPTIONAL MATCH");
        let bound =
            format!("MATCH (p:Person) MATCH {chain}(p)-[:KNOWS]->(q:City) RETURN p.id AS p");
        assert_eq!(run(bound).unwrap(), 0, "{hops} hops, MATCH");
    }
}

#[test]
fn a_long_chain_that_can_match_is_still_refused_with_the_fix() {
    // 2 ways for each hop: past the 64 ways of one MATCH, as before
    let chain = "(p)- ".repeat(22);
    let q = format!("MATCH (p:Person) MATCH {chain}(p)-[:KNOWS]->(q:Person) RETURN p.id AS p");
    match run(q) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "read.match.untyped_rel");
            assert!(fix.contains("name the relationship types"), "{fix}");
        }
        other => panic!("{other:?}"),
    }
}
