//! A chain of untyped hops whose last hop cannot match (#399) is answered at once: the planner
//! visits a state that has no way to match once, and not once for each way to reach it.

use humemdb::{Database, Error, Options};
use std::sync::mpsc;
use std::time::Duration;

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

/// The rows of `query`, or the refusal, on a thread that is given 30 seconds: 36 hops took
/// longer than the age of the machine before the fix.
fn run(query: String) -> Result<usize, Error> {
    run_on("graph-ab/toy", query)
}

fn run_on(path: &'static str, query: String) -> Result<usize, Error> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(
            fixture(path)
                .cypher(&query, &[("message_id", "m1".into())])
                .map(|r| r.to_values().len()),
        );
    });
    rx.recv_timeout(Duration::from_secs(30))
        .expect("the statement did not finish in 30 seconds")
}

#[test]
fn a_long_chain_whose_last_hop_cannot_match_answers_at_once() {
    for hops in [4, 22, 35, 60] {
        let chain = "(p)-- ".repeat(hops);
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
    let chain = "(p)-- ".repeat(22);
    let q = format!("MATCH (p:Person) MATCH {chain}(p)-[:KNOWS]->(q:Person) RETURN p.id AS p");
    match run(q) {
        Err(Error::Refused { feature, fix }) => {
            assert_eq!(feature, "read.match.untyped_rel");
            assert!(fix.contains("name the relationship types"), "{fix}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_long_chain_that_ends_in_a_labelled_node_takes_time_and_memory_linear_in_its_hops() {
    // the statement of the soak finding `agent.thread_after`: each hop has its own anonymous node,
    // so the labels behind the walk differ for every prefix (#402). 16 groups took 11 seconds and
    // 520 MiB before the fix, 18 aborted the process
    // (the soak statement had a malformed arrow, `-})`, which is a syntax error since #679; this is
    // the same shape written as valid Cypher, up to the 64 tables of one MATCH)
    for groups in [4, 16, 24, 28] {
        let q = format!(
            "MATCH (:Message {{id: $message_id}}){}-[:NEXT*1..5]->(later:Message) RETURN later.content AS content",
            "-[:NEXT]->(:Message)".repeat(groups),
        );
        run_on("agent-corpus/agent", q).unwrap_or_else(|e| panic!("{groups} groups: {e}"));
    }
}
