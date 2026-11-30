//! The version 0 statements of the agent Cypher corpus
//! (`docs/research/experiments/agent-cypher`), through the crate's parser.

use humemdb_cypher::syntax;
use std::collections::HashMap;
use std::path::PathBuf;

/// (id, statement) for every statement the corpus classifies as version 0.
pub fn version_0_statements() -> Vec<(String, String)> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/research/experiments/agent-cypher");
    let read = |p: &str| {
        std::fs::read_to_string(dir.join(p))
            .unwrap_or_else(|e| panic!("{p}: {e} (the test needs the repository)"))
    };
    let statements: HashMap<String, String> = read("corpus/statements.jsonl")
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .map(|v| {
            (
                v["id"].as_str().unwrap().to_string(),
                v["statement"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    read("results/classified.jsonl")
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .filter(|v| v["verdict"] == "v0")
        .map(|v| {
            let id = v["id"].as_str().unwrap().to_string();
            let q = statements[&id].clone();
            (id, q)
        })
        .collect()
}

#[test]
fn every_version_0_statement_parses() {
    let all = version_0_statements();
    assert_eq!(all.len(), 158);
    let failed: Vec<_> = all
        .iter()
        .filter(|(_, q)| syntax::check(q).is_err())
        .map(|(id, _)| id)
        .collect();
    assert!(failed.is_empty(), "{failed:?}");
}

#[test]
fn a_misspelled_return_is_reported_at_the_word() {
    let mut checked = 0;
    let word = |b: Option<&u8>| b.is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_');
    for (id, q) in version_0_statements() {
        // the first whole word RETURN in any case, as in the experiment's `keyword_typo`
        let upper = q.to_ascii_uppercase();
        let b = upper.as_bytes();
        let Some(at) = upper
            .match_indices("RETURN")
            .map(|(i, _)| i)
            .find(|&i| !word(i.checked_sub(1).and_then(|j| b.get(j))) && !word(b.get(i + 6)))
        else {
            continue;
        };
        let broken = format!("{}RETRUN{}", &q[..at], &q[at + 6..]);
        let e = syntax::check(&broken).expect_err(&id);
        assert_eq!(e.span.start, at, "{id}: {e}");
        checked += 1;
    }
    assert!(checked > 100, "{checked}");
}
