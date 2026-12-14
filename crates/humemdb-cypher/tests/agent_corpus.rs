//! The agent Cypher corpus (`docs/research/experiments/agent-cypher`) through the crate's
//! parser and syntax tree.

use humemdb_cypher::syntax::ast::Clause;
use humemdb_cypher::syntax::{self, Error};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(p: &str) -> String {
    std::fs::read_to_string(repo().join(p))
        .unwrap_or_else(|e| panic!("{p}: {e} (the test needs the repository)"))
}

struct Statement {
    id: String,
    v0: bool,
    features: Vec<String>,
    text: String,
}

/// Every classified statement of the corpus, with its verdict and features.
fn corpus() -> Vec<Statement> {
    let dir = "docs/research/experiments/agent-cypher";
    let texts: HashMap<String, String> = read(&format!("{dir}/corpus/statements.jsonl"))
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .map(|v| {
            (
                v["id"].as_str().unwrap().to_string(),
                v["statement"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    read(&format!("{dir}/results/classified.jsonl"))
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .map(|v| {
            let id = v["id"].as_str().unwrap().to_string();
            Statement {
                text: texts[&id].clone(),
                v0: v["verdict"] == "v0",
                features: v["features"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|f| f.as_str().unwrap().to_string())
                    .collect(),
                id,
            }
        })
        .collect()
}

#[test]
fn every_version_0_statement_becomes_a_tree() {
    let all: Vec<_> = corpus().into_iter().filter(|s| s.v0).collect();
    assert_eq!(all.len(), 158);
    let failed: Vec<_> = all
        .iter()
        .filter_map(|s| {
            syntax::parse(&s.text)
                .err()
                .map(|e| format!("{}: {e}", s.id))
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}

/// Of the writes, only those that are built become a tree; every other one is refused with a
/// write row or an earlier refusal.
#[test]
fn every_write_that_is_not_built_is_refused() {
    let mut writes = 0;
    for s in corpus() {
        if !s.features.iter().any(|f| f.starts_with("write.")) {
            continue;
        }
        writes += 1;
        match syntax::parse(&s.text) {
            Ok(tree) => assert!(
                tree.clauses.iter().any(|c| matches!(
                    c,
                    Clause::Create(_) | Clause::Merge(_) | Clause::Set(_) | Clause::Delete(_)
                )) && s
                    .features
                    .iter()
                    .filter(|f| f.starts_with("write."))
                    .all(|f| f != "write.set.label"),
                "{}: became a tree, with {:?}",
                s.id,
                s.features
            ),
            Err(Error::Unsupported(_)) | Err(Error::Syntax(_)) => {}
        }
    }
    assert!(writes > 100, "{writes}");
}

/// What the tree does with the statements outside version 0, by outcome. Printed with
/// `cargo test -p humemdb-cypher --test agent_corpus -- --nocapture outside`.
#[test]
fn outside_version_0_nothing_panics() {
    let mut outcome: BTreeMap<String, usize> = BTreeMap::new();
    for s in corpus().into_iter().filter(|s| !s.v0) {
        let key = match syntax::parse(&s.text) {
            Ok(_) => "tree (the resolver decides)".to_string(),
            Err(Error::Unsupported(u)) => format!("refused: {}", u.feature),
            Err(Error::Syntax(_)) => "syntax error".to_string(),
        };
        *outcome.entry(key).or_default() += 1;
    }
    println!("{outcome:#?}");
    assert_eq!(outcome.values().sum::<usize>(), 310);
    // A `decypher` release that parses less turns a refusal that names the fix into a syntax
    // error, so a Dependabot bump of the pin goes red here. 13 on 0.5.0, 11 on 0.6.0, all 11 statements
    // that Neo4j rejects too (`docs/research/cypher-architecture.md`); lower the number when a
    // release parses more, never raise it without reading the new errors.
    let syntax_errors = outcome.get("syntax error").copied().unwrap_or(0);
    assert!(
        syntax_errors <= 11,
        "{syntax_errors} statements outside version 0 are syntax errors; 11 on decypher 0.6.0"
    );
}

#[test]
fn a_misspelled_return_is_reported_at_the_word() {
    let mut checked = 0;
    let word = |b: Option<&u8>| b.is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_');
    for s in corpus().into_iter().filter(|s| s.v0) {
        // the first whole word RETURN in any case, as in the experiment's `keyword_typo`
        let upper = s.text.to_ascii_uppercase();
        let b = upper.as_bytes();
        let Some(at) = upper
            .match_indices("RETURN")
            .map(|(i, _)| i)
            .find(|&i| !word(i.checked_sub(1).and_then(|j| b.get(j))) && !word(b.get(i + 6)))
        else {
            continue;
        };
        let broken = format!("{}RETRUN{}", &s.text[..at], &s.text[at + 6..]);
        let e = syntax::parse(&broken).expect_err(&s.id);
        assert_eq!(e.span().start, at, "{}: {e}", s.id);
        checked += 1;
    }
    assert!(checked > 100, "{checked}");
}

/// Every id the crate refuses with is a row of the support matrix, or an `ext.*` id of the
/// corpus classifier, so the error and the matrix cannot disagree.
#[test]
fn every_refusal_id_is_listed() {
    let mut known: HashSet<String> = read("docs/research/cypher-support-matrix.csv")
        .lines()
        .skip(1)
        .filter_map(|l| l.split(',').next())
        .filter(|id| id.contains('.'))
        .map(str::to_string)
        .collect();
    let classify = read("docs/research/experiments/agent-cypher/classify.py");
    for piece in classify.split('"').skip(1).step_by(2) {
        if piece.starts_with("ext.") {
            known.insert(piece.to_string());
        }
    }
    let src = read("crates/humemdb-cypher/src/syntax/from_decypher.rs");
    let mut used = 0;
    for piece in src.split('"').skip(1).step_by(2) {
        let prefix = ["read.", "write.", "schema.", "ext."];
        if prefix.iter().any(|p| piece.starts_with(p)) && !piece.contains(' ') {
            assert!(
                known.contains(piece),
                "{piece} is not in the matrix or the classifier"
            );
            used += 1;
        }
    }
    assert!(used > 20, "{used}");
}
