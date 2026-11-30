//! The openCypher TCK scenarios that the version 0 subset covers, each with one of the four
//! outcomes of `docs/research/cypher-conformance-and-testing.md`. Written by `tools/tck_scope.py`.
//!
//! The TCK outcomes map onto the case outcomes: passed is same answer or same error, failed is
//! wrong, unsupported is refused with a named fix, and not representable means that a table per
//! label set, built from the scenario's setup, cannot hold its graph.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde_json::Value;

/// The four TCK outcomes, in report order.
pub const OUTCOMES: [&str; 4] = ["passed", "failed", "unsupported", "not representable"];

pub fn dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tck")
}

#[derive(Debug, Clone)]
pub struct Scenario {
    pub id: String,
    pub group: String,
    pub query: String,
    pub setup: bool,
    pub expects: String,
    pub outcome: String,
    pub reason: String,
}

#[derive(Debug, Clone)]
pub struct Listing {
    pub commit: String,
    pub scenarios_in_tck: u64,
    pub scenarios: Vec<Scenario>,
    /// `summary.json`, as written next to the listing.
    pub summary: Value,
}

fn field(v: &Value, key: &str) -> Result<String, String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("missing `{key}`"))
}

impl Listing {
    pub fn load() -> Result<Listing, String> {
        let read = |name: &str| {
            std::fs::read_to_string(dir().join(name)).map_err(|e| format!("tck/{name}: {e}"))
        };
        let summary: Value =
            serde_json::from_str(&read("summary.json")?).map_err(|e| e.to_string())?;
        let mut scenarios = Vec::new();
        for (n, line) in read("scope.jsonl")?.lines().enumerate() {
            let v: Value = serde_json::from_str(line)
                .map_err(|e| format!("scope.jsonl line {}: {e}", n + 1))?;
            scenarios.push(Scenario {
                id: field(&v, "id")?,
                group: field(&v, "group")?,
                query: field(&v, "query")?,
                setup: v.get("setup").and_then(Value::as_bool).unwrap_or(false),
                expects: field(&v, "expects")?,
                outcome: field(&v, "outcome")?,
                reason: field(&v, "reason")?,
            });
        }
        Ok(Listing {
            commit: field(&summary, "commit")?,
            scenarios_in_tck: summary
                .get("scenarios_in_tck")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            scenarios,
            summary,
        })
    }

    /// Counts per TCK group, in the order of [`OUTCOMES`].
    pub fn counts(&self) -> BTreeMap<String, [usize; 4]> {
        let mut t: BTreeMap<String, [usize; 4]> = BTreeMap::new();
        for s in &self.scenarios {
            if let Some(i) = OUTCOMES.iter().position(|o| *o == s.outcome) {
                t.entry(s.group.clone()).or_default()[i] += 1;
            }
        }
        t
    }
}

/// One row per TCK group with the four counts, split by scenarios with and without a graph.
pub fn markdown(l: &Listing) -> String {
    let mut s = format!(
        "openCypher at `{}`: {} of {} scenarios are in the version 0 subset (reads without a feature kept out of version 0).\n\n| group | scenarios | with a graph |",
        &l.commit[..12.min(l.commit.len())],
        l.scenarios.len(),
        l.scenarios_in_tck
    );
    for o in OUTCOMES {
        let _ = write!(s, " {o} |");
    }
    s.push_str("\n|---|---:|---:|---:|---:|---:|---:|\n");
    let mut graph: BTreeMap<&str, usize> = BTreeMap::new();
    for sc in &l.scenarios {
        *graph.entry(sc.group.as_str()).or_default() += usize::from(sc.setup);
    }
    let mut total = [0usize; 4];
    for (g, c) in l.counts() {
        let _ = writeln!(
            s,
            "| {g} | {} | {} | {} | {} | {} | {} |",
            c.iter().sum::<usize>(),
            graph.get(g.as_str()).copied().unwrap_or(0),
            c[0],
            c[1],
            c[2],
            c[3]
        );
        for (t, x) in total.iter_mut().zip(c) {
            *t += x;
        }
    }
    let _ = writeln!(
        s,
        "| **all** | {} | {} | {} | {} | {} | {} |",
        total.iter().sum::<usize>(),
        graph.values().sum::<usize>(),
        total[0],
        total[1],
        total[2],
        total[3]
    );
    s
}
