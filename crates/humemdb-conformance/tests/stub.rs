//! The fixtures load, their mappings name real tables and columns, and the stub refuses every case.

use humemdb_conformance::{Outcome, SUITES, Suite, run, stub::RefuseAll};
use serde_json::Value;

/// The cases each suite holds: the version 0 statements of the agent corpus, the read cases of
/// the graph engines A/B (docs/research/experiments), and the schema commands of the corpus with
/// the hand-written ones of tools/record_neo4j.py.
const CASES: [(&str, usize); 5] = [
    ("agent-corpus", 158),
    ("graph-ab", 35),
    ("paths", 123),
    ("schema", 84),
    ("search", 98),
];

#[test]
fn every_suite_has_its_cases() {
    for (name, n) in CASES {
        // graph-ab also holds one case per line of fixtures/graph-ab/hand-written.jsonl
        let n = if name == "graph-ab" {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("fixtures/graph-ab/hand-written.jsonl");
            let text = std::fs::read_to_string(path).unwrap_or_default();
            n + text.lines().filter(|l| !l.trim().is_empty()).count()
        } else {
            n
        };
        let suite = Suite::load(name).unwrap();
        assert_eq!(suite.cases.len(), n, "{name}");
        let mut ids: Vec<&str> = suite.cases.iter().map(|c| c.id.as_str()).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), n, "{name}: case ids are not unique");
    }
    assert_eq!(SUITES.len(), CASES.len());
}

fn columns(db: &rusqlite::Connection, table: &str) -> Vec<String> {
    let mut st = db
        .prepare("SELECT name FROM pragma_table_info(?1)")
        .unwrap();
    st.query_map([table], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn names(v: &Value, key: &str) -> Vec<String> {
    v[key]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn every_mapping_names_tables_and_columns_that_exist() {
    for suite in Suite::all().unwrap() {
        for f in suite.fixtures.values() {
            let db = f
                .open()
                .unwrap_or_else(|e| panic!("{}/{}: {e}", suite.name, f.name));
            let m = &f.mapping;
            for item in m["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .chain(m["relationships"].as_array().unwrap())
            {
                let table = item["table"].as_str().unwrap();
                let cols = columns(&db, table);
                assert!(
                    !cols.is_empty(),
                    "{}/{}: no table {table}",
                    suite.name,
                    f.name
                );
                let mut wanted = names(item, "key");
                for p in item["properties"].as_array().unwrap() {
                    wanted.push(p["column"].as_str().unwrap().to_owned());
                }
                for end in ["from", "to"] {
                    if let Some(e) = item.get(end) {
                        wanted.extend(names(e, "columns"));
                        let other = e["table"].as_str().unwrap();
                        assert!(
                            !columns(&db, other).is_empty(),
                            "{}/{}: no table {other}",
                            suite.name,
                            f.name
                        );
                    }
                }
                for c in wanted {
                    assert!(
                        cols.contains(&c),
                        "{}/{}: {table} has no column {c}",
                        suite.name,
                        f.name
                    );
                }
            }
        }
    }
}

#[test]
fn the_stub_refuses_every_case() {
    for suite in Suite::all().unwrap() {
        let results = run(&suite, &mut RefuseAll).unwrap();
        assert_eq!(results.len(), suite.cases.len());
        for r in &results {
            assert_eq!(
                r.outcome,
                Outcome::Refused,
                "{} {}: {}",
                r.suite,
                r.id,
                r.detail
            );
        }
    }
}
