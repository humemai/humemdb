//! The openCypher TCK scenarios of the version 0 subset on the compiler of `humemdb-cypher`, held
//! to the outcomes in `tests/tck-outcomes.tsv`, so that a scenario that changes its outcome fails.
//! After a change that should move scenarios, write the file again with
//! `HUMEMDB_BLESS=1 cargo test -p humemdb-conformance --test tck` and review its diff.
//! A failed scenario (a wrong answer) fails whatever the file says: blessing cannot make one pass.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use humemdb_conformance::cypher::Compiler;
use humemdb_conformance::stub::RefuseAll;
use humemdb_conformance::tck::{self, Listing};

#[test]
fn the_listing_agrees_with_its_summary() {
    let l = Listing::load().unwrap();
    assert_eq!(
        l.scenarios_in_tck, 3880,
        "the census of docs/research/cypher-conformance-and-testing.md"
    );
    let mut per: BTreeMap<&str, [u64; 2]> = BTreeMap::new();
    for s in &l.scenarios {
        assert!(!s.query.trim().is_empty(), "{}", s.id);
        assert!(
            ["rows", "error", "side effects"].contains(&s.expects.as_str()),
            "{}",
            s.id
        );
        let c = per.entry(s.group.as_str()).or_default();
        c[0] += 1;
        c[1] += u64::from(!s.not_representable.is_empty());
    }
    let groups = l.summary["groups"].as_object().unwrap();
    assert_eq!(per.len(), groups.len());
    for (g, c) in &per {
        assert_eq!(groups[*g]["scenarios"].as_u64().unwrap(), c[0], "{g}");
        assert_eq!(
            groups[*g]["not representable"].as_u64().unwrap(),
            c[1],
            "{g}"
        );
    }
    assert_eq!(
        l.summary["scenarios_in_scope"].as_u64().unwrap() as usize,
        l.scenarios.len()
    );
    let ids: BTreeSet<&str> = l.scenarios.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids.len(), l.scenarios.len(), "scenario ids are not unique");
}

#[test]
fn the_stub_refuses_every_representable_scenario() {
    for r in tck::run(&mut RefuseAll).unwrap() {
        assert!(
            ["unsupported", "not representable"].contains(&r.outcome),
            "{}: {} {}",
            r.id,
            r.outcome,
            r.detail
        );
    }
}

#[test]
fn every_scenario_keeps_its_outcome() {
    let results = tck::run(&mut Compiler).unwrap();
    let failed: Vec<String> = results
        .iter()
        .filter(|r| r.outcome == "failed")
        .map(|r| format!("{}: {}", r.id, r.detail))
        .collect();
    let lines: Vec<String> = results
        .iter()
        .map(|r| {
            let detail: String = r
                .detail
                .replace(['\t', '\n'], " ")
                .chars()
                .take(240)
                .collect();
            format!("{}\t{}\t{detail}", r.id, r.outcome)
        })
        .collect();
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/tck-outcomes.tsv");
    let got = lines.join("\n") + "\n";
    if std::env::var_os("HUMEMDB_BLESS").is_some() {
        std::fs::write(&path, &got).unwrap();
    }
    let want = std::fs::read_to_string(&path).unwrap();
    let key = |t: &str| -> Vec<String> {
        t.lines()
            .map(|l| l.splitn(3, '\t').take(2).collect::<Vec<_>>().join("\t"))
            .collect()
    };
    let (want, got) = (key(&want), key(&got));
    let changed: Vec<String> = got
        .iter()
        .zip(&want)
        .filter(|(g, w)| g != w)
        .map(|(g, w)| format!("{g}, was {w}"))
        .collect();
    // name the scenarios that came or went, with their outcome, rather than only their number
    let id = |l: &String| l.split('\t').next().unwrap_or_default().to_owned();
    let known: BTreeSet<String> = want.iter().map(id).collect();
    let listed: BTreeSet<String> = got.iter().map(id).collect();
    let added: Vec<&str> = lines
        .iter()
        .filter(|l| !known.contains(&id(*l)))
        .map(String::as_str)
        .collect();
    let removed: Vec<&str> = known.difference(&listed).map(String::as_str).collect();
    assert!(
        added.is_empty() && removed.is_empty(),
        "scenarios added (write them with HUMEMDB_BLESS=1):\n{}\nscenarios removed:\n{}",
        added.join("\n"),
        removed.join("\n")
    );
    assert_eq!(got.len(), want.len(), "a scenario was added or removed");
    assert!(
        changed.is_empty(),
        "outcomes changed:\n{}",
        changed.join("\n")
    );
    assert!(
        failed.is_empty(),
        "failed scenarios:\n{}",
        failed.join("\n")
    );
}
