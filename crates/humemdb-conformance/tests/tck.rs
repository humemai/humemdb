//! The TCK listing agrees with its summary, uses only the four outcomes, and, while the stub is
//! the compiler, gives every representable scenario the outcome unsupported.

use humemdb_conformance::stub::RefuseAll;
use humemdb_conformance::tck::{Listing, OUTCOMES};
use humemdb_conformance::{Expected, Outcome, judge};

#[test]
fn the_listing_agrees_with_its_summary() {
    let l = Listing::load().unwrap();
    assert_eq!(
        l.scenarios_in_tck, 3878,
        "the census of docs/research/cypher-conformance-and-testing.md"
    );
    let groups = l.summary["groups"].as_object().unwrap();
    let counts = l.counts();
    assert_eq!(counts.len(), groups.len());
    for (g, c) in &counts {
        for (i, o) in OUTCOMES.iter().enumerate() {
            assert_eq!(groups[g][*o].as_u64().unwrap() as usize, c[i], "{g} {o}");
        }
    }
    let n: usize = counts.values().flatten().sum();
    assert_eq!(
        n,
        l.scenarios.len(),
        "a scenario with an outcome outside the four"
    );
    assert_eq!(
        l.summary["scenarios_in_scope"].as_u64().unwrap() as usize,
        n
    );
}

#[test]
fn every_representable_scenario_is_refused_by_the_stub() {
    let l = Listing::load().unwrap();
    let unknown = Expected::Rows {
        columns: vec![],
        rows: vec![],
    };
    for s in &l.scenarios {
        assert!(!s.query.trim().is_empty(), "{}", s.id);
        assert!(
            ["rows", "error", "side effects"].contains(&s.expects.as_str()),
            "{}",
            s.id
        );
        match s.outcome.as_str() {
            "unsupported" => {
                assert_eq!(
                    judge(&unknown, &RefuseAll.response(), false).0,
                    Outcome::Refused
                );
            }
            "not representable" => assert!(!s.reason.is_empty(), "{}: no reason", s.id),
            other => panic!("{}: {other} before the compiler exists", s.id),
        }
    }
}
