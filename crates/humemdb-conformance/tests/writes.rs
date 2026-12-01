//! The write cases of `fixtures/writes`: each fixture holds the graph Neo4j held, the compiler
//! keeps the outcomes in `tests/writes-outcomes.tsv` (write the file again with
//! `HUMEMDB_BLESS=1 cargo test -p humemdb-conformance --test writes` and review its diff; a wrong
//! answer fails whatever the file says), and the judge passes a write that is right and fails one
//! that is not.

use std::path::Path;

use humemdb_conformance::writes::{
    Counters, Statement, WriteResponse, WriteSubject, WriteSuite, export, known_wrong, run,
    run_case,
};
use humemdb_conformance::{Fixture, Outcome, cypher::Compiler};
use rusqlite::Connection;

#[test]
fn every_fixture_holds_the_graph_neo4j_held() {
    let suite = WriteSuite::load().unwrap();
    for (name, graph) in &suite.graphs {
        let fixture = &suite.fixtures[name];
        let db = fixture.open().unwrap();
        let got = export(&db, &fixture.mapping).unwrap().signature().unwrap();
        assert_eq!(got, graph.signature().unwrap(), "{name}");
    }
}

#[test]
fn every_write_case_keeps_its_outcome() {
    let suite = WriteSuite::load().unwrap();
    let mut lines = Vec::new();
    let mut wrong = Vec::new();
    for (case, r) in suite.cases.iter().zip(run(&suite, &mut Compiler).unwrap()) {
        let detail: String = r
            .detail
            .replace(['\t', '\n'], " ")
            .chars()
            .take(240)
            .collect();
        if r.outcome == Outcome::Wrong && !known_wrong(case, &detail) {
            wrong.push(format!("{}: {detail}", r.id));
        }
        lines.push(format!("{}\t{}\t{detail}", r.id, r.outcome.name()));
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/writes-outcomes.tsv");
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
    assert!(
        wrong.is_empty(),
        "cases with a wrong answer:\n{}",
        wrong.join("\n")
    );
    assert_eq!(key(&got), key(&want), "outcomes changed");
}

/// Runs the SQL it holds in place of the statement, and reports the counters it holds.
struct HandSql {
    sql: &'static str,
    answer: WriteResponse,
}

impl WriteSubject for HandSql {
    fn write(&mut self, _: &Statement, _: &Fixture, db: &Connection) -> WriteResponse {
        db.execute_batch(self.sql).unwrap();
        self.answer.clone()
    }
}

#[test]
fn the_judge_passes_a_right_write_and_fails_the_others() {
    let suite = WriteSuite::load().unwrap();
    let case = suite
        .cases
        .iter()
        .find(|c| c.id == "semantics.create_node")
        .unwrap();
    let done = |nodes_created| WriteResponse::Done {
        columns: Vec::new(),
        rows: Vec::new(),
        counters: Counters {
            nodes_created,
            properties_set: 2,
            ..Counters::default()
        },
    };
    let refused = WriteResponse::Refused {
        feature: "write.create.node".into(),
        fix: "a fix".into(),
    };
    let outcome = |sql, answer| {
        let mut subject = HandSql { sql, answer };
        run_case(case, &suite.fixtures[&case.fixture], &mut subject)
            .unwrap()
            .0
    };
    let insert = "INSERT INTO person(id, name) VALUES (7, 'Gus')";
    assert_eq!(outcome(insert, done(1)), Outcome::SameAnswer);
    assert_eq!(outcome(insert, done(2)), Outcome::Wrong, "counters");
    assert_eq!(outcome("", done(1)), Outcome::Wrong, "graph");
    assert_eq!(outcome("", refused.clone()), Outcome::Refused);
    assert_eq!(
        outcome(insert, refused),
        Outcome::Wrong,
        "a refusal that wrote"
    );
}
