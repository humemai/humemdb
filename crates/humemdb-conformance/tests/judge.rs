//! The comparison: a subject that gives back Neo4j's own answer matches on every case, and the
//! ways to be wrong are caught.

use humemdb_conformance::{Case, Expected, Fixture, Outcome, Response, Subject, Suite, judge, run};
use rusqlite::Connection;
use serde_json::json;

struct Echo;

impl Subject for Echo {
    fn name(&self) -> &str {
        "echo of the recorded answer"
    }
    fn run(&mut self, case: &Case, _: &Fixture, _: &Connection) -> Response {
        match &case.expected {
            Expected::Rows { columns, rows } => {
                let mut rows = rows.clone();
                if !case.ordered {
                    rows.reverse();
                }
                Response::Rows {
                    columns: columns.clone(),
                    rows,
                }
            }
            Expected::Error { class, message, .. } => Response::Error {
                class: class.clone(),
                message: message.clone(),
            },
        }
    }
}

struct Panics;

impl Subject for Panics {
    fn name(&self) -> &str {
        "panics"
    }
    fn run(&mut self, _: &Case, _: &Fixture, _: &Connection) -> Response {
        panic!("on purpose")
    }
}

#[test]
fn the_recorded_answer_matches_itself() {
    for suite in Suite::all().unwrap() {
        for r in run(&suite, &mut Echo).unwrap() {
            assert!(
                matches!(r.outcome, Outcome::SameAnswer | Outcome::SameError),
                "{} {}: {:?} {}",
                r.suite,
                r.id,
                r.outcome,
                r.detail
            );
        }
    }
}

#[test]
fn a_panic_is_wrong() {
    let suite = Suite::load("graph-ab").unwrap();
    let results = run(&suite, &mut Panics).unwrap();
    assert!(results.iter().all(|r| r.outcome == Outcome::Wrong));
}

fn rows(columns: &[&str], rows: serde_json::Value) -> (Expected, Response) {
    let columns: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
    let rows: Vec<Vec<serde_json::Value>> = serde_json::from_value(rows).unwrap();
    (
        Expected::Rows {
            columns: columns.clone(),
            rows: rows.clone(),
        },
        Response::Rows { columns, rows },
    )
}

#[test]
fn the_ways_to_be_wrong() {
    let (want, _) = rows(&["x"], json!([[1], [2]]));
    let check = |got: serde_json::Value, ordered: bool| {
        let (_, r) = rows(&["x"], got);
        judge(&want, &r, ordered).0
    };
    assert_eq!(check(json!([[2], [1]]), false), Outcome::SameAnswer);
    assert_eq!(
        check(json!([[2], [1]]), true),
        Outcome::Wrong,
        "order under ORDER BY"
    );
    assert_eq!(
        check(json!([[1], [2], [2]]), false),
        Outcome::Wrong,
        "a multiset, not a set"
    );
    assert_eq!(
        check(json!([[1.0], [2]]), false),
        Outcome::Wrong,
        "1.0 is not 1"
    );
    assert_eq!(
        check(json!([[true], [2]]), false),
        Outcome::Wrong,
        "true is not 1"
    );
    let (_, renamed) = rows(&["y"], json!([[1], [2]]));
    assert_eq!(
        judge(&want, &renamed, false).0,
        Outcome::Wrong,
        "column names"
    );
    let raised = Response::Error {
        class: "ArithmeticError".into(),
        message: "/ by zero".into(),
    };
    assert_eq!(judge(&want, &raised, false).0, Outcome::Wrong);
    let no_fix = Response::Refused {
        feature: "read.unwind".into(),
        fix: " ".into(),
    };
    assert_eq!(
        judge(&want, &no_fix, false).0,
        Outcome::Wrong,
        "a refusal names its fix"
    );
    let refused = Response::Refused {
        feature: "read.unwind".into(),
        fix: "use a list parameter".into(),
    };
    assert_eq!(judge(&want, &refused, false).0, Outcome::Refused);
    let error = Expected::Error {
        code: "Neo.ClientError.Statement.ArithmeticError".into(),
        class: "ArithmeticError".into(),
        message: "/ by zero".into(),
    };
    assert_eq!(judge(&error, &raised, false).0, Outcome::SameError);
    let other = Response::Error {
        class: "TypeError".into(),
        message: String::new(),
    };
    assert_eq!(
        judge(&error, &other, false).0,
        Outcome::Wrong,
        "another error class"
    );
    let (_, answered) = rows(&["x"], json!([[null]]));
    assert_eq!(
        judge(&error, &answered, false).0,
        Outcome::Wrong,
        "null where Neo4j raised"
    );
    assert_eq!(
        check(json!([[1.0000000000001], [2]]), false),
        Outcome::Wrong
    );
    let (fwant, _) = rows(&["x"], json!([[0.1]]));
    let (_, fgot) = rows(&["x"], json!([[0.10000000000000002]]));
    assert_eq!(
        judge(&fwant, &fgot, false).0,
        Outcome::SameAnswer,
        "floats to 12 digits"
    );
}
