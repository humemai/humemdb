//! Every case on the compiler of `humemdb-cypher`, held to the outcomes in
//! `tests/compiler-outcomes.tsv`, so that a case that changes its outcome fails. After a change
//! that should move cases, write the file again with
//! `HUMEMDB_BLESS=1 cargo test -p humemdb-conformance --test compiler` and review its diff.
//! A wrong answer fails whatever the file says: blessing cannot make one pass.

use std::path::Path;

use humemdb_conformance::{Outcome, Suite, cypher::Compiler, run};

#[test]
fn every_case_keeps_its_outcome() {
    let mut lines = Vec::new();
    let mut wrong = Vec::new();
    for suite in Suite::all().unwrap() {
        for r in run(&suite, &mut Compiler).unwrap() {
            if r.outcome == Outcome::Wrong {
                wrong.push(format!(
                    "{}/{}: {}",
                    r.suite,
                    r.id,
                    r.detail.replace('\n', " ")
                ));
            }
            let detail: String = r
                .detail
                .replace(['\t', '\n'], " ")
                .chars()
                .take(240)
                .collect();
            lines.push(format!(
                "{}\t{}\t{}\t{detail}",
                r.suite,
                r.id,
                r.outcome.name()
            ));
        }
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/compiler-outcomes.tsv");
    let got = lines.join("\n") + "\n";
    if std::env::var_os("HUMEMDB_BLESS").is_some() {
        std::fs::write(&path, &got).unwrap();
    }
    let want = std::fs::read_to_string(&path).unwrap();
    let key = |t: &str| -> Vec<String> {
        t.lines()
            .map(|l| l.splitn(4, '\t').take(3).collect::<Vec<_>>().join("\t"))
            .collect()
    };
    let (want, got) = (key(&want), key(&got));
    let changed: Vec<String> = got
        .iter()
        .zip(&want)
        .filter(|(g, w)| g != w)
        .map(|(g, w)| format!("{g}, was {w}"))
        .collect();
    assert!(
        wrong.is_empty(),
        "cases with a wrong answer:\n{}\noutcomes changed:\n{}",
        wrong.join("\n"),
        changed.join("\n")
    );
    assert_eq!(got.len(), want.len(), "a case was added or removed");
    assert!(
        changed.is_empty(),
        "outcomes changed:\n{}",
        changed.join("\n")
    );
    assert!(wrong.is_empty(), "cases with a wrong answer: {wrong:?}");
}
