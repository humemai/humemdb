//! Print the outcome of every suite on the compiler of humemdb-cypher, and the TCK listing, as
//! Markdown.
//!
//! `cargo run -p humemdb-conformance` (CI appends it to the job summary). It exits with an error,
//! after the tables, when a case or a scenario has a wrong answer.

use humemdb_conformance::{Outcome, Suite, cypher::Compiler, markdown, run, tck, writes};

fn main() -> Result<(), String> {
    let mut subject = Compiler;
    let mut results = Vec::new();
    for suite in Suite::all()? {
        results.extend(run(&suite, &mut subject)?);
    }
    println!("## Conformance cases\n");
    println!("{}", markdown("humemdb-cypher", &results));
    println!("## Write cases\n");
    let write_suite = writes::WriteSuite::load()?;
    let written = writes::run(&write_suite, &mut subject)?;
    println!("{}", markdown("humemdb-cypher", &written));
    println!("## openCypher TCK, scenarios in the version 0 subset\n");
    let scenarios = tck::run(&mut subject)?;
    println!("{}", tck::markdown(&tck::Listing::load()?, &scenarios));
    // the nightly job runs this and no test, so a wrong answer has to fail the run here (#241)
    let cases = results
        .iter()
        .filter(|r| r.outcome == Outcome::Wrong)
        .map(|r| format!("{}/{}: {}", r.suite, r.id, r.detail));
    let failed = scenarios
        .iter()
        .filter(|r| r.outcome == "failed")
        .map(|r| format!("tck {}: {}", r.id, r.detail));
    let writes = write_suite
        .cases
        .iter()
        .zip(&written)
        .filter(|(c, r)| r.outcome == Outcome::Wrong && !writes::known_wrong(c, &r.detail))
        .map(|(_, r)| format!("{}/{}: {}", r.suite, r.id, r.detail));
    let wrong: Vec<String> = cases.chain(failed).chain(writes).collect();
    if wrong.is_empty() {
        return Ok(());
    }
    println!("## Wrong answers\n");
    for w in &wrong {
        println!("- {}", w.replace('\n', " "));
    }
    Err(format!("{} wrong answers, listed above", wrong.len()))
}
