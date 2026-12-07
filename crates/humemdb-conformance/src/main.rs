//! Print the outcome of every suite on the compiler of humemdb-cypher, and the TCK listing, as
//! Markdown.
//!
//! `cargo run -p humemdb-conformance` (CI appends it to the job summary). It exits with an error,
//! after the tables, when a case or a scenario has a wrong answer.
//!
//! `--tck-report FILE` writes the TCK result of every scenario as JSON (`PASS`, `FAIL`, or `SKIP`
//! with its reason, `tck::report`), and `--tck-baseline FILE` (the `tests/tck-outcomes.tsv` of a
//! known state) fails the run when a scenario that passed there does not pass now (#107).

use humemdb_conformance::{Outcome, Suite, cypher::Compiler, markdown, run, tck, writes};

fn main() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let (mut report, mut baseline) = (None, None);
    while let Some(a) = args.next() {
        let slot = match a.as_str() {
            "--tck-report" => &mut report,
            "--tck-baseline" => &mut baseline,
            other => return Err(format!("unknown argument {other}")),
        };
        *slot = Some(args.next().ok_or(format!("{a} needs a file"))?);
    }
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
    let listing = tck::Listing::load()?;
    println!("{}", tck::markdown(&listing, &scenarios));
    if let Some(path) = report {
        let json = serde_json::to_string_pretty(&tck::report(&listing, &scenarios))
            .map_err(|e| e.to_string())?;
        std::fs::write(&path, json + "\n").map_err(|e| format!("{path}: {e}"))?;
    }
    let regressed = match baseline {
        Some(path) => {
            let text = std::fs::read_to_string(&path).map_err(|e| format!("{path}: {e}"))?;
            tck::regressions(&text, &scenarios)
        }
        None => Vec::new(),
    };
    // the nightly job runs this and no test, so a wrong answer has to fail the run here (#241)
    let cases = results
        .iter()
        .filter(|r| r.outcome == Outcome::Wrong)
        .map(|r| format!("{}/{}: {}", r.suite, r.id, r.detail));
    let failed = scenarios
        .iter()
        .filter(|r| r.outcome == "failed")
        .map(|r| format!("tck {}: {}", r.id, r.detail));
    let writes = written
        .iter()
        .filter(|r| r.outcome == Outcome::Wrong)
        .map(|r| format!("{}/{}: {}", r.suite, r.id, r.detail));
    let regressions = regressed.iter().map(|r| format!("tck regression {r}"));
    let wrong: Vec<String> = cases
        .chain(failed)
        .chain(writes)
        .chain(regressions)
        .collect();
    if wrong.is_empty() {
        return Ok(());
    }
    println!("## Wrong answers\n");
    for w in &wrong {
        println!("- {}", w.replace('\n', " "));
    }
    Err(format!("{} wrong answers, listed above", wrong.len()))
}
