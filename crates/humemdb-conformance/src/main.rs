//! Print the outcome of every suite on the compiler of humemdb-cypher, and the TCK listing, as
//! Markdown.
//!
//! `cargo run -p humemdb-conformance` (CI appends it to the job summary).

use humemdb_conformance::{Suite, cypher::Compiler, markdown, run, tck};

fn main() -> Result<(), String> {
    let mut subject = Compiler;
    let mut results = Vec::new();
    for suite in Suite::all()? {
        results.extend(run(&suite, &mut subject)?);
    }
    println!("## Conformance cases\n");
    println!("{}", markdown("humemdb-cypher", &results));
    println!("## openCypher TCK, scenarios in the version 0 subset\n");
    let scenarios = tck::run(&mut subject)?;
    println!("{}", tck::markdown(&tck::Listing::load()?, &scenarios));
    Ok(())
}
