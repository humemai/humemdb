//! Print the outcome of every suite on the stub compiler, and the TCK listing, as Markdown.
//!
//! `cargo run -p humemdb-conformance` (CI appends it to the job summary).

use humemdb_conformance::{Suite, markdown, run, stub::RefuseAll, tck};

fn main() -> Result<(), String> {
    let mut subject = RefuseAll;
    let mut results = Vec::new();
    for suite in Suite::all()? {
        results.extend(run(&suite, &mut subject)?);
    }
    println!("## Conformance cases\n");
    println!("{}", markdown("stub (refuses everything)", &results));
    println!("## openCypher TCK, scenarios in the version 0 subset\n");
    println!("{}", tck::markdown(&tck::Listing::load()?));
    Ok(())
}
