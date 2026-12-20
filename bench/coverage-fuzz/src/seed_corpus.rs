//! `seed-corpus DIR`: one file per statement of the conformance suites (the first byte is the index
//! of its fixture, then the statement), so that the fuzzer starts from statements that compile.

use humemdb_conformance::Suite;
use humemdb_coverage_fuzz::fixtures;

fn main() {
    let dir = std::env::args().nth(1).expect("seed-corpus DIR");
    std::fs::create_dir_all(&dir).expect("the corpus directory");
    let names: Vec<String> = fixtures().into_iter().map(|(n, _, _)| n).collect();
    let mut written = 0usize;
    for suite in Suite::all().expect("suites load") {
        for (i, case) in suite.cases.iter().enumerate() {
            let key = format!("{}/{}", suite.name, case.fixture);
            let Some(index) = names.iter().position(|n| *n == key) else {
                continue;
            };
            let mut bytes = vec![index as u8];
            bytes.extend_from_slice(case.statement.as_bytes());
            std::fs::write(format!("{dir}/{}-{i}", suite.name), bytes).expect("a seed");
            written += 1;
        }
    }
    // statements that the fuzzer found slow, kept as seeds: a long variable-length path whose
    // compile took seconds in the instrumented build (#796). They read the composite-key
    // fixture of the paths suite, `Item` and `LINK`.
    let slow = [
        "MATCH path = (a:Item)-[:LINK*..64]->(b:Item) RETURN a.k1 AS a1, a.k2TCH  AS a2, b.k1",
        "MATCH path = (a:Item)-[:LINK*..64]->(b:Item) RETURN a.k1 AS a1, a.k2TCH  AS a2, b.kci1",
    ];
    let index = names
        .iter()
        .position(|n| n == "paths/comp")
        .expect("the fixture paths/comp");
    for (i, statement) in slow.iter().enumerate() {
        let mut bytes = vec![index as u8];
        bytes.extend_from_slice(statement.as_bytes());
        std::fs::write(format!("{dir}/slow-{i}"), bytes).expect("a seed");
        written += 1;
    }
    println!("{written} seeds in {dir}");
}
