#![no_main]
//! Parse, resolve, plan, render, and run arbitrary text on a fixture database, as `Compiler::answer`
//! does. A refusal and an error are fine; a panic, an abort, a stack overflow, an out of memory
//! (`-rss_limit_mb`), and a hang (`-timeout`) are findings.

use humemdb_conformance::cypher::{Compiler, prepare};
use humemdb_coverage_fuzz::fixtures;
use libfuzzer_sys::fuzz_target;
use serde_json::json;
use std::sync::OnceLock;

fuzz_target!(|data: &[u8]| {
    static FIXTURES: OnceLock<Vec<(String, humemdb_conformance::Fixture, humemdb_conformance::cypher::Adapted)>> =
        OnceLock::new();
    let all = FIXTURES.get_or_init(fixtures);
    let Some((first, rest)) = data.split_first() else {
        return;
    };
    let Ok(statement) = std::str::from_utf8(rest) else {
        return;
    };
    // the self test of the workflow: with FUZZ_CANARY set, a statement that has a LIMIT panics, so that
    // the run shows that a crash is found, minimized, and kept
    if std::env::var_os("FUZZ_CANARY").is_some() && statement.contains("LIMIT") {
        panic!("canary panic");
    }
    let (_, fixture, adapted) = &all[*first as usize % all.len()];
    let db = fixture.open().expect("the fixture opens");
    let mut adapted = adapted.clone();
    if prepare(&mut adapted, &db).is_err() {
        return;
    }
    let _ = Compiler.answer(statement, &json!({}), &adapted, &db);
});
