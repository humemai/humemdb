//! Take the random statement generator out of `tests/differential.rs`, so that it is the test's own
//! generator and not a copy of it.
use std::{env, fs, path::PathBuf};

fn between<'a>(text: &'a str, from: &str, to: &str) -> &'a str {
    let a = text.find(from).expect("start of the generator");
    let b = a + text[a..].find(to).expect("end of the generator");
    &text[a..b]
}

fn main() {
    let test = "../../../../../crates/humemdb/tests/differential.rs";
    println!("cargo:rerun-if-changed={test}");
    let text = fs::read_to_string(test).expect("differential.rs");
    let code = [
        between(
            &text,
            "struct Lcg(u64);",
            "#[derive(Default)]\nstruct Tally",
        ),
        between(&text, "const INT_EDGES", "fn env_num"),
    ]
    .concat();
    fs::write(
        PathBuf::from(env::var("OUT_DIR").unwrap()).join("gen.rs"),
        code,
    )
    .unwrap();
}
