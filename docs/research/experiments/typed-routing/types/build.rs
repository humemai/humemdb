//! Take today's routing rules out of `src/routing.rs` and `src/analytics.rs`, so that "today" in the
//! report is the shipped code and not a copy of it.
use std::{env, fs, path::PathBuf};

fn between<'a>(text: &'a str, from: &str, to: &str) -> &'a str {
    let a = text.find(from).expect(from);
    let b = a + text[a..].find(to).expect(to);
    &text[a..b]
}

fn main() {
    let src = "../../../../../crates/humemdb/src";
    println!("cargo:rerun-if-changed={src}/routing.rs");
    println!("cargo:rerun-if-changed={src}/analytics.rs");
    let routing = fs::read_to_string(format!("{src}/routing.rs")).expect("routing.rs");
    let analytics = fs::read_to_string(format!("{src}/analytics.rs")).expect("analytics.rs");
    let code = [
        "#[derive(Debug, Default)]\n",
        &between(
            &routing,
            "pub(crate) struct Facts {",
            "/// The most texts whose column names",
        )
        .replacen("pub(crate) struct", "pub struct", 1),
        between(
            &routing,
            "#[derive(Debug, Clone, PartialEq)]\nenum Tok {",
            "\n#[cfg(test)]\nmod tests",
        ),
        "\n#[derive(Debug, Clone, Copy, PartialEq)]\n",
        between(&analytics, "pub(crate) enum Ty {", "struct Table {"),
    ]
    .concat();
    fs::write(
        PathBuf::from(env::var("OUT_DIR").unwrap()).join("today.rs"),
        code,
    )
    .unwrap();
}
