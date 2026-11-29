//! Parse every openCypher TCK query and every LDBC SNB interactive query with candidate crates.
//!
//! `parser-eval all <queries.jsonl>`      prints one JSON line per (parser, query)
//! `parser-eval one <parser> <file>`      parses one file and prints the verdict and the error text
//!
//! "accept" means the crate's public parse entry point returned a tree with no error diagnostics.

use std::collections::HashSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Instant;

const PARSERS: [&str; 7] = [
    "decypher",
    "open-cypher",
    "kyu-parser",
    "uni-cypher",
    "cypher-parser",
    "drasi-query-cypher",
    "cyrs-syntax",
];

struct DrasiConfig;
impl drasi_query_ast::api::QueryConfiguration for DrasiConfig {
    fn get_aggregating_function_names(&self) -> HashSet<String> {
        ["count", "sum", "min", "max", "avg", "collect"]
            .iter()
            .map(|s| s.to_string())
            .collect()
    }
}

fn parse(parser: &str, q: &str) -> Result<(), String> {
    match parser {
        "decypher" => decypher::parse(q).map(|_| ()).map_err(|e| e.to_string()),
        "open-cypher" => open_cypher::parse(q)
            .map(|_| ())
            .map_err(|e| format!("{e}")),
        "kyu-parser" => {
            let r = kyu_parser::parse(q);
            if r.errors.is_empty() && r.ast.is_some() {
                Ok(())
            } else {
                Err(r.errors.first().map_or_else(
                    || "no tree".to_string(),
                    |e| format!("{} at {:?}", e.message, e.span),
                ))
            }
        }
        "uni-cypher" => uni_cypher::parse(q).map(|_| ()).map_err(|e| e.to_string()),
        "cypher-parser" => cypher_parser::parse(q)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "drasi-query-cypher" => drasi_query_cypher::parse(q, &DrasiConfig)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "cyrs-syntax" => {
            let p = cyrs_syntax::parse(q);
            match p.errors().first() {
                None => Ok(()),
                Some(e) => Err(format!("{e:?}")),
            }
        }
        other => Err(format!("unknown parser {other}")),
    }
}

fn verdict(parser: &str, q: &str) -> (&'static str, String) {
    match catch_unwind(AssertUnwindSafe(|| parse(parser, q))) {
        Ok(Ok(())) => ("accept", String::new()),
        Ok(Err(e)) => ("reject", e),
        Err(_) => ("panic", String::new()),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    std::panic::set_hook(Box::new(|_| {}));
    if args.get(1).map(String::as_str) == Some("one") {
        let parser = args[2].clone();
        let q = std::fs::read_to_string(&args[3]).expect("read query");
        // the default main thread stack (8 MiB), as a library caller would have it
        let start = Instant::now();
        let (v, e) = verdict(&parser, &q);
        println!(
            "{parser}\t{v}\t{} us\n{}",
            start.elapsed().as_micros(),
            e.chars().take(600).collect::<String>()
        );
        return;
    }
    let data = std::fs::read_to_string(&args[2]).expect("read queries");
    let child = std::thread::Builder::new()
        .stack_size(256 << 20)
        .spawn(move || {
            for line in data.lines() {
                let v: serde_json::Value = serde_json::from_str(line).expect("json");
                let q = v["q"].as_str().expect("q");
                for p in PARSERS {
                    let start = Instant::now();
                    let (verd, err) = verdict(p, q);
                    let us = start.elapsed().as_micros() as u64;
                    println!(
                        "{}",
                        serde_json::json!({"parser": p, "source": v["source"], "id": v["id"], "error": v["error"],
                            "group": v["group"], "v0": v["v0"], "verdict": verd, "us": us,
                            "msg": err.chars().take(200).collect::<String>()})
                    );
                }
            }
        })
        .expect("spawn");
    child.join().expect("join");
}
