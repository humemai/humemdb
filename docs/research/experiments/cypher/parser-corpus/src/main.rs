//! Parse the agent Cypher corpus with the parser candidates, and locate the errors they report.
//!
//! `parser-corpus corpus <cases.jsonl>`   one JSON line per (parser, case): verdict, error offset, time
//! `parser-corpus hostile <parser> <kind> <n>`   one hostile input in this process, on the main thread
//!
//! `cases.jsonl` is written by `corpus_cases.py`: each line has `id`, `mutation` (`none` for the
//! statement as sent), `expected` (byte offset of the fault, or null) and `q`.
//! "accept" means the crate's public parse entry point returned a tree with no error.
//! The error offset is a byte offset into `q`, from the crate's typed error (a span, or a line and
//! a column that are converted here); it is null when the crate gives no position.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Instant;

const PARSERS: [&str; 4] = ["decypher", "open-cypher", "opencypher", "relate-parser"];

/// Byte offset of a 1-based line and a 1-based column counted in characters.
fn offset_of(q: &str, line: usize, col: usize) -> usize {
    let mut start = 0;
    for (i, l) in q.split_inclusive('\n').enumerate() {
        if i + 1 == line {
            return start
                + l.chars()
                    .take(col.saturating_sub(1))
                    .map(char::len_utf8)
                    .sum::<usize>();
        }
        start += l.len();
    }
    q.len()
}

/// Ok, or Err with the message and the byte offset of the error when the crate gives one.
fn parse(parser: &str, q: &str) -> Result<(), (String, Option<usize>)> {
    match parser {
        "decypher" => decypher::parse(q)
            .map(|_| ())
            .map_err(|e| (e.to_string(), Some(e.span.start))),
        "open-cypher" => open_cypher::parse(q).map(|_| ()).map_err(|e| {
            let first = e.diagnostics().first();
            (
                first.map_or_else(|| format!("{e:?}"), |d| d.message.clone()),
                first.map(|d| d.primary_span.start),
            )
        }),
        "opencypher" => opencypher::parse(q)
            .map(|_| ())
            .map_err(|e| (e.message.clone(), Some(e.span.start))),
        "relate-parser" => relate_parser::parse(q).map(|_| ()).map_err(|e| {
            (
                e.message.clone(),
                (e.line > 0).then(|| offset_of(q, e.line, e.col)),
            )
        }),
        other => Err((format!("unknown parser {other}"), None)),
    }
}

fn verdict(parser: &str, q: &str) -> (&'static str, String, Option<usize>) {
    match catch_unwind(AssertUnwindSafe(|| parse(parser, q))) {
        Ok(Ok(())) => ("accept", String::new(), None),
        Ok(Err((m, at))) => ("reject", m, at),
        Err(_) => ("panic", String::new(), None),
    }
}

fn hostile(kind: &str, n: usize) -> String {
    match kind {
        "nested" => format!("RETURN {}1{}", "(".repeat(n), ")".repeat(n)),
        "or" => format!(
            "MATCH (n) WHERE {} RETURN n",
            (0..n)
                .map(|i| format!("n.p = {i}"))
                .collect::<Vec<_>>()
                .join(" OR ")
        ),
        other => panic!("unknown kind {other}"),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    std::panic::set_hook(Box::new(|_| {}));
    match args.get(1).map(String::as_str) {
        Some("hostile") => {
            let n: usize = args[4].parse().expect("n");
            let q = hostile(&args[3], n);
            let (v, m, _) = verdict(&args[2], &q);
            println!(
                "{}\t{}\t{}\t{v}\t{}",
                args[2],
                args[3],
                n,
                m.chars().take(120).collect::<String>()
            );
        }
        Some("corpus") => {
            let data = std::fs::read_to_string(&args[2]).expect("read cases");
            for line in data.lines() {
                let c: serde_json::Value = serde_json::from_str(line).expect("json");
                let q = c["q"].as_str().expect("q");
                for p in PARSERS {
                    let start = Instant::now();
                    let (v, m, at) = verdict(p, q);
                    let us = start.elapsed().as_micros() as u64;
                    println!(
                        "{}",
                        serde_json::json!({"parser": p, "id": c["id"], "kind": c["kind"], "v0": c["v0"],
                            "mutation": c["mutation"], "expected": c["expected"], "verdict": v, "at": at,
                            "us": us, "msg": m.chars().take(200).collect::<String>()})
                    );
                }
            }
        }
        _ => eprintln!(
            "usage: parser-corpus corpus <cases.jsonl> | hostile <parser> <nested|or> <n>"
        ),
    }
}
