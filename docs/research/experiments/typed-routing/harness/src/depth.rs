//! How deep each parser goes before it refuses, takes too long, or kills the process. Every try is a
//! child process, on a thread with a stated stack size.

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::json;

const SHAPES: [&str; 11] = [
    "brackets",
    "not",
    "minus",
    "scalar-subquery",
    "from-subquery",
    "concat-chain",
    "and-chain",
    "function-calls",
    "case",
    "in-subquery",
    "union-chain",
];
const MAX: usize = 200_000;

fn text(shape: &str, n: usize) -> String {
    let rep = |s: &str| s.repeat(n);
    match shape {
        "brackets" => format!("SELECT {}1{}", rep("("), rep(")")),
        "not" => format!("SELECT {}1", rep("NOT ")),
        "minus" => format!("SELECT {}1", rep("- ")),
        "scalar-subquery" => format!("SELECT {}1{}", rep("(SELECT "), rep(")")),
        "from-subquery" => format!("{}SELECT 1{}", rep("SELECT * FROM ("), rep(")")),
        "concat-chain" => format!("SELECT 1{}", rep(" || 1")),
        "and-chain" => format!("SELECT 1{}", rep(" AND 1")),
        "function-calls" => format!("SELECT {}1{}", rep("abs("), rep(")")),
        "case" => format!("SELECT {}1{}", rep("CASE WHEN 1 THEN "), rep(" END")),
        "in-subquery" => format!("SELECT {}1{}", rep("1 IN (SELECT "), rep(")")),
        "union-chain" => format!("SELECT 1{}", rep(" UNION ALL SELECT 1")),
        _ => panic!("shape"),
    }
}

/// Exit code 0: done. 3: refused with an error. Anything else: the process died.
pub fn child(parser: &str, shape: &str, n: usize, action: &str, stack_kib: usize) {
    let sql = text(shape, n);
    let (parser, action) = (parser.to_string(), action.to_string());
    let t = std::thread::Builder::new()
        .stack_size(stack_kib * 1024)
        .spawn(move || one(&parser, &sql, &action))
        .unwrap();
    std::process::exit(t.join().unwrap_or(4));
}

fn one(parser: &str, sql: &str, action: &str) -> i32 {
    match parser {
        "sqlite" => {
            let c = rusqlite::Connection::open_in_memory().unwrap();
            match c.prepare(sql) {
                Ok(_) => 0,
                Err(_) => 3,
            }
        }
        "sqlite3-parser" => {
            use fallible_iterator::FallibleIterator as _;
            use sqlite3_parser::{Bump, lexer::sql::Parser};
            let bump = Bump::new();
            let mut p = Parser::new(&bump, sql.as_bytes());
            let tree = match p.next() {
                Ok(Some(c)) => c,
                _ => return 3,
            };
            match action {
                "debug" => std::hint::black_box(format!("{tree:?}").len()),
                "print" => std::hint::black_box(tree.to_string().len()),
                _ => 0,
            };
            drop(tree);
            0
        }
        "sqlparser" | "sqlparser-no-limit" => {
            let d = sqlparser::dialect::SQLiteDialect {};
            let p = sqlparser::parser::Parser::new(&d);
            let p = if parser == "sqlparser" {
                p
            } else {
                p.with_recursion_limit(10 * MAX)
            };
            let tree = match p.try_with_sql(sql).and_then(|mut p| p.parse_statements()) {
                Ok(t) => t,
                Err(_) => return 3,
            };
            match action {
                "debug" => std::hint::black_box(format!("{tree:?}").len()),
                "print" => std::hint::black_box(tree[0].to_string().len()),
                _ => 0,
            };
            drop(tree);
            0
        }
        "syntaqlite" => {
            use syntaqlite_syntax::{ParseOutcome, Parser};
            let p = Parser::new();
            let mut s = p.parse(sql);
            match s.next() {
                ParseOutcome::Ok(st) => {
                    match action {
                        "debug" => std::hint::black_box(format!("{:?}", st.root()).len()),
                        _ => 0,
                    };
                    0
                }
                _ => 3,
            }
        }
        _ => panic!("parser"),
    }
}

/// `ok`, `refused`, `died`, or `slow` (over 5 s).
fn attempt(parser: &str, shape: &str, n: usize, action: &str, stack: usize) -> (&'static str, f64) {
    let start = Instant::now();
    let mut c = Command::new(std::env::current_exe().unwrap())
        .args([
            "depth-child",
            parser,
            shape,
            &n.to_string(),
            action,
            &stack.to_string(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    loop {
        if let Some(s) = c.try_wait().unwrap() {
            let t = start.elapsed().as_secs_f64();
            return match s.code() {
                Some(0) => ("ok", t),
                Some(3) => ("refused", t),
                _ => ("died", t),
            };
        }
        if start.elapsed() > Duration::from_secs(5) {
            c.kill().unwrap();
            c.wait().unwrap();
            return ("slow", 5.0);
        }
        std::thread::sleep(Duration::from_micros(500));
    }
}

/// The largest depth that works, and what happens one step further.
fn search(parser: &str, shape: &str, action: &str, stack: usize) -> (usize, &'static str) {
    let (mut good, mut bad, mut how) = (0, MAX + 1, "");
    let mut n = 8;
    while n < bad {
        match attempt(parser, shape, n, action, stack).0 {
            "ok" => good = n,
            other => (bad, how) = (n, other),
        }
        if how.is_empty() {
            if n == MAX {
                break;
            }
            n = (n * 4).min(MAX);
        } else {
            break;
        }
    }
    while bad <= MAX && bad - good > 1 {
        let mid = good + (bad - good) / 2;
        match attempt(parser, shape, mid, action, stack).0 {
            "ok" => good = mid,
            other => (bad, how) = (mid, other),
        }
    }
    (
        good,
        if how.is_empty() {
            "no-limit-found"
        } else {
            how
        },
    )
}

pub fn run(results: &str) {
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    // what an earlier, stopped run already measured is kept
    let mut out: Vec<serde_json::Value> =
        std::fs::read_to_string(format!("{results}/depth-{profile}.json"))
            .ok()
            .and_then(|t| serde_json::from_str(&t).ok())
            .unwrap_or_default();
    let all: &[&str] = &["parse", "debug", "print"];
    for (parser, actions) in [
        ("sqlite", &all[..1]),
        ("sqlite3-parser", all),
        // no printer; its `dump` indents each level, so its output grows with the square of the depth
        ("syntaqlite", &all[..2]),
        ("sqlparser", all),
        // only to see what its own limit protects from
        ("sqlparser-no-limit", &all[..1]),
    ] {
        if parser == "sqlparser-no-limit" && cfg!(debug_assertions) {
            continue;
        }
        for action in actions {
            for stack in [2048, 8192] {
                let done = |o: &serde_json::Value| {
                    o["parser"] == parser && o["action"] == *action && o["stack_kib"] == stack
                };
                if out.iter().any(done) {
                    continue;
                }
                for shape in SHAPES {
                    let (max, then) = search(parser, shape, action, stack);
                    out.push(json!({"parser": parser, "action": action, "stack_kib": stack, "shape": shape, "max": max, "then": then}));
                }
                eprintln!("{parser} {action} {stack}");
                // written as it goes: the last parsers are slow
                std::fs::write(
                    format!("{results}/depth-{profile}.json"),
                    serde_json::to_string_pretty(&out).unwrap(),
                )
                .unwrap();
            }
        }
    }
}
