//! Mutation fuzzing of the Cypher path (humemdb#107, "parser and compiler fuzzing: panics and
//! hangs"). Every statement of the conformance suites is a seed. A mutated statement goes through
//! `Compiler::answer` (parse, resolve, plan, render, and run on the seed's fixture database,
//! opened fresh for each input), in a thread with a time limit. A panic, a hang, and a slow input
//! are written to `findings.jsonl`; a panic is shrunk by deleting tokens while it stays the same
//! panic. A process abort (out of memory, stack overflow) leaves `current.txt`, which the run
//! script keeps.
//!
//! Usage: humemdb-fuzz --out DIR [--seed N] [--iters N] [--seconds N] [--timeout-ms N]
//!                     [--suites a,b] [--tiny]
use humemdb_conformance::Suite;
use humemdb_conformance::cypher::{Adapted, Compiler, adapt, prepare};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }
}

const WORDS: &[&str] = &[
    "MATCH",
    "OPTIONAL",
    "WHERE",
    "RETURN",
    "WITH",
    "UNWIND",
    "ORDER",
    "BY",
    "SKIP",
    "LIMIT",
    "AS",
    "DISTINCT",
    "AND",
    "OR",
    "XOR",
    "NOT",
    "IN",
    "IS",
    "NULL",
    "STARTS",
    "ENDS",
    "CONTAINS",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "EXISTS",
    "COUNT",
    "COLLECT",
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "CREATE",
    "MERGE",
    "SET",
    "REMOVE",
    "DELETE",
    "DETACH",
    "ON",
    "CALL",
    "YIELD",
    "UNION",
    "ALL",
    "ASC",
    "DESC",
    "INDEX",
    "CONSTRAINT",
    "FOR",
    "REQUIRE",
    "UNIQUE",
    "VECTOR",
    "FULLTEXT",
    "DROP",
    "SEARCH",
    "true",
    "false",
    "null",
    "size",
    "id",
    "labels",
    "type",
    "properties",
    "coalesce",
    "toInteger",
    "toFloat",
    "toString",
    "date",
    "datetime",
    "duration",
    "point",
    "range",
    "head",
    "last",
    "keys",
    "nodes",
    "relationships",
    "length",
    "reduce",
    "all",
    "any",
    "none",
    "single",
    "abs",
    "ceil",
    "floor",
    "round",
    "sqrt",
    "rand",
    "substring",
    "split",
    "replace",
    "trim",
    "(",
    ")",
    "[",
    "]",
    "{",
    "}",
    ":",
    ",",
    ".",
    "..",
    "*",
    "+",
    "-",
    "/",
    "%",
    "^",
    "=",
    "<>",
    "<",
    ">",
    "<=",
    ">=",
    "=~",
    "|",
    "->",
    "<-",
    "--",
    "-->",
    "<--",
    "$p",
    "$x",
    "$1",
    "`a b`",
    "``",
    "0",
    "1",
    "-1",
    "9223372036854775807",
    "-9223372036854775808",
    "9223372036854775808",
    "1e308",
    "1e400",
    "-0.0",
    "0.0",
    "0x7fffffff",
    "0o17",
    ".5",
    "5.",
    "1_000",
    "'a'",
    "''",
    "'\\u00e9'",
    "\"\"",
    "\"x\\\"y\"",
    "'\u{0}'",
    "'\u{feff}'",
    "'\u{1F600}'",
    "'\\'",
    "/*",
    "*/",
    "//",
    ";",
    "\u{0}",
    "\u{ffff}",
    "\u{202e}",
    "\u{0301}",
    "\u{1F600}",
    "é",
    "ß",
    "İ",
];

fn tokens(s: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut class = 0u8;
    for c in s.chars() {
        let k = if c.is_alphanumeric() || c == '_' {
            1
        } else if c.is_whitespace() {
            2
        } else {
            3
        };
        if !cur.is_empty() && (k != class || k == 3) {
            out.push(std::mem::take(&mut cur));
        }
        class = k;
        cur.push(c);
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

struct Seed {
    id: String,
    suite: String,
    fixture: String,
    statement: String,
    params: Value,
}

fn mutate(rng: &mut Rng, seed: &Seed, all: &[Seed], names: &[String]) -> String {
    let mut t = tokens(&seed.statement);
    let rounds = if rng.below(2) == 0 {
        1
    } else {
        1 + rng.below(4)
    };
    for _ in 0..rounds {
        if t.is_empty() {
            t.push("MATCH".into());
        }
        let i = rng.below(t.len());
        match rng.below(12) {
            0 => {
                t.remove(i);
            }
            1 => {
                let x = t[i].clone();
                t.insert(i, x);
            }
            2 if i + 1 < t.len() => t.swap(i, i + 1),
            3 => t[i] = WORDS[rng.below(WORDS.len())].to_string(),
            4 => t.insert(i, WORDS[rng.below(WORDS.len())].to_string()),
            5 => {
                // a character of one token replaced
                let mut cs: Vec<char> = t[i].chars().collect();
                if !cs.is_empty() {
                    let j = rng.below(cs.len());
                    cs[j] = match rng.below(4) {
                        0 => (b' ' + rng.below(95) as u8) as char,
                        1 => char::from_u32(0x80 + rng.below(0x2000) as u32).unwrap_or('?'),
                        2 => '\u{0}',
                        _ => char::from_u32(0x1F600 + rng.below(80) as u32).unwrap_or('?'),
                    };
                    t[i] = cs.into_iter().collect();
                }
            }
            6 => t.truncate(i),
            7 => {
                let o = &all[rng.below(all.len())];
                let ot = tokens(&o.statement);
                let j = rng.below(ot.len().max(1));
                t.truncate(i);
                t.extend(ot.into_iter().skip(j));
            }
            8 => {
                // a span repeated
                let len = 1 + rng.below(6);
                let end = (i + len).min(t.len());
                let span: Vec<String> = t[i..end].to_vec();
                let k = 2 + rng.below(40);
                let mut rep = Vec::new();
                for _ in 0..k {
                    rep.extend(span.iter().cloned());
                }
                for (n, x) in rep.into_iter().enumerate() {
                    t.insert(i + n, x);
                }
            }
            9 => {
                // deep nesting around one token
                let d = 1 + rng.below(300);
                let (open, close) = match rng.below(4) {
                    0 => ("(", ")"),
                    1 => ("[", "]"),
                    2 => ("NOT ", ""),
                    _ => ("-", ""),
                };
                t[i] = format!("{}{}{}", open.repeat(d), t[i], close.repeat(d));
            }
            10 => t[i] = names[rng.below(names.len())].clone(),
            _ => t.insert(i, names[rng.below(names.len())].clone()),
        }
        if t.iter().map(|x| x.len()).sum::<usize>() > 60_000 {
            t.truncate(t.len() / 2);
        }
    }
    t.concat()
}

#[derive(Clone, Debug, PartialEq)]
enum Outcome {
    Done(bool),
    Panic(String),
}

static LOCATION: Mutex<Option<String>> = Mutex::new(None);

struct Ctx {
    fixtures: BTreeMap<(String, String), (Arc<humemdb_conformance::Fixture>, Adapted)>,
}

fn run_one(
    ctx: &Arc<Ctx>,
    seed: &Seed,
    statement: String,
    timeout: Duration,
) -> (Option<Outcome>, f64) {
    let ctx = Arc::clone(ctx);
    let key = (seed.suite.clone(), seed.fixture.clone());
    let params = seed.params.clone();
    let (tx, rx) = mpsc::channel();
    let started = Instant::now();
    let spawned = std::thread::Builder::new()
        .stack_size(8 << 20)
        .spawn(move || {
            let r = catch_unwind(AssertUnwindSafe(|| {
                // the kit's self test: with FUZZ_CANARY set, a statement with LIMIT panics and one with
                // SKIP hangs, so the smoke run shows that a panic and a hang are found
                if std::env::var_os("FUZZ_CANARY").is_some() {
                    if statement.contains("LIMIT") {
                        panic!("canary panic");
                    }
                    if statement.contains("SKIP") {
                        std::thread::sleep(Duration::from_secs(20));
                    }
                }
                let (fx, ad) = &ctx.fixtures[&key];
                let db = fx.open().expect("fixture opens");
                let mut ad = ad.clone();
                if prepare(&mut ad, &db).is_err() {
                    return false;
                }
                let r = Compiler.answer(&statement, &params, &ad, &db);
                matches!(r, humemdb_conformance::Response::Rows { .. })
            }));
            let _ = tx.send(match r {
                Ok(ok) => Outcome::Done(ok),
                Err(_) => Outcome::Panic(LOCATION.lock().unwrap().take().unwrap_or_default()),
            });
        });
    if spawned.is_err() {
        return (Some(Outcome::Panic("thread spawn failed".into())), 0.0);
    }
    match rx.recv_timeout(timeout) {
        Ok(o) => (Some(o), started.elapsed().as_secs_f64()),
        Err(_) => (None, started.elapsed().as_secs_f64()),
    }
}

fn shrink(ctx: &Arc<Ctx>, seed: &Seed, statement: &str, want: &str, timeout: Duration) -> String {
    let mut t = tokens(statement);
    let mut budget = 300;
    let mut size = t.len() / 2;
    while size >= 1 && budget > 0 {
        let mut i = 0;
        while i < t.len() && budget > 0 {
            let end = (i + size).min(t.len());
            let mut cand = t.clone();
            cand.drain(i..end);
            budget -= 1;
            if let (Some(Outcome::Panic(l)), _) = run_one(ctx, seed, cand.concat(), timeout)
                && l == want
            {
                t = cand;
                continue;
            }
            i += size;
        }
        size /= 2;
    }
    t.concat()
}

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let out = std::path::PathBuf::from(arg(&args, "--out").expect("--out DIR"));
    let seed0: u64 = arg(&args, "--seed").map_or(1, |s| s.parse().unwrap());
    let iters: u64 = arg(&args, "--iters").map_or(u64::MAX, |s| s.parse().unwrap());
    let seconds: u64 = arg(&args, "--seconds").map_or(u64::MAX, |s| s.parse().unwrap());
    let timeout =
        Duration::from_millis(arg(&args, "--timeout-ms").map_or(10_000, |s| s.parse().unwrap()));
    let want_suites: Option<Vec<String>> =
        arg(&args, "--suites").map(|s| s.split(',').map(str::to_owned).collect());
    std::fs::create_dir_all(&out).unwrap();
    std::panic::set_hook(Box::new(|info| {
        let loc = info
            .location()
            .map(|l| format!("{}:{}", l.file(), l.line()))
            .unwrap_or_default();
        let msg = info
            .payload()
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| info.payload().downcast_ref::<String>().cloned())
            .unwrap_or_default();
        let msg: String = msg.chars().take(160).collect();
        *LOCATION.lock().unwrap() = Some(format!("{loc} {msg}"));
    }));

    let mut seeds = Vec::new();
    let mut fixtures = BTreeMap::new();
    for suite in Suite::all().expect("suites load") {
        if want_suites
            .as_ref()
            .is_some_and(|w| !w.contains(&suite.name))
        {
            continue;
        }
        for (name, fx) in &suite.fixtures {
            let ad = adapt(&fx.mapping);
            fixtures.insert(
                (suite.name.clone(), name.clone()),
                (Arc::new(fx.clone()), ad),
            );
        }
        for c in &suite.cases {
            seeds.push(Seed {
                id: c.id.clone(),
                suite: suite.name.clone(),
                fixture: c.fixture.clone(),
                statement: c.statement.clone(),
                params: c.params.clone(),
            });
        }
    }
    assert!(!seeds.is_empty(), "no seeds");
    let mut names: Vec<String> = seeds
        .iter()
        .flat_map(|s| tokens(&s.statement))
        .filter(|t| t.chars().all(|c| c.is_alphanumeric() || c == '_') && t.len() > 1)
        .collect();
    names.sort();
    names.dedup();
    let ctx = Arc::new(Ctx { fixtures });
    let mut rng = Rng(seed0);
    let start = Instant::now();
    let mut findings = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out.join("findings.jsonl"))
        .unwrap();
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut hangs = 0;
    let (mut n, mut ok, mut err) = (0u64, 0u64, 0u64);
    let mut slowest = 0f64;
    while n < iters && start.elapsed().as_secs() < seconds {
        let seed = &seeds[rng.below(seeds.len())];
        let statement = mutate(&mut rng, seed, &seeds, &names);
        std::fs::write(
            out.join("current.txt"),
            format!("{}\n{}\n{}\n", seed.suite, seed.id, statement),
        )
        .unwrap();
        n += 1;
        let (outcome, secs) = run_one(&ctx, seed, statement.clone(), timeout);
        slowest = slowest.max(secs);
        let (kind, key) = match &outcome {
            Some(Outcome::Done(true)) => {
                ok += 1;
                continue;
            }
            Some(Outcome::Done(false)) if secs < 2.0 => {
                err += 1;
                continue;
            }
            Some(Outcome::Done(false)) => ("slow", "slow".to_string()),
            Some(Outcome::Panic(l)) => ("panic", l.clone()),
            None => ("hang", "hang".to_string()),
        };
        if kind == "slow" && secs < 2.0 {
            continue;
        }
        let c = counts.entry(format!("{kind} {key}")).or_default();
        *c += 1;
        if *c > 3 && kind != "hang" {
            continue;
        }
        let small = if let Some(Outcome::Panic(l)) = &outcome {
            shrink(&ctx, seed, &statement, l, timeout)
        } else {
            String::new()
        };
        let rec = json!({"kind": kind, "key": key, "seed_id": seed.id, "suite": seed.suite, "fixture": seed.fixture,
            "secs": secs, "bytes": statement.len(), "statement": statement, "shrunk": small, "iter": n, "rng_seed": seed0});
        writeln!(findings, "{rec}").unwrap();
        findings.flush().unwrap();
        if kind == "hang" {
            hangs += 1;
            if hangs >= 2 {
                eprintln!("two hangs: threads still running, stop here");
                break;
            }
        }
    }
    let summary = json!({"iters": n, "compiled_and_ran": ok, "errors": err, "slowest_s": slowest,
        "elapsed_s": start.elapsed().as_secs(), "seeds": seeds.len(), "rng_seed": seed0, "findings": counts});
    std::fs::write(out.join("summary.json"), format!("{summary:#}\n")).unwrap();
    println!("{summary}");
    let _ = std::fs::remove_file(out.join("current.txt"));
    if hangs >= 2 {
        std::process::exit(3)
    }
    std::process::exit(if counts.is_empty() { 0 } else { 1 });
}
