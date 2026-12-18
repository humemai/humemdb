//! Fuzzing of the parser and the compiler without a fuzzer (#107): every statement of the suites
//! and of the TCK, mutated in many seeded ways, and statements of a hostile shape (deep nesting,
//! long chains). The compiler may accept a mutation or refuse it with any error, but it must never
//! panic and never take long. A panic or a stack overflow in `compile` would take down the
//! program of a caller that passes it the text of a model.
//!
//! The seed is fixed, so a failure repeats: the message names the statement and the mutation. To
//! look further, raise `HUMEMDB_MUTATIONS` (mutations per statement, 24 by default) and
//! `HUMEMDB_SEED`.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use humemdb_conformance::cypher::{Adapted, adapt, parameter_types};
use humemdb_conformance::{Suite, tck};
use humemdb_cypher::{Dialect, Options, compile_with_types};

/// A compile that takes this long fails the test, and the watchdog aborts at twice of it.
const SLOW: Duration = Duration::from_secs(2);

/// The stack of the thread that compiles a hostile shape. A release build holds the deepest
/// nesting that the parser lets through (128) in 1 MiB, which is the stack of a thread on
/// Windows; a debug build, which the tests are, needs about thirty times that.
const STACK_KIB: u64 = if cfg!(debug_assertions) {
    32 * 1024
} else {
    1024
};

/// xorshift64*: a seeded source of numbers, so that a failing mutation repeats.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

/// Pieces that a model or a person might put in a statement, and some that nobody should.
const PIECES: &[&str] = &[
    "MATCH",
    "OPTIONAL",
    "WHERE",
    "RETURN",
    "WITH",
    "UNWIND",
    "ORDER BY",
    "SKIP",
    "LIMIT",
    "DISTINCT",
    "CREATE",
    "MERGE",
    "SET",
    "REMOVE",
    "DELETE",
    "DETACH",
    "CALL",
    "UNION",
    "UNION ALL",
    "FOREACH",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "AND",
    "OR",
    "XOR",
    "NOT",
    "IN",
    "IS NULL",
    "IS NOT NULL",
    "STARTS WITH",
    "CONTAINS",
    "AS",
    "ASC",
    "DESC",
    "count(*)",
    "count(DISTINCT x)",
    "collect(",
    "(",
    ")",
    "[",
    "]",
    "{",
    "}",
    ",",
    ":",
    ".",
    "..",
    "*",
    "-",
    "->",
    "<-",
    "-[",
    "]-",
    "|",
    "=",
    "<>",
    "<=",
    "=~",
    "+=",
    ";",
    "$p",
    "$",
    "$0",
    "`",
    "``",
    "'",
    "\"",
    "'''",
    "\\",
    "//",
    "/*",
    "*/",
    "0",
    "-0",
    "9223372036854775807",
    "9223372036854775808",
    "-9223372036854775808",
    "1e999",
    "0.1e-999",
    "0x7fffffffffffffff",
    "0b1",
    "1_000",
    "NaN",
    "Infinity",
    "null",
    "true",
    "'é'",
    "'日本語'",
    "'😀'",
    "\u{0}",
    "\u{feff}",
    "\u{202e}",
    "\u{ffff}",
    "\u{10ffff}",
    "\r\n",
    "\t",
    "n",
    "n.name",
    "(n)",
    "(n:Person)",
    "(:A:B)",
    "[:KNOWS*]",
    "[:KNOWS*0..]",
    "[:KNOWS*..3]",
    "[:KNOWS*2..1]",
    "[*100000000]",
    "p = (a)-->(b)",
    "p = (a)-[:KNOWS*1..3]->(b)",
    "p = shortestPath((a)-[*..8]->(b))",
    "p = shortestPath((a)-[*0..64]-(b))",
    "p = shortestPath((a)-[*..65]->(b))",
    "p = shortestPath((a)-[*2..4]->(b))",
    "p = shortestPath((a)-[:KNOWS]->(a))",
    "allShortestPaths((a)-[*..3]->(b))",
    "length(p)",
    "size(relationships(p))",
    "min(length(p))",
    "nodes(p)",
    "shortestPath(",
    "reduce(",
    "[x IN y | x]",
    "x[0]",
    "x[..1]",
    "x[1..]",
    "{a: 1}",
    "{a: {b: {c: 1}}}",
    "toInteger(",
    "date('2026-13-45')",
    "datetime('x')",
    "duration('P1Y')",
    "point({x: 1})",
    "SEARCH n IN (VECTOR INDEX i FOR $v LIMIT 5) SCORE AS s",
    "CALL db.index.fulltext.queryNodes('i', 'x') YIELD node",
    "CREATE INDEX i IF NOT EXISTS FOR (n:A) ON (n.x)",
    "DROP INDEX i",
    "CREATE CONSTRAINT c IF NOT EXISTS FOR (n:A) REQUIRE n.x IS UNIQUE",
    "USE db",
    "EXPLAIN",
    "PROFILE",
    "CYPHER 5",
    "RETURN *",
    "RETURN 1",
    "LIMIT 0",
    "SKIP -1",
    "LIMIT $p",
    "ORDER BY 1",
];

fn char_cut(s: &str, at: usize) -> usize {
    let mut at = at.min(s.len());
    while !s.is_char_boundary(at) {
        at -= 1;
    }
    at
}

/// One seeded mutation of `s`, and its name.
fn mutate(s: &str, rng: &mut Rng) -> (String, String) {
    let n = s.len();
    match rng.below(9) {
        0 => {
            let a = char_cut(s, rng.below(n + 1));
            let b = char_cut(s, a + 1 + rng.below(12));
            (
                format!("{}{}", &s[..a], &s[b..]),
                format!("delete bytes {a}..{b}"),
            )
        }
        1 => {
            let a = char_cut(s, rng.below(n + 1));
            let b = char_cut(s, a + 1 + rng.below(24));
            (
                format!("{}{}{}", &s[..b], &s[a..b], &s[b..]),
                format!("repeat bytes {a}..{b}"),
            )
        }
        2 => {
            let a = char_cut(s, rng.below(n + 1));
            (s[..a].to_owned(), format!("truncate at {a}"))
        }
        3 | 4 => {
            let a = char_cut(s, rng.below(n + 1));
            let p = PIECES[rng.below(PIECES.len())];
            (
                format!("{} {p} {}", &s[..a], &s[a..]),
                format!("insert {p:?} at {a}"),
            )
        }
        5 | 6 => {
            let words: Vec<&str> = s.split(' ').collect();
            if words.len() < 2 {
                return (s.to_owned(), "none".into());
            }
            let i = rng.below(words.len());
            let p = PIECES[rng.below(PIECES.len())];
            let mut w = words.clone();
            w[i] = p;
            (w.join(" "), format!("replace word {i} by {p:?}"))
        }
        7 => {
            let words: Vec<&str> = s.split(' ').collect();
            if words.len() < 2 {
                return (s.to_owned(), "none".into());
            }
            let (i, j) = (rng.below(words.len()), rng.below(words.len()));
            let mut w = words.clone();
            w.swap(i, j);
            (w.join(" "), format!("swap words {i} and {j}"))
        }
        _ => {
            let a = char_cut(s, rng.below(n + 1));
            let mut out = s.to_owned();
            out.insert(a, char::from_u32(rng.below(0x3000) as u32).unwrap_or('?'));
            (out, format!("insert one character at {a}"))
        }
    }
}

/// The compile that is running now, for the watchdog.
static RUNNING: Mutex<Option<(Instant, String)>> = Mutex::new(None);

fn watchdog() {
    std::thread::spawn(|| {
        loop {
            std::thread::sleep(Duration::from_millis(500));
            if let Some((since, what)) = RUNNING.lock().unwrap().as_ref()
                && since.elapsed() > SLOW * 2
            {
                eprintln!(
                    "a compile has run for over {:?} (a hang):\n{what}",
                    SLOW * 2
                );
                std::process::abort();
            }
        }
    });
}

#[derive(Default)]
struct Tally {
    compiled: usize,
    refused: usize,
    panics: Vec<String>,
    slow: Vec<String>,
}

fn attempt(
    tally: &mut Tally,
    text: &str,
    what: &str,
    ad: &Adapted,
    types: &BTreeMap<String, humemdb_cypher::resolve::Type>,
) {
    *RUNNING.lock().unwrap() = Some((Instant::now(), format!("{what}\n{text:?}")));
    let start = Instant::now();
    let r = catch_unwind(AssertUnwindSafe(|| {
        compile_with_types(
            text,
            &ad.mapping,
            Dialect::Sqlite,
            &Options::default(),
            types,
        )
        .is_ok()
    }));
    let took = start.elapsed();
    *RUNNING.lock().unwrap() = None;
    let shown: String = text.chars().take(300).collect();
    match r {
        Ok(true) => tally.compiled += 1,
        Ok(false) => tally.refused += 1,
        Err(_) => tally.panics.push(format!("{what}: {shown:?}")),
    }
    if took > SLOW {
        tally.slow.push(format!("{took:?} for {what}: {shown:?}"));
    }
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
fn mutated_statements_never_panic_and_never_hang() {
    watchdog();
    let per = env("HUMEMDB_MUTATIONS", 24) as usize;
    let mut rng = Rng(env("HUMEMDB_SEED", 0x9E37_79B9_7F4A_7C15));
    let mut tally = Tally::default();
    let mut statements = 0;
    for suite in Suite::all().unwrap() {
        let adapted: BTreeMap<_, _> = suite
            .fixtures
            .iter()
            .map(|(k, f)| (k.clone(), adapt(&f.mapping)))
            .collect();
        for case in &suite.cases {
            let ad = &adapted[&case.fixture];
            let types = parameter_types(&case.params);
            for text in case.setup.iter().chain([&case.statement]) {
                statements += 1;
                attempt(&mut tally, text, "as written", ad, &types);
                for _ in 0..per {
                    let (m, what) = mutate(text, &mut rng);
                    attempt(&mut tally, &m, &what, ad, &types);
                }
            }
        }
    }
    let scenarios = tck::Cases::load().unwrap();
    let adapted: BTreeMap<_, _> = scenarios
        .fixtures
        .iter()
        .map(|(k, f)| (k.clone(), adapt(&f.mapping)))
        .collect();
    for c in &scenarios.cases {
        let ad = &adapted[&c.case.fixture];
        let types = parameter_types(&c.case.params);
        statements += 1;
        // the TCK has about 1,400 scenarios: a third of the mutations of the suites is enough
        for _ in 0..per / 3 {
            let (m, what) = mutate(&c.case.statement, &mut rng);
            attempt(&mut tally, &m, &what, ad, &types);
        }
    }
    eprintln!(
        "{statements} statements, {} mutations compiled, {} refused",
        tally.compiled, tally.refused
    );
    assert!(
        tally.panics.is_empty() && tally.slow.is_empty(),
        "{} panics:\n{}\n{} slow:\n{}",
        tally.panics.len(),
        tally
            .panics
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n"),
        tally.slow.len(),
        tally
            .slow
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n"),
    );
    assert!(
        tally.compiled > statements,
        "the unmutated statements alone should compile"
    );
}

/// Shapes that a recursive parser or renderer meets badly: depth, and length. Each is under the
/// default limit of 65,536 bytes, so the limit does not refuse it before the parser sees it. Run on
/// a thread with the stack of `STACK_KIB`.
#[test]
fn hostile_shapes_are_refused_or_compiled_and_never_crash() {
    watchdog();
    let ad = adapt(
        &Suite::all().unwrap()[0]
            .fixtures
            .values()
            .next()
            .unwrap()
            .mapping,
    );
    let mut shapes: Vec<(String, String)> = Vec::new();
    for depth in [10usize, 50, 100, 127, 200, 2_000, 20_000] {
        let d = depth;
        shapes.push((
            format!("{d} parentheses"),
            format!("RETURN {}1{}", "(".repeat(d), ")".repeat(d)),
        ));
        shapes.push((
            format!("{d} nested lists"),
            format!("RETURN {}1{}", "[".repeat(d), "]".repeat(d)),
        ));
        shapes.push((
            format!("{d} nested maps"),
            format!("RETURN {}1{}", "{a: ".repeat(d), "}".repeat(d)),
        ));
        shapes.push((
            format!("{d} nested calls"),
            format!("RETURN {}1{}", "abs(".repeat(d), ")".repeat(d)),
        ));
        shapes.push((
            format!("{d} nested CASE"),
            format!(
                "RETURN {}1{}",
                "CASE WHEN true THEN ".repeat(d),
                " END".repeat(d)
            ),
        ));
        shapes.push((
            format!("{d} NOT"),
            format!("RETURN {}true", "NOT ".repeat(d)),
        ));
        shapes.push((
            format!("{d} minus signs"),
            format!("RETURN {}1", "-".repeat(d)),
        ));
        shapes.push((
            format!("{d} subscripts"),
            format!("RETURN [1]{}", "[0]".repeat(d)),
        ));
        shapes.push((
            format!("{d} property accesses"),
            format!("MATCH (n) RETURN n{}", ".a".repeat(d)),
        ));
        shapes.push((
            format!("{d} terms of AND"),
            format!("RETURN true{}", " AND true".repeat(d)),
        ));
        shapes.push((
            format!("{d} terms of OR"),
            format!("RETURN false{}", " OR false".repeat(d)),
        ));
        shapes.push((format!("{d} sums"), format!("RETURN 1{}", " + 1".repeat(d))));
        shapes.push((
            format!("{d} comparisons"),
            format!("RETURN 1{}", " < 1".repeat(d)),
        ));
        shapes.push((
            format!("{d} columns"),
            format!(
                "RETURN {}",
                (0..d)
                    .map(|i| format!("{i} AS c{i}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
        shapes.push((
            format!("{d} MATCH clauses"),
            format!("{}RETURN 1", "MATCH (n) ".repeat(d)),
        ));
        shapes.push((
            format!("{d} WITH clauses"),
            format!("WITH 1 AS x {}RETURN x", "WITH x ".repeat(d)),
        ));
        shapes.push((
            format!("{d} hops"),
            format!("MATCH (n){}RETURN n", "-[]->()".repeat(d)),
        ));
        shapes.push((
            format!("{d} named paths"),
            format!(
                "{}RETURN 1",
                (0..d.min(12))
                    .map(|i| format!("MATCH p{i} = (n{i})-[*..3]->() "))
                    .collect::<String>()
            ),
        ));
        shapes.push((
            format!("{d} shortestPath patterns"),
            format!(
                "MATCH {} RETURN 1",
                (0..d)
                    .map(|i| format!("p{i} = shortestPath((a{i})-[*..9]->(b{i}))"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
        shapes.push((
            format!("{d} lengths of one path"),
            format!(
                "MATCH p = (a)-[*..3]->(b) RETURN {}",
                (0..d)
                    .map(|i| format!("length(p) + {i} AS c{i}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
        shapes.push((
            format!("{d} labels on one node"),
            format!("MATCH (n{}) RETURN n", ":L".repeat(d)),
        ));
        shapes.push((
            format!("{d} UNWIND clauses"),
            format!("{}RETURN 1", "UNWIND [1, 2] AS x ".repeat(d)),
        ));
        shapes.push((
            format!("{d} union branches"),
            format!("RETURN 1{}", " UNION RETURN 1".repeat(d)),
        ));
    }
    let mut tally = Tally::default();
    let types = BTreeMap::new();
    for (what, text) in &shapes {
        if text.len() > 60_000 {
            // over the default limit of the parser: refused by its length, which is also a result
            attempt(&mut tally, text, what, &ad, &types);
            continue;
        }
        // 2 MiB is the stack of a test thread, and Rust's default for a thread it spawns
        let (what, text, ad2, types2) = (what.clone(), text.clone(), ad.clone(), types.clone());
        let handle = std::thread::Builder::new()
            .stack_size((env("HUMEMDB_STACK_KIB", STACK_KIB) as usize) << 10)
            .spawn(move || {
                let mut t = Tally::default();
                attempt(&mut t, &text, &what, &ad2, &types2);
                t
            })
            .unwrap();
        let t = handle.join().expect("a shape ended its thread");
        tally.panics.extend(t.panics);
        tally.slow.extend(t.slow);
    }
    assert!(
        tally.panics.is_empty() && tally.slow.is_empty(),
        "{} panics:\n{}\n{} slow:\n{}",
        tally.panics.len(),
        tally.panics.join("\n"),
        tally.slow.len(),
        tally.slow.join("\n"),
    );
}
