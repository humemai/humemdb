//! The tree check: the parser's tree, printed with brackets around every expression, must compile to
//! the same SQLite bytecode as the text it came from. Brackets add nothing to SQLite's own tree, so a
//! different program means the parser read something else (or dropped something).

use std::collections::{BTreeMap, HashMap};
use std::io::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use rusqlite::{Connection, types::Value as Sql, types::ValueRef};
use serde_json::{Value as Json, json};

use crate::{generator, parsers, texts};

static PARSING: AtomicBool = AtomicBool::new(false);

struct Input {
    src: String,
    sql: String,
    dbs: Vec<String>,
    params: Vec<Sql>,
}

fn open(script: &str) -> Connection {
    let c = Connection::open_in_memory().unwrap();
    // the bundled SQLite checks foreign keys by default, and a dump does not order tables for that
    c.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
    c.execute_batch(script).unwrap();
    limit(c)
}

/// A mutant may recurse for ever.
fn limit(mut c: Connection) -> Connection {
    c.progress_handler(3_000_000, Some(|| true)).unwrap();
    c
}

fn syntax_error(msg: &str) -> bool {
    [
        "syntax error",
        "incomplete input",
        "unrecognized token",
        "parser stack overflow",
    ]
    .iter()
    .any(|m| msg.contains(m))
}

fn cell(v: ValueRef<'_>) -> String {
    match v {
        ValueRef::Null => "N".into(),
        ValueRef::Integer(i) => format!("i{i}"),
        ValueRef::Real(f) => format!("r{:x}", f.to_bits()),
        ValueRef::Text(t) => format!("t{}", String::from_utf8_lossy(t)),
        ValueRef::Blob(b) => format!("b{b:?}"),
    }
}

/// The first `cap` rows of `sql`, with an error in SQLite's words as the last one.
fn rows(c: &Connection, sql: &str, params: &[Sql], skip_last: bool, cap: usize) -> Vec<String> {
    let mut out = Vec::new();
    let run = || -> rusqlite::Result<()> {
        let mut s = c.prepare(sql)?;
        let count = s.parameter_count();
        for (i, param) in params.iter().take(count).enumerate() {
            s.raw_bind_parameter(i + 1, param)?;
        }
        let n = s.column_count() - usize::from(skip_last);
        let mut r = s.raw_query();
        while let Some(row) = r.next()? {
            out.push(
                (0..n)
                    .map(|i| cell(row.get_ref(i).unwrap()))
                    .collect::<Vec<_>>()
                    .join("|"),
            );
            if out.len() > cap {
                break;
            }
        }
        Ok(())
    };
    let mut run = run;
    let end = run();
    if let Err(e) = end {
        out.push(format!("error: {e}"));
    }
    out
}

/// The program SQLite compiles: opcode and operands of each instruction, without the comment.
fn program(c: &Connection, sql: &str) -> Vec<String> {
    // the whole program: a difference may be near its end
    let mut out = rows(c, &format!("EXPLAIN {sql}"), &[], true, usize::MAX);
    for line in &mut out {
        // the first column is the address
        if let Some((_, rest)) = line.split_once('|') {
            *line = rest.to_string();
        }
    }
    out
}

/// The operators and words of a statement, to keep one example of each form.
fn form(sql: &str) -> String {
    let mut out = String::new();
    let mut name = String::new();
    for ch in sql.chars().chain([' ']) {
        if ch.is_alphanumeric() || ch == '_' {
            name.push(ch);
            continue;
        }
        if !name.is_empty() {
            if name.chars().all(|c| c.is_ascii_uppercase()) && name.len() > 1 {
                out.push_str(&name);
            } else {
                out.push('_');
            }
            name.clear();
        }
        out.push(ch);
    }
    out
}

#[derive(Default)]
struct Totals {
    counts: BTreeMap<(String, String, String), u64>,
    seen: HashMap<(String, String, String, String), u64>,
}

struct Run {
    dbs: HashMap<String, Connection>,
    totals: Totals,
    out: std::io::BufWriter<std::fs::File>,
}

impl Run {
    fn note(&mut self, i: &Input, parser: &str, kind: &str, printed: &str, detail: &str) {
        *self
            .totals
            .counts
            .entry((i.src.clone(), parser.into(), kind.into()))
            .or_default() += 1;
        if kind == "same" || kind == "both-refuse" {
            return;
        }
        // keep up to 3 examples of each form for each source
        let n = self
            .totals
            .seen
            .entry((i.src.clone(), parser.into(), kind.into(), form(&i.sql)))
            .or_default();
        *n += 1;
        if *n <= 3 {
            let line = json!({"src": i.src, "parser": parser, "kind": kind, "sql": i.sql, "printed": printed, "detail": detail});
            writeln!(self.out, "{line}").unwrap();
        }
    }

    fn one(&mut self, i: &Input) {
        // the first database in which the statement compiles
        let mut chosen = None;
        let mut error = String::new();
        for name in &i.dbs {
            match self.dbs[name].prepare(&i.sql) {
                Ok(s) => {
                    chosen = Some((name.clone(), s.readonly()));
                    break;
                }
                Err(e) => {
                    let e = e.to_string();
                    let missing = e.contains("no such");
                    if error.is_empty() {
                        error = e;
                    }
                    if !missing {
                        break;
                    }
                }
            }
        }
        let sqlite = match &chosen {
            Some(_) => "ok",
            None if syntax_error(&error) => "syntax",
            None => "other",
        };
        *self
            .totals
            .counts
            .entry((i.src.clone(), "sqlite".into(), sqlite.into()))
            .or_default() += 1;
        for parser in parsers::PARSERS {
            PARSING.store(true, Relaxed);
            let parsed = catch_unwind(AssertUnwindSafe(|| parsers::print(parser, &i.sql)));
            PARSING.store(false, Relaxed);
            // counted beside the outcome: the texts that the syntaqlite check saw only in part
            if parsers::SKIPPED.swap(false, Relaxed) {
                *self
                    .totals
                    .counts
                    .entry((i.src.clone(), parser.into(), "partly-checked".into()))
                    .or_default() += 1;
            }
            let parsed = match parsed {
                Ok(p) => p,
                Err(_) => {
                    self.note(i, parser, "panic", "", &error);
                    continue;
                }
            };
            let Some((name, readonly)) = &chosen else {
                match (sqlite, parsed) {
                    ("syntax", Ok(p)) => {
                        self.note(i, parser, "accepts-what-sqlite-refuses", &p, &error)
                    }
                    ("syntax", Err(_)) => self.note(i, parser, "both-refuse", "", ""),
                    // SQLite refuses a name, a function or a rule, not the grammar
                    _ => {}
                }
                continue;
            };
            let printed = match parsed {
                Ok(p) => p,
                Err(e) => {
                    self.note(i, parser, "refuses-what-sqlite-accepts", "", &e);
                    continue;
                }
            };
            let c = &self.dbs[name];
            let want = program(c, &i.sql);
            let got = program(c, &printed);
            if want == got {
                self.note(i, parser, "same", &printed, "");
                continue;
            }
            let failure = c.prepare(&printed).err().map(|e| e.to_string());
            if let Some(e) = failure {
                self.note(i, parser, "printed-text-fails", &printed, &e);
                continue;
            }
            let (mut a, mut b) = if *readonly {
                (
                    rows(c, &i.sql, &i.params, false, 5000),
                    rows(c, &printed, &i.params, false, 5000),
                )
            } else {
                (Vec::new(), Vec::new())
            };
            a.sort();
            b.sort();
            let kind = if a == b {
                "program-differs-rows-same"
            } else {
                "rows-differ"
            };
            let at = want
                .iter()
                .zip(&got)
                .position(|(x, y)| x != y)
                .unwrap_or(want.len().min(got.len()));
            let detail = format!(
                "op {at}: {:?} against {:?}; rows {:?} against {:?}",
                want.get(at),
                got.get(at),
                a.iter().take(3).collect::<Vec<_>>(),
                b.iter().take(3).collect::<Vec<_>>()
            );
            self.note(i, parser, kind, &printed, &detail);
        }
    }
}

pub fn run(work: &str, results: &str) {
    // a parser's panic is caught and counted; any other panic is printed
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |p| {
        if !PARSING.load(Relaxed) {
            report(p);
        }
    }));
    let read = |f: &str| std::fs::read_to_string(format!("{work}/{f}")).unwrap();
    let schemas: BTreeMap<String, String> = serde_json::from_str(&read("schemas.json")).unwrap();
    let mut dbs: HashMap<String, Connection> =
        schemas.iter().map(|(k, v)| (k.clone(), open(v))).collect();
    dbs.insert("traps".into(), open(include_str!("../traps-schema.sql")));
    let mut run = Run {
        dbs,
        totals: Totals::default(),
        out: std::io::BufWriter::new(
            std::fs::File::create(format!("{work}/differences.jsonl")).unwrap(),
        ),
    };
    let input = |src: &str, sql: String, dbs: Vec<String>| Input {
        src: src.into(),
        sql,
        dbs,
        params: Vec::new(),
    };

    let mut real: Vec<Input> = read("inputs.jsonl")
        .lines()
        .map(|l| {
            let o: Json = serde_json::from_str(l).unwrap();
            let dbs = o["dbs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|d| d.as_str().unwrap().to_string())
                .collect();
            input(
                o["src"].as_str().unwrap(),
                o["sql"].as_str().unwrap().into(),
                dbs,
            )
        })
        .collect();
    // a trap is one line, or several when a line does not start a statement
    let mut traps: Vec<String> = Vec::new();
    for line in include_str!("../traps.sql").lines() {
        if line.starts_with("-- ") {
            continue;
        }
        if line.starts_with("SELECT") || line.starts_with("WITH") || line.starts_with("VALUES") {
            traps.push(line.into());
        } else {
            let last = traps.last_mut().unwrap();
            last.push('\n');
            last.push_str(line);
        }
    }
    real.extend(
        traps
            .into_iter()
            .map(|s| input("traps", s, vec!["traps".into()])),
    );
    for i in &real {
        run.one(i);
    }
    eprintln!("real statements and traps: {}", real.len());

    for seed in 1..=10 {
        let (db, statements) = generator::statements(seed, 3000);
        run.dbs.insert("generator".into(), limit(db));
        for (sql, params) in statements {
            let mut i = input("generator", sql, vec!["generator".into()]);
            i.params = params.iter().map(generator::sql).collect();
            run.one(&i);
        }
    }
    eprintln!("generator done");

    for sql in texts::operator_pairs() {
        run.one(&input("operator-pairs", sql, vec!["traps".into()]));
    }
    eprintln!("operator pairs done");
    for sql in texts::flat_expressions(857, 100_000) {
        run.one(&input("flat-expressions", sql, vec!["traps".into()]));
    }
    eprintln!("flat expressions done");
    let mut g = texts::Rng(858);
    for i in &real {
        for sql in texts::mutants(&i.sql, &mut g, 100) {
            run.one(&input("mutants", sql, i.dbs.clone()));
        }
    }
    eprintln!("mutants done");

    run.out.flush().unwrap();
    let counts: Vec<Json> = run
        .totals
        .counts
        .iter()
        .map(|((s, p, k), n)| json!({"src": s, "parser": p, "kind": k, "n": n}))
        .collect();
    let version: String = run.dbs["traps"]
        .query_row("SELECT sqlite_version()", [], |r| r.get(0))
        .unwrap();
    std::fs::write(
        format!("{results}/tree-counts.json"),
        serde_json::to_string_pretty(&json!({"sqlite": version, "counts": counts})).unwrap(),
    )
    .unwrap();
}
