//! The report of part 2: `cargo run --release -- WORKDIR RESULTS`, with WORKDIR written by
//! `statements.py`. Writes `typing.json` (counts and time) and `exceptions.jsonl` (every text where
//! today's rules and the typed version of them differ).
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    io::Write as _,
    time::Instant,
};

use rusqlite::Connection;
use serde_json::{Value as Json, json};
use typed_routing::{Catalog, today, typed, verdict};

struct Db {
    conn: Connection,
    catalog: Catalog,
    facts: today::Facts,
}

fn open(script: &str) -> Db {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
    conn.execute_batch(script).unwrap();
    let catalog = Catalog::read(&conn).unwrap();
    let facts = today::facts(&conn).unwrap();
    Db {
        conn,
        catalog,
        facts,
    }
}

/// SQLite takes it as one read.
fn reads(db: &Db, sql: &str) -> bool {
    db.conn
        .prepare(sql)
        .is_ok_and(|s| s.readonly() && s.parameter_count() == 0)
}

/// The median of `n` runs, in microseconds.
fn time(n: usize, mut f: impl FnMut()) -> f64 {
    let mut all: Vec<f64> = (0..n)
        .map(|_| {
            let at = Instant::now();
            f();
            at.elapsed().as_secs_f64() * 1e6
        })
        .collect();
    all.sort_by(f64::total_cmp);
    all[n / 2]
}

fn quantile(sorted: &[f64], q: f64) -> f64 {
    sorted[((sorted.len() - 1) as f64 * q).round() as usize]
}

fn lines(path: String) -> Vec<Json> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn main() {
    let mut args = std::env::args().skip(1);
    let (work, results) = (args.next().expect("WORKDIR"), args.next().expect("RESULTS"));
    let schemas: BTreeMap<String, String> =
        serde_json::from_str(&std::fs::read_to_string(format!("{work}/schemas.json")).unwrap())
            .unwrap();
    let dbs: HashMap<String, Db> = schemas.iter().map(|(k, v)| (k.clone(), open(v))).collect();
    let mut exceptions = std::fs::File::create(format!("{results}/exceptions.jsonl")).unwrap();

    // the statements of sql-extras
    let statements = lines(format!("{work}/typed.jsonl"));
    let (mut all_typed, mut analytic, mut analytic_typed, mut today_ok, mut typed_ok, mut both) =
        (0, 0, 0, 0, 0, 0);
    let (mut expressions, mut deepest) = (0usize, 0usize);
    // cause -> (statements, analytic statements, analytic statements with no other cause)
    let mut causes: BTreeMap<String, [usize; 3]> = BTreeMap::new();
    // one statement for each cause
    let mut examples: BTreeMap<String, &str> = BTreeMap::new();
    let mut failures: BTreeMap<String, usize> = BTreeMap::new();
    let (mut t_typed, mut t_verdict, mut t_today) = (Vec::new(), Vec::new(), Vec::new());
    let mut seen = BTreeSet::new();
    for s in &statements {
        let (sql, db) = (s["sql"].as_str().unwrap(), &dbs[s["db"].as_str().unwrap()]);
        let is_analytic = s["analytic"].as_bool().unwrap();
        analytic += usize::from(is_analytic);
        match typed(sql, &[], &db.catalog) {
            Ok(t) => {
                expressions += t.expressions;
                deepest = deepest.max(t.deepest);
                if t.unknowns.is_empty() {
                    all_typed += 1;
                    analytic_typed += usize::from(is_analytic);
                }
                for c in &t.unknowns {
                    examples.entry(c.clone()).or_insert(sql);
                    let n = causes.entry(c.clone()).or_default();
                    n[0] += 1;
                    n[1] += usize::from(is_analytic);
                    n[2] += usize::from(is_analytic && t.unknowns.len() == 1);
                }
            }
            Err(e) => *failures.entry(e).or_default() += 1,
        }
        let old = today::verdict(sql, &[], &db.facts).and_then(|()| {
            reads(db, sql)
                .then_some(())
                .ok_or("SQLite does not take it as a read".into())
        });
        let new = verdict(sql, &[], &db.catalog).and_then(|()| {
            reads(db, sql)
                .then_some(())
                .ok_or("SQLite does not take it as a read".into())
        });
        today_ok += usize::from(old.is_ok());
        typed_ok += usize::from(new.is_ok());
        both += usize::from(old.is_ok() && new.is_ok());
        if old.is_ok() != new.is_ok() && seen.insert((s["db"].to_string(), sql.to_string())) {
            let side = if old.is_ok() {
                "today only"
            } else {
                "typed only"
            };
            let why = old.err().or(new.err()).unwrap_or_default();
            writeln!(
                exceptions,
                "{}",
                json!({"source": "sql-extras", "side": side, "why": why, "sql": sql})
            )
            .unwrap();
        }
        // time: parse and types with the tree's rules, then the whole typed verdict, against today's rules
        t_typed.push(time(101, || {
            std::hint::black_box(typed(std::hint::black_box(sql), &[], &db.catalog).ok());
        }));
        t_verdict.push(time(101, || {
            std::hint::black_box(verdict(std::hint::black_box(sql), &[], &db.catalog).ok());
        }));
        t_today.push(time(101, || {
            std::hint::black_box(today::verdict(std::hint::black_box(sql), &[], &db.facts).ok());
        }));
    }

    // the texts of the two test files and the traps, where the dangerous cases are
    let mut tests = BTreeMap::new();
    let traps = open(include_str!("../../harness/traps-schema.sql"));
    let mut texts: Vec<(String, String, Vec<String>)> = lines(format!("{work}/inputs.jsonl"))
        .iter()
        .filter(|o| o["src"] != "sql-extras")
        .map(|o| {
            let dbs = o["dbs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|d| d.as_str().unwrap().to_string())
                .collect();
            (
                o["src"].as_str().unwrap().into(),
                o["sql"].as_str().unwrap().into(),
                dbs,
            )
        })
        .collect();
    texts.extend(
        include_str!("../../harness/traps.sql")
            .lines()
            .filter(|l| l.starts_with("SELECT") || l.starts_with("WITH"))
            .map(|l| ("traps".into(), l.into(), vec!["traps".into()])),
    );
    for (src, sql, names) in &texts {
        let db = if src == "traps" {
            Some(&traps)
        } else {
            names.iter().map(|n| &dbs[n]).find(|db| reads(db, sql))
        };
        let Some(db) = db.filter(|db| reads(db, sql)) else {
            continue;
        };
        let old = today::verdict(sql, &[], &db.facts);
        let new = verdict(sql, &[], &db.catalog);
        let n = tests.entry(src.clone()).or_insert([0usize; 4]);
        n[0] += 1;
        n[1] += usize::from(old.is_ok());
        n[2] += usize::from(new.is_ok() && old.is_err());
        n[3] += usize::from(old.is_ok() && new.is_err());
        if old.is_ok() != new.is_ok() {
            let side = if old.is_ok() {
                "today only"
            } else {
                "typed only"
            };
            let why = old.err().or(new.err()).unwrap_or_default();
            writeln!(
                exceptions,
                "{}",
                json!({"source": src, "side": side, "why": why, "sql": sql})
            )
            .unwrap();
        }
    }

    t_typed.sort_by(f64::total_cmp);
    t_today.sort_by(f64::total_cmp);
    t_verdict.sort_by(f64::total_cmp);
    let us = |v: &[f64]| json!({"median": quantile(v, 0.5), "p99": quantile(v, 0.99), "max": quantile(v, 1.0)});
    let report = json!({
        "statements": statements.len(),
        "all_expressions_typed": all_typed,
        "analytic": analytic,
        "analytic_all_typed": analytic_typed,
        "expressions": expressions,
        "deepest": deepest,
        "not_walked": failures,
        "unknown_causes": causes,
        "unknown_examples": examples,
        "today_allows": today_ok,
        "typed_allows": typed_ok,
        "both_allow": both,
        "test_texts": tests,
        "microseconds": {"parse_types_rules": us(&t_typed), "typed_verdict": us(&t_verdict), "todays_rules": us(&t_today)},
    });
    std::fs::write(
        format!("{results}/typing.json"),
        serde_json::to_string_pretty(&report).unwrap() + "\n",
    )
    .unwrap();
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
