//! Temporary: the token rules beside the typed walk over the same texts, for the counts of step 2.
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::path::PathBuf;

use rusqlite::Connection;

use super::{meaning_kept, verdict};
use crate::{Database, Value};

struct Schema {
    conn: Connection,
    facts: std::sync::Arc<super::Facts>,
}

impl Schema {
    fn new(sql: &str) -> Schema {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("humemdb-typed-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
        conn.execute_batch(sql).unwrap();
        let facts = Database::open(&path).unwrap().facts().unwrap().1;
        Schema { conn, facts }
    }

    fn reads(&self, sql: &str) -> bool {
        self.conn.prepare(sql).is_ok_and(|s| s.readonly())
    }

    fn params(&self, sql: &str) -> usize {
        self.conn.prepare(sql).map_or(0, |s| s.parameter_count())
    }
}

#[test]
fn both_verdicts() {
    let Ok(work) = std::env::var("HUMEMDB_TYPED_WORK") else {
        return;
    };
    let lines = |name: &str| -> Vec<serde_json::Value> {
        std::fs::read_to_string(format!("{work}/{name}"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    };
    let sources: BTreeMap<String, String> =
        serde_json::from_str(&std::fs::read_to_string(format!("{work}/schemas.json")).unwrap())
            .unwrap();
    let schemas: HashMap<&String, Schema> = sources
        .iter()
        .map(|(name, sql)| (name, Schema::new(sql)))
        .collect();
    let mut counts: BTreeMap<String, [usize; 5]> = BTreeMap::new();
    let mut out = String::new();
    let mut add = |source: &str, schema: &Schema, sql: &str| {
        let n = schema.params(sql);
        let bindings: Vec<Vec<Value>> = if n == 0 {
            vec![vec![]]
        } else {
            vec![vec![Value::Integer(1); n], vec![Value::from("a"); n]]
        };
        for params in bindings {
            let old = if schema.facts.collation {
                Err("collation".to_string())
            } else {
                meaning_kept(sql, &params, &schema.facts)
            };
            let new = if schema.facts.collation {
                Err("collation".to_string())
            } else {
                verdict(sql, &params, &schema.facts)
                    .map(drop)
                    .map_err(|e| e.to_string())
            };
            let c = counts.entry(source.into()).or_default();
            c[0] += 1;
            c[1] += usize::from(old.is_ok());
            c[2] += usize::from(new.is_ok());
            let (side, why) = match (old, new) {
                (Err(why), Ok(())) => {
                    c[3] += 1;
                    ("new only", why)
                }
                (Ok(()), Err(why)) => {
                    c[4] += 1;
                    ("old only", why)
                }
                _ => continue,
            };
            let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
            writeln!(out, "{source}\t{side}\t{why}\t{}\t{sql}", params.len()).unwrap();
        }
    };
    for s in lines("typed.jsonl") {
        let schema = &schemas[&s["db"].as_str().unwrap().to_string()];
        let sql = s["sql"].as_str().unwrap();
        if schema.reads(sql) {
            add("sql-extras", schema, sql);
        }
    }
    for s in lines("inputs.jsonl") {
        let source = s["src"].as_str().unwrap();
        let sql = s["sql"].as_str().unwrap();
        let schema = s["dbs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| &schemas[&d.as_str().unwrap().to_string()])
            .find(|schema| schema.reads(sql));
        if let (false, Some(schema)) = (source == "sql-extras", schema) {
            add(source, schema, sql);
        }
    }
    println!("source: [compared, old allows, new allows, new only, old only] {counts:?}");
    std::fs::write(format!("{work}/differences.txt"), out).unwrap();
    let _ = PathBuf::new();
}

/// Temporary: what a verdict costs, old against new, on the statements that both allow or refuse.
#[test]
fn cost() {
    let Ok(work) = std::env::var("HUMEMDB_TYPED_WORK") else {
        return;
    };
    let sources: BTreeMap<String, String> =
        serde_json::from_str(&std::fs::read_to_string(format!("{work}/schemas.json")).unwrap())
            .unwrap();
    let schemas: HashMap<&String, Schema> = sources
        .iter()
        .map(|(name, sql)| (name, Schema::new(sql)))
        .collect();
    let text = std::fs::read_to_string(format!("{work}/typed.jsonl")).unwrap();
    let mut set: Vec<(String, String)> = Vec::new();
    for line in text.lines() {
        let s: serde_json::Value = serde_json::from_str(line).unwrap();
        let (db, sql) = (s["db"].as_str().unwrap(), s["sql"].as_str().unwrap());
        let schema = &schemas[&db.to_string()];
        if schema.reads(sql) && schema.params(sql) == 0 && !schema.facts.collation {
            set.push((db.to_string(), sql.to_string()));
        }
    }
    set.sort();
    set.dedup();
    let time = |f: &dyn Fn(&Schema, &str)| -> [f64; 3] {
        let mut each: Vec<f64> = set
            .iter()
            .map(|(db, sql)| {
                let schema = &schemas[db];
                let mut best = f64::MAX;
                for _ in 0..20 {
                    let t = std::time::Instant::now();
                    f(schema, sql);
                    best = best.min(t.elapsed().as_secs_f64() * 1e6);
                }
                best
            })
            .collect();
        each.sort_by(f64::total_cmp);
        [
            each[each.len() / 2],
            each[each.len() * 9 / 10],
            each[each.len() - 1],
        ]
    };
    let old = time(&|schema, sql| {
        if meaning_kept(sql, &[], &schema.facts).is_ok() {
            std::hint::black_box(super::exact_form(sql, &schema.facts));
        }
    });
    let first = time(&|schema, sql| {
        let _ = std::hint::black_box(super::parse::rewritten(sql, &[], &schema.facts.catalog));
    });
    let again = time(&|schema, sql| {
        let _ = std::hint::black_box(verdict(sql, &[], &schema.facts));
    });
    println!(
        "COST statements {} [median, p90, max] us: old {old:.2?} new first {first:.2?} new repeated {again:.2?}",
        set.len()
    );
}
