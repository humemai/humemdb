//! The runner on real SQL: the hand-written SQLite of the graph engines A/B (the baseline arm of
//! docs/research/experiments/graph-ab/cases.py) run on the fixture tables and judged against the
//! recorded Neo4j answers. This checks the harness (loading, binding, decoding, judging), not a
//! compiler, and the outcomes it gives are those of the A/B for the same cases.

use std::collections::BTreeMap;
use std::path::Path;

use humemdb_conformance::{Case, Fixture, Outcome, Response, Subject, Suite, run};
use rusqlite::Connection;
use rusqlite::types::ValueRef;
use serde_json::Value;

struct HandSql {
    cases: BTreeMap<String, Value>,
}

impl HandSql {
    fn load() -> HandSql {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/research/experiments/graph-ab/results/raw/cases.json");
        let all: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let cases = all["cases"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| (c["id"].as_str().unwrap().to_owned(), c.clone()))
            .collect();
        HandSql { cases }
    }
}

fn decode(v: ValueRef<'_>, as_bool: bool, as_json: bool) -> Value {
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) if as_bool => Value::Bool(i != 0),
        ValueRef::Integer(i) => Value::from(i),
        ValueRef::Real(f) => Value::from(f),
        ValueRef::Text(t) => {
            let s = String::from_utf8_lossy(t).into_owned();
            if as_json {
                serde_json::from_str(&s).unwrap_or(Value::String(s))
            } else {
                Value::String(s)
            }
        }
        ValueRef::Blob(b) => Value::String(format!("{b:?}")),
    }
}

fn indexes(case: &Value, key: &str) -> Vec<usize> {
    case[key]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_u64)
                .map(|i| i as usize)
                .collect()
        })
        .unwrap_or_default()
}

impl Subject for HandSql {
    fn name(&self) -> &str {
        "hand-written SQLite of the graph engines A/B"
    }

    fn run(&mut self, case: &Case, _: &Fixture, db: &Connection) -> Response {
        let ab = &self.cases[&case.id];
        let Some(sql) = ab["sql"][0][0].as_str() else {
            return Response::Refused {
                feature: "no SQL".into(),
                fix: "the A/B wrote none for this case".into(),
            };
        };
        let (bools, json) = (
            indexes(ab, "bools"),
            [indexes(ab, "json_cols"), indexes(ab, "label_columns")].concat(),
        );
        let result = (|| -> rusqlite::Result<Vec<Vec<Value>>> {
            let mut st = db.prepare(sql)?;
            for i in 1..=st.parameter_count() {
                let Some(name) = st
                    .parameter_name(i)
                    .map(|n| n.trim_start_matches('$').to_owned())
                else {
                    continue;
                };
                match case.params.get(&name) {
                    Some(Value::String(s)) => st.raw_bind_parameter(i, s.as_str())?,
                    Some(Value::Number(n)) if n.is_i64() => st.raw_bind_parameter(i, n.as_i64())?,
                    Some(Value::Number(n)) => st.raw_bind_parameter(i, n.as_f64())?,
                    Some(v) => st.raw_bind_parameter(i, v.to_string())?,
                    None => {}
                }
            }
            let n = st.column_count();
            let mut rows = st.raw_query();
            let mut out = Vec::new();
            while let Some(r) = rows.next()? {
                out.push(
                    (0..n)
                        .map(|i| decode(r.get_ref_unwrap(i), bools.contains(&i), json.contains(&i)))
                        .collect(),
                );
            }
            Ok(out)
        })();
        match result {
            // The A/B compared values, not names: take Neo4j's column names.
            Ok(rows) => match &case.expected {
                humemdb_conformance::Expected::Rows { columns, .. } => Response::Rows {
                    columns: columns.clone(),
                    rows,
                },
                _ => Response::Rows {
                    columns: vec![],
                    rows,
                },
            },
            Err(e) => Response::Error {
                class: "SQLiteError".into(),
                message: e.to_string(),
            },
        }
    }
}

#[test]
fn hand_written_sql_against_neo4j() {
    let mut suite = Suite::load("graph-ab").unwrap();
    let mut hand = HandSql::load();
    // the A/B wrote SQL for its own cases only, not for the hand-written ones (groups hunt, hunt2)
    suite.cases.retain(|c| hand.cases.contains_key(&c.id));
    let results = run(&suite, &mut hand).unwrap();
    let mut by: BTreeMap<Outcome, Vec<&str>> = BTreeMap::new();
    for r in &results {
        by.entry(r.outcome).or_default().push(r.id.as_str());
        println!("{:?} {} {}", r.outcome, r.id, r.detail);
    }
    let wrong = by.get(&Outcome::Wrong).cloned().unwrap_or_default();
    // Where SQLite by hand differs from Neo4j: the bundled SQLite has no pow(), SQLite returns
    // null for 1/0, a name that does not exist raises in SQLite and returns nothing in Neo4j, and
    // SQLite binds a missing parameter as null.
    assert_eq!(
        wrong,
        [
            "num.arithmetic",
            "num.div_zero",
            "unknown.label",
            "unknown.type",
            "unknown.property",
            "param.missing"
        ],
        "{by:?}"
    );
    assert_eq!(by.get(&Outcome::SameAnswer).map(Vec::len), Some(29));
    assert_eq!(results.len(), 35);
}
