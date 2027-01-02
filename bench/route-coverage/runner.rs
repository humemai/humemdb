//! Scratch runner: JSON lines of operations, one JSON line out for each. Not part of the crate.
use std::io::{BufRead, Write};

use humemdb::{Database, Engine, Rows, Value};
use serde_json::{Value as Json, json};

fn value(j: &Json) -> Value {
    match j {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Boolean(*b),
        Json::Number(n) => n.as_i64().map_or_else(|| Value::Real(n.as_f64().unwrap()), Value::Integer),
        Json::String(s) => Value::Text(s.clone()),
        Json::Array(a) => Value::List(a.iter().map(value).collect()),
        Json::Object(o) => {
            if let Some(s) = o.get("$dt") {
                Value::DateTime(s.as_str().unwrap().into())
            } else if let Some(s) = o.get("$d") {
                Value::Date(s.as_str().unwrap().into())
            } else if let Some(s) = o.get("$r") {
                Value::Real(s.as_str().unwrap().parse().unwrap())
            } else {
                Value::Map(o.iter().map(|(k, v)| (k.clone(), value(v))).collect())
            }
        }
    }
}

fn cell(v: &Value) -> Json {
    match v {
        Value::Null => Json::Null,
        Value::Boolean(b) => json!({"i": i64::from(*b)}),
        Value::Integer(i) => json!({"i": i}),
        Value::Real(f) => json!({"r": format!("{f:?}")}),
        Value::Text(s) | Value::Date(s) | Value::DateTime(s) => json!({"t": s}),
        other => json!({"o": format!("{other:?}")}),
    }
}

fn rows(r: &Rows) -> Json {
    Json::Array(r.to_values().iter().map(|row| Json::Array(row.iter().map(cell).collect())).collect())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let db = Database::open(&args[1]).expect("open");
    let input = std::io::BufReader::new(std::fs::File::open(&args[2]).expect("input"));
    let mut out = std::fs::File::create(&args[3]).expect("output");
    for line in input.lines() {
        let item: Json = serde_json::from_str(&line.expect("line")).expect("json");
        let text = item["text"].as_str().unwrap_or("");
        let list: Vec<Value> = item["params"].as_array().map(|a| a.iter().map(value).collect()).unwrap_or_default();
        let named: Vec<(&str, Value)> = item["params"]
            .as_object()
            .map(|o| o.iter().map(|(k, v)| (k.as_str(), value(v))).collect())
            .unwrap_or_default();
        let op = item["op"].as_str().expect("op");
        let mut o = json!({"id": item["id"]});
        // with the planner flags of `planner-flags.patch`, which `snb.py` reads next to each id
        if op == "cq" && std::env::var_os("COPYDIAG").is_some() {
            eprintln!("ID {}", o["id"]);
        }
        match op {
            "exec" => {
                if let Err(e) = db.execute(text, &[]) {
                    o["error"] = json!(e.to_string());
                }
            }
            "cy" => {
                if let Err(e) = db.cypher(text, &named) {
                    o["error"] = json!(e.to_string());
                }
            }
            "insert" => {
                let r = db.transaction(|t| {
                    for row in item["rows"].as_array().unwrap() {
                        let row: Vec<Value> = row.as_array().unwrap().iter().map(value).collect();
                        t.execute(text, &row)?;
                    }
                    Ok(())
                });
                if let Err(e) = r {
                    o["error"] = json!(e.to_string());
                }
            }
            "q" | "cq" => {
                let run = |engine| {
                    if op == "q" { db.query_on(text, &list, engine) } else { db.cypher_on(text, &named, engine) }
                };
                match run(Engine::Sqlite) {
                    Err(e) => o["sqlite_error"] = json!(e.to_string()),
                    Ok(s) => {
                        o["sqlite"] = rows(&s.rows);
                        match run(Engine::DuckDb) {
                            Err(e) => o["forced_error"] = json!(e.to_string()),
                            Ok(d) => {
                                o["engine"] = json!(match d.engine {
                                    Engine::DuckDb => "duckdb",
                                    Engine::Sqlite => "sqlite",
                                });
                                o["reason"] = json!(d.reason);
                                o["forced"] = rows(&d.rows);
                            }
                        }
                    }
                }
            }
            _ => panic!("op"),
        }
        writeln!(out, "{o}").expect("write");
        out.flush().expect("flush");
    }
}
