//! Probe of `measure.py` and `coverage.py` (copied into `examples/` for the run, never part of the crate): for each
//! statement, the rows on SQLite and what the forced DuckDB engine does with it.
//!
//! Usage: route_coverage_probe DB STATEMENTS.jsonl OUT.jsonl (lines of {"key", "sql", "execute"?}).

use std::io::{BufRead, Write};

use humemdb::{Database, Engine, Rows, Value};
use serde_json::{Value as Json, json};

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
    Json::Array(
        r.to_values()
            .iter()
            .map(|row| Json::Array(row.iter().map(cell).collect()))
            .collect(),
    )
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let db = Database::open(&args[1]).expect("open");
    let input = std::io::BufReader::new(std::fs::File::open(&args[2]).expect("input"));
    let mut out = std::fs::File::create(&args[3]).expect("output");
    for line in input.lines() {
        let item: Json = serde_json::from_str(&line.expect("line")).expect("json");
        let sql = item["sql"].as_str().expect("sql");
        let mut o = json!({"key": item["key"]});
        // a statement that changes the schema (Q15's view)
        if item["execute"] == true {
            db.execute(sql, &[]).expect("execute");
            writeln!(out, "{o}").expect("write");
            continue;
        }
        match db.query_on(sql, &[], Engine::Sqlite) {
            Err(e) => o["sqlite_error"] = json!(e.to_string()),
            Ok(s) => {
                o["sqlite"] = rows(&s.rows);
                match db.query_on(sql, &[], Engine::DuckDb) {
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
        writeln!(out, "{o}").expect("write");
    }
}
