//! The conformance cases of the search procedures and the schema commands, run through the
//! Database API: a fresh database in memory per case, with the fixture's tables, its declared
//! mapping, and the vector index. Each case must end with the same outcome
//! that `humemdb-cypher` records on its own runner (crates/humemdb-conformance/tests/
//! compiler-outcomes.tsv).

use std::collections::BTreeMap;

use humemdb::{Database, Error, Options, Value};
use humemdb_conformance::cypher::adapt;
use humemdb_conformance::{Case, Expected, Fixture, Response, Suite, judge};
use humemdb_cypher::mapping::{SearchIndex, SearchKind};
use serde_json::{Value as Json, json};

/// A parameter in the README's tagged form as a value: a date or a datetime as its own value.
fn param(v: &Json) -> Value {
    match v {
        Json::Object(o) if o.len() == 1 && o.contains_key("$date") => {
            Value::Date(o["$date"].as_str().expect("ISO text").to_owned())
        }
        Json::Object(o)
            if o.len() == 1
                && (o.contains_key("$datetime") || o.contains_key("$localdatetime")) =>
        {
            let text = o.values().next().and_then(Json::as_str);
            Value::DateTime(text.expect("ISO text").to_owned())
        }
        Json::Object(o) if o.len() == 1 && o.keys().all(|k| k.starts_with('$')) => {
            param(o.values().next().expect("one entry"))
        }
        Json::Array(a) => Value::List(a.iter().map(param).collect()),
        Json::Object(o) => Value::Map(o.iter().map(|(k, x)| (k.clone(), param(x))).collect()),
        v => Value::from_json(v.clone()),
    }
}

/// A result value in the tagged form: nodes and relationships wrapped.
fn tag(v: Json) -> Json {
    match v {
        Json::Array(a) => Json::Array(a.into_iter().map(tag).collect()),
        Json::Object(mut o) => {
            let labels = o.remove("_labels");
            let rel_type = o.remove("_type");
            let props: serde_json::Map<String, Json> =
                o.into_iter().map(|(k, x)| (k, tag(x))).collect();
            match (labels, rel_type) {
                (Some(labels), _) => {
                    json!({"$node": {"labels": labels, "properties": props}})
                }
                (_, Some(t)) => json!({"$relationship": {"type": t, "properties": props}}),
                _ => Json::Object(props),
            }
        }
        v => v,
    }
}

fn response(r: Result<humemdb::Rows, Error>) -> Response {
    match r {
        Ok(rows) => Response::Rows {
            rows: rows
                .iter()
                .map(|r| r.iter().map(|v| tag(v.to_json())).collect())
                .collect(),
            columns: rows.columns.to_vec(),
        },
        Err(Error::Refused { feature, fix }) => Response::Refused { feature, fix },
        Err(Error::Statement { code, message }) => Response::Error {
            class: code.rsplit('.').next().unwrap_or_default().into(),
            message,
        },
        Err(Error::ParameterMissing(name)) => Response::Error {
            class: "ParameterMissing".into(),
            message: name,
        },
        Err(Error::Cypher(humemdb_cypher::Error::Syntax(e))) => Response::Error {
            class: "SyntaxError".into(),
            message: e.to_string(),
        },
        Err(Error::Cypher(humemdb_cypher::Error::Semantic(e))) => Response::Error {
            class: e.code.into(),
            message: e.message.to_string(),
        },
        Err(Error::Cypher(e)) => Response::Error {
            class: "Mapping".into(),
            message: e.to_string(),
        },
        Err(e) => Response::Error {
            class: "SQLite".into(),
            message: e.to_string(),
        },
    }
}

fn answer(case: &Case, fixture: &Fixture) -> Response {
    let mut mapping = adapt(&fixture.mapping).mapping;
    // a vector index is made by its statement, not by the SQL of the fixture
    let (vectors, others) = mapping
        .search
        .into_iter()
        .partition(|s| matches!(s.kind, SearchKind::Vector(_)));
    mapping.search = others;
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    db.execute_batch(&fixture.schema).unwrap();
    db.execute_batch(&fixture.data).unwrap();
    let vectors: Vec<SearchIndex> = vectors;
    for v in vectors {
        db.execute(
            &format!(
                "CREATE VECTOR INDEX {} ON {}({})",
                v.name, v.table, v.columns[0]
            ),
            &[],
        )
        .unwrap();
    }
    for s in &case.setup {
        match response(db.cypher(s, &[])) {
            Response::Rows { .. } => {}
            other => return other,
        }
    }
    let params: Vec<(String, Value)> = case
        .params
        .as_object()
        .map(|o| o.iter().map(|(k, v)| (k.clone(), param(v))).collect())
        .unwrap_or_default();
    let params: Vec<(&str, Value)> = params
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    response(db.cypher(&case.statement, &params))
}

fn mask(columns: &[String], rows: &mut [Vec<Json>], scores: &[String]) {
    for (i, c) in columns.iter().enumerate() {
        if scores.contains(c) {
            for r in rows.iter_mut() {
                r[i] = Json::Null;
            }
        }
    }
}

fn recorded() -> BTreeMap<(String, String), String> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../humemdb-conformance/tests/compiler-outcomes.tsv"
    );
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            (f.len() >= 3).then(|| ((f[0].to_owned(), f[1].to_owned()), f[2].to_owned()))
        })
        .collect()
}

/// Cases that a database answers where the compiler alone refuses, since the graph schema makes
/// the node table of a constraint (#511).
const GRAPH_SCHEMA_CASES: &[&str] = &["llama-index.__init__.93"];

fn same_outcomes_as_the_compiler(name: &str) -> usize {
    let suite = Suite::load(name).unwrap();
    let want = recorded();
    let mut differ = Vec::new();
    for case in &suite.cases {
        let mut got = answer(case, &suite.fixtures[&case.fixture]);
        let mut expected = case.expected.clone();
        if let (
            Expected::Rows { columns, rows },
            Response::Rows {
                columns: c,
                rows: g,
            },
        ) = (&mut expected, &mut got)
        {
            mask(columns, rows, &case.scores);
            mask(c, g, &case.scores);
        }
        let (outcome, detail) = judge(&expected, &got, case.ordered);
        let recorded = &want[&(name.to_owned(), case.id.clone())];
        // a constraint on a label with no table: the compiler alone cannot see the tables and
        // refuses, and a database creates the node table (#511)
        if GRAPH_SCHEMA_CASES.contains(&case.id.as_str()) {
            continue;
        }
        if outcome.name() != recorded {
            differ.push(format!(
                "{}: {} ({detail}), the compiler's runner: {recorded}",
                case.id,
                outcome.name()
            ));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
    suite.cases.len()
}

#[test]
fn the_search_cases_through_the_database() {
    assert!(same_outcomes_as_the_compiler("search") > 0);
}

#[test]
fn the_schema_cases_through_the_database() {
    assert!(same_outcomes_as_the_compiler("schema") > 0);
}
