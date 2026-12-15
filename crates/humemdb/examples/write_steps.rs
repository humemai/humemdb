//! The SQL steps that each shape of Cypher write compiles to (#575): `cargo run -p humemdb --example write_steps`.
use humemdb::{Database, Value};

fn main() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE m(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT);
         CREATE PROPERTY GRAPH g VERTEX TABLES (m LABEL M);",
    )
    .unwrap();
    let rows = Value::List(
        (0..3)
            .map(|i| {
                Value::Map(
                    [("id".to_string(), Value::Integer(i + 100))]
                        .into_iter()
                        .collect(),
                )
            })
            .collect(),
    );
    let shapes = vec![
        (
            "create",
            "CREATE (:M {id: $id, a: 1, b: 1.0, s: 'x'})",
            vec![("id", Value::Integer(1))],
        ),
        (
            "set",
            "MATCH (m:M {id: $id}) SET m.a = $a",
            vec![("id", Value::Integer(1)), ("a", Value::Integer(2))],
        ),
        (
            "merge",
            "MERGE (m:M {id: $id}) SET m.a = $a",
            vec![("id", Value::Integer(1)), ("a", Value::Integer(2))],
        ),
        (
            "delete",
            "MATCH (m:M {id: $id}) DELETE m",
            vec![("id", Value::Integer(1))],
        ),
        (
            "unwind_create",
            "UNWIND $rows AS r CREATE (:M {id: r.id, a: 1, b: 1.0, s: 'x'})",
            vec![("rows", rows)],
        ),
    ];
    for (name, q, p) in shapes {
        let e = db.explain(q, &p).unwrap();
        println!("shape {name}: {} steps", e.steps.len());
        if std::env::var("VERBOSE").is_ok() {
            for s in &e.steps {
                println!(
                    "   {} {}",
                    s.kind,
                    s.sql.as_deref().unwrap_or("").replace('\n', " ")
                );
            }
        }
    }
}
