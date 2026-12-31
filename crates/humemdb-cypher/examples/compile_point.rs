//! Isolate compilation for the literal point reads in the Python audit (#1261).
//! Emit the SQL once for answer checks, and raw nanoseconds in query order.

use std::hint::black_box;
use std::time::Instant;

use humemdb_cypher::graph_ddl::{self, Statement};
use humemdb_cypher::mapping::{Catalog, Column, Mapping, Table};
use humemdb_cypher::{Dialect, Options, Program, Step, compile};

fn mapping() -> Mapping {
    let columns = [
        ("id", "INTEGER"),
        ("a", "INTEGER"),
        ("b", "REAL"),
        ("s", "TEXT"),
    ];
    let catalog = Catalog {
        tables: vec![Table {
            name: "m".into(),
            columns: columns
                .into_iter()
                .map(|(name, ty)| Column {
                    name: name.into(),
                    declared_type: ty.into(),
                })
                .collect(),
            primary_key: vec!["id".into()],
            unique: vec![],
            foreign_keys: vec![],
        }],
    };
    let Statement::Create { graph, .. } =
        graph_ddl::parse("CREATE PROPERTY GRAPH g VERTEX TABLES (m LABEL M)").unwrap()
    else {
        unreachable!()
    };
    let inferred = Mapping::infer(&catalog).unwrap().mapping;
    graph_ddl::resolve(&graph, &catalog, &inferred).unwrap()
}

fn sql(program: &Program) -> &str {
    let [Step::Query { sql, binds }] = program.steps.as_slice() else {
        panic!("expected one query step")
    };
    assert!(binds.is_empty());
    sql
}

fn main() {
    let rounds = match std::env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [] => 10,
        [flag] if flag == "--check" => 0,
        _ => panic!("usage: compile_point [--check]"),
    };
    let mapping = mapping();
    let options = Options {
        node_columns: true,
        copy_form: true,
        ..Options::default()
    };
    let queries: Vec<_> = (0..3000)
        .map(|i| {
            let id = (i * 7919 + 1) % 100_000;
            (
                id,
                format!("MATCH (m:M) WHERE m.id = {id} RETURN m.a, m.b, m.s"),
            )
        })
        .collect();
    let run = |text: &str| compile(text, &mapping, Dialect::Sqlite, &options).unwrap();
    // Warm up on the same inputs. There is no compiled statement cache in this crate.
    let statements: Vec<_> = queries
        .iter()
        .map(|(id, text)| (*id, sql(&run(text)).to_owned()))
        .collect();
    let mut samples = Vec::with_capacity(rounds * queries.len());
    for _ in 0..rounds {
        for ((_, text), (_, expected)) in queries.iter().zip(&statements) {
            let start = Instant::now();
            let program = black_box(run(black_box(text)));
            samples.push(start.elapsed().as_nanos());
            assert_eq!(sql(&program), expected);
        }
    }
    println!(
        "{}",
        serde_json::json!({"statements": statements, "compile_ns": samples})
    );
}
