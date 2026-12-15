//! The shape of the SQL that the stored-type test of #316 leaves on plain tables, pinned for the
//! pairs of the overhead kit that the eighth timed run of #96 found over their limit (#432). The
//! answers are the same in every shape; only where the test sits changes what SQLite runs per row.

use humemdb::{Database, Mapping, Options, Value};
use humemdb_cypher::mapping::{NodeSource, Property, ValueType};

fn property(name: &str, value_type: ValueType) -> Property {
    Property {
        name: name.into(),
        column: name.into(),
        value_type,
    }
}

/// The label `Person` over `tables` plain tables (the `labels` workload of the overhead kit).
fn people(tables: usize) -> Database {
    let nodes = (1..=tables)
        .map(|k| NodeSource {
            labels: vec!["Person".into()],
            table: format!("person_{k}"),
            key: vec!["id".into()],
            properties: vec![
                property("id", ValueType::Integer),
                property("name", ValueType::String),
                property("age", ValueType::Integer),
            ],
        })
        .collect();
    let mapping = Mapping {
        nodes,
        ..Mapping::default()
    };
    let db = Database::open_in_memory_with(Options::with_mapping(mapping)).unwrap();
    for k in 1..=tables {
        db.execute_batch(&format!(
            "CREATE TABLE person_{k}(id INTEGER PRIMARY KEY, name TEXT, age INTEGER);
             INSERT INTO person_{k} VALUES ({k}, 'a', 30), ({}, 'b', 85), ({}, 'c', 90);",
            k + 10,
            k + 20
        ))
        .unwrap();
    }
    db
}

fn sql(db: &Database, query: &str) -> String {
    db.explain(query, &[])
        .unwrap()
        .steps
        .iter()
        .map(|s| s.sql.as_deref().unwrap_or(""))
        .collect()
}

fn ids(db: &Database, query: &str) -> Vec<Value> {
    db.cypher(query, &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect()
}

const FILTER: &str = "MATCH (p:Person) WHERE p.age >= 80 RETURN p.id AS id ORDER BY id";
const COMPARISON: &str = ">= 80)";
const GUARD: &str = " < '')";

#[test]
fn a_filter_over_one_table_runs_the_comparison_before_the_test_of_the_stored_type() {
    let text = sql(&people(1), FILTER);
    let (c, g) = (text.find(COMPARISON), text.find(GUARD));
    assert!(c.is_some() && g.is_some() && c < g, "{text}");
}

#[test]
fn a_filter_over_a_union_of_tables_writes_the_test_first_so_the_arms_run_the_comparison_first() {
    // SQLite copies each WHERE term into every arm of a UNION ALL subquery in reverse order, so
    // the test written first is the one that runs last in an arm; on the kit's `labels` pairs the
    // other order ran the test on every row of every arm (#432)
    let db = people(2);
    let text = sql(&db, FILTER);
    assert!(text.contains("UNION ALL"), "{text}");
    let (c, g) = (text.find(COMPARISON), text.find(GUARD));
    assert!(c.is_some() && g.is_some() && g < c, "{text}");
    let expected: Vec<Value> = [11, 12, 21, 22].into_iter().map(Value::from).collect();
    assert_eq!(ids(&db, FILTER), expected);
}

#[test]
fn a_sort_on_a_plain_column_has_one_rank_term_and_none_on_the_rowid() {
    for tables in [1, 2] {
        let db = people(tables);
        let text = sql(
            &db,
            "MATCH (p:Person) RETURN p.id AS id, p.age AS age ORDER BY age DESC, id LIMIT 3",
        );
        // the rank of the age (a plain INTEGER column can hold text), once; the key `id` is the
        // rowid of every table and is sorted as it is
        assert_eq!(text.matches("CAST('' AS BLOB)").count(), 1, "{text}");
        assert!(!text.contains("typeof"), "{text}");
    }
}
