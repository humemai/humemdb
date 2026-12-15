//! The SQL steps of a Cypher write (#575): each shape compiles to the steps it needs and no
//! more, and what it writes and the refusals it gives are as they were.

use humemdb::{Database, Value};

fn database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE m(id INTEGER PRIMARY KEY, a INTEGER, b REAL, s TEXT);
         CREATE PROPERTY GRAPH g VERTEX TABLES (m LABEL M);",
    )
    .unwrap();
    db
}

fn int(i: i64) -> Value {
    Value::Integer(i)
}

fn steps(db: &Database, query: &str, params: &[(&str, Value)]) -> usize {
    db.explain(query, params).unwrap().steps.len()
}

fn rows(n: i64) -> Value {
    Value::List(
        (0..n)
            .map(|i| Value::Map([("id".to_string(), int(100 + i))].into_iter().collect()))
            .collect(),
    )
}

/// The steps of each shape of write, for a table of four properties. A change here is a change
/// of the cost of every such call: say why in the PR.
#[test]
fn each_shape_of_write_compiles_to_its_steps() {
    let db = database();
    let one = [("id", int(1))];
    let set = [("id", int(1)), ("a", int(2))];
    let shapes = [
        (
            "create",
            "CREATE (:M {id: $id, a: 1, b: 1.0, s: 'x'})",
            &one[..],
            7,
        ),
        ("set", "MATCH (m:M {id: $id}) SET m.a = $a", &set, 8),
        ("merge", "MERGE (m:M {id: $id}) SET m.a = $a", &set, 10),
        ("delete", "MATCH (m:M {id: $id}) DELETE m", &one, 13),
    ];
    for (name, query, params, expected) in shapes {
        assert_eq!(steps(&db, query, params), expected, "{name}: {query}");
    }
    let rows = [("rows", rows(3))];
    assert_eq!(
        steps(
            &db,
            "UNWIND $rows AS r CREATE (:M {id: r.id, a: 1, b: 1.0, s: 'x'})",
            &rows
        ),
        8
    );
}

/// The values of a literal or a parameter are of the type they were compiled for, so the
/// checks of their type are not in the program; a computed value has its check.
#[test]
fn a_check_stays_only_where_a_value_can_differ_by_row() {
    let db = database();
    let checks = |q: &str, p: &[(&str, Value)]| {
        db.explain(q, p)
            .unwrap()
            .steps
            .iter()
            .filter(|s| {
                s.kind == "check"
                    && s.sql
                        .as_deref()
                        .is_some_and(|t| t.contains("its declared type"))
            })
            .count()
    };
    assert_eq!(
        checks(
            "CREATE (:M {id: $id, a: 1, b: 1.0, s: 'x'})",
            &[("id", int(1))]
        ),
        0
    );
    assert_eq!(
        checks(
            "CREATE (:M {id: $id, a: $id + 1, b: 1.0, s: 'x'})",
            &[("id", int(1))]
        ),
        1
    );
}

#[test]
fn a_write_still_writes_and_counts_what_it_did() {
    let db = database();
    let made = db
        .cypher(
            "CREATE (:M {id: $id, a: 1, b: 1.5, s: 'x'})",
            &[("id", int(1))],
        )
        .unwrap();
    assert_eq!(made.counters.unwrap().nodes_created, 1);
    let many = db
        .cypher(
            "UNWIND $rows AS r CREATE (:M {id: r.id, a: 2, b: 2.0, s: 'y'})",
            &[("rows", rows(3))],
        )
        .unwrap();
    assert_eq!(many.counters.unwrap().nodes_created, 3);
    db.cypher(
        "MATCH (m:M {id: $id}) SET m.a = $a",
        &[("id", int(1)), ("a", int(9))],
    )
    .unwrap();
    let held = db
        .query("SELECT id, a, b, s FROM m ORDER BY id", &[])
        .unwrap()
        .to_values();
    assert_eq!(held.len(), 4);
    assert_eq!(
        held[0],
        [int(1), int(9), Value::Real(1.5), Value::from("x")]
    );
    assert_eq!(
        held[3],
        [int(102), int(2), Value::Real(2.0), Value::from("y")]
    );
}

#[test]
fn a_value_of_the_wrong_type_is_refused_as_before() {
    let db = database();
    let err = db
        .cypher("CREATE (:M {id: 1, a: 'x', b: 1.0, s: 'x'})", &[])
        .unwrap_err()
        .to_string();
    assert!(err.contains("the property a is declared integer"), "{err}");
}

/// A parameter name given twice is refused before anything compiles or runs: the program is
/// compiled for one value and bound to the other, and the type check a parameter of the
/// compiled type no longer gets would let a value of another type through.
#[test]
fn a_parameter_given_twice_is_refused() {
    let db = database();
    let twice = [
        ("id", int(1)),
        ("a", Value::from("not a number")),
        ("a", int(2)),
    ];
    let query = "CREATE (:M {id: $id, a: $a})";
    for err in [
        db.cypher(query, &twice).unwrap_err().to_string(),
        db.explain(query, &twice).unwrap_err().to_string(),
    ] {
        assert!(
            err.contains("$a is given twice"),
            "the refusal names the parameter: {err}"
        );
    }
    let held = db.query("SELECT count(*) FROM m", &[]).unwrap().to_values();
    assert_eq!(held, vec![vec![int(0)]], "nothing was written");
}

#[test]
fn a_parameter_under_a_name_the_runner_fills_is_refused() {
    let db = database();
    let query = "CREATE (:M {id: $id, a: timestamp()})";
    let params = [
        ("humemdb.now.timestamp", Value::from("not a number")),
        ("id", int(1)),
    ];
    for err in [
        db.cypher(query, &params).unwrap_err().to_string(),
        db.explain(query, &params).unwrap_err().to_string(),
    ] {
        assert!(
            err.contains("$humemdb.now.timestamp is a name HumemDB fills itself"),
            "the refusal names the parameter: {err}"
        );
    }
    let held = db.query("SELECT count(*) FROM m", &[]).unwrap().to_values();
    assert_eq!(held, vec![vec![int(0)]], "nothing was written");
    db.cypher(query, &[("id", int(2))]).unwrap();
    let stored = db
        .query("SELECT typeof(a) FROM m", &[])
        .unwrap()
        .to_values();
    assert_eq!(
        stored,
        vec![vec![Value::from("integer")]],
        "the clock value is an integer"
    );
}
