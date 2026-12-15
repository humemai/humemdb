//! Parameter names that start with a digit (#587): the Cypher manual allows `$0` and `$0hello`.

use humemdb::{Database, Value};

#[test]
fn a_parameter_named_only_digits_binds() {
    let db = Database::open_in_memory().unwrap();
    let r = db
        .cypher("RETURN $0 AS x", &[("0", Value::Integer(1))])
        .unwrap();
    assert_eq!(r.to_values(), vec![vec![Value::Integer(1)]]);
}

/// `decypher` 0.6.1 reads `0hello` as one parameter name (sunsided/decypher#286).
#[test]
fn a_parameter_name_that_starts_with_a_digit_binds() {
    let db = Database::open_in_memory().unwrap();
    let r = db
        .cypher("RETURN $0hello AS x", &[("0hello", Value::Integer(1))])
        .unwrap();
    assert_eq!(r.to_values(), vec![vec![Value::Integer(1)]]);
}

#[test]
fn a_write_binds_a_parameter_name_that_starts_with_a_digit() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE m(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    db.cypher(
        "CREATE (:m {id: $0id, name: $1name})",
        &[
            ("0id", Value::Integer(7)),
            ("1name", Value::Text("ada".into())),
        ],
    )
    .unwrap();
    let r = db
        .cypher("MATCH (n:m) RETURN n.id AS id, n.name AS name", &[])
        .unwrap();
    assert_eq!(
        r.to_values(),
        vec![vec![Value::Integer(7), Value::Text("ada".into())]]
    );
}
