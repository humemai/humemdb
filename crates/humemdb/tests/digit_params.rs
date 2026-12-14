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

/// Valid openCypher that `decypher` 0.6.0 refuses: its lexer reads `0hello` as the integer `0`
/// followed by the identifier `hello`. Remove the `ignore` when a release of `decypher` takes it.
#[test]
#[ignore = "decypher 0.6.0 lexes 0hello as INTEGER then IDENT (#587)"]
fn a_parameter_name_that_starts_with_a_digit_binds() {
    let db = Database::open_in_memory().unwrap();
    let r = db
        .cypher("RETURN $0hello AS x", &[("0hello", Value::Integer(1))])
        .unwrap();
    assert_eq!(r.to_values(), vec![vec![Value::Integer(1)]]);
}
