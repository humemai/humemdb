//! Negating the smallest integer (#391), run on SQLite through the adapter. The negation of
//! `-9223372036854775808` is 9223372036854775808, which does not fit in 64 bits, so it raises the
//! error of the binary form `0 - -9223372036854775808` (`ArithmeticError`, `long overflow`) and
//! does not answer the smallest integer again. The literal itself and the negation of the next
//! integer stay correct.

use humemdb_conformance::Response;
use humemdb_conformance::cypher::{Compiler, adapt};
use rusqlite::Connection;
use serde_json::{Value, json};

fn answer(q: &str, params: Value) -> Response {
    let mapping = json!({"nodes": [], "relationships": []});
    let db = Connection::open_in_memory().unwrap();
    humemdb_conformance::register_functions(&db).unwrap();
    Compiler.answer(q, &params, &adapt(&mapping), &db)
}

fn overflows(r: &Response) -> bool {
    matches!(r, Response::Error { class, message }
        if class == "ArithmeticError" && message.contains("long overflow"))
}

#[test]
fn negating_the_smallest_integer_raises_long_overflow_like_the_binary_form() {
    assert!(overflows(&answer(
        "RETURN 0 - -9223372036854775808 AS x",
        json!({})
    )));
    for q in [
        "RETURN - -9223372036854775808 AS x",
        "RETURN -(-9223372036854775808) AS x",
        "RETURN -(- -9223372036854775808) AS x",
        "RETURN - - -9223372036854775808 AS x",
        "RETURN -(-9223372036854775807 - 1) AS x",
        "RETURN abs(-9223372036854775808) AS x",
        "UNWIND [-9223372036854775808] AS n RETURN -n AS x",
        "RETURN -$n AS x",
    ] {
        let r = answer(q, json!({"n": i64::MIN}));
        assert!(overflows(&r), "{q}: {r:?}");
    }
}

#[test]
fn the_smallest_integer_and_the_negation_of_its_neighbour_stay_correct() {
    let cases = [
        ("RETURN -9223372036854775808 AS x", json!(i64::MIN)),
        ("RETURN -(-9223372036854775807) AS x", json!(i64::MAX)),
        ("RETURN - -9223372036854775807 AS x", json!(i64::MAX)),
        ("RETURN -(9223372036854775807) AS x", json!(-i64::MAX)),
        ("RETURN -(-5) AS x", json!(5)),
        ("RETURN -(- -5) AS x", json!(-5)),
        ("RETURN -(-9223372036854775808 + 1) AS x", json!(i64::MAX)),
    ];
    for (q, want) in cases {
        match answer(q, json!({})) {
            Response::Rows { rows, .. } => assert_eq!(rows, [[want]], "{q}"),
            other => panic!("{q}: {other:?}"),
        }
    }
}
