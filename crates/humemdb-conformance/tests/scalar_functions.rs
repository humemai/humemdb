//! `floor`, `round`, `substring`, `replace`, `split`, and `keys`, run on SQLite through the
//! adapter. The expected values are what Neo4j 2026.10.2 (the image of `fixtures/neo4j.json`)
//! answered for the same expressions on 2026-11-30. Arguments that SQLite would treat otherwise
//! (a string in `floor`, a negative or computed start in `substring`, an empty search text) are
//! refused with the fix.

use humemdb_conformance::Response;
use humemdb_conformance::cypher::{Compiler, adapt};
use rusqlite::Connection;
use serde_json::{Value, json};

fn db() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE tmp (_key INTEGER PRIMARY KEY, z INTEGER, a INTEGER, m TEXT, b TEXT, flag INTEGER);
         INSERT INTO tmp VALUES (1, 1, 2, NULL, 'x', 1);",
    )
    .unwrap();
    db
}

fn mapping() -> Value {
    let prop = |n: &str, t: &str| json!({"name": n, "column": n, "type": t});
    json!({
        "nodes": [{"table": "tmp", "labels": ["Tmp"], "key": ["_key"],
            "properties": [prop("z", "integer"), prop("a", "integer"), prop("m", "string"),
                           prop("b", "string"), prop("flag", "boolean")]}],
        "relationships": [],
    })
}

fn answer(q: &str) -> Response {
    Compiler.answer(q, &json!({}), &adapt(&mapping()), &db())
}

fn rows(q: &str) -> Vec<Vec<Value>> {
    match answer(q) {
        Response::Rows { rows, .. } => rows,
        other => panic!("{q}: {other:?}"),
    }
}

#[test]
fn floor_and_round_return_floats_as_neo4j_does() {
    assert_eq!(
        rows("UNWIND [2.7, -0.5, null, 1e300] AS x RETURN x, floor(x) AS f ORDER BY x"),
        [
            vec![json!(-0.5), json!(-1.0)],
            vec![json!(2.7), json!(2.0)],
            vec![json!(1e300), json!(1e300)],
            vec![json!(null), json!(null)],
        ]
    );
    assert_eq!(
        rows(
            "UNWIND [2.5, -2.5, -1.5, 0.49999999999999994, 1e300, -1e300, null] AS x RETURN x, round(x) AS r ORDER BY x"
        ),
        [
            vec![json!(-1e300), json!(-1e300)],
            vec![json!(-2.5), json!(-2.0)],
            vec![json!(-1.5), json!(-1.0)],
            vec![json!(0.49999999999999994), json!(0.0)],
            vec![json!(2.5), json!(3.0)],
            vec![json!(1e300), json!(1e300)],
            vec![json!(null), json!(null)],
        ]
    );
    assert_eq!(
        rows("UNWIND [1, 9007199254740993] AS i RETURN floor(i) AS f, round(i) AS r ORDER BY i"),
        [
            vec![json!(1.0), json!(1.0)],
            vec![json!(9007199254740992.0), json!(9007199254740992.0)],
        ]
    );
}

#[test]
fn floor_and_round_of_the_smallest_integer_are_the_float_of_it() {
    // SQLite raises for abs() of the smallest integer, which the test for a double of 2^52 or
    // more used to call on the number itself (#395)
    let min = json!(-9223372036854775808.0);
    for q in [
        "RETURN floor(-9223372036854775808) AS f, round(-9223372036854775808) AS r",
        "UNWIND [-9223372036854775808] AS i RETURN floor(i) AS f, round(i) AS r",
    ] {
        assert_eq!(rows(q), [vec![min.clone(), min.clone()]], "{q}");
    }
    assert_eq!(
        rows("RETURN floor(-9223372036854775807) AS f, round(9223372036854775807) AS r"),
        [vec![min.clone(), json!(9223372036854775808.0)]]
    );
}

#[test]
fn substring_counts_characters_from_zero() {
    assert_eq!(
        rows(
            "UNWIND ['hello'] AS s RETURN substring(s, 1, 3) AS a, substring(s, 1) AS b, substring(s, 10) AS c, substring(s, 2, 100) AS d, substring(s, 5) AS e, substring(s, 0, 0) AS g"
        ),
        [["ell", "ello", "", "llo", "", ""]
            .map(|s| json!(s))
            .to_vec()]
    );
    assert_eq!(
        rows("RETURN substring('a\u{1F600}bc', 1, 2) AS a, substring(null, 1) AS f"),
        [vec![json!("\u{1F600}b"), json!(null)]]
    );
}

#[test]
fn a_start_of_the_largest_integer_is_past_the_end_of_any_text() {
    // the start is counted from 1 for SQLite, and 9223372036854775807 + 1 wrapped to a start
    // from the end of the text, or panicked in a build with overflow checks (#394)
    assert_eq!(
        rows(
            "RETURN substring('abc', 9223372036854775806) AS a, substring('abc', 9223372036854775807) AS b, substring('abc', 9223372036854775807, 1) AS c, substring('abc', 9223372036854775807, 9223372036854775807) AS d, substring('abc', 0, 9223372036854775807) AS e"
        ),
        [["", "", "", "", "abc"].map(|s| json!(s)).to_vec()]
    );
}

#[test]
fn replace_and_split_keep_every_part() {
    assert_eq!(
        rows(
            "UNWIND ['hello'] AS s RETURN replace(s, 'l', 'L') AS a, replace('aaa', 'aa', 'b') AS b, replace(null, 'a', 'b') AS c, replace(s, 'l', null) AS e, replace('ABC', 'b', 'x') AS f"
        ),
        [vec![
            json!("heLLo"),
            json!("ba"),
            json!(null),
            json!(null),
            json!("ABC")
        ]]
    );
    assert_eq!(
        rows(
            "RETURN split('a,b,,c', ',') AS a, split(',a,', ',') AS b, split('', ',') AS c, split('a--b', '--') AS e, split(null, ',') AS f, split('abc', 'abc') AS h"
        ),
        [vec![
            json!(["a", "b", "", "c"]),
            json!(["", "a", ""]),
            json!([""]),
            json!(["a", "b"]),
            json!(null),
            json!(["", ""]),
        ]]
    );
    // the text comes from a row, so the parts are computed per row
    assert_eq!(
        rows("UNWIND ['a,b,,c', ',a,'] AS s RETURN split(s, ',') AS p ORDER BY s"),
        [vec![json!(["", "a", ""])], vec![json!(["a", "b", "", "c"])]]
    );
}

#[test]
fn keys_are_sorted_and_skip_null_properties() {
    assert_eq!(
        rows(
            "MATCH (n:Tmp) RETURN keys(n) AS a, keys({b: 1, a: null, c: 2}) AS b, keys(properties(n)) AS c"
        ),
        [vec![
            json!(["a", "b", "flag", "z"]),
            json!(["a", "b", "c"]),
            json!(["a", "b", "flag", "z"]),
        ]]
    );
    assert_eq!(
        rows("OPTIONAL MATCH (n:Tmp {z: 5}) RETURN keys(n) AS a, keys(null) AS b"),
        [vec![json!(null), json!(null)]]
    );
}

#[test]
fn a_key_of_properties_has_the_type_of_its_property() {
    assert_eq!(
        rows(
            "MATCH (n:Tmp) RETURN properties(n).flag AS f, properties(n)['z'] AS z, n {.b}.b AS b"
        ),
        [vec![json!(true), json!(1), json!("x")]]
    );
}

#[test]
fn arguments_sqlite_would_treat_otherwise_are_refused() {
    for (q, feature) in [
        (
            "MATCH (n:Tmp) RETURN floor($x) AS f",
            "read.functions.scalar",
        ),
        (
            "MATCH (n:Tmp) RETURN floor(n.b) AS f",
            "read.functions.scalar",
        ),
        ("RETURN round(2.5, 1) AS r", "read.functions.scalar"),
        (
            "MATCH (n:Tmp) RETURN substring(n.b, n.z) AS s",
            "read.functions.scalar",
        ),
        (
            "RETURN substring('hello', -1) AS s",
            "read.functions.scalar",
        ),
        (
            "MATCH (n:Tmp) RETURN substring(n.z, 0) AS s",
            "read.functions.scalar",
        ),
        (
            "RETURN replace('abc', '', 'x') AS s",
            "read.functions.scalar",
        ),
        (
            "MATCH (n:Tmp) RETURN replace('abc', n.b, 'x') AS s",
            "read.functions.scalar",
        ),
        ("RETURN split('abc', '') AS s", "read.functions.scalar"),
        (
            "MATCH (n:Tmp) RETURN split('a,b', n.b) AS s",
            "read.functions.scalar",
        ),
        ("RETURN keys(1) AS k", "read.functions.graph"),
    ] {
        match answer(q) {
            Response::Refused { feature: f, fix } => {
                assert_eq!(f, feature, "{q}");
                assert!(!fix.is_empty(), "{q}");
            }
            other => panic!("{q}: {other:?}"),
        }
    }
}
