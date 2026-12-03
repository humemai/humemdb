//! Floats that are not finite (#215): a parameter that would arrive as null is refused, an
//! infinity that a statement puts into a list or a map stays one, and a result that SQLite would
//! turn from NaN into null is refused.

use std::collections::BTreeMap;

use humemdb::{Database, Error, Value};

#[test]
fn nan_and_non_finite_floats_in_a_list_or_a_map_are_refused() {
    let db = Database::open_in_memory().unwrap();
    let map = |f: f64| Value::Map(BTreeMap::from([("k".to_owned(), Value::Real(f))]));
    let list = |f: f64| Value::List(vec![Value::Real(f), Value::Real(1.0)]);
    for v in [
        Value::Real(f64::NAN),
        list(f64::NAN),
        list(f64::INFINITY),
        list(f64::NEG_INFINITY),
        map(f64::NAN),
        map(f64::INFINITY),
        Value::List(vec![list(f64::INFINITY)]),
    ] {
        match db.cypher("RETURN $x AS x", &[("x", v.clone())]) {
            Err(Error::Refused { feature, fix }) => {
                assert_eq!(feature, "read.params", "{v:?}");
                assert!(fix.contains("$x"), "{fix}");
            }
            other => panic!("{v:?}: {other:?}"),
        }
    }
}

#[test]
fn an_infinite_parameter_on_its_own_and_finite_containers_are_taken() {
    let db = Database::open_in_memory().unwrap();
    for f in [f64::INFINITY, f64::NEG_INFINITY] {
        let r = db
            .cypher("RETURN $x AS x, $x = $x AS e", &[("x", Value::Real(f))])
            .unwrap();
        assert_eq!(
            r.to_values(),
            vec![vec![Value::Real(f), Value::Boolean(true)]]
        );
    }
    let list = Value::List(vec![Value::Real(f64::MAX), Value::Null]);
    db.cypher("RETURN $x AS x", &[("x", list)]).unwrap();
    // SQL keeps SQLite's own rules
    db.query("SELECT ?", &[Value::Real(f64::NAN)]).unwrap();
}

const INF: f64 = f64::INFINITY;

/// The first row of a statement with the parameter `$x`.
fn row(db: &Database, query: &str, x: f64) -> Vec<Value> {
    let r = db.cypher(query, &[("x", Value::Real(x))]);
    r.unwrap_or_else(|e| panic!("{query}, {x}: {e}"))
        .to_values()
        .remove(0)
}

#[test]
fn an_infinity_that_a_statement_puts_into_a_list_or_a_map_stays_one() {
    let db = Database::open_in_memory().unwrap();
    let list = |xs: &[f64]| Value::List(xs.iter().map(|f| Value::Real(*f)).collect());
    let map = |f: f64| Value::Map(BTreeMap::from([("k".to_owned(), Value::Real(f))]));
    for x in [INF, -INF] {
        assert_eq!(row(&db, "RETURN [$x] AS v", x), vec![list(&[x])]);
        assert_eq!(row(&db, "RETURN {k: $x} AS v", x), vec![map(x)]);
        assert_eq!(row(&db, "RETURN head([$x]) AS v", x), vec![Value::Real(x)]);
        assert_eq!(
            row(&db, "UNWIND [$x] AS v RETURN collect(v) AS l", x),
            vec![list(&[x])]
        );
        let r = db
            .cypher("UNWIND [$x, 1.0] AS v RETURN v", &[("x", Value::Real(x))])
            .unwrap();
        assert_eq!(
            r.to_values(),
            vec![vec![Value::Real(x)], vec![Value::Real(1.0)]]
        );
    }
    assert_eq!(
        row(&db, "RETURN [1e308 * 10, -1e308 * 10, 1.5] AS v", 0.0),
        vec![list(&[INF, -INF, 1.5])]
    );
    // a string that holds the number stays a string
    assert_eq!(
        row(&db, "RETURN ['9.0e+999 \\\" 9e999', 1e308 * 10] AS v", 0.0),
        vec![Value::List(vec![
            Value::Text("9.0e+999 \" 9e999".to_owned()),
            Value::Real(INF)
        ])]
    );
}

#[test]
fn a_result_that_is_nan_is_refused_and_division_by_zero_is_neo4js() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE e(id INTEGER PRIMARY KEY, f REAL, g REAL, i INTEGER, j INTEGER);
         INSERT INTO e VALUES (1, 1.5, 0.0, 7, 0), (2, 9e999, 9e999, 0, 2),
             (3, -9e999, 2.0, -9223372036854775807 - 1, -1);",
    )
    .unwrap();
    for query in [
        "RETURN 1e308 * 10 - 1e308 * 10",
        "RETURN [1e308 * 10 - 1e308 * 10]",
        "RETURN 1e308 * 10 + -1e308 * 10",
        "RETURN 1e308 * 10 * 0",
        "RETURN 0.0 * (1e308 * 10)",
        "RETURN $x - $x",
        "RETURN $x * 0",
        "RETURN $x / $x",
        "RETURN $x % 2",
        "MATCH (n:e {id: 2}) RETURN n.f - n.g",
        "MATCH (n:e {id: 2}) RETURN n.f / n.g",
        "MATCH (n:e {id: 2}) RETURN n.f * 0.0",
        "MATCH (n:e {id: 1}) RETURN n.g / n.g",
        "MATCH (n:e {id: 1}) RETURN n.f % n.g",
        "MATCH (n:e) RETURN sum(n.f)",
        "MATCH (n:e) RETURN avg(n.f)",
        "UNWIND [1e308, 1e308] AS v RETURN avg(v)",
    ] {
        match db.cypher(query, &[("x", Value::Real(INF))]) {
            Err(Error::Refused { feature, fix }) => {
                assert_eq!(feature, "read.functions.scalar", "{query}");
                assert!(!fix.is_empty(), "{query}");
            }
            other => panic!("{query}: {other:?}"),
        }
    }
    for query in [
        "MATCH (n:e {id: 1}) RETURN n.i / n.j",
        "MATCH (n:e {id: 1}) RETURN n.f / n.j",
        "MATCH (n:e {id: 3}) RETURN n.i / n.j",
        "RETURN 1 / $z",
    ] {
        match db.cypher(query, &[("z", Value::Integer(0))]) {
            Err(Error::Statement { code, .. }) => {
                assert_eq!(code, "Neo.ClientError.Statement.ArithmeticError", "{query}");
            }
            other => panic!("{query}: {other:?}"),
        }
    }
    let one = |query: &str| row(&db, query, 0.0).remove(0);
    assert_eq!(
        one("MATCH (n:e {id: 1}) RETURN n.f / n.g"),
        Value::Real(INF)
    );
    assert_eq!(
        one("MATCH (n:e {id: 1}) RETURN -n.f / $x"),
        Value::Real(-INF)
    );
    assert_eq!(
        one("MATCH (n:e {id: 1}) RETURN n.i / n.g"),
        Value::Real(INF)
    );
    assert_eq!(one("MATCH (n:e {id: 1}) RETURN n.i / 2"), Value::Integer(3));
    assert_eq!(
        one("MATCH (n:e {id: 1}) RETURN n.f + n.g"),
        Value::Real(1.5)
    );
    assert_eq!(one("MATCH (n:e {id: 1}) RETURN sum(n.g)"), Value::Real(0.0));
    assert_eq!(
        one("MATCH (n:e {id: 9}) RETURN sum(n.f)"),
        Value::Integer(0)
    );
    assert_eq!(one("MATCH (n:e {id: 9}) RETURN avg(n.f)"), Value::Null);
    assert_eq!(one("MATCH (n:e) RETURN sum(n.g)"), Value::Real(INF));
    // a node whose property is infinite is still a node
    match one("MATCH (n:e {id: 2}) RETURN n") {
        Value::Entity(n) => assert_eq!(n.get("f"), Some(&Value::Real(INF))),
        other => panic!("{other:?}"),
    }
}
