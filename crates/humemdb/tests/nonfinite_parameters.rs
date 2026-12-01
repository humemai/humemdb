//! Float parameters that are not finite (#215): refused where they would arrive as null.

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
        assert_eq!(r.rows, vec![vec![Value::Real(f), Value::Boolean(true)]]);
    }
    let list = Value::List(vec![Value::Real(f64::MAX), Value::Null]);
    db.cypher("RETURN $x AS x", &[("x", list)]).unwrap();
    // SQL keeps SQLite's own rules
    db.query("SELECT ?", &[Value::Real(f64::NAN)]).unwrap();
}
