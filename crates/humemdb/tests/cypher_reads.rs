//! Reads that differed from Neo4j (#821), through the engine: lists and maps held in parameters
//! are compared by `humemdb_json_equal`, which reads their JSON text, so a big or deeply nested
//! value must cost little and never end the process.

use humemdb::{Database, Value};

fn list(items: Vec<Value>) -> Value {
    Value::List(items)
}

fn equal(db: &Database, a: &Value, b: &Value) -> Result<Value, humemdb::Error> {
    let rows = db.cypher("RETURN $a = $b AS e", &[("a", a.clone()), ("b", b.clone())])?;
    Ok(rows.to_values()[0][0].clone())
}

#[test]
fn texts_of_a_megabyte_in_lists_compare_in_milliseconds() {
    let db = Database::open_in_memory().unwrap();
    let big = |c: &str| {
        list(vec![
            Value::Text(c.repeat(1 << 20)),
            Value::Text("a\nb".into()),
        ])
    };
    let start = std::time::Instant::now();
    assert_eq!(
        equal(&db, &big("x"), &big("x")).unwrap(),
        Value::Boolean(true)
    );
    assert_eq!(
        equal(&db, &big("x"), &big("y")).unwrap(),
        Value::Boolean(false)
    );
    assert!(start.elapsed().as_secs() < 5, "{:?}", start.elapsed());
}

#[test]
fn an_integer_and_a_real_in_lists_compare_exactly() {
    let db = Database::open_in_memory().unwrap();
    let int = |i: i64| list(vec![Value::Integer(i)]);
    let real = |f: f64| list(vec![Value::Real(f)]);
    assert_eq!(
        equal(
            &db,
            &int(9_007_199_254_740_993),
            &real(9_007_199_254_740_992.0)
        )
        .unwrap(),
        Value::Boolean(false)
    );
    assert_eq!(
        equal(
            &db,
            &int(9_007_199_254_740_992),
            &real(9_007_199_254_740_992.0)
        )
        .unwrap(),
        Value::Boolean(true)
    );
    assert_eq!(
        equal(&db, &int(1), &real(1.0)).unwrap(),
        Value::Boolean(true)
    );
}

#[test]
fn a_deeply_nested_parameter_is_an_error_not_a_crash() {
    // the test builds, uses, and drops the value on a thread with a stack of its own
    std::thread::Builder::new()
        .stack_size(512 << 20)
        .spawn(|| {
            let db = Database::open_in_memory().unwrap();
            let nested = |n: usize| {
                let mut v = Value::Integer(1);
                for _ in 0..n {
                    v = list(vec![v]);
                }
                v
            };
            assert_eq!(
                equal(&db, &nested(900), &nested(900)).unwrap(),
                Value::Boolean(true)
            );
            // the reader stops at 1000 levels: more is an error, and not a crash
            for n in [1001, 100_000] {
                let (a, b) = (nested(n), nested(n));
                assert!(equal(&db, &a, &b).is_err(), "{n}");
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn a_text_that_is_beyond_the_integers_raises_and_one_that_is_no_number_is_null() {
    let db = Database::open_in_memory().unwrap();
    let to_integer = |s: &str| {
        db.cypher(
            "UNWIND $l AS r RETURN toInteger(r.x) AS i",
            &[(
                "l",
                list(vec![Value::Map(
                    [("x".to_owned(), Value::Text(s.to_owned()))].into(),
                )]),
            )],
        )
    };
    assert_eq!(
        to_integer("42").unwrap().to_values()[0][0],
        Value::Integer(42)
    );
    assert_eq!(
        to_integer("42.9").unwrap().to_values()[0][0],
        Value::Integer(42)
    );
    assert_eq!(to_integer("12abc").unwrap().to_values()[0][0], Value::Null);
    assert!(to_integer("9223372036854775808").is_err());
}
