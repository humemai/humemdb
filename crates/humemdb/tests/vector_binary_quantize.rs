//! `binary_quantize`, by the rule of pgvector's function of the name: a bit is 1 where the number is above zero.

use humemdb::{Database, Value};

fn q(db: &Database, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    db.query(sql, params).unwrap().to_values()
}

fn floats(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|x| x.to_le_bytes()).collect())
}

const NUMBERS: [f32; 8] = [0.5, -0.5, 0.0, -0.0, 1e-30, 2.0, -3.0, 7.0];
const BITS: &str = "[1,0,0,0,1,1,0,1]";

#[test]
fn a_bit_is_one_where_the_number_is_above_zero() {
    let db = Database::open_in_memory().unwrap();
    let expected = q(&db, "SELECT vector_bit(?1)", &[BITS.into()]);
    let text = Value::from("[0.5,-0.5,0,-0.0,1e-30,2,-3,7]");
    for input in [floats(&NUMBERS), text] {
        assert_eq!(q(&db, "SELECT binary_quantize(?1)", &[input]), expected);
    }
    // the other types of vector are read as their numbers
    for (call, bits) in [
        (
            "vector16('[1,-1,0,0.25,-0.25,3,4,-5]')",
            "[1,0,0,1,0,1,1,0]",
        ),
        (
            "vector_int8('[-128,0,1,127,-1,0,2,0]')",
            "[0,0,1,1,0,0,1,0]",
        ),
        ("vector_uint8('[0,1,255,0,9,0,0,3]')", "[0,1,1,0,1,0,0,1]"),
        ("vector_bit('[1,0,1,1,0,0,1,0]')", "[1,0,1,1,0,0,1,0]"),
        ("vector_sq8('[-1,1,-1,1,-1,1,-1,1]')", "[0,1,0,1,0,1,0,1]"),
    ] {
        let found = q(
            &db,
            &format!("SELECT vector_to_json(binary_quantize({call}))"),
            &[],
        );
        assert_eq!(found[0][0], Value::from(bits), "{call}");
    }
    assert_eq!(
        q(&db, "SELECT binary_quantize(NULL)", &[])[0][0],
        Value::Null
    );
}

/// The golden vectors that `docs/vector-formats.md` names, through the SQL function.
#[test]
fn the_golden_vectors_of_binary_quantize_are_what_sql_gives() {
    let golden: serde_json::Value = serde_json::from_str(include_str!(
        "../../humemdb-vector-form/golden/vectors.json"
    ))
    .unwrap();
    let entries = golden["binary_quantize"].as_array().unwrap();
    assert!(!entries.is_empty());
    let db = Database::open_in_memory().unwrap();
    for entry in entries {
        let numbers = Value::from(entry["numbers"].to_string().as_str());
        let found = db.query("SELECT lower(hex(binary_quantize(?1)))", &[numbers]);
        match entry["blob"].as_str() {
            Some(blob) => assert_eq!(found.unwrap().to_values()[0][0], Value::from(blob)),
            None => assert!(found.is_err(), "{entry}"),
        }
    }
}

#[test]
fn what_is_no_vector_of_bits_is_refused() {
    let db = Database::open_in_memory().unwrap();
    let mut nan = NUMBERS;
    nan[0] = f32::NAN;
    let mut infinite = NUMBERS;
    infinite[0] = f32::INFINITY;
    for (input, says) in [
        (floats(&nan), "NaN"),
        (floats(&infinite), "infinite"),
        ("[1,2,3]".into(), "multiple of 8"),
        ("[]".into(), "at least one number"),
        (floats(&[1.0; 4104]), "at most 4096"),
        (Value::from(1), "expected a vector"),
    ] {
        let e = db
            .query("SELECT binary_quantize(?1)", &[input])
            .unwrap_err()
            .to_string();
        assert!(e.contains(says), "{says}: {e}");
    }
}

#[test]
fn the_bits_go_into_a_bitvec_column_and_its_index() {
    for indexed in [false, true] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, v vector(8), code bitvec(8))")
            .unwrap();
        if indexed {
            db.execute("CREATE INDEX ON doc USING hnsw (code bit_hamming_ops)", &[])
                .unwrap();
        }
        let query = floats(&NUMBERS);
        let far = NUMBERS.map(|x| -x);
        db.execute(
            "INSERT INTO doc VALUES (1, ?1, binary_quantize(?1)), (2, ?2, binary_quantize(?2))",
            &[floats(&far), query.clone()],
        )
        .unwrap();
        let found = q(
            &db,
            "SELECT id, code <~> binary_quantize(?1) FROM doc \
             ORDER BY code <~> binary_quantize(?1) LIMIT 2",
            std::slice::from_ref(&query),
        );
        assert_eq!(found[0], [Value::from(2), Value::Real(0.0)], "{indexed}");
        assert_eq!(found[1][0], Value::from(1), "{indexed}");
        if indexed {
            let plan = q(
                &db,
                "EXPLAIN QUERY PLAN SELECT id FROM doc \
                 ORDER BY code <~> binary_quantize(?1) LIMIT 2",
                &[query],
            );
            assert!(format!("{plan:?}").contains("VIRTUAL TABLE"), "{plan:?}");
        }
    }
}
