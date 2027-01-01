//! Columns of `int8`, `uint8`, and bit vectors (#1343): the numbers are stored as they arrive, and nothing is rounded.

use humemdb::{Database, Format, ImportKind, ImportOptions, OnConflict, Value};

fn q(db: &Database, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    db.query(sql, params).unwrap().to_values()
}

fn refused(db: &Database, sql: &str, params: &[Value]) -> String {
    db.execute(sql, params).unwrap_err().to_string()
}

fn blob(b: &[u8]) -> Value {
    Value::Blob(b.to_vec())
}

/// The column type, its function, three vectors as JSON, and the bytes of the first as stored. `[1, 0.. ]` is nearest to itself.
const CASES: [(&str, &str, [&str; 3], &[u8]); 3] = [
    (
        "i8vec",
        "vector_int8",
        [
            "[127,-128,0,0,0,0,0,1]",
            "[-128,127,0,0,0,0,0,0]",
            "[0,0,90,90,0,0,0,0]",
        ],
        &[0x7f, 0x80, 0, 0, 0, 0, 0, 1, 6],
    ),
    (
        "u8vec",
        "vector_uint8",
        [
            "[255,0,0,0,0,0,0,1]",
            "[0,255,0,0,0,0,0,0]",
            "[0,0,200,200,0,0,0,0]",
        ],
        &[255, 0, 0, 0, 0, 0, 0, 1, 8],
    ),
    (
        "bitvec",
        "vector_bit",
        [
            "[1,0,0,0,0,0,0,1]",
            "[0,1,1,1,1,1,0,0]",
            "[0,0,1,1,0,0,0,0]",
        ],
        &[0x81, 0, 11],
    ),
];

#[test]
fn a_column_stores_the_numbers_as_they_arrive_and_an_index_of_each_width_leaves_them() {
    for (column, make, vectors, bytes) in CASES {
        for bits in [1, 2, 4, 8, 16, 32] {
            let db = Database::open_in_memory().unwrap();
            db.execute_batch(&format!(
                "CREATE TABLE doc(id INTEGER PRIMARY KEY, v {column}(8))"
            ))
            .unwrap();
            for (id, json) in vectors.iter().enumerate() {
                db.execute(
                    &format!("INSERT INTO doc VALUES (?1, {make}(?2))"),
                    &[(id as i64).into(), (*json).into()],
                )
                .unwrap();
            }
            db.execute(
                &format!("CREATE VECTOR INDEX doc_v ON doc(v) WITH (quantization_bits = {bits})"),
                &[],
            )
            .unwrap();
            let stored = q(&db, "SELECT v FROM doc WHERE id = 0", &[]);
            assert_eq!(stored[0][0], blob(bytes), "{column} {bits}");
            let metric = if column == "bitvec" { "hamming" } else { "l2" };
            if column != "bitvec" {
                db.execute("DROP INDEX doc_v", &[]).unwrap();
                db.execute(
                    &format!(
                        "CREATE VECTOR INDEX doc_v ON doc(v) WITH (metric = 'l2', quantization_bits = {bits})"
                    ),
                    &[],
                )
                .unwrap();
            }
            for (id, json) in vectors.iter().enumerate() {
                let found = q(
                    &db,
                    &format!(
                        "SELECT id, vector_distance(v, {make}(?1), '{metric}') FROM doc \
                         ORDER BY vector_distance(v, {make}(?1), '{metric}') LIMIT 1"
                    ),
                    &[(*json).into()],
                );
                assert_eq!(found[0][0], Value::from(id as i64), "{column} {bits}");
                assert_eq!(found[0][1], Value::Real(0.0), "{column} {bits}");
            }
            // the bytes of the numbers, as `arr.tobytes()` gives them
            let raw = &bytes[..if column == "bitvec" { 1 } else { 8 }];
            db.execute(
                &format!("INSERT INTO doc VALUES (9, {make}(?1))"),
                &[blob(raw)],
            )
            .unwrap();
            let same = q(
                &db,
                "SELECT count(*) FROM doc WHERE v = (SELECT v FROM doc WHERE id = 0)",
                &[],
            );
            assert_eq!(same[0][0], Value::from(2), "{column} {bits}");
        }
    }
}

#[test]
fn nothing_is_rounded_or_converted_without_being_asked() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, i i8vec(8), u u8vec(8), b bitvec(8))",
    )
    .unwrap();
    for (call, says) in [
        ("vector_int8('[128]')", "-128 to 127"),
        ("vector_int8('[0.5]')", "nothing is rounded"),
        ("vector_uint8('[-1]')", "0 to 255"),
        ("vector_bit('[2,0,0,0,0,0,0,0]')", "0 and 1"),
        ("vector_bit('[1,0,1]')", "multiple of 8"),
        ("vector_int8('[]')", "at least one number"),
    ] {
        let e = db.query(&format!("SELECT {call}"), &[]).unwrap_err();
        assert!(e.to_string().contains(says), "{call}: {e}");
    }
    let floats = Value::Blob([1.0f32; 8].iter().flat_map(|x| x.to_le_bytes()).collect());
    for column in ["i", "u", "b"] {
        for value in [floats.clone(), "[1,1,1,1,1,1,1,1]".into()] {
            let e = refused(
                &db,
                &format!("INSERT INTO doc({column}) VALUES (?1)"),
                &[value],
            );
            assert!(e.contains("CHECK constraint failed"), "{column}: {e}");
        }
    }
    // one type does not go into a column of another
    let e = refused(
        &db,
        "INSERT INTO doc(u) VALUES (vector_int8('[1,1,1,1,1,1,1,1]'))",
        &[],
    );
    assert!(e.contains("CHECK constraint failed"), "{e}");
    let e = db
        .execute_batch("CREATE TABLE odd(b bitvec(12))")
        .unwrap_err();
    assert!(e.to_string().contains("multiple of 8"), "{e}");
    db.execute_batch("CREATE TABLE plain(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    let e = refused(
        &db,
        "CREATE VECTOR INDEX p ON plain(v) WITH (metric = 'hamming', dimensions = 8)",
        &[],
    );
    assert!(e.contains("bit vectors"), "{e}");
    let e = refused(
        &db,
        "CREATE VECTOR INDEX p ON plain(v) WITH (type = 'bit', dimensions = 12)",
        &[],
    );
    assert!(e.contains("multiple of 8"), "{e}");
    db.execute(
        "CREATE VECTOR INDEX p ON plain(v) WITH (type = 'int8', dimensions = 8)",
        &[],
    )
    .unwrap();
    let e = refused(
        &db,
        "INSERT INTO plain(v) VALUES (?1)",
        std::slice::from_ref(&floats),
    );
    assert!(e.contains("int8 vectors"), "{e}");
    let e = db
        .query(
            "SELECT vector_distance(?1, ?1, 'hamming')",
            &["[0.5]".into()],
        )
        .unwrap_err();
    assert!(e.to_string().contains("bit vectors"), "{e}");
}

#[test]
fn hamming_has_pgvectors_operator_and_operator_class() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, v bitvec(8))")
        .unwrap();
    db.execute("CREATE INDEX ON doc USING hnsw (v bit_hamming_ops)", &[])
        .unwrap();
    db.execute(
        "INSERT INTO doc VALUES (1, vector_bit(X'FF')), (2, vector_bit(X'01'))",
        &[],
    )
    .unwrap();
    let found = q(
        &db,
        "SELECT id, v <~> vector_bit(X'00') FROM doc ORDER BY v <~> vector_bit(X'00') LIMIT 2",
        &[],
    );
    assert_eq!(
        found,
        [
            vec![Value::from(2), Value::Real(1.0)],
            vec![Value::from(1), Value::Real(8.0)]
        ]
    );
}

#[test]
fn cypher_writes_lists_and_a_vector_index_names_the_type() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX doc_v IF NOT EXISTS FOR (d:doc) ON d.v OPTIONS {indexConfig: \
         {`vector.dimensions`: 3, `vector.type`: 'uint8'}}",
        &[],
    )
    .unwrap();
    let list = |v: &[f64]| Value::List(v.iter().map(|x| Value::Real(*x)).collect());
    let create = "CREATE (:doc {id: $id, v: $v})";
    db.cypher(create, &[("id", 1.into()), ("v", list(&[0.0, 7.0, 255.0]))])
        .unwrap();
    assert_eq!(
        q(&db, "SELECT v FROM doc", &[])[0][0],
        blob(&[0, 7, 255, 0, 9])
    );
    let found = db
        .cypher("MATCH (d:doc) WHERE d.v = [0, 7, 255] RETURN d.v AS v", &[])
        .unwrap()
        .to_values();
    assert_eq!(
        found[0][0],
        Value::List(vec![Value::Real(0.0), Value::Real(7.0), Value::Real(255.0)])
    );
    let e = db
        .cypher(create, &[("id", 2.into()), ("v", list(&[0.5, 7.0, 255.0]))])
        .unwrap_err();
    assert!(e.to_string().contains("nothing is rounded"), "{e}");
    for x in [1.000_000_01, 127.000_001] {
        let e = db
            .cypher(create, &[("id", 3.into()), ("v", list(&[x, 7.0, 255.0]))])
            .unwrap_err();
        assert!(e.to_string().contains("nothing is rounded"), "{x}: {e}");
    }
}

#[test]
fn an_index_of_another_type_says_how_to_convert() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    db.execute(
        "INSERT INTO doc VALUES (1, vector_from_json('[1, -2]'))",
        &[],
    )
    .unwrap();
    let index = "CREATE VECTOR INDEX doc_v ON doc(v) WITH (dimensions = 2, type = 'int8')";
    let e = refused(&db, index, &[]);
    assert!(
        e.contains("UPDATE \"doc\" SET \"v\" = vector_int8(vector_to_json(\"v\"))"),
        "{e}"
    );
    db.execute("UPDATE doc SET v = vector_int8(vector_to_json(v))", &[])
        .unwrap();
    db.execute(index, &[]).unwrap();
}

#[test]
fn an_import_stores_the_declared_type_and_the_file_keeps_the_bytes() {
    let dir = std::env::temp_dir().join(format!("humemdb-int8-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("a.db");
    let db = Database::open(&file).unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, v i8vec(3))")
        .unwrap();
    db.execute(
        "CREATE VECTOR INDEX doc_v ON doc(v) WITH (metric = 'l2')",
        &[],
    )
    .unwrap();
    let lines = dir.join("v.jsonl");
    std::fs::write(&lines, r#"{"id": 1, "v": [1, -2, 3]}"#).unwrap();
    db.import_file(
        &lines,
        &ImportOptions {
            kind: ImportKind::Table {
                name: "doc".into(),
                key: None,
            },
            format: Some(Format::JsonLines),
            on_conflict: OnConflict::Fail,
        },
    )
    .unwrap();
    drop(db);
    let db = Database::open(&file).unwrap();
    let stored = blob(&[1, 0xfe, 3, 0, 7]);
    assert_eq!(q(&db, "SELECT v FROM doc", &[])[0][0], stored);
    #[cfg(feature = "analytics")]
    {
        let copy = db.analytical_internal("SELECT v FROM doc", &[]).unwrap();
        assert_eq!(copy.to_values()[0][0], stored);
    }
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_column_counts_numbers_and_not_bytes() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, i i8vec(2), j i8vec(1), b bitvec(8))",
    )
    .unwrap();
    // one and two bytes of numbers make blobs of three bytes
    for sql in [
        "INSERT INTO doc(i) VALUES (vector_int8('[1]'))",
        "INSERT INTO doc(j) VALUES (vector_int8('[1,2]'))",
        "INSERT INTO doc(b) VALUES (vector_bit(X'FFFF'))",
    ] {
        let e = refused(&db, sql, &[]);
        assert!(e.contains("CHECK constraint failed"), "{sql}: {e}");
    }
    let e = db
        .execute_batch("CREATE TABLE d(v i8vec(2) DEFAULT '[1]')")
        .unwrap_err();
    assert!(e.to_string().contains("2 dimensions"), "{e}");
}

#[test]
fn a_number_is_not_made_whole_by_narrowing_it() {
    let db = Database::open_in_memory().unwrap();
    for call in [
        "vector_int8('[127.000001]')",
        "vector_uint8('[1.00000001]')",
        "vector_bit('[1.00000001,0,0,0,0,0,0,0]')",
    ] {
        let e = db.query(&format!("SELECT {call}"), &[]).unwrap_err();
        assert!(e.to_string().contains("nothing is rounded"), "{call}: {e}");
    }
    let e = db
        .execute_batch("CREATE TABLE d(v i8vec(1) DEFAULT '[1.00000001]')")
        .unwrap_err();
    assert!(e.to_string().contains("nothing is rounded"), "{e}");
    let many = format!("[{}]", vec!["0"; 4097].join(","));
    let e = db
        .query("SELECT vector_uint8(?1)", &[many.into()])
        .unwrap_err();
    assert!(e.to_string().contains("at most 4096"), "{e}");
}

#[test]
fn hamming_is_not_answered_by_an_index_of_other_numbers() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, v vector(1))")
        .unwrap();
    db.execute("CREATE VECTOR INDEX d ON doc(v) WITH (metric = 'l2')", &[])
        .unwrap();
    db.execute(
        "INSERT INTO doc VALUES (1, vector_from_json('[0]')), (2, vector_from_json('[2]'))",
        &[],
    )
    .unwrap();
    let e = db
        .query(
            "SELECT id FROM doc ORDER BY vector_distance(v, '[0]', 'hamming') LIMIT 1",
            &[],
        )
        .unwrap_err();
    assert!(e.to_string().contains("bit vectors"), "{e}");
}

#[test]
fn a_blob_with_another_zero_byte_is_not_reported_as_a_vector() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    db.execute("INSERT INTO doc VALUES (1, X'010207')", &[])
        .unwrap();
    let e = refused(
        &db,
        "CREATE VECTOR INDEX d ON doc(v) WITH (dimensions = 2)",
        &[],
    );
    assert!(e.contains("not a blob of 8 bytes"), "{e}");
}
