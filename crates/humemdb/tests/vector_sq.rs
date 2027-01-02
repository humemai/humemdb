//! Columns of `sq8`, `sq4`, and `sq2` vectors (#1343): each number is stored as a code, with a range for each vector.

use humemdb::{Database, Format, ImportKind, ImportOptions, OnConflict, Value};

fn q(db: &Database, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    db.query(sql, params).unwrap().to_values()
}

fn refused(db: &Database, sql: &str, params: &[Value]) -> String {
    db.execute(sql, params).unwrap_err().to_string()
}

const TYPES: [&str; 3] = ["sq8", "sq4", "sq2"];

const VECTORS: [&str; 3] = [
    "[0.9,0.1,-0.2,0.0,0.0,0.0,0.0,0.3]",
    "[-0.8,0.7,0.0,0.1,0.0,0.0,0.0,0.0]",
    "[0.0,0.0,0.9,0.9,-0.1,0.0,0.0,0.0]",
];

fn floats() -> Value {
    let v = [0.25f32, -0.5, 1.5, 0.0, 0.1, 0.2, 0.3, 0.4];
    Value::Blob(v.iter().flat_map(|x| x.to_le_bytes()).collect())
}

#[test]
fn a_column_stores_codes_that_are_never_rounded_again() {
    for t in TYPES {
        for bits in [1, 8, 32] {
            let db = Database::open_in_memory().unwrap();
            db.execute_batch(&format!(
                "CREATE TABLE doc(id INTEGER PRIMARY KEY, v {t}vec(8))"
            ))
            .unwrap();
            for (id, json) in VECTORS.iter().enumerate() {
                db.execute(
                    &format!("INSERT INTO doc VALUES (?1, vector_{t}(?2))"),
                    &[(id as i64).into(), (*json).into()],
                )
                .unwrap();
            }
            let stored = q(&db, "SELECT v FROM doc ORDER BY id", &[]);
            db.execute(
                &format!("CREATE INDEX doc_v ON doc USING hnsw (v {t}vec_cosine_ops) WITH (quantization_bits = {bits})"),
                &[],
            )
            .unwrap();
            // the query is what the caller has, as floats
            for (id, json) in VECTORS.iter().enumerate() {
                let found = q(
                    &db,
                    "SELECT id FROM doc ORDER BY vector_distance(v, ?1, 'cosine') LIMIT 1",
                    &[(*json).into()],
                );
                assert_eq!(found[0][0], Value::from(id as i64), "{t} {bits}");
            }
            // reading the numbers back and writing them again, as text, float32, or the blob itself
            for again in [
                format!("vector_{t}(vector_to_json(v))"),
                format!("vector_{t}(vector_from_json(vector_to_json(v)))"),
                format!("vector_{t}(v)"),
            ] {
                db.execute(&format!("UPDATE doc SET v = {again}"), &[])
                    .unwrap();
                assert_eq!(
                    q(&db, "SELECT v FROM doc ORDER BY id", &[]),
                    stored,
                    "{t} {again}"
                );
            }
        }
    }
}

#[test]
fn floats_are_converted_only_by_the_function_of_the_type() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, a sq8vec(8), b sq4vec(8), c sq2vec(8))",
    )
    .unwrap();
    for column in ["a", "b", "c"] {
        for value in [floats(), "[1,1,1,1,1,1,1,1]".into()] {
            let e = refused(
                &db,
                &format!("INSERT INTO doc({column}) VALUES (?1)"),
                &[value],
            );
            assert!(e.contains("CHECK constraint failed"), "{column}: {e}");
        }
    }
    db.execute(
        "INSERT INTO doc(a, b, c) VALUES (vector_sq8(?1), vector_sq4(?1), vector_sq2(?1))",
        &[floats()],
    )
    .unwrap();
    let sizes = q(&db, "SELECT length(a), length(b), length(c) FROM doc", &[]);
    assert_eq!(sizes[0], [17, 13, 11].map(Value::from));
    // the example of docs/cypher.md
    let example = q(
        &db,
        "SELECT length(vector_sq4(?1)), vector_to_json(vector_sq4(?1))",
        &["[0.0, 0.5, 1.0, 1.5]".into()],
    );
    assert_eq!(example[0], [Value::from(11), Value::from("[0,0.5,1,1.5]")]);
    // codes with a range that is no range
    let e = refused(
        &db,
        "INSERT INTO doc(a) VALUES (X'00000000000000000000C07F0000803F0C')",
        &[],
    );
    assert!(e.contains("CHECK constraint failed"), "{e}");
    for (call, says) in [
        ("vector_sq4('[1,2,3]')", "multiple of 2"),
        ("vector_sq2('[1,2]')", "multiple of 4"),
        ("vector_sq8('[]')", "at least one number"),
        ("vector_sq8('[1e100]')", "vector_sq8"),
    ] {
        let e = db.query(&format!("SELECT {call}"), &[]).unwrap_err();
        assert!(e.to_string().contains(says), "{call}: {e}");
    }
    // a vector of the type is returned as it is, but not one of too many numbers
    let long = humemdb::Value::Blob(
        [
            vec![0, 255],
            vec![0; 4095],
            vec![0; 4],
            1f32.to_le_bytes().to_vec(),
            vec![0, 13],
        ]
        .concat(),
    );
    let e = db.query("SELECT vector_sq8(?1)", &[long]).unwrap_err();
    assert!(e.to_string().contains("at most 4096"), "{e}");
    let e = db
        .execute_batch("CREATE TABLE odd(b sq2vec(6))")
        .unwrap_err();
    assert!(e.to_string().contains("for sq2vec of 4"), "{e}");
}

#[test]
fn cypher_writes_lists_and_compares_them_as_the_column_stores_them() {
    for t in TYPES {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, v BLOB)")
            .unwrap();
        db.cypher(
            &format!(
                "CREATE VECTOR INDEX doc_v IF NOT EXISTS FOR (d:doc) ON d.v OPTIONS {{indexConfig: \
                 {{`vector.dimensions`: 4, `vector.type`: '{t}'}}}}"
            ),
            &[],
        )
        .unwrap();
        let list = Value::List([0.1, 0.2, 0.37, 0.9].map(Value::Real).to_vec());
        db.cypher("CREATE (:doc {id: 1, v: $v})", &[("v", list.clone())])
            .unwrap();
        let stored = q(&db, "SELECT v FROM doc", &[]);
        assert_eq!(
            stored,
            q(
                &db,
                &format!("SELECT vector_{t}('[0.1,0.2,0.37,0.9]')"),
                &[]
            )
        );
        for query in [
            "MATCH (d:doc) WHERE d.v = $v RETURN d.id",
            "MATCH (d:doc) WHERE d.v IN [$v] RETURN d.id",
        ] {
            let found = db.cypher(query, &[("v", list.clone())]).unwrap();
            assert_eq!(found.to_values(), [[Value::from(1)]], "{t} {query}");
        }
        db.cypher("MATCH (d:doc) SET d.v = d.v", &[]).unwrap();
        assert_eq!(q(&db, "SELECT v FROM doc", &[]), stored, "{t}");
        let found = db
            .cypher(
                "CALL db.index.vector.queryNodes('doc_v', 1, $v) YIELD node RETURN node.id",
                &[("v", list.clone())],
            )
            .unwrap();
        assert_eq!(found.to_values(), [[Value::from(1)]], "{t}");
    }
}

#[test]
fn a_list_is_rounded_by_the_row_where_a_pattern_matches_columns_of_several_types() {
    for t in TYPES {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE A(id INTEGER PRIMARY KEY, v {t}vec(4)); CREATE TABLE B(id INTEGER PRIMARY KEY, v vector(4))"
        ))
        .unwrap();
        db.execute_batch("CREATE VECTOR INDEX a_v ON A(v); CREATE VECTOR INDEX b_v ON B(v)")
            .unwrap();
        let list = Value::List([0.0, 0.2, 0.7, 1.0].map(Value::Real).to_vec());
        db.execute(
            &format!("INSERT INTO A VALUES (1, vector_{t}('[0,0.2,0.7,1]'))"),
            &[],
        )
        .unwrap();
        db.execute(
            "INSERT INTO B VALUES (2, vector_from_json('[0,0.2,0.7,1]'))",
            &[],
        )
        .unwrap();
        for query in [
            "MATCH (n:A|B) WHERE n.v = $v RETURN n.id ORDER BY n.id",
            "MATCH (n:A|B) WHERE n.v IN [$v] RETURN n.id ORDER BY n.id",
            "MATCH (n:A|B) WHERE CASE n.v WHEN $v THEN true ELSE false END RETURN n.id ORDER BY n.id",
            "MATCH (n:A|B) WITH n.v AS v, n.id AS id WHERE v = $v RETURN id ORDER BY id",
        ] {
            let found = db.cypher(query, &[("v", list.clone())]).unwrap();
            assert_eq!(
                found.to_values(),
                [[Value::from(1)], [Value::from(2)]],
                "{t} {query}"
            );
        }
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
    let index = "CREATE VECTOR INDEX doc_v ON doc(v) WITH (dimensions = 2, type = 'sq8')";
    let e = refused(&db, index, &[]);
    assert!(
        e.contains("UPDATE \"doc\" SET \"v\" = vector_sq8(\"v\")"),
        "{e}"
    );
    db.execute("UPDATE doc SET v = vector_sq8(v)", &[]).unwrap();
    db.execute(index, &[]).unwrap();
}

#[test]
fn an_import_converts_and_the_file_keeps_the_bytes() {
    let dir = std::env::temp_dir().join(format!("humemdb-sq-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("a.db");
    let db = Database::open(&file).unwrap();
    db.execute_batch("CREATE TABLE doc(id INTEGER PRIMARY KEY, v sq4vec(4))")
        .unwrap();
    let lines = dir.join("v.jsonl");
    std::fs::write(&lines, r#"{"id": 1, "v": [0.5, -2, 3, 0.25]}"#).unwrap();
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
    let stored = q(&db, "SELECT vector_sq4('[0.5,-2,3,0.25]')", &[]);
    drop(db);
    let db = Database::open(&file).unwrap();
    assert_eq!(q(&db, "SELECT v FROM doc", &[]), stored);
    #[cfg(feature = "analytics")]
    {
        let copy = db.analytical_internal("SELECT v FROM doc", &[]).unwrap();
        assert_eq!(copy.to_values(), stored);
    }
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}
