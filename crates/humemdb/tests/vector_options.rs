//! All three index syntaxes address the same persisted MinMax codes.
use humemdb::{Database, Value};

#[test]
fn each_index_spelling_inherits_an_empty_columns_precision_and_dimensions() {
    for (ty, class, bytes) in [
        ("vector", "vector_cosine_ops", 12),
        ("halfvec", "halfvec_cosine_ops", 7),
    ] {
        for bits in [1, 2, 4, 8, 32] {
            for syntax in ["sql", "pg", "cypher"] {
                let db = Database::open_in_memory().unwrap();
                db.execute(
                    &format!("CREATE TABLE docs(id INTEGER PRIMARY KEY, embedding {ty}(3))"),
                    &[],
                )
                .unwrap();
                match syntax {
                    "sql" => {
                        db.execute(&format!("CREATE VECTOR INDEX docs_v ON docs(embedding) WITH (quantization_bits = {bits})"), &[]).unwrap();
                    }
                    "pg" => {
                        db.execute(&format!("CREATE INDEX docs_v ON docs USING hnsw (embedding {class}) WITH (quantization_bits = {bits})"), &[]).unwrap();
                    }
                    _ => {
                        db.cypher(&format!("CREATE VECTOR INDEX docs_v IF NOT EXISTS FOR (d:docs) ON d.embedding OPTIONS {{indexConfig: {{`vector.quantization.bits`: {bits}}}}}"), &[]).unwrap();
                    }
                }
                let pack = if ty == "halfvec" {
                    "vector16"
                } else {
                    "vector_from_json"
                };
                db.execute(
                    &format!("INSERT INTO docs VALUES (1, {pack}('[0.1, 0.9, 0.0]'))"),
                    &[],
                )
                .unwrap();
                let stored = db
                    .query("SELECT typeof(embedding), length(embedding) FROM docs", &[])
                    .unwrap()
                    .to_values();
                assert_eq!(stored, vec![vec![Value::from("blob"), Value::from(bytes)]]);
                let meta = db.query("SELECT coalesce((SELECT v FROM humemdb_vector_docs_v_meta WHERE k='bits'), 8)", &[]).unwrap();
                assert_eq!(meta.to_values(), vec![vec![Value::from(bits)]]);
                db.execute(
                    "CREATE VECTOR INDEX IF NOT EXISTS docs_v ON docs(embedding)",
                    &[],
                )
                .unwrap();
                let different = if bits == 8 { 4 } else { 8 };
                let err = db.execute(&format!("CREATE VECTOR INDEX IF NOT EXISTS docs_v ON docs(embedding) WITH (quantization_bits = {different})"), &[]).unwrap_err();
                assert!(err.to_string().contains("bits"), "{err}");
                db.execute(
                    &format!("UPDATE docs SET embedding = {pack}('[0,1,0]') WHERE id = 1"),
                    &[],
                )
                .unwrap();
                let hit = db
                    .query(
                        "SELECT id FROM docs ORDER BY embedding <=> '[0,1,0]' LIMIT 1",
                        &[],
                    )
                    .unwrap();
                assert_eq!(hit.to_values(), vec![vec![Value::from(1)]]);
            }
        }
    }
}

#[test]
fn precision_conflicts_and_invalid_widths_fail_before_index_creation() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE docs(id INTEGER PRIMARY KEY, embedding halfvec(3))")
        .unwrap();
    for clause in [
        "type = 'float32'",
        "dimensions = 4",
        "quantization_bits = 0",
        "quantization_bits = 3",
        "quantization_bits = '8'",
        "quantization_bits = 1, quantization_bits = 4",
        "max_degree = 7",
        "max_degree = 513",
        "max_degree = '32'",
        "max_degree = 32, max_degree = 32",
        "build_list_size = 7",
        "build_list_size = 4097",
        "build_list_size = 64, build_list_size = 64",
    ] {
        let sql = format!("CREATE VECTOR INDEX v ON docs(embedding) WITH ({clause})");
        assert!(db.execute(&sql, &[]).is_err(), "{sql}");
    }
    assert!(
        db.execute(
            "CREATE INDEX v ON docs USING hnsw (embedding vector_cosine_ops)",
            &[]
        )
        .is_err()
    );
    db.execute("CREATE INDEX v ON docs USING ivfflat (embedding halfvec_l2_ops) WITH (quantization_bits = 4)", &[]).unwrap();
}

#[test]
fn every_spelling_keeps_the_graph_settings_and_a_reopen_has_them() {
    for syntax in ["sql", "pg", "cypher"] {
        let path =
            std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("settings-{syntax}.db"));
        let _ = std::fs::remove_file(&path);
        let db = Database::open(&path).unwrap();
        db.execute_batch("CREATE TABLE docs(id INTEGER PRIMARY KEY, embedding vector(3))")
            .unwrap();
        match syntax {
            "sql" => db.execute("CREATE VECTOR INDEX docs_v ON docs(embedding) WITH (max_degree = 64, build_list_size = 200)", &[]).map(drop),
            "pg" => db.execute("CREATE INDEX docs_v ON docs USING hnsw (embedding vector_cosine_ops) WITH (max_degree = 64, build_list_size = 200)", &[]).map(drop),
            _ => db.cypher("CREATE VECTOR INDEX docs_v IF NOT EXISTS FOR (d:docs) ON d.embedding OPTIONS {indexConfig: {`vector.max_degree`: 64, `vector.build_list_size`: 200}}", &[]).map(drop),
        }
        .unwrap();
        drop(db);
        let db = Database::open(&path).unwrap();
        let held = db
            .query("SELECT v FROM humemdb_vector_docs_v_meta WHERE k IN ('max_degree', 'build_list_size') ORDER BY k", &[])
            .unwrap()
            .to_values();
        assert_eq!(
            held,
            vec![vec![Value::from(200)], vec![Value::from(64)]],
            "{syntax}"
        );
        // the same settings, or none, are no conflict; others are
        for same in [
            "",
            " WITH (max_degree = 64)",
            " WITH (build_list_size = 200)",
        ] {
            db.execute(
                &format!("CREATE VECTOR INDEX IF NOT EXISTS docs_v ON docs(embedding){same}"),
                &[],
            )
            .unwrap();
        }
        db.cypher("CREATE VECTOR INDEX docs_v IF NOT EXISTS FOR (d:docs) ON d.embedding OPTIONS {indexConfig: {`vector.max_degree`: 64}}", &[]).unwrap();
        for option in ["max_degree", "build_list_size"] {
            let sql = format!(
                "CREATE VECTOR INDEX IF NOT EXISTS docs_v ON docs(embedding) WITH ({option} = 100)"
            );
            let err = db.execute(&sql, &[]).unwrap_err();
            assert!(err.to_string().contains(option), "{err}");
            let cypher = format!(
                "CREATE VECTOR INDEX docs_v IF NOT EXISTS FOR (d:docs) ON d.embedding OPTIONS {{indexConfig: {{`vector.{option}`: 100}}}}"
            );
            let err = db.cypher(&cypher, &[]).unwrap_err();
            assert!(err.to_string().contains(option), "{err}");
        }
        drop(db);
        std::fs::remove_file(&path).unwrap();
    }
}

#[test]
fn the_statements_that_make_a_broken_index_again_keep_its_settings() {
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("settings-broken.db");
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch("CREATE TABLE docs(id INTEGER PRIMARY KEY, embedding vector(3))")
        .unwrap();
    db.execute("CREATE VECTOR INDEX docs_v ON docs(embedding) WITH (quantization_bits = 32, max_degree = 64, build_list_size = 200)", &[]).unwrap();
    db.execute("DROP TRIGGER humemdb_vector_docs_v_insert", &[])
        .unwrap();
    let err = db
        .execute(
            "CREATE VECTOR INDEX IF NOT EXISTS docs_v ON docs(embedding)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("quantization_bits = 32, max_degree = 64, build_list_size = 200)"),
        "{err}"
    );
    drop(db);
    std::fs::remove_file(&path).unwrap();
}
