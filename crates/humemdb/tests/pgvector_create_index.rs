//! pgvector's `CREATE INDEX ... USING hnsw|ivfflat (col vector_*_ops)` (#617) is read as HumemDB's
//! own `CREATE VECTOR INDEX`: the method word is an alias, the operator class sets the metric, a
//! `WITH (...)` list accepts only the code width, and the record names the real index.

use humemdb::{Database, Value};

fn blob(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_le_bytes()).collect())
}

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE memory(id INTEGER PRIMARY KEY, embedding BLOB)")
        .unwrap();
    for i in 1..=20i64 {
        let f = i as f32;
        db.execute(
            "INSERT INTO memory VALUES (?1, ?2)",
            &[Value::from(i), blob(&[f, 21.0 - f, 1.0])],
        )
        .unwrap();
    }
    db
}

fn err(db: &Database, sql: &str) -> String {
    db.execute(sql, &[]).unwrap_err().to_string()
}

/// What the index left in the catalog: the SQLite objects it made (names and SQL), as one text.
fn record(db: &Database) -> String {
    db.query(
        "SELECT name, sql FROM sqlite_master WHERE name LIKE '%memory_v%' OR sql LIKE '%memory_v%' \
         ORDER BY name",
        &[],
    )
    .unwrap()
    .to_values()
    .iter()
    .map(|r| format!("{r:?}"))
    .collect::<Vec<_>>()
    .join(";")
}

/// The ids of a search of metric `op`, nearest first.
fn search(db: &Database, op: &str) -> Vec<Value> {
    db.query(
        &format!("SELECT id FROM memory ORDER BY embedding {op} ?1 LIMIT 5"),
        &[blob(&[3.0, 18.0, 1.0])],
    )
    .unwrap()
    .to_values()
    .into_iter()
    .map(|mut r| r.remove(0))
    .collect()
}

#[test]
fn each_method_word_with_each_operator_class_makes_the_index_of_that_metric() {
    for method in ["hnsw", "ivfflat", "HNSW", "IvfFlat"] {
        for (class, op, metric) in [
            ("vector_cosine_ops", "<=>", "cosine"),
            ("vector_l2_ops", "<->", "l2"),
        ] {
            let pg = db();
            pg.execute(
                &format!("CREATE INDEX memory_v ON memory USING {method} (embedding {class})"),
                &[],
            )
            .unwrap();
            let own = db();
            own.execute(
                &format!(
                    "CREATE VECTOR INDEX memory_v ON memory(embedding) WITH (metric = '{metric}')"
                ),
                &[],
            )
            .unwrap();
            // the same record and the same answers as HumemDB's own statement
            // but for the random number that the triggers of each index carry
            let same = |db: &Database| {
                let own = db.query(
                    "SELECT CAST(v AS TEXT) FROM humemdb_vector_memory_v_meta WHERE k = 'incarnation'",
                    &[],
                );
                match &own.unwrap().to_values()[0][0] {
                    Value::Text(n) => record(db).replace(n.as_str(), "n"),
                    other => panic!("{other:?}"),
                }
            };
            assert_eq!(same(&pg), same(&own), "{method} {class}");
            assert_eq!(search(&pg, op), search(&own, op), "{method} {class}");
            assert!(
                !record(&pg).to_lowercase().contains("hnsw"),
                "{}",
                record(&pg)
            );
            assert!(
                !record(&pg).to_lowercase().contains("ivfflat"),
                "{}",
                record(&pg)
            );
        }
    }
}

#[test]
fn if_not_exists_and_a_trailing_semicolon_are_read() {
    let db = db();
    let sql =
        "CREATE INDEX IF NOT EXISTS memory_v ON memory USING hnsw (embedding vector_cosine_ops);";
    db.execute(sql, &[]).unwrap();
    db.execute(sql, &[]).unwrap();
    let again = err(
        &db,
        "CREATE INDEX memory_v ON memory USING hnsw (embedding vector_cosine_ops)",
    );
    assert!(again.contains("already exists"), "{again}");
}

#[test]
fn the_catalog_and_explain_name_the_real_method_never_hnsw() {
    let db = db();
    db.execute(
        "CREATE INDEX memory_v ON memory USING hnsw (embedding vector_cosine_ops)",
        &[],
    )
    .unwrap();
    let rec = record(&db);
    assert!(rec.contains("humemdb_vector_"), "{rec}");
    let sql = "SELECT id FROM memory ORDER BY embedding <=> ?1 LIMIT 5";
    let plan = format!(
        "{:?}",
        db.query(
            &format!("EXPLAIN QUERY PLAN {sql}"),
            &[blob(&[3.0, 18.0, 1.0])]
        )
        .unwrap()
        .to_values()
    );
    assert!(!plan.to_lowercase().contains("hnsw"), "{plan}");
}

#[test]
fn unsupported_build_options_are_refused_with_the_fix() {
    for with in ["WITH (m = 16, ef_construction = 64)", "WITH (lists = 100)"] {
        let db = db();
        let e = err(
            &db,
            &format!(
                "CREATE INDEX memory_v ON memory USING hnsw (embedding vector_cosine_ops) {with}"
            ),
        );
        assert!(e.contains("drop the WITH clause"), "{e}");
        assert!(e.contains("CREATE VECTOR INDEX"), "{e}");
        // nothing was made
        assert_eq!(record(&db), "");
    }
}

#[test]
fn an_unknown_class_method_or_the_inner_product_is_refused_with_the_fix() {
    let db = db();
    for (sql, says) in [
        (
            "CREATE INDEX v ON memory USING hnsw (embedding vector_foo_ops)",
            "vector_foo_ops is not read",
        ),
        (
            "CREATE INDEX v ON memory USING hnsw (embedding vector_ip_ops)",
            "vector_ip_ops is not read",
        ),
        (
            "CREATE INDEX v ON memory USING hnsw (embedding halfvec_ip_ops)",
            "halfvec_ip_ops is not read",
        ),
        (
            "CREATE INDEX v ON memory USING hnsw (embedding)",
            "expected an operator class",
        ),
        (
            "CREATE INDEX v ON memory USING gin (embedding vector_cosine_ops)",
            "gin is not read",
        ),
    ] {
        let e = err(&db, sql);
        assert!(e.contains(says), "{sql}: {e}");
        assert!(
            e.contains("CREATE VECTOR INDEX name ON table(column)"),
            "{e}"
        );
    }
    assert_eq!(record(&db), "");
}

#[test]
fn sqlites_own_create_index_is_left_to_sqlite() {
    let db = db();
    db.execute("CREATE INDEX memory_id ON memory(id)", &[])
        .unwrap();
    db.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS u ON memory(id, embedding)",
        &[],
    )
    .unwrap();
    let n = db
        .query(
            "SELECT count(*) FROM sqlite_master WHERE name IN ('memory_id', 'u')",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(n[0][0], Value::from(2i64));
}

#[test]
fn comments_around_the_declaration_are_skipped() {
    let db = db();
    db.execute(
        "/* a */ CREATE INDEX memory_v ON memory USING hnsw (embedding vector_cosine_ops) /*comment*/ -- end",
        &[],
    )
    .unwrap();
    assert!(record(&db).contains("humemdb_vector_"), "{}", record(&db));
    // an ordinary index with a comment is still SQLite's
    db.execute("CREATE INDEX memory_id ON memory(id) /* plain */", &[])
        .unwrap();
}

#[test]
fn an_unnamed_declaration_is_named_table_column_idx() {
    let db = db();
    let sql = "CREATE INDEX ON memory USING hnsw (embedding vector_cosine_ops)";
    db.execute(sql, &[]).unwrap();
    let n = db
        .query(
            "SELECT count(*) FROM humemdb_objects WHERE name = 'memory_embedding_idx' AND kind = 'VECTOR' \
             AND tbl = 'memory' AND columns LIKE '%\"embedding\"%'",
            &[],
        )
        .unwrap()
        .to_values();
    assert!(n[0][0] != Value::from(0i64), "{n:?}");
    // IF NOT EXISTS needs a name
    let e = err(
        &db,
        "CREATE INDEX IF NOT EXISTS ON memory USING hnsw (embedding vector_cosine_ops)",
    );
    assert!(e.contains("needs an index name"), "{e}");
}

/// What PostgreSQL+pgvector does: a second unnamed `CREATE INDEX ON t USING hnsw (col ...)` takes
/// the next free name (`t_col_idx`, `t_col_idx1`, `t_col_idx2`), while an explicit name that is
/// taken is the duplicate-relation error.
#[test]
fn a_second_unnamed_declaration_takes_the_next_free_name_as_postgresql_does() {
    let db = db();
    for ops in ["vector_cosine_ops", "vector_l2_ops", "vector_cosine_ops"] {
        db.execute(
            &format!("CREATE INDEX ON memory USING hnsw (embedding {ops})"),
            &[],
        )
        .unwrap();
    }
    let names = |db: &Database| -> Vec<String> {
        db.query(
            "SELECT name FROM humemdb_objects WHERE kind = 'VECTOR' AND tbl = 'memory' ORDER BY name",
            &[],
        )
        .unwrap()
        .to_values()
        .into_iter()
        .map(|r| format!("{:?}", r[0]))
        .collect()
    };
    let got = names(&db).join(",");
    for want in [
        "memory_embedding_idx",
        "memory_embedding_idx1",
        "memory_embedding_idx2",
    ] {
        assert!(got.contains(want), "{want} missing in {got}");
    }
    // an explicit name that is taken keeps the duplicate error, even a generated-looking one
    let e = err(
        &db,
        "CREATE INDEX memory_embedding_idx ON memory USING hnsw (embedding vector_l2_ops)",
    );
    assert!(e.contains("already exists"), "{e}");
    // a name that an ordinary table or index holds is skipped too
    db.execute_batch("CREATE INDEX memory_embedding_idx3 ON memory(id)")
        .unwrap();
    db.execute(
        "CREATE INDEX ON memory USING hnsw (embedding vector_l2_ops)",
        &[],
    )
    .unwrap();
    assert!(names(&db).join(",").contains("memory_embedding_idx4"));
}

#[test]
fn if_not_exists_is_a_no_op_after_the_table_is_emptied() {
    let db = db();
    let sql =
        "CREATE INDEX IF NOT EXISTS memory_v ON memory USING hnsw (embedding vector_cosine_ops)";
    db.execute(sql, &[]).unwrap();
    db.execute("DELETE FROM memory", &[]).unwrap();
    db.execute(sql, &[]).unwrap();
    db.execute(
        "CREATE VECTOR INDEX IF NOT EXISTS memory_v ON memory(embedding)",
        &[],
    )
    .unwrap();
}

#[test]
fn if_not_exists_with_a_taken_name_writes_nothing_whatever_the_table() {
    let path = std::env::temp_dir().join(format!("humemdb-617-taken-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let ids = |db: &Database| -> Vec<Value> {
        db.query(
            "SELECT id FROM memory ORDER BY embedding <=> ?1 LIMIT 5",
            &[blob(&[3.0, 18.0, 1.0])],
        )
        .unwrap()
        .to_values()
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect()
    };
    let catalog = |db: &Database| -> String {
        format!(
            "{:?}",
            db.query(
                "SELECT name, type, sql FROM sqlite_schema ORDER BY name, type",
                &[]
            )
            .unwrap()
            .to_values()
        ) + &format!(
            "{:?}",
            db.query(
                "SELECT name, tbl, object FROM humemdb_objects ORDER BY name, object",
                &[]
            )
            .unwrap()
            .to_values()
        )
    };
    let (before, want) = {
        let db = Database::open(&path).unwrap();
        db.execute_batch("CREATE TABLE memory(id INTEGER PRIMARY KEY, embedding BLOB)")
            .unwrap();
        for i in 1..=20i64 {
            let f = i as f32;
            db.execute(
                "INSERT INTO memory VALUES (?1, ?2)",
                &[Value::from(i), blob(&[f, 21.0 - f, 1.0])],
            )
            .unwrap();
        }
        db.execute(
            "CREATE INDEX ix ON memory USING hnsw (embedding vector_cosine_ops)",
            &[],
        )
        .unwrap();
        db.execute_batch("CREATE TABLE other(k TEXT PRIMARY KEY, embedding BLOB)")
            .unwrap();
        db.execute(
            "INSERT INTO other VALUES ('a', ?1)",
            &[blob(&[1.0, 2.0, 3.0])],
        )
        .unwrap();
        let before = catalog(&db);
        db.execute(
            "CREATE INDEX IF NOT EXISTS ix ON other USING hnsw (embedding vector_cosine_ops)",
            &[],
        )
        .unwrap();
        assert_eq!(catalog(&db), before);
        (before, ids(&db))
    };
    let db = Database::open(&path).unwrap();
    assert_eq!(catalog(&db), before);
    assert_eq!(ids(&db), want);
    assert_eq!(want.len(), 5);
    drop(db);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn a_trigger_of_the_same_name_does_not_make_if_not_exists_a_no_op() {
    for stmt in [
        "CREATE INDEX IF NOT EXISTS ix ON memory USING hnsw (embedding vector_cosine_ops)",
        "CREATE VECTOR INDEX IF NOT EXISTS ix ON memory(embedding) WITH (metric = 'cosine')",
    ] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE memory(id INTEGER PRIMARY KEY, embedding BLOB); \
             CREATE TABLE audit(n INTEGER); \
             CREATE TRIGGER ix AFTER INSERT ON memory BEGIN INSERT INTO audit VALUES (1); END;",
        )
        .unwrap();
        for i in 1..=5i64 {
            let f = i as f32;
            db.execute(
                "INSERT INTO memory VALUES (?1, ?2)",
                &[Value::from(i), blob(&[f, 6.0 - f, 1.0])],
            )
            .unwrap();
        }
        db.execute(stmt, &[]).unwrap();
        // with no index the catalog table itself is missing: both mean nothing was created
        let found = db
            .query(
                "SELECT count(*) FROM humemdb_objects WHERE name = 'ix'",
                &[],
            )
            .map(|r| r.to_values()[0][0].clone())
            .unwrap_or(Value::from(0i64));
        assert_ne!(found, Value::from(0i64), "{stmt}: no index was created");
    }
}

/// PostgreSQL folds an unquoted index name to lower case, so `MEMORY_EMBEDDING_IDX1` holds
/// `memory_embedding_idx1`: the next unnamed index of the column takes `_idx2`, not a collision.
#[test]
fn a_generated_name_skips_a_taken_name_whatever_its_case() {
    let db = db();
    db.execute(
        "CREATE INDEX ON memory USING hnsw (embedding vector_cosine_ops)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE INDEX MEMORY_EMBEDDING_IDX1 ON memory USING hnsw (embedding vector_l2_ops)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE INDEX ON memory USING hnsw (embedding vector_cosine_ops)",
        &[],
    )
    .unwrap();
    let n = db
        .query(
            "SELECT count(DISTINCT lower(name)) FROM humemdb_objects WHERE kind = 'VECTOR' AND tbl = 'memory' \
             AND lower(name) = 'memory_embedding_idx2'",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(n[0][0], Value::from(1i64), "{n:?}");
}

/// A batch that brackets itself (`BEGIN ... COMMIT`) takes the path of a single statement, and two
/// handles on one file never both pick `_idx1`: the second gets the next free name, or an error,
/// never a silent no-op, as PostgreSQL gives two sessions distinct names.
#[test]
fn two_handles_with_bracketed_batches_never_pick_the_same_name() {
    let dir = std::env::temp_dir().join(format!("hdb630-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("two.db");
    {
        let a = Database::open(&path).unwrap();
        a.execute_batch("CREATE TABLE memory(id INTEGER PRIMARY KEY, embedding BLOB)")
            .unwrap();
        a.execute("INSERT INTO memory VALUES (1, ?1)", &[blob(&[1.0, 2.0])])
            .unwrap();
    }
    let (a, b) = (
        Database::open(&path).unwrap(),
        Database::open(&path).unwrap(),
    );
    let sql = "BEGIN; CREATE INDEX ON memory USING hnsw (embedding vector_cosine_ops); COMMIT;";
    a.execute_batch(sql).unwrap();
    let second = b.execute_batch(sql);
    if let Err(e) = &second {
        let _ = b.execute_batch("ROLLBACK");
        panic!("the second handle sees the first one's commit and takes the next name: {e}");
    }
    let n = a
        .query(
            "SELECT count(DISTINCT lower(name)) FROM humemdb_objects WHERE kind = 'VECTOR' AND tbl = 'memory' \
             AND name IN ('memory_embedding_idx', 'memory_embedding_idx1')",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(n[0][0], Value::from(2i64), "{n:?}");
    std::fs::remove_dir_all(&dir).unwrap();
}
