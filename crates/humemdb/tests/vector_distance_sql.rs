//! `vector_distance(a, b, metric)` and the SQL statement `CREATE VECTOR INDEX name ON t(col)`
//! (#480, form B): the function is exact; `ORDER BY vector_distance(col, q, 'metric') LIMIT k` over
//! an indexed column is answered from the index with the same rows and scores.

use humemdb::{Database, Value};

const DIMS: usize = 8;

fn blob(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_ne_bytes()).collect())
}

/// A deterministic unit-ish vector for row `i` (a small LCG, so no two rows tie).
fn vector(i: u64) -> Vec<f32> {
    let mut x = i
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    (0..DIMS)
        .map(|_| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((x >> 33) as f32 / (1u64 << 31) as f32) - 0.5
        })
        .collect()
}

fn table(key: &str) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE memory(id {key} PRIMARY KEY, owner TEXT, embedding BLOB)"
    ))
    .unwrap();
    for i in 1..=200u64 {
        let id = if key == "TEXT" {
            Value::from(format!("m{i}"))
        } else {
            Value::from(i as i64)
        };
        db.execute(
            "INSERT INTO memory VALUES (?1, ?2, ?3)",
            &[
                id,
                Value::from(["ada", "bob", "cy"][(i % 3) as usize]),
                blob(&vector(i)),
            ],
        )
        .unwrap();
    }
    db
}

fn with_index(key: &str, metric: &str) -> Database {
    let db = table(key);
    db.execute(
        &format!(
            "CREATE VECTOR INDEX memory_embedding ON memory(embedding) WITH (metric = '{metric}')"
        ),
        &[],
    )
    .unwrap();
    db
}

fn rows(db: &Database, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    db.query(sql, params).unwrap().to_values()
}

fn err(db: &Database, sql: &str, params: &[Value]) -> String {
    db.query(sql, params).unwrap_err().to_string()
}

fn real(v: &Value) -> f64 {
    match v {
        Value::Real(r) => *r,
        other => panic!("not a real: {other:?}"),
    }
}

#[test]
fn the_function_is_exact_and_agrees_with_vec1() {
    let db = table("INTEGER");
    let q = blob(&vector(999));
    let r = rows(
        &db,
        "SELECT vector_distance(embedding, ?1, 'cosine'), vec1_cos_distance(embedding, ?1), \
         vector_distance(embedding, ?1, 'l2'), vec1_l2_distance(embedding, ?1) \
         FROM memory ORDER BY id",
        &[q],
    );
    assert_eq!(r.len(), 200);
    for row in &r {
        assert!((real(&row[0]) - real(&row[1])).abs() < 1e-6, "{row:?}");
        // vec1 returns the squared distance
        assert!(
            (real(&row[2]).powi(2) - real(&row[3])).abs() < 1e-6,
            "{row:?}"
        );
    }
    // by hand
    let h = rows(
        &db,
        "SELECT vector_distance(vec1_from_json('[1, 0]'), vec1_from_json('[0, 1]'), 'cosine'), \
         vector_distance(vec1_from_json('[1, 0]'), vec1_from_json('[0, 1]'), 'l2'), \
         vector_distance(vec1_from_json('[0, 0]'), vec1_from_json('[0, 1]'), 'cosine'), \
         vector_distance(NULL, vec1_from_json('[0, 1]'), 'cosine'), \
         vector_distance(vec1_from_json('[3, 4]'), '[0, 0]', 'L2')",
        &[],
    );
    assert!((real(&h[0][0]) - 1.0).abs() < 1e-9);
    assert!((real(&h[0][1]) - 2f64.sqrt()).abs() < 1e-6);
    assert_eq!(real(&h[0][2]), 1.0);
    assert_eq!(h[0][3], Value::Null);
    assert!((real(&h[0][4]) - 5.0).abs() < 1e-6);
}

#[test]
fn a_json_array_is_read_as_the_blob_of_the_same_numbers() {
    let db = table("INTEGER");
    let q = vector(7);
    let text = format!(
        "[{}]",
        q.iter()
            .map(|f| f.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    );
    let r = rows(
        &db,
        "SELECT vector_distance(embedding, ?1, 'cosine') = vector_distance(embedding, ?2, 'cosine') \
         FROM memory WHERE id = 7",
        &[Value::from(text), blob(&q)],
    );
    assert_eq!(r[0][0], Value::from(1));
}

#[test]
fn refusals_name_the_fix() {
    let db = table("INTEGER");
    let q = blob(&vector(1));
    let cases: [(&str, Vec<Value>, &str); 6] = [
        (
            "SELECT vector_distance(embedding, ?1, 'cosine') FROM memory",
            vec![blob(&[1.0, 2.0])],
            "the query vector must have the dimensions of the column",
        ),
        (
            "SELECT vector_distance(embedding, 'hello', 'cosine') FROM memory",
            vec![],
            "pass a JSON array, a float32 blob, or vec1_from_json",
        ),
        (
            "SELECT vector_distance(embedding, ?1, 'manhattan') FROM memory",
            vec![q.clone()],
            "use 'cosine' or 'l2'",
        ),
        (
            "SELECT vector_distance(embedding, 3, 'cosine') FROM memory",
            vec![],
            "bind the query vector as a blob",
        ),
        (
            "SELECT vector_distance(embedding, ?1, 3) FROM memory",
            vec![q.clone()],
            "'cosine' or 'l2'",
        ),
        (
            "SELECT vector_distance(embedding, x'0102030405', 'cosine') FROM memory",
            vec![],
            "multiple of 4 bytes",
        ),
    ];
    for (sql, params, fix) in cases {
        let e = err(&db, sql, &params);
        assert!(e.contains(fix), "{sql}: {e}");
    }
}

fn ids(r: &[Vec<Value>]) -> Vec<Value> {
    r.iter().map(|x| x[0].clone()).collect()
}

#[test]
fn the_index_path_gives_the_rows_and_scores_of_the_exact_path() {
    for key in ["INTEGER", "TEXT"] {
        for (metric, name) in [("cosine", "cosine"), ("l2", "l2")] {
            let exact = table(key);
            let indexed = with_index(key, metric);
            for seed in [1000u64, 1001, 1002] {
                for k in [1, 5, 10] {
                    let sql = format!(
                        "SELECT id, vector_distance(embedding, ?1, '{name}') AS d FROM memory \
                         ORDER BY vector_distance(embedding, ?1, '{name}') LIMIT {k}"
                    );
                    let q = [blob(&vector(seed))];
                    let want = rows(&exact, &sql, &q);
                    let got = rows(&indexed, &sql, &q);
                    assert_eq!(want.len(), k);
                    assert_eq!(got, want, "{key} {metric} seed {seed} k {k}");
                }
            }
        }
    }
}

#[test]
fn only_the_index_path_leaves_out_a_row_without_a_vector() {
    // the exact scan ranks a NULL distance first (SQLite sorts NULL low); the index holds no
    // such row, so a result that differs only there shows the statement was answered from it
    let db = with_index("INTEGER", "cosine");
    db.execute("UPDATE memory SET embedding = NULL WHERE id = 5", &[])
        .unwrap();
    let q = [blob(&vector(1000))];
    let by = |metric: &str| {
        rows(
            &db,
            &format!(
                "SELECT id FROM memory ORDER BY vector_distance(embedding, ?1, '{metric}') LIMIT 3"
            ),
            &q,
        )
    };
    let from_index = by("cosine");
    let exact = by("l2");
    assert_eq!(exact[0][0], Value::from(5));
    assert!(
        !ids(&from_index).contains(&Value::from(5)),
        "{from_index:?}"
    );
    assert_eq!(from_index.len(), 3);
}

#[test]
fn the_search_equals_the_cypher_procedure() {
    let db = with_index("INTEGER", "cosine");
    let q = vector(1000);
    let sql = rows(
        &db,
        "SELECT id, vector_distance(embedding, ?1, 'cosine') FROM memory \
         ORDER BY vector_distance(embedding, ?1, 'cosine') ASC LIMIT 10",
        &[blob(&q)],
    );
    let list = Value::List(q.iter().map(|f| Value::Real(f64::from(*f))).collect());
    let cypher = db
        .cypher(
            "CALL db.index.vector.queryNodes('memory_embedding', 10, $v) YIELD node, score \
             RETURN node.id AS id, score ORDER BY score DESC",
            &[("v", list)],
        )
        .unwrap()
        .to_values();
    assert_eq!(ids(&sql), ids(&cypher));
    for (s, c) in sql.iter().zip(&cypher) {
        // the score of the index is (1 + cos) / 2, and the distance is 1 - cos
        assert!(
            (1.0 - real(&s[1]) / 2.0 - real(&c[1])).abs() < 1e-5,
            "{s:?} {c:?}"
        );
    }
}

#[test]
fn a_filter_in_where_ranks_only_the_rows_that_pass_it() {
    let exact = table("INTEGER");
    let indexed = with_index("INTEGER", "cosine");
    let sql = "SELECT id FROM memory WHERE owner = ?2 ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 10";
    let params = [blob(&vector(1000)), Value::from("bob")];
    let want = rows(&exact, sql, &params);
    let got = rows(&indexed, sql, &params);
    assert_eq!(want.len(), 10);
    assert_eq!(got, want);
    let owners = rows(
        &indexed,
        "SELECT DISTINCT owner FROM memory WHERE id IN (SELECT id FROM memory WHERE owner = 'bob')",
        &[],
    );
    assert_eq!(owners.len(), 1);
}

#[test]
fn parameters_alias_and_literals_of_every_style() {
    let exact = table("INTEGER");
    let indexed = with_index("INTEGER", "cosine");
    let q = blob(&vector(1000));
    let json = {
        let v = vector(1000);
        Value::from(format!(
            "[{}]",
            v.iter()
                .map(|f| f.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ))
    };
    let statements: [(&str, Vec<Value>); 5] = [
        (
            "SELECT m.id FROM memory AS m ORDER BY vector_distance(m.embedding, ?, 'cosine') LIMIT ?",
            vec![q.clone(), Value::from(4)],
        ),
        (
            "select id from \"memory\" m order by vector_distance(embedding, ?1, 'COSINE') asc limit 4;",
            vec![q.clone()],
        ),
        (
            "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 4",
            vec![json.clone()],
        ),
        (
            "SELECT id, ? AS tag FROM memory ORDER BY vector_distance(embedding, vec1_from_json(?), 'cosine') LIMIT ?",
            vec![Value::from("x"), json.clone(), Value::from(4)],
        ),
        (
            "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 0",
            vec![q.clone()],
        ),
    ];
    for (sql, params) in statements {
        assert_eq!(
            rows(&indexed, sql, &params),
            rows(&exact, sql, &params),
            "{sql}"
        );
    }
    // a negative limit is SQLite's "no limit": every row, from the index path as well
    let all = "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT ?";
    let p = [q, Value::from(-1)];
    assert_eq!(rows(&indexed, all, &p).len(), 200);
    assert_eq!(rows(&indexed, all, &p), rows(&exact, all, &p));
}

#[test]
fn a_query_vector_of_the_wrong_length_is_refused_on_the_index_path_too() {
    let db = with_index("INTEGER", "cosine");
    let e = err(
        &db,
        "SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 3",
        &[blob(&[1.0, 2.0])],
    );
    assert!(e.contains("must have the dimensions of the column"), "{e}");
}

#[test]
fn the_index_statement_is_idempotent_and_its_errors_name_the_fix() {
    let db = table("INTEGER");
    let make = "CREATE VECTOR INDEX IF NOT EXISTS memory_embedding ON memory(embedding) WITH (metric = 'cosine')";
    db.execute(make, &[]).unwrap();
    db.execute(make, &[]).unwrap();
    let again = db
        .execute(
            "CREATE VECTOR INDEX memory_embedding ON memory(embedding)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(again.contains("memory_embedding"), "{again}");
    // the metric is optional (cosine), a second index may be l2
    db.execute(
        "CREATE VECTOR INDEX memory_l2 ON memory(embedding) WITH (metric = 'l2')",
        &[],
    )
    .unwrap();
    let bad = db
        .execute(
            "CREATE VECTOR INDEX x ON memory(embedding) WITH (metric = 'dot')",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(bad.contains("use 'cosine' or 'l2'"), "{bad}");
    let bad = db
        .execute(
            "CREATE VECTOR INDEX x ON memory(embedding) WITH (lists = 4)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(bad.contains("metric = '...' and dimensions = N"), "{bad}");
    // an empty column has no dimensions to read: say so, and let the statement give them
    let empty = Database::open_in_memory().unwrap();
    empty
        .execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    let e = empty
        .execute("CREATE VECTOR INDEX note_v ON note(v)", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("WITH (dimensions = N)"), "{e}");
    empty
        .execute(
            "CREATE VECTOR INDEX note_v ON note(v) WITH (dimensions = 2)",
            &[],
        )
        .unwrap();
    empty
        .execute(
            "INSERT INTO note VALUES (1, vec1_from_json('[1, 0]')), (2, vec1_from_json('[0, 1]'))",
            &[],
        )
        .unwrap();
    let r = rows(
        &empty,
        "SELECT id FROM note ORDER BY vector_distance(v, '[0.9, 0.1]', 'cosine') LIMIT 1",
        &[],
    );
    assert_eq!(r[0][0], Value::from(1));
    // the same statement runs in a batch and in a transaction
    let batch = table("INTEGER");
    batch
        .execute_batch("CREATE VECTOR INDEX b ON memory(embedding); SELECT 1")
        .unwrap();
    batch
        .transaction(|tx| {
            tx.execute(
                "CREATE VECTOR INDEX b2 ON memory(embedding) WITH (metric = 'l2')",
                &[],
            )
        })
        .unwrap();
}

/// SQLite names compare without regard to ASCII case: `i` and `I` would share one backing table,
/// and the second declaration used to rebuild it under its own metric (PR #568 review).
#[test]
fn index_names_that_differ_only_in_case_are_refused() {
    for if_not_exists in ["", "IF NOT EXISTS "] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, v BLOB)")
            .unwrap();
        db.execute(
            "CREATE VECTOR INDEX i ON note(v) WITH (metric = 'cosine', dimensions = 2)",
            &[],
        )
        .unwrap();
        let e = db
            .execute(
                &format!(
                    "CREATE VECTOR INDEX {if_not_exists}I ON note(v) WITH (metric = 'l2', dimensions = 2)"
                ),
                &[],
            )
            .unwrap_err()
            .to_string();
        assert!(e.contains("named i already exists"), "{e}");
        db.execute(
            "INSERT INTO note VALUES (1, vec1_from_json('[10, 0]')), (2, vec1_from_json('[1, 1]'))",
            &[],
        )
        .unwrap();
        let r = rows(
            &db,
            "SELECT id FROM note ORDER BY vector_distance(v, vec1_from_json('[1, 0]'), 'cosine') LIMIT 2",
            &[],
        );
        assert_eq!(ids(&r), vec![Value::from(1i64), Value::from(2i64)]);
    }
}
