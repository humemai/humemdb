//! `vector_distance(a, b, metric)` and the SQL statement `CREATE VECTOR INDEX name ON t(col)`
//! (#480, form B): the function is exact; `ORDER BY vector_distance(col, q, 'metric') LIMIT k` over
//! an indexed column is answered from the index with the same rows and scores.

use humemdb::{Database, Value};

const DIMS: usize = 8;

fn blob(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_le_bytes()).collect())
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
fn the_function_is_exact() {
    let db = table("INTEGER");
    let q = blob(&vector(999));
    let r = rows(
        &db,
        "SELECT vector_distance(embedding, ?1, 'cosine'), vector_distance(embedding, ?1, 'l2') \
         FROM memory ORDER BY id",
        &[q],
    );
    assert_eq!(r.len(), 200);
    // the definitions, in doubles
    let query = vector(999);
    for (row, id) in r.iter().zip(1..) {
        let v = vector(id);
        let sum = |f: fn(f64, f64) -> f64| -> f64 {
            v.iter()
                .zip(&query)
                .map(|(a, b)| f(f64::from(*a), f64::from(*b)))
                .sum()
        };
        let cosine = 1.0 - sum(|a, b| a * b) / (sum(|a, _| a * a) * sum(|_, b| b * b)).sqrt();
        let l2 = sum(|a, b| (a - b) * (a - b)).sqrt();
        assert!((real(&row[0]) - cosine).abs() < 1e-9, "{row:?}");
        assert!((real(&row[1]) - l2).abs() < 1e-9, "{row:?}");
    }
    // by hand
    let h = rows(
        &db,
        "SELECT vector_distance(vector_from_json('[1, 0]'), vector_from_json('[0, 1]'), 'cosine'), \
         vector_distance(vector_from_json('[1, 0]'), vector_from_json('[0, 1]'), 'l2'), \
         vector_distance(vector_from_json('[0, 0]'), vector_from_json('[0, 1]'), 'cosine'), \
         vector_distance(NULL, vector_from_json('[0, 1]'), 'cosine'), \
         vector_distance(vector_from_json('[3, 4]'), '[0, 0]', 'L2')",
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
            "pass a JSON array, a float32 blob, or vector_from_json",
        ),
        (
            "SELECT vector_distance(embedding, ?1, 'manhattan') FROM memory",
            vec![q.clone()],
            "use 'cosine', 'l2' or 'ip'",
        ),
        (
            "SELECT vector_distance(embedding, 3, 'cosine') FROM memory",
            vec![],
            "bind the query vector as a blob",
        ),
        (
            "SELECT vector_distance(embedding, ?1, 3) FROM memory",
            vec![q.clone()],
            "'cosine', 'l2' or 'ip'",
        ),
        (
            "SELECT vector_distance(embedding, x'0102030406', 'cosine') FROM memory",
            vec![],
            "a vector blob is 4 bytes for each number (float32), or 2 bytes for each number and one last byte 5 (float16)",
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
    let commented = "-- the nearest\n/* three */ SELECT id FROM memory ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 3";
    assert_eq!(rows(&db, commented, &q), from_index);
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

/// Whether SQLite's plan of the statement asks the index.
fn asks_the_index(db: &Database, sql: &str, params: &[Value]) -> bool {
    rows(db, &format!("-- how\nEXPLAIN QUERY PLAN {sql}"), params)
        .iter()
        .any(|r| format!("{r:?}").contains("humemdb_vector_search"))
}

/// The forms in which a nearest-rows search is written with other tables around it: each asks the index and gives the
/// rows of the table without one.
#[test]
fn a_search_in_a_cte_or_a_subquery_asks_the_index() {
    let near = "SELECT v.id AS id, vector_distance(v.embedding, ?, 'cosine') AS distance FROM memory v ORDER BY distance LIMIT 10";
    let statements = [
        near.to_owned(),
        format!("SELECT id FROM ({near}) WHERE id > 20 ORDER BY id"),
        format!(
            "WITH top AS (SELECT id, 1.0 - distance AS s FROM ({near})) SELECT r.id, r.title FROM top \
             JOIN record r ON r.id = top.id ORDER BY top.s DESC, top.id"
        ),
        format!(
            "WITH top AS (SELECT id, 1.0 - distance AS s FROM ({near})) SELECT r.id FROM top JOIN record r ON r.id = top.id \
             UNION ALL SELECT id FROM (SELECT id FROM record WHERE id NOT IN (SELECT id FROM top) ORDER BY id LIMIT 5)"
        ),
        format!("WITH RECURSIVE a(x) AS (SELECT 1), top AS MATERIALIZED ({near}) SELECT * FROM a, top"),
        "WITH top AS (SELECT id || ? FROM memory ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 3) SELECT count([id || ?]) FROM top".to_owned(),
        format!("/* ten */ {near} -- of them"),
        "SELECT title FROM record WHERE id IN (SELECT id FROM memory WHERE embedding IS NOT NULL \
         ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 7) ORDER BY id"
            .to_owned(),
        "SELECT *, vector_distance(embedding, ?, 'cosine') AS distance FROM memory m WHERE m.embedding NOTNULL ORDER BY distance ASC LIMIT 3;".to_owned(),
        "SELECT *, embedding <=> ? \"how far\" FROM memory ORDER BY \"how far\" LIMIT 3".to_owned(),
        "SELECT id FROM memory \"my m\" ORDER BY vector_distance(\"my m\".embedding, ?, 'cosine') LIMIT 3".to_owned(),
    ];
    for key in ["INTEGER", "TEXT"] {
        let (exact, indexed) = (table(key), with_index(key, "cosine"));
        for db in [&exact, &indexed] {
            db.execute_batch(
                "CREATE TABLE record(id PRIMARY KEY, title TEXT); INSERT INTO record SELECT id, 'r' || id FROM memory",
            )
            .unwrap();
        }
        let q = [blob(&vector(1000))];
        for sql in &statements {
            let want = rows(&exact, sql, &q);
            assert!(!want.is_empty(), "{sql}");
            assert_eq!(rows(&indexed, sql, &q), want, "{sql}");
            assert!(asks_the_index(&indexed, sql, &q), "{sql}");
            assert!(!asks_the_index(&exact, sql, &q), "{sql}");
            // in a transaction, and in one that only reads
            indexed
                .transaction(|tx| {
                    assert_eq!(tx.query(sql, &q)?.to_values(), want, "{sql}");
                    tx.execute(
                        "UPDATE record SET title = title || '!' WHERE id IS NULL",
                        &[],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
    }
}

/// A transaction that only reads explains and answers a search as any other call does.
#[test]
fn a_transaction_that_only_reads_asks_the_index() {
    let path = std::env::temp_dir().join(format!("humemdb-read-asks-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, embedding BLOB);
         CREATE VECTOR INDEX e ON memory(embedding) WITH (metric = 'cosine', dimensions = 8)",
    )
    .unwrap();
    for i in 1..=50 {
        db.execute(
            "INSERT INTO memory VALUES (?1, ?2)",
            &[Value::from(i), blob(&vector(i as u64))],
        )
        .unwrap();
    }
    let sql = "WITH top AS (SELECT id FROM memory ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 5) SELECT id FROM top";
    let plan = format!("/* how */ EXPLAIN QUERY PLAN {sql}");
    let q = [blob(&vector(1000))];
    let (got, how) = db
        .read_transaction(|tx| {
            Ok((
                tx.query(sql, &q)?.to_values(),
                tx.query(&plan, &q)?.to_values(),
            ))
        })
        .unwrap();
    assert_eq!((got.len(), &got), (5, &rows(&db, sql, &q)));
    assert!(
        format!("{how:?}").contains("humemdb_vector_search"),
        "{how:?}"
    );
    assert_eq!(how, rows(&db, &plan, &q));
    drop(db);
    std::fs::remove_file(path).unwrap();
}

/// Two searches in one statement, as in a search over two indexes whose ranks are put together.
#[test]
fn two_searches_of_one_statement_ask_both_indexes() {
    let (exact, indexed) = (table("INTEGER"), with_index("INTEGER", "cosine"));
    for db in [&exact, &indexed] {
        db.execute_batch("CREATE TABLE other(id INTEGER PRIMARY KEY, e BLOB); INSERT INTO other SELECT id + 1000, embedding FROM memory WHERE id % 2")
            .unwrap();
    }
    indexed
        .execute(
            "CREATE VECTOR INDEX other_e ON other(e) WITH (metric = 'l2')",
            &[],
        )
        .unwrap();
    let sql = "WITH a AS (SELECT id FROM memory ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT ?2), \
               b AS (SELECT id FROM other ORDER BY vector_distance(e, ?1, 'l2') LIMIT ?2) \
               SELECT id FROM a UNION ALL SELECT id FROM b";
    let p = [blob(&vector(1000)), Value::from(6)];
    let got = rows(&indexed, sql, &p);
    assert_eq!((got.len(), &got), (12, &rows(&exact, sql, &p)));
    let plan = format!(
        "{:?}",
        rows(&indexed, &format!("EXPLAIN QUERY PLAN {sql}"), &p)
    );
    assert_eq!(plan.matches("humemdb_vector_search").count(), 2, "{plan}");
}

/// A name that SQLite reads as something else than the distance, or a table that is not the indexed one: the statement
/// runs as written.
#[test]
fn a_name_that_means_something_else_is_not_the_index() {
    let (exact, indexed) = (table("INTEGER"), with_index("INTEGER", "cosine"));
    let q = [blob(&vector(1000))];
    for sql in [
        // the `*` holds a column `owner`, which SQLite sorts by
        "SELECT *, vector_distance(embedding, ?, 'cosine') AS owner FROM memory ORDER BY owner LIMIT 9",
        "WITH memory AS (SELECT id + 5 AS id, embedding FROM main.memory) SELECT * FROM (SELECT id FROM memory \
         ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 9)",
        "WITH 'memory' AS (SELECT id + 5 AS id, embedding FROM main.memory) SELECT * FROM (SELECT id FROM memory \
         ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 9)",
        "SELECT id AS 'd', vector_distance(embedding, ?, 'cosine') AS d FROM memory ORDER BY d LIMIT 2",
        "SELECT \"count\"(*), vector_distance(embedding, ?, 'cosine') AS d FROM memory ORDER BY d LIMIT 1",
        "WITH humemdb_key_e AS (SELECT 1 AS x) SELECT x, id FROM humemdb_key_e, (SELECT id FROM memory \
         ORDER BY vector_distance(embedding, ?, 'cosine') LIMIT 9)",
        // or a column of the other table, whatever that is
        "SELECT *, vector_distance(v.embedding, ?, 'cosine') AS m FROM memory v JOIN (SELECT id AS m FROM memory) r ON r.m = v.id \
         ORDER BY m LIMIT 9",
        "WITH r AS (SELECT id AS m FROM memory) SELECT *, vector_distance(v.embedding, ?, 'cosine') AS m FROM memory v \
         JOIN r ON r.m = v.id ORDER BY m LIMIT 9",
        "SELECT v.id, r.*, vector_distance(v.embedding, ?, 'cosine') AS topic FROM memory v JOIN memory r ON r.id = 7 - v.id \
         ORDER BY owner LIMIT 9",
    ] {
        assert_eq!(rows(&indexed, sql, &q), rows(&exact, sql, &q), "{sql}");
        assert!(!asks_the_index(&indexed, sql, &q), "{sql}");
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
            "SELECT id, ? AS tag FROM memory ORDER BY vector_distance(embedding, vector_from_json(?), 'cosine') LIMIT ?",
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
    for hint in [
        "unknown option lists",
        "metric = '...'",
        "dimensions = N",
        "type = '...'",
        "quantization_bits = N",
    ] {
        assert!(bad.contains(hint), "{bad}");
    }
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
            "INSERT INTO note VALUES (1, vector_from_json('[1, 0]')), (2, vector_from_json('[0, 1]'))",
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
            "INSERT INTO note VALUES (1, vector_from_json('[10, 0]')), (2, vector_from_json('[1, 1]'))",
            &[],
        )
        .unwrap();
        let r = rows(
            &db,
            "SELECT id FROM note ORDER BY vector_distance(v, vector_from_json('[1, 0]'), 'cosine') LIMIT 2",
            &[],
        );
        assert_eq!(ids(&r), vec![Value::from(1i64), Value::from(2i64)]);
    }
}

// ---- review round 1 (PR #568) ------------------------------------------------------------

fn small(db: &Database, table: &str, rows: &[(i64, &str)]) {
    db.execute_batch(&format!(
        "CREATE TABLE {table}(id INTEGER PRIMARY KEY, v BLOB)"
    ))
    .unwrap();
    for (id, json) in rows {
        db.execute(
            &format!("INSERT INTO {table} VALUES (?1, vector_from_json(?2))"),
            &[Value::from(*id), Value::from(*json)],
        )
        .unwrap();
    }
}

fn int(v: i64) -> Value {
    Value::from(v)
}

#[test]
fn a_vector_that_is_not_finite_as_a_float_is_refused() {
    let db = Database::open_in_memory().unwrap();
    let e = err(&db, "SELECT vector_distance('[1e100]', '[0]', 'l2')", &[]);
    assert!(e.contains("finite"), "{e}");
    let nan = Value::Blob(f32::NAN.to_le_bytes().to_vec());
    let e = err(&db, "SELECT vector_distance(?1, ?1, 'l2')", &[nan]);
    assert!(e.contains("NaN or an infinite"), "{e}");
}

#[test]
fn a_null_query_vector_is_null_on_the_indexed_path_too() {
    let db = Database::open_in_memory().unwrap();
    small(&db, "note", &[(1, "[1, 0]"), (2, "[0, 1]")]);
    let sql = "SELECT id FROM note ORDER BY vector_distance(v, ?1, 'cosine') LIMIT 1";
    let exact = rows(&db, sql, &[Value::Null]);
    db.execute(
        "CREATE VECTOR INDEX note_v ON note(v) WITH (dimensions = 2)",
        &[],
    )
    .unwrap();
    assert_eq!(rows(&db, sql, &[Value::Null]), exact);
    assert_eq!(exact.len(), 1);
}

#[test]
fn names_of_other_scripts_are_whole_tokens() {
    let db = Database::open_in_memory().unwrap();
    small(&db, "表", &[(1, "[1, 0]"), (2, "[0, 1]")]);
    let sql = "SELECT id FROM 表 ORDER BY vector_distance(v, '[1, 0]', 'cosine') LIMIT 1";
    assert_eq!(rows(&db, sql, &[]), vec![vec![int(1)]]);
    db.execute("CREATE VECTOR INDEX 名 ON 表(v) WITH (dimensions = 2)", &[])
        .unwrap();
    assert_eq!(rows(&db, sql, &[]), vec![vec![int(1)]]);
}

#[test]
fn an_aggregate_or_a_window_over_the_table_stays_on_the_exact_path() {
    let db = Database::open_in_memory().unwrap();
    small(&db, "note", &[(1, "[1, 0]"), (2, "[0, 1]"), (3, "[1, 1]")]);
    db.execute(
        "CREATE VECTOR INDEX note_v ON note(v) WITH (dimensions = 2)",
        &[],
    )
    .unwrap();
    let order = "ORDER BY vector_distance(v, '[1, 0]', 'cosine') LIMIT 1";
    let r = rows(&db, &format!("SELECT count(*) FROM note {order}"), &[]);
    assert_eq!(r, vec![vec![int(3)]]);
    let r = rows(
        &db,
        &format!("SELECT id, count(*) OVER () FROM note {order}"),
        &[],
    );
    assert_eq!(r, vec![vec![int(1), int(3)]]);
}

#[test]
fn a_limit_above_the_index_maximum_returns_the_rows_there_are() {
    let db = Database::open_in_memory().unwrap();
    small(&db, "note", &[(1, "[1, 0]"), (2, "[0, 1]")]);
    db.execute(
        "CREATE VECTOR INDEX note_v ON note(v) WITH (dimensions = 2)",
        &[],
    )
    .unwrap();
    let order = "ORDER BY vector_distance(v, '[1, 0]', 'cosine')";
    let r = rows(
        &db,
        &format!("SELECT id FROM note {order} LIMIT 33554433"),
        &[],
    );
    assert_eq!(r.len(), 2);
    let r = rows(
        &db,
        &format!("SELECT id FROM note {order} LIMIT ?1"),
        &[int(i64::MAX)],
    );
    assert_eq!(r.len(), 2);
}

#[test]
fn a_row_the_index_ties_with_another_is_ranked_by_the_exact_distance() {
    let db = Database::open_in_memory().unwrap();
    small(&db, "note", &[(1, "[1, 0.0001]"), (2, "[1, 0]")]);
    let sql = "SELECT id FROM note ORDER BY vector_distance(v, '[1, 0]', 'cosine') LIMIT 1";
    assert_eq!(rows(&db, sql, &[]), vec![vec![int(2)]]);
    db.execute(
        "CREATE VECTOR INDEX note_v ON note(v) WITH (dimensions = 2)",
        &[],
    )
    .unwrap();
    assert_eq!(rows(&db, sql, &[]), vec![vec![int(2)]]);
}

#[test]
fn a_temp_table_of_the_name_is_searched_not_the_index_of_main() {
    let db = Database::open_in_memory().unwrap();
    small(&db, "note", &[(1, "[1, 0]"), (2, "[0, 1]")]);
    db.execute(
        "CREATE VECTOR INDEX note_v ON note(v) WITH (dimensions = 2)",
        &[],
    )
    .unwrap();
    db.execute_batch(
        "CREATE TEMP TABLE note(id INTEGER PRIMARY KEY, v BLOB);
         INSERT INTO temp.note VALUES (10, vector_from_json('[1, 0]')), (11, vector_from_json('[0, 1]'));",
    )
    .unwrap();
    let r = rows(
        &db,
        "SELECT id FROM note ORDER BY vector_distance(v, '[1, 0]', 'cosine') LIMIT 1",
        &[],
    );
    assert_eq!(r, vec![vec![int(10)]]);
}

#[test]
fn an_index_on_a_name_that_is_a_label_and_not_a_table_is_refused() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE src(id INT64 PRIMARY KEY, v BLOB);
         CREATE PROPERTY GRAPH g VERTEX TABLES (src KEY (id) LABEL alias PROPERTIES (id, v));",
    )
    .unwrap();
    let e = db
        .execute(
            "CREATE VECTOR INDEX i ON alias(v) WITH (dimensions = 2)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("no table named alias"), "{e}");
}

#[test]
fn the_sql_column_is_resolved_to_the_property_that_maps_it() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE doc(id INT64 PRIMARY KEY, v BLOB, w BLOB);
         CREATE PROPERTY GRAPH g VERTEX TABLES (doc KEY (id) LABEL Doc PROPERTIES (id, w AS v, v AS other));",
    )
    .unwrap();
    db.execute("CREATE VECTOR INDEX i ON doc(v) WITH (dimensions = 2)", &[])
        .unwrap();
    let triggers = rows(
        &db,
        "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'humemdb_vector_%'",
        &[],
    );
    let text = format!("{triggers:?}");
    assert!(text.contains("NEW.\\\"v\\\""), "{text}");
    assert!(!text.contains("NEW.\\\"w\\\""), "{text}");
}

#[test]
fn a_search_text_before_the_first_cypher_still_queues_the_traversal_notice() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, city_id INTEGER REFERENCES city(id));
         INSERT INTO city VALUES (1, 'Delft');
         INSERT INTO person VALUES (1, 'Ada', 1);",
    )
    .unwrap();
    rows(&db, "SELECT 'vector_distance'", &[]);
    let first = db
        .cypher("MATCH (p:person) RETURN p.name AS n", &[])
        .unwrap();
    assert_eq!(first.notices.len(), 1, "{:?}", first.notices);
}

#[test]
fn a_cancelled_vector_query_returns_the_cancellation_and_not_rows() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let armed = Arc::new(AtomicBool::new(false));
    let flag = armed.clone();
    let mut options = humemdb::Options::default();
    // true once, after the test arms it, and false from then on
    options.progress = Some(humemdb::Progress {
        every: 1,
        check: Arc::new(move || flag.swap(false, Ordering::SeqCst)),
    });
    let db = Database::open_in_memory_with(options).unwrap();
    small(&db, "note", &[(1, "[1, 0]"), (2, "[0, 1]")]);
    db.execute(
        "CREATE VECTOR INDEX note_v ON note(v) WITH (dimensions = 2)",
        &[],
    )
    .unwrap();
    let sql = "SELECT id FROM note ORDER BY vector_distance(v, '[1, 0]', 'cosine') LIMIT 1";
    assert_eq!(rows(&db, sql, &[]), vec![vec![int(1)]]);
    armed.store(true, Ordering::SeqCst);
    let e = err(&db, sql, &[]);
    assert!(e.to_lowercase().contains("interrupt"), "{e}");
    // the next call is not cancelled
    assert_eq!(rows(&db, sql, &[]), vec![vec![int(1)]]);
}

#[test]
fn a_temp_table_of_the_target_name_refuses_the_index_statement() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE note(id INTEGER PRIMARY KEY, v BLOB);
         INSERT INTO note VALUES (1, vector_from_json('[1, 0]')), (2, vector_from_json('[0, 1]'));
         CREATE TEMP TABLE note(id INTEGER PRIMARY KEY, v BLOB);",
    )
    .unwrap();
    let e = db
        .execute(
            "CREATE VECTOR INDEX i ON note(v) WITH (dimensions = 2)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("temp table or view named note"), "{e}");
    // nothing was created for the main table
    let left = rows(
        &db,
        "SELECT count(*) FROM main.sqlite_master WHERE name LIKE 'humemdb_vector_%'",
        &[],
    );
    assert_eq!(left[0][0], Value::from(0));
}

#[test]
fn a_label_shared_with_another_table_does_not_stop_the_index_statement() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE a(id INT64 PRIMARY KEY, v BLOB);
         CREATE NODE TABLE b(id INT64 PRIMARY KEY, v BLOB);
         CREATE PROPERTY GRAPH g VERTEX TABLES (a KEY (id) LABEL Common LABEL A, b KEY (id) LABEL Common);",
    )
    .unwrap();
    db.execute("CREATE VECTOR INDEX i ON a(v) WITH (dimensions = 2)", &[])
        .unwrap();
}

#[test]
fn the_index_statement_resolves_its_label_against_the_mapping_in_force() {
    // two handles of one file stand for two processes: the second changes the mapping after the
    // first has read it, and the statement of the first is converted against the new one (#583)
    let dir = std::env::temp_dir().join(format!("humemdb-vsql-map-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("m.db");
    let (one, two) = {
        let one = Database::open(&path).unwrap();
        one.execute_batch(
            "CREATE NODE TABLE a(id INT64 PRIMARY KEY, v BLOB);
             CREATE NODE TABLE b(id INT64 PRIMARY KEY, v BLOB);
             CREATE PROPERTY GRAPH g VERTEX TABLES (a KEY (id) LABEL Only, b KEY (id) LABEL Other);",
        )
        .unwrap();
        (one, Database::open(&path).unwrap())
    };
    one.execute("CREATE VECTOR INDEX i ON a(v) WITH (dimensions = 2)", &[])
        .unwrap();
    // the label Only now names b: the index of a must not be built on it
    two.execute_batch(
        "CREATE OR REPLACE PROPERTY GRAPH g VERTEX TABLES (a KEY (id) LABEL Other, b KEY (id) LABEL Only)",
    )
    .unwrap();
    one.execute("CREATE VECTOR INDEX j ON a(v) WITH (dimensions = 2)", &[])
        .unwrap();
    let on_a = rows(
        &one,
        "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'humemdb_vector_j%' AND tbl_name = 'a'",
        &[],
    );
    assert_eq!(on_a[0][0], Value::from(3), "{on_a:?}");
    drop((one, two));
    let _ = std::fs::remove_dir_all(&dir);
}

// ---- float32 near-tie beyond the candidate slack (#581) ----------------------------------------

/// `n` rows `[1, 0.0001]` that tie with the row `[1, 0]` in 32-bit floats, and the row
/// that is nearest in doubles last (so the index keeps the first rows of the tie).
fn tied(n: i64) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE note(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    for id in 1..=n {
        let json = if id == n { "[1, 0]" } else { "[1, 0.0001]" };
        db.execute(
            "INSERT INTO note VALUES (?1, vector_from_json(?2))",
            &[Value::from(id), Value::from(json)],
        )
        .unwrap();
    }
    db
}

#[test]
fn a_float32_tie_wider_than_the_candidate_slack_still_gives_the_exact_rows() {
    let db = tied(300);
    let sqls: Vec<String> = [1, 3]
        .iter()
        .map(|l| {
            format!("SELECT id FROM note ORDER BY vector_distance(v, '[1, 0]', 'cosine') LIMIT {l}")
        })
        .collect();
    let exact: Vec<_> = sqls.iter().map(|s| rows(&db, s, &[])).collect();
    assert_eq!(exact[0], vec![vec![int(300)]]);
    db.execute(
        "CREATE VECTOR INDEX note_v ON note(v) WITH (dimensions = 2)",
        &[],
    )
    .unwrap();
    for (sql, want) in sqls.iter().zip(&exact) {
        assert_eq!(&rows(&db, sql, &[]), want, "{sql}");
    }
}

#[test]
fn tables_named_like_the_rewrite_helpers_give_the_exact_rows() {
    // a table's name is never mistaken for a name the rewrite makes (#581)
    for (name, json_tied) in [("c", false), ("g", true), ("c", true)] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE {name}(id INTEGER PRIMARY KEY, v BLOB, d REAL, r REAL, t REAL)"
        ))
        .unwrap();
        for id in 1..=200i64 {
            let json = if json_tied {
                if id == 200 {
                    "[1, 0]".to_owned()
                } else {
                    "[1, 0.0001]".to_owned()
                }
            } else {
                format!("[1, {}]", id as f64 / 10.0)
            };
            db.execute(
                &format!("INSERT INTO {name}(id, v) VALUES (?1, vector_from_json(?2))"),
                &[Value::from(id), Value::from(json)],
            )
            .unwrap();
        }
        let sql = format!(
            "SELECT id FROM {name} ORDER BY vector_distance(v, '[1, 0]', 'cosine') LIMIT 1"
        );
        let exact = rows(&db, &sql, &[]);
        db.execute(
            &format!("CREATE VECTOR INDEX {name}_v ON {name}(v) WITH (dimensions = 2)"),
            &[],
        )
        .unwrap();
        assert_eq!(rows(&db, &sql, &[]), exact, "{name} tied={json_tied}");
    }
}
