//! A vector search that compares every row answers exactly, and its page cache grows to the vectors
//! (#578).

use humemdb::{Database, Value};

const DIM: usize = 1536;
const ROWS: usize = 6000;
const K: usize = 10;

fn vec_of(i: usize) -> Vec<f32> {
    let mut x = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (0..DIM)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            ((x % 2_000_000) as f32 / 1_000_000.0) - 1.0
        })
        .collect()
}

fn blob(v: &[f32]) -> Value {
    Value::Blob(v.iter().flat_map(|f| f.to_ne_bytes()).collect())
}

/// The score the index reports, `(1 + cos) / 2`, in 64-bit floats.
fn score(a: &[f32], b: &[f32]) -> f64 {
    let (mut dot, mut na, mut nb) = (0f64, 0f64, 0f64);
    for (x, y) in a.iter().zip(b) {
        let (x, y) = (f64::from(*x), f64::from(*y));
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    (1.0 + dot / (na.sqrt() * nb.sqrt())) / 2.0
}

#[test]
fn top_k_matches_a_reference_and_the_cache_fits_the_index() {
    let dir = std::env::temp_dir().join(format!("humemdb-vtopk-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("v.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch("CREATE TABLE v(id INTEGER PRIMARY KEY, embedding BLOB);")
        .unwrap();
    let data: Vec<Vec<f32>> = (0..ROWS).map(vec_of).collect();
    db.transaction(|tx| {
        for (i, v) in data.iter().enumerate() {
            tx.execute(
                "INSERT INTO v VALUES (?1, ?2)",
                &[(i as i64).into(), blob(v)],
            )?;
        }
        Ok(())
    })
    .unwrap();
    db.cypher(
        &format!(
            "CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:v) ON n.embedding OPTIONS \
             {{indexConfig: {{`vector.dimensions`: {DIM}, `vector.similarity_function`: 'cosine'}}}}"
        ),
        &[],
    )
    .unwrap();
    let q = vec_of(ROWS + 7);
    let mut reference: Vec<(f64, usize)> = data
        .iter()
        .enumerate()
        .map(|(i, v)| (score(&q, v), i))
        .collect();
    reference.sort_by(|a, b| b.0.total_cmp(&a.0));
    let search = "CALL db.index.vector.queryNodes('ve', 10, $v) YIELD node, score \
                  RETURN node.id AS id, score ORDER BY score DESC";
    // in a block, so that the search and the PRAGMA run on the writer's connection
    let (rows, cache_kib) = db
        .transaction(|tx| {
            let rows = tx.cypher(search, &[("v", blob(&q))])?.to_values();
            let size = tx.query("PRAGMA cache_size", &[])?.to_values();
            Ok((rows, size[0][0].clone()))
        })
        .unwrap();
    assert_eq!(rows.len(), K);
    for (row, want) in rows.iter().zip(&reference) {
        assert_eq!(row[0], Value::Integer(want.1 as i64), "ids of the top {K}");
        let Value::Real(got) = row[1] else {
            panic!("a score is a real, got {:?}", row[1])
        };
        assert!((got - want.0).abs() < 1e-6, "{got} against {}", want.0);
    }
    // the vectors are 36 MB, more than the 32 MiB default
    let Value::Integer(size) = cache_kib else {
        panic!("cache_size is an integer")
    };
    let index_kib = (ROWS * DIM * 4 / 1024) as i64;
    assert!(
        size < 0 && -size >= index_kib,
        "cache_size {size} holds the {index_kib} KiB of vectors"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

fn index_ddl() -> String {
    format!(
        "CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:v) ON n.embedding OPTIONS \
         {{indexConfig: {{`vector.dimensions`: {DIM}, `vector.similarity_function`: 'cosine'}}}}"
    )
}

fn cache_kib(tx: &humemdb::Transaction<'_>) -> i64 {
    match tx.query("PRAGMA cache_size", &[]).unwrap().to_values()[0][0] {
        Value::Integer(n) => -n,
        ref other => panic!("cache_size is an integer, got {other:?}"),
    }
}

fn pages(tx: &humemdb::Transaction<'_>) -> i64 {
    match tx.query("PRAGMA page_count", &[]).unwrap().to_values()[0][0] {
        Value::Integer(n) => n,
        ref other => panic!("page_count is an integer, got {other:?}"),
    }
}

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("humemdb-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn the_cache_follows_an_index_that_grows_into_free_pages() {
    let dir = scratch("vtopk-free");
    let db = Database::open(dir.join("v.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE junk(id INTEGER PRIMARY KEY, b BLOB);
         CREATE TABLE v(id INTEGER PRIMARY KEY, embedding BLOB);",
    )
    .unwrap();
    db.transaction(|tx| {
        for i in 0..160 {
            tx.execute(
                "INSERT INTO junk VALUES (?1, zeroblob(1000000))",
                &[(i as i64).into()],
            )?;
        }
        Ok(())
    })
    .unwrap();
    db.execute_batch("DROP TABLE junk").unwrap();
    db.cypher(&index_ddl(), &[]).unwrap();
    let search =
        "CALL db.index.vector.queryNodes('ve', 10, $v) YIELD node, score RETURN node.id AS id";
    let q = blob(&vec_of(ROWS + 7));
    let insert =
        |tx: &humemdb::Transaction<'_>, range: std::ops::Range<usize>| -> humemdb::Result<()> {
            for i in range {
                tx.execute(
                    "INSERT INTO v VALUES (?1, ?2)",
                    &[(i as i64).into(), blob(&vec_of(i))],
                )?;
            }
            Ok(())
        };
    db.transaction(|tx| {
        insert(tx, 0..500)?;
        tx.cypher(search, &[("v", q.clone())])?;
        let (small, before) = (cache_kib(tx), pages(tx));
        assert!(small < 32 * 1024 + 1, "{small} KiB for 3 MB of vectors");
        insert(tx, 500..ROWS)?;
        // the new rows went into the pages that DROP TABLE freed
        assert_eq!(pages(tx), before, "the file did not grow");
        tx.cypher(search, &[("v", q.clone())])?;
        let index_kib = (ROWS * DIM * 4 / 1024) as i64;
        assert!(cache_kib(tx) >= index_kib, "{} KiB", cache_kib(tx));
        Ok(())
    })
    .unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_cancelled_fit_returns_the_cancellation_and_the_next_search_fits() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = scratch("vtopk-cancel");
    let armed = Arc::new(AtomicBool::new(false));
    let flag = armed.clone();
    let mut options = humemdb::Options::default();
    // true once, after the test arms it, and false from then on
    options.progress = Some(humemdb::Progress {
        every: 1,
        check: Arc::new(move || flag.swap(false, Ordering::SeqCst)),
    });
    let db = Database::open_with(dir.join("v.db"), options).unwrap();
    db.execute_batch("CREATE TABLE v(id INTEGER PRIMARY KEY, embedding BLOB);")
        .unwrap();
    db.transaction(|tx| {
        for i in 0..ROWS {
            tx.execute(
                "INSERT INTO v VALUES (?1, ?2)",
                &[(i as i64).into(), blob(&vec_of(i))],
            )?;
        }
        Ok(())
    })
    .unwrap();
    db.cypher(&index_ddl(), &[]).unwrap();
    // a SQL statement that searches the index fits the cache before it runs
    let sql = "SELECT count(*) FROM humemdb_vector_search('ve', ?1, 3)";
    let q = [blob(&vec_of(7))];
    db.transaction(|tx| {
        armed.store(true, Ordering::SeqCst);
        let e = tx.query(sql, &q).unwrap_err().to_string().to_lowercase();
        assert!(e.contains("interrupt"), "{e}");
        assert!(
            cache_kib(tx) <= 32 * 1024,
            "the cancelled fit changed the cache"
        );
        tx.query(sql, &q).unwrap();
        let index_kib = (ROWS * DIM * 4 / 1024) as i64;
        assert!(cache_kib(tx) >= index_kib, "{} KiB", cache_kib(tx));
        Ok(())
    })
    .unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

fn make(db: &Database, table: &str, index: &str, rows: usize) {
    db.execute_batch(&format!(
        "CREATE TABLE {table}(id INTEGER PRIMARY KEY, embedding BLOB);"
    ))
    .unwrap();
    db.transaction(|tx| {
        for i in 0..rows {
            tx.execute(
                &format!("INSERT INTO {table} VALUES (?1, ?2)"),
                &[(i as i64).into(), blob(&vec_of(i))],
            )?;
        }
        Ok(())
    })
    .unwrap();
    db.cypher(
        &format!(
            "CREATE VECTOR INDEX {index} IF NOT EXISTS FOR (n:{table}) ON n.embedding OPTIONS \
             {{indexConfig: {{`vector.dimensions`: {DIM}, `vector.similarity_function`: 'cosine'}}}}"
        ),
        &[],
    )
    .unwrap();
}

#[test]
fn a_temp_table_of_a_backing_name_does_not_stop_a_search() {
    let dir = scratch("vtopk-temp");
    let db = Database::open(dir.join("v.db")).unwrap();
    make(&db, "v", "ve", 300);
    db.transaction(|tx| {
        tx.execute_batch("CREATE TEMP TABLE humemdb_vector_ve_code(x)")?;
        let rows = tx.cypher(
            "CALL db.index.vector.queryNodes('ve', 3, $v) YIELD node RETURN node.id AS id",
            &[("v", blob(&vec_of(7)))],
        )?;
        assert_eq!(rows.len(), 3);
        Ok(())
    })
    .unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_rollback_of_a_dropped_index_does_not_keep_the_smaller_fit() {
    let dir = scratch("vtopk-rollback");
    let db = Database::open(dir.join("v.db")).unwrap();
    make(&db, "v", "ve", ROWS);
    make(&db, "w", "we", 100);
    let tx = db.begin().unwrap();
    // the drop fits nothing; the search of the small index measures without `ve`
    tx.cypher("DROP INDEX ve", &[]).unwrap();
    tx.cypher(
        "CALL db.index.vector.queryNodes('we', 3, $v) YIELD node RETURN node.id AS id",
        &[("v", blob(&vec_of(7)))],
    )
    .unwrap();
    tx.rollback().unwrap();
    db.transaction(|tx| {
        tx.cypher(
            "CALL db.index.vector.queryNodes('ve', 3, $v) YIELD node RETURN node.id AS id",
            &[("v", blob(&vec_of(7)))],
        )?;
        let index_kib = (ROWS * DIM * 4 / 1024) as i64;
        assert!(cache_kib(tx) >= index_kib, "{} KiB", cache_kib(tx));
        Ok(())
    })
    .unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_hand_written_search_fits_the_cache_of_the_reader() {
    let dir = scratch("vtopk-reader");
    let mut options = humemdb::Options::default();
    options.readers = 1;
    let db = Database::open_with(dir.join("v.db"), options).unwrap();
    make(&db, "v", "ve", ROWS);
    let q = blob(&vec_of(7));
    // outside a block, on the reader
    let found = db
        .query(
            "SELECT rowid FROM humemdb_vector_search('ve', ?1, 3)",
            std::slice::from_ref(&q),
        )
        .unwrap();
    assert_eq!(found.len(), 3);
    let size = db
        .query("SELECT cache_size FROM pragma_cache_size", &[])
        .unwrap()
        .to_values();
    let Value::Integer(size) = size[0][0] else {
        panic!("cache_size is an integer")
    };
    let index_kib = (ROWS * DIM * 4 / 1024) as i64;
    assert!(-size >= index_kib, "the reader holds {size} KiB");
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_fit_taken_in_a_rolled_back_transaction_is_not_kept_for_the_restored_state() {
    let dir = scratch("vtopk-rollback-reuse");
    let path = dir.join("v.db");
    {
        let db = Database::open(&path).unwrap();
        make(&db, "v", "ve", ROWS);
        make(&db, "w", "sm", 50);
        db.execute_batch("CREATE TABLE e(x)").unwrap();
    }
    // a new connection has fitted nothing, and its cache is the 32 MiB default
    let db = Database::open(&path).unwrap();
    let search = |name: &str| {
        format!("CALL db.index.vector.queryNodes('{name}', 3, $v) YIELD node RETURN node.id AS id")
    };
    let q = blob(&vec_of(7));
    // the large index is dropped in a transaction, a small one is searched (the fit records the
    // small set), and the transaction is rolled back, which restores the large index
    let rolled: humemdb::Result<()> = db.transaction(|tx| {
        // a failure here fails the test, so only the deliberate error below rolls back
        tx.cypher("DROP INDEX ve", &[]).unwrap();
        tx.cypher(&search("sm"), &[("v", q.clone())]).unwrap();
        Err(humemdb::Error::Misuse("roll back".into()))
    });
    assert!(
        matches!(&rolled, Err(humemdb::Error::Misuse(m)) if m == "roll back"),
        "{rolled:?}"
    );
    // an unrelated drop brings the schema version back to the recorded one
    db.transaction(|tx| {
        tx.execute_batch("DROP TABLE e")?;
        tx.cypher(&search("ve"), &[("v", q.clone())])?;
        let index_kib = (ROWS * DIM * 4 / 1024) as i64;
        assert!(cache_kib(tx) >= index_kib, "{} KiB", cache_kib(tx));
        Ok(())
    })
    .unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A stored vector whose 32-bit squared norm underflows still ranks by its direction (#601): the
/// indexed `ORDER BY vector_distance(...) LIMIT 1` gives the row the exact scan gives.
#[test]
fn a_tiny_vector_ranks_by_its_direction() {
    let dir = scratch("vtopk-tiny");
    let db = Database::open(dir.join("v.db")).unwrap();
    db.execute_batch("CREATE TABLE v(id INTEGER PRIMARY KEY, embedding BLOB);")
        .unwrap();
    let mut data: Vec<Vec<f32>> = (1..=66).map(|i| vec![1.0, i as f32 / 10.0]).collect();
    data.push(vec![1e-23, 0.0]);
    db.transaction(|tx| {
        for (i, v) in data.iter().enumerate() {
            tx.execute(
                "INSERT INTO v VALUES (?1, ?2)",
                &[(i as i64 + 1).into(), blob(v)],
            )?;
        }
        Ok(())
    })
    .unwrap();
    let q = blob(&[1.0, 0.0]);
    let sql = "SELECT id FROM v ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 1";
    let exact = db.query(sql, std::slice::from_ref(&q)).unwrap().to_values();
    assert_eq!(exact, vec![vec![Value::Integer(67)]], "the exact scan");
    db.execute(
        "CREATE VECTOR INDEX ve ON v(embedding) WITH (dimensions = 2)",
        &[],
    )
    .unwrap();
    let indexed = db.query(sql, &[q]).unwrap().to_values();
    assert_eq!(indexed, exact, "the indexed search against the exact scan");
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two tiny vectors whose float32 squared norms are normal but whose product underflows still rank
/// by their direction (#606): the cosine distance was infinite, so the exact scan and the index
/// both put the wrong row first.
#[test]
fn two_tiny_vectors_rank_by_their_direction() {
    let dir = scratch("vtopk-tiny-product");
    let db = Database::open(dir.join("v.db")).unwrap();
    db.execute_batch("CREATE TABLE v(id INTEGER PRIMARY KEY, embedding BLOB);")
        .unwrap();
    let mut data: Vec<Vec<f32>> = (1..=66)
        .map(|i| vec![1e-13, i as f32 / 10.0 * 1e-13])
        .collect();
    data.push(vec![1e-13, 0.0]);
    db.transaction(|tx| {
        for (i, v) in data.iter().enumerate() {
            tx.execute(
                "INSERT INTO v VALUES (?1, ?2)",
                &[(i as i64 + 1).into(), blob(v)],
            )?;
        }
        Ok(())
    })
    .unwrap();
    let q = blob(&[1e-13, 0.0]);
    let sql = "SELECT id FROM v ORDER BY vector_distance(embedding, ?1, 'cosine') LIMIT 1";
    let exact = db.query(sql, std::slice::from_ref(&q)).unwrap().to_values();
    assert_eq!(exact, vec![vec![Value::Integer(67)]], "the exact scan");
    db.execute(
        "CREATE VECTOR INDEX ve ON v(embedding) WITH (dimensions = 2)",
        &[],
    )
    .unwrap();
    let indexed = db.query(sql, &[q]).unwrap().to_values();
    assert_eq!(indexed, exact, "the indexed search against the exact scan");
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
