//! The flat vector search answers exactly, and its page cache grows to the index (#578).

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
