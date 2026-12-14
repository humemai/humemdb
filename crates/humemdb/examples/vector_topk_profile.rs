//! Profile of the flat vector top-k (#578): builds N seeded vectors, then times the Cypher
//! `queryNodes` call and the plain `vec1` query it runs. `cargo run --release --example
//! vector_topk_profile -- FILE N [CACHE_KB]`; prints the ids and distances of one answer.
use humemdb::{Database, Value};
use std::time::Instant;

fn vec_of(i: usize, d: usize) -> Vec<f32> {
    let mut x = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (0..d)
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

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let path = &a[1];
    let n: usize = a[2].parse().unwrap();
    let d = 384usize;
    let reps = 15;
    if !std::path::Path::new(path).exists() {
        let db = Database::open(path).unwrap();
        db.execute_batch("CREATE TABLE v(id INTEGER PRIMARY KEY, embedding BLOB);")
            .unwrap();
        db.transaction(|tx| {
            for i in 0..n {
                tx.execute(
                    "INSERT INTO v VALUES (?1, ?2)",
                    &[(i as i64).into(), blob(&vec_of(i, d))],
                )?;
            }
            Ok(())
        })
        .unwrap();
        db.cypher(
            &format!("CREATE VECTOR INDEX ve IF NOT EXISTS FOR (n:v) ON n.embedding OPTIONS {{indexConfig: {{`vector.dimensions`: {d}, `vector.similarity_function`: 'cosine'}}}}"),
            &[],
        )
        .unwrap();
    }
    let db = Database::open(path).unwrap();
    if let Some(kb) = a.get(3) {
        db.execute_batch(&format!("PRAGMA cache_size = -{kb}"))
            .unwrap();
    }
    println!(
        "{:?}",
        db.query("SELECT vec1_info()", &[]).unwrap().to_values()
    );
    let q = vec_of(n + 7, d);
    let time = |label: &str, f: &dyn Fn() -> String| {
        let mut xs = Vec::new();
        let mut last = String::new();
        for _ in 0..reps {
            let t = Instant::now();
            last = f();
            xs.push(t.elapsed().as_secs_f64() * 1e3);
        }
        xs.sort_by(|a, b| a.partial_cmp(b).unwrap());
        println!("{label}: median {:.2} ms min {:.2} ms", xs[reps / 2], xs[0]);
        eprintln!(
            "{{\"n\":{n},\"median_ms\":{:.3},\"min_ms\":{:.3}}}",
            xs[reps / 2],
            xs[0]
        );
        last
    };
    let cy = time("cypher queryNodes", &|| {
        let r = db
            .transaction(|tx| {
                tx.cypher(
                    "CALL db.index.vector.queryNodes('ve', 10, $v) YIELD node, score RETURN node.id AS id, score",
                    &[("v", blob(&q))],
                )
            })
            .unwrap();
        format!("{:?}", r.to_values())
    });
    println!("{cy}");
}
