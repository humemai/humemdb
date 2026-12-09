//! Rough local record for #482: file size, 1,000 inserts through the trigger path, and an exact
//! SQL ranking over blobs. Not a published figure. The JSON text arm of the record ran on the
//! commit before the hard cut, which stored JSON text.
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

fn main() {
    let rows = 3000usize;
    for d in [384usize, 1536] {
        for blob in [true] {
            let path = std::env::temp_dir().join(format!("hdb482-{d}-{blob}.db"));
            let _ = std::fs::remove_file(&path);
            let db = Database::open(&path).unwrap();
            db.execute_batch(&format!(
                "CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding {});",
                if blob { "BLOB" } else { "TEXT" }
            ))
            .unwrap();
            db.cypher(
                &format!("CREATE VECTOR INDEX e IF NOT EXISTS FOR (d:doc) ON d.embedding OPTIONS {{indexConfig: {{`vector.dimensions`: {d}, `vector.similarity_function`: 'cosine'}}}}"),
                &[],
            )
            .unwrap();
            let val = |i: usize| -> Value {
                let v = vec_of(i, d);
                if blob {
                    Value::Blob(v.iter().flat_map(|f| f.to_ne_bytes()).collect())
                } else {
                    let items: Vec<String> = v.iter().map(|f| format!("{f}")).collect();
                    Value::Text(format!("[{}]", items.join(", ")))
                }
            };
            // the values are built first, so the time is the insert and its triggers
            let data: Vec<Value> = (0..rows).map(val).collect();
            for (i, v) in data.iter().enumerate().take(rows - 1000) {
                db.execute(
                    "INSERT INTO doc VALUES (?1, ?2)",
                    &[(i as i64).into(), v.clone()],
                )
                .unwrap();
            }
            let t = Instant::now();
            db.transaction(|tx| {
                for (i, v) in data.iter().enumerate().skip(rows - 1000) {
                    tx.execute(
                        "INSERT INTO doc VALUES (?1, ?2)",
                        &[(i as i64).into(), v.clone()],
                    )?;
                }
                Ok(())
            })
            .unwrap();
            let ins = t.elapsed().as_secs_f64() * 1000.0;
            // the same 1,000 rows again through Cypher, as lists, one transaction
            let lists: Vec<Value> = (0..1000usize)
                .map(|i| {
                    Value::List(
                        vec_of(i, d)
                            .iter()
                            .map(|f| Value::Real(f64::from(*f)))
                            .collect(),
                    )
                })
                .collect();
            let t = Instant::now();
            db.transaction(|tx| {
                for (i, l) in lists.iter().enumerate() {
                    let l = l.clone();
                    tx.cypher(
                        "CREATE (:doc {id: $id, embedding: $v})",
                        &[("id", ((i + 100_000) as i64).into()), ("v", l)],
                    )?;
                }
                Ok(())
            })
            .unwrap();
            println!(
                "{d}\tcypher_insert_1000_ms={:.0}",
                t.elapsed().as_secs_f64() * 1000.0
            );
            let q = vec_of(99_999, d);
            let qj = format!(
                "[{}]",
                q.iter()
                    .map(|f| format!("{f}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            let sql = if blob {
                "SELECT id FROM doc ORDER BY vec1_cos_distance(embedding, vec1_from_json(?1)) LIMIT 10"
            } else {
                "SELECT id FROM doc ORDER BY vec1_cos_distance(vec1_from_json(embedding), vec1_from_json(?1)) LIMIT 10"
            };
            let mut best = f64::MAX;
            for _ in 0..5 {
                let t = Instant::now();
                db.query(sql, &[Value::Text(qj.clone())]).unwrap();
                best = best.min(t.elapsed().as_secs_f64() * 1000.0);
            }
            let col: i64 = match &db
                .query("SELECT sum(length(embedding)) FROM doc", &[])
                .unwrap()
                .to_values()[0][0]
            {
                Value::Integer(n) => *n,
                other => panic!("{other:?}"),
            };
            drop(db);
            let size = std::fs::metadata(&path).unwrap().len();
            println!(
                "{d}\t{}\tfile_bytes={size}\tcolumn_bytes={col}\tinsert_1000_ms={ins:.0}\trank_ms={best:.1}",
                if blob { "blob" } else { "json" }
            );
        }
    }
}
