//! Sizing of `db.index.vector.queryRelationships` (k = 10, no WHERE, no orphans) on an edge table
//! of N rows, dimension 128. Run each test alone (a name filter, and `--test-threads=1`, so the two
//! setups and timed loops never overlap):
//! `HUMEMDB_EST_ROWS=10000 cargo test --release -p humemdb --test edge_search_timing -- --ignored
//! --nocapture --test-threads=1 query_relationships_k10`. HUMEMDB_EST_UPTO sets `search_scan_up_to`.
use humemdb::{Database, Options, Value};
use std::time::Instant;

const DIM: usize = 128;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64 - 0.5
    }
    fn vec(&mut self) -> Vec<f64> {
        (0..DIM).map(|_| self.next()).collect()
    }
}

fn json(v: &[f64]) -> String {
    format!(
        "[{}]",
        v.iter()
            .map(|x| format!("{x:.5}"))
            .collect::<Vec<_>>()
            .join(",")
    )
}

#[test]
#[ignore = "sizing, not a check"]
fn query_relationships_k10() {
    let n: usize = std::env::var("HUMEMDB_EST_ROWS").map_or(10_000, |v| v.parse().unwrap());
    let up_to: i64 = std::env::var("HUMEMDB_EST_UPTO")
        .map_or(Options::default().search_scan_up_to, |v| v.parse().unwrap());
    let dir = std::env::temp_dir().join(format!("humemdb-est-{}", std::process::id()));
    // A leftover directory stops the run here, before the cleanup could delete it.
    std::fs::create_dir(&dir).expect("benchmark directory already exists; remove it and rerun");
    let file = dir.join("est.db");
    let mut rng = Rng(12345);
    {
        let db = Database::open(&file).unwrap();
        db.execute_batch(
            "CREATE TABLE entity(id INTEGER PRIMARY KEY);
             INSERT INTO entity VALUES (1), (2), (3), (4);
             CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES entity(id), dst INTEGER NOT NULL REFERENCES entity(id), bucket INTEGER, embedding BLOB);",
        )
        .unwrap();
        db.execute(
            "CREATE PROPERTY GRAPH g VERTEX TABLES (entity LABEL Entity) EDGE TABLES (fact SOURCE KEY (src) REFERENCES entity (id) DESTINATION KEY (dst) REFERENCES entity (id) LABEL FACT)",
            &[],
        )
        .unwrap();
        db.transaction(|tx| {
            for i in 0..n {
                tx.execute(
                    "INSERT INTO fact VALUES (?1, 1 + ?1 % 4, 1 + (?1 / 4) % 4, ?1 % 100, vector_from_json(?2))",
                    &[(i as i64 + 1).into(), json(&rng.vec()).into()],
                )?;
            }
            Ok(())
        })
        .unwrap();
        db.cypher(
            &format!("CREATE VECTOR INDEX fe IF NOT EXISTS FOR ()-[r:FACT]-() ON r.embedding OPTIONS {{indexConfig: {{`vector.dimensions`: {DIM}, `vector.similarity_function`: 'cosine'}}}}"),
            &[],
        )
        .unwrap();
    }
    let db = Database::open_with(&file, Options::default().with_search_scan_up_to(up_to)).unwrap();
    let queries: Vec<Vec<f64>> = (0..20).map(|_| rng.vec()).collect();
    // HUMEMDB_EST_WHERE=1: the SEARCH form with a filter that passes 2% of the rows
    let filtered = std::env::var("HUMEMDB_EST_WHERE").is_ok_and(|v| v == "1");
    let text = if filtered {
        "MATCH ()-[r:FACT]-() SEARCH r IN (VECTOR INDEX fe FOR $q WHERE r.bucket < 2 LIMIT 10) RETURN r.id AS id"
    } else {
        "CALL db.index.vector.queryRelationships('fe', 10, $q) YIELD relationship, score RETURN relationship.id AS id, score"
    };
    let call = |q: &Vec<f64>| {
        db.cypher(
            text,
            &[(
                "q",
                Value::List(q.iter().map(|x| Value::Real(*x)).collect()),
            )],
        )
        .unwrap()
        .to_values()
        .len()
    };
    for q in &queries {
        assert_eq!(call(q), 10);
    }
    let mut t: Vec<f64> = Vec::new();
    for _ in 0..3 {
        for q in &queries {
            let t0 = Instant::now();
            std::hint::black_box(call(q));
            t.push(t0.elapsed().as_secs_f64() * 1e3);
        }
    }
    t.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "RESULT where={filtered} rows={n} scan_up_to={up_to} median_ms={:.2} min_ms={:.2} max_ms={:.2} (60 calls)",
        t[t.len() / 2],
        t[0],
        t[t.len() - 1]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Cost of the endpoint check when the referenced key column of the vertex table has no index.
/// HUMEMDB_EST_VERTICES sets the vertex count (default 100000), HUMEMDB_EST_ROWS the edge count
/// (default 10000), HUMEMDB_EST_KEY_INDEX=1 puts a unique index on the key column,
/// HUMEMDB_EST_DIR sets the folder of the database file (default: the temp dir). The endpoint keys
/// of the edges are drawn across the whole vertex range, so an unindexed lookup scans as far as the
/// vertex count says. Run it alone: `... --ignored --nocapture --test-threads=1
/// query_relationships_key_index`.
#[test]
#[ignore = "sizing, not a check"]
fn query_relationships_key_index() {
    let v: usize = std::env::var("HUMEMDB_EST_VERTICES").map_or(100_000, |x| x.parse().unwrap());
    let n: usize = std::env::var("HUMEMDB_EST_ROWS").map_or(10_000, |x| x.parse().unwrap());
    let indexed = std::env::var("HUMEMDB_EST_KEY_INDEX").is_ok_and(|x| x == "1");
    let base = std::env::var_os("HUMEMDB_EST_DIR").map_or_else(std::env::temp_dir, Into::into);
    let dir = base.join(format!("keyidx-{}", std::process::id()));
    std::fs::create_dir_all(&base).unwrap();
    // A leftover directory stops the run here, before the cleanup could delete it.
    std::fs::create_dir(&dir).expect("benchmark directory already exists; remove it and rerun");
    let file = dir.join("est.db");
    let mut rng = Rng(777);
    let db = Database::open(&file).unwrap();
    db.execute_batch(
        "CREATE TABLE entity(id INTEGER PRIMARY KEY, ekey INTEGER NOT NULL);
         CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, embedding BLOB);",
    )
    .unwrap();
    if indexed {
        db.execute_batch("CREATE UNIQUE INDEX entity_ekey ON entity(ekey)")
            .unwrap();
    }
    db.transaction(|tx| {
        for i in 0..v {
            tx.execute(
                "INSERT INTO entity VALUES (?1, ?1 + 1000000)",
                &[(i as i64 + 1).into()],
            )?;
        }
        for i in 0..n {
            tx.execute(
                "INSERT INTO fact VALUES (?1, 1000001 + ?2, 1000001 + ?3, vector_from_json(?4))",
                &[
                    (i as i64 + 1).into(),
                    (((rng.next() + 0.5) * v as f64) as i64)
                        .min(v as i64 - 1)
                        .into(),
                    (((rng.next() + 0.5) * v as f64) as i64)
                        .min(v as i64 - 1)
                        .into(),
                    json(&rng.vec()).into(),
                ],
            )?;
        }
        Ok(())
    })
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (entity KEY (id) LABEL Entity) EDGE TABLES (fact SOURCE KEY (src) REFERENCES entity (ekey) DESTINATION KEY (dst) REFERENCES entity (ekey) LABEL FACT)",
        &[],
    )
    .unwrap();
    db.cypher(
        &format!("CREATE VECTOR INDEX fe IF NOT EXISTS FOR ()-[r:FACT]-() ON r.embedding OPTIONS {{indexConfig: {{`vector.dimensions`: {DIM}, `vector.similarity_function`: 'cosine'}}}}"),
        &[],
    )
    .unwrap();
    let queries: Vec<Vec<f64>> = (0..10).map(|_| rng.vec()).collect();
    let call = |q: &Vec<f64>| {
        db.cypher(
            "CALL db.index.vector.queryRelationships('fe', 10, $q) YIELD relationship, score RETURN relationship.id AS id, score",
            &[("q", Value::List(q.iter().map(|x| Value::Real(*x)).collect()))],
        )
        .unwrap()
        .to_values()
        .len()
    };
    for q in &queries {
        assert_eq!(call(q), 10);
    }
    let mut t: Vec<f64> = Vec::new();
    for _ in 0..3 {
        for q in &queries {
            let t0 = Instant::now();
            std::hint::black_box(call(q));
            t.push(t0.elapsed().as_secs_f64() * 1e3);
        }
    }
    t.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "RESULT key_indexed={indexed} vertices={v} edges={n} median_ms={:.2} min_ms={:.2} max_ms={:.2} (30 calls)",
        t[t.len() / 2],
        t[0],
        t[t.len() - 1]
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
