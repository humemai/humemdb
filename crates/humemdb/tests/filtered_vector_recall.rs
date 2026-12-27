//! The recall half of filtered vector search (#160): what a selective filter does to the recall of
//! a search of the graph, and what `SEARCH ... WHERE` gives.
//!
//! On generated vectors (clusters of random directions, 768 dimensions, 20,000 rows unless
//! HUMEMDB_FILTERED_RECALL_ROWS says otherwise) it compares with a brute-force ranking in the test:
//! the exact order of the rows that an ordinary filter selects, in SQL; `SEARCH ... WHERE` as the
//! engine runs it, which compares so few rows; the same statement made to walk the graph, which
//! passes only the rows selected; and `queryNodes` with the filter after it, which loses most of
//! its hits. It prints the table.
//!
//! Only recall is read: no time is asserted or compared, so a shared runner is enough.
//!
//! Ignored by default, because building the graph of 20,000 vectors takes minutes in debug. It
//! runs with
//! `cargo test --release -p humemdb --test filtered_vector_recall -- --ignored --nocapture`,
//! as .github/workflows/filtered-vector-recall.yml does.

mod filtered_vector;

use filtered_vector::{CLUSTERS, DIM, Rng, blob, json, vectors};
use humemdb::{Database, Options, Value};
use std::collections::BTreeSet;
use std::fmt::Write as _;

const K: usize = 10;
const QUERIES: usize = 50;
/// The attribute is 0..999, independent of the vector; a share `s` of the rows has it below `1000 * s`.
const BUCKETS: i64 = 1000;

fn rows() -> usize {
    std::env::var("HUMEMDB_FILTERED_RECALL_ROWS")
        .ok()
        .map(|v| v.parse().expect("HUMEMDB_FILTERED_RECALL_ROWS is a number"))
        .unwrap_or(20_000)
}

fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(x, y)| *x as f64 * *y as f64).sum();
    let norm = |v: &[f32]| v.iter().map(|x| *x as f64 * *x as f64).sum::<f64>().sqrt();
    dot / (norm(a) * norm(b))
}

fn ids(rows: humemdb::Rows) -> Vec<i64> {
    rows.to_values()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{other:?}"),
        })
        .collect()
}

/// A mean recall@10 against the truth of each query, and the mean number of rows returned.
struct Arm {
    hits: usize,
    returned: usize,
}

impl Arm {
    fn recall(&self) -> f64 {
        self.hits as f64 / (K * QUERIES) as f64
    }

    fn returned(&self) -> f64 {
        self.returned as f64 / QUERIES as f64
    }

    fn cell(&self) -> String {
        format!("{:.3} ({:.1} rows)", self.recall(), self.returned())
    }
}

#[test]
#[ignore = "builds the graph of 768-dimension vectors: run with --release -- --ignored (see the header)"]
fn a_selective_filter_after_a_search_loses_the_recall_that_a_filter_inside_it_keeps() {
    let n = rows();
    let (data, queries) = vectors(n, QUERIES);
    // the attribute, independent of the vector and the same for every build
    let mut rng = Rng(7);
    let mut bucket: Vec<i64> = (0..n as i64).map(|i| i % BUCKETS).collect();
    for i in (1..n).rev() {
        bucket.swap(i, (rng.next() * (i + 1) as f64) as usize % (i + 1));
    }

    // a file: a database in memory has no graph
    let dir = std::env::temp_dir().join(format!("humemdb-fvr-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("v.db");
    let db = Database::open(&file).unwrap();
    db.execute(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, embedding BLOB NOT NULL)",
        &[],
    )
    .unwrap();
    db.cypher(
        &format!(
            "CREATE VECTOR INDEX mem_vec IF NOT EXISTS FOR (m:memory) ON m.embedding OPTIONS \
             {{indexConfig: {{`vector.dimensions`: {DIM}, `vector.similarity_function`: 'cosine'}}}}"
        ),
        &[],
    )
    .unwrap();
    db.transaction(|tx| {
        for (i, v) in data.iter().enumerate() {
            tx.execute(
                "INSERT INTO memory VALUES (?1, ?2, ?3)",
                &[(i as i64 + 1).into(), bucket[i].into(), blob(v).into()],
            )?;
        }
        Ok(())
    })
    .unwrap();

    drop(db);
    let db = Database::open(&file).unwrap();
    let walking = Database::open_with(&file, Options::default().with_search_scan_up_to(0)).unwrap();

    let table = |share: f64| (share * BUCKETS as f64).round() as i64;
    let mut out = String::new();
    writeln!(
        out,
        "\n### Recall@10 of a filtered vector search (#160)\n\n{n} generated vectors of {DIM} dimensions in {CLUSTERS} clusters, {QUERIES} queries, the filter column random and independent of the vector. Each cell is recall@10 against a brute-force ranking of the rows that pass, with the mean number of rows returned.\n\n| share of rows that pass | rows that pass | exact order of the rows selected (SQL) | `SEARCH ... WHERE` | the same, made to walk the graph | `queryNodes` then `WHERE` |\n|---|---:|---|---|---|---|"
    )
    .unwrap();

    let mut checks = Vec::new();
    for share in [0.1, 0.02] {
        let limit = table(share);
        let passing: Vec<usize> = (0..n).filter(|i| bucket[*i] < limit).collect();
        let (mut scan, mut search, mut walk, mut after) = (
            Arm {
                hits: 0,
                returned: 0,
            },
            Arm {
                hits: 0,
                returned: 0,
            },
            Arm {
                hits: 0,
                returned: 0,
            },
            Arm {
                hits: 0,
                returned: 0,
            },
        );
        for q in &queries {
            let mut ranked: Vec<(f64, i64)> = passing
                .iter()
                .map(|i| (-cosine(q, &data[*i]), *i as i64 + 1))
                .collect();
            ranked.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let truth: BTreeSet<i64> = ranked.iter().take(K).map(|x| x.1).collect();
            let qj = json(q);
            let count = |arm: &mut Arm, got: Vec<i64>| {
                arm.returned += got.len();
                arm.hits += got.iter().filter(|id| truth.contains(id)).count();
            };

            // an exact scan of the rows that an ordinary filter selects, in SQL
            count(
                &mut scan,
                ids(db
                    .query(
                        &format!(
                            "SELECT id FROM memory WHERE bucket < ?1 \
                             ORDER BY vector_distance(embedding, ?2, 'cosine'), id LIMIT {K}"
                        ),
                        &[limit.into(), qj.clone().into()],
                    )
                    .unwrap()),
            );
            // the search that takes the filter: as it runs, and made to walk the graph
            for (db, arm) in [(&db, &mut search), (&walking, &mut walk)] {
                count(
                    arm,
                    ids(db
                        .cypher(
                            &format!(
                                "MATCH (m:memory) SEARCH m IN (VECTOR INDEX mem_vec FOR $q WHERE m.bucket < $b LIMIT {K}) \
                                 SCORE AS s RETURN m.id AS id, s ORDER BY s DESC, id"
                            ),
                            &[
                                (
                                    "q",
                                    Value::List(q.iter().map(|x| Value::Real(*x as f64)).collect()),
                                ),
                                ("b", limit.into()),
                            ],
                        )
                        .unwrap()),
                );
            }
            // the procedure of Neo4j: the top k first, then the filter
            count(
                &mut after,
                ids(db
                    .cypher(
                        &format!(
                            "CALL db.index.vector.queryNodes('mem_vec', {K}, $q) YIELD node, score \
                             WHERE node.bucket < $b RETURN node.id AS id, score ORDER BY score DESC, id"
                        ),
                        &[
                            (
                                "q",
                                Value::List(q.iter().map(|x| Value::Real(*x as f64)).collect()),
                            ),
                            ("b", limit.into()),
                        ],
                    )
                    .unwrap()),
            );
        }
        writeln!(
            out,
            "| {}% | {} | {} | {} | {} | {} |",
            share * 100.0,
            passing.len(),
            scan.cell(),
            search.cell(),
            walk.cell(),
            after.cell()
        )
        .unwrap();
        checks.push((share, passing.len(), scan, search, walk, after));
    }
    drop((db, walking));
    let _ = std::fs::remove_dir_all(&dir);
    println!("{out}");
    if let Some(p) = std::env::var_os("GITHUB_STEP_SUMMARY") {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(p)
            .unwrap();
        f.write_all(out.as_bytes()).unwrap();
    }

    for (share, passing, scan, search, walk, after) in checks {
        // so few that the search compares the codes of all, and more than the 200 that it reads from the table instead of the graph
        assert!(
            passing > 200 && passing as i64 <= Options::default().search_scan_up_to,
            "{share}: {passing} rows pass"
        );
        assert_eq!(scan.recall(), 1.0, "{share}: the exact scan is exact");
        assert_eq!(
            search.recall(),
            1.0,
            "{share}: the search with the filter inside must find every row of the exact ranking"
        );
        assert_eq!(
            search.returned(),
            K as f64,
            "{share}: k rows pass, k rows come back"
        );
        assert!(
            walk.recall() >= 0.97 && walk.returned() == K as f64,
            "{share}: the walk with the filter inside: {} of {} rows",
            walk.recall(),
            walk.returned()
        );
        assert!(
            after.recall() < 0.15,
            "{share}: the procedure with a WHERE after it: {}",
            after.recall()
        );
    }
}
