//! The recall half of filtered vector search (#160): what a filter that is selective does to the
//! recall of a `vec1` IVF index, and what the plan choice of `SEARCH ... WHERE` gives back.
//!
//! The vector note (docs/research/vector-path.md, "Search with a filter") measured, on 99,000
//! vectors of 768 dimensions, recall@10 of 1.000 for an exact scan of the rows that an ordinary
//! index selects, and 0.103 (1% of the rows pass) and 0.009 (0.1% pass) for a `vec1` IVF search
//! with the filter in a join after it. This test builds the same arms on generated vectors
//! (clusters of random directions, 768 dimensions, 20,000 rows unless HUMEMDB_FILTERED_RECALL_ROWS
//! says otherwise), compares each with a brute-force ranking in the test, and prints the table.
//!
//! Only recall is read: no time is asserted or compared, so a shared runner is enough. The
//! timing of the two plans stays on a timed lane (the open part of #160).
//!
//! Ignored by default, because training the index of 20,000 vectors takes the better part of a
//! minute and the CI test job runs in debug. It runs with
//! `cargo test --release -p humemdb --test filtered_vector_recall -- --ignored --nocapture`,
//! as .github/workflows/filtered-vector-recall.yml does.

use humemdb::{Database, Options, Value};
use std::collections::BTreeSet;
use std::fmt::Write as _;

const DIM: usize = 768;
const K: usize = 10;
const QUERIES: usize = 50;
const CLUSTERS: usize = 100;
/// The candidates that the IVF search takes before the filter, as in the note (`K:100`).
const CANDIDATES: usize = 100;
const NPROBE: usize = 16;
/// The attribute is 0..999, independent of the vector; a share `s` of the rows has it below `1000 * s`.
const BUCKETS: i64 = 1000;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }

    fn gauss(&mut self) -> f64 {
        let (a, b) = (self.next(), self.next());
        (-2.0 * a.ln()).sqrt() * (std::f64::consts::TAU * b).cos()
    }
}

fn rows() -> usize {
    std::env::var("HUMEMDB_FILTERED_RECALL_ROWS")
        .ok()
        .map(|v| v.parse().expect("HUMEMDB_FILTERED_RECALL_ROWS is a number"))
        .unwrap_or(20_000)
}

/// `n` vectors of a mixture of clusters, which an IVF index can use, and the held-out queries.
fn vectors(n: usize) -> (Vec<Vec<f32>>, Vec<Vec<f32>>) {
    let mut rng = Rng(160);
    let centers: Vec<Vec<f64>> = (0..CLUSTERS)
        .map(|_| (0..DIM).map(|_| rng.gauss()).collect())
        .collect();
    let point = |rng: &mut Rng| -> Vec<f32> {
        let c = &centers[(rng.next() * CLUSTERS as f64) as usize % CLUSTERS];
        c.iter().map(|x| (x + 0.7 * rng.gauss()) as f32).collect()
    };
    let rows = (0..n).map(|_| point(&mut rng)).collect();
    let queries = (0..QUERIES).map(|_| point(&mut rng)).collect();
    (rows, queries)
}

fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(x, y)| *x as f64 * *y as f64).sum();
    let norm = |v: &[f32]| v.iter().map(|x| *x as f64 * *x as f64).sum::<f64>().sqrt();
    dot / (norm(a) * norm(b))
}

fn json(v: &[f32]) -> String {
    format!(
        "[{}]",
        v.iter()
            .map(|x| x.to_string())
            .collect::<Vec<_>>()
            .join(",")
    )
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
#[ignore = "trains an IVF index of 768-dimension vectors: run with --release -- --ignored (see the header)"]
fn a_selective_filter_after_an_ivf_search_loses_the_recall_that_the_plan_choice_keeps() {
    let n = rows();
    let (data, queries) = vectors(n);
    // the attribute, independent of the vector and the same for every build
    let mut rng = Rng(7);
    let mut bucket: Vec<i64> = (0..n as i64).map(|i| i % BUCKETS).collect();
    for i in (1..n).rev() {
        bucket.swap(i, (rng.next() * (i + 1) as f64) as usize % (i + 1));
    }

    let db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, embedding TEXT NOT NULL)",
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
                &[(i as i64 + 1).into(), bucket[i].into(), json(v).into()],
            )?;
        }
        Ok(())
    })
    .unwrap();

    // The vec1 table of the index becomes an IVF index: trained on every third row, 64-byte
    // optimised product codes, about 100 vectors a bucket, as the note builds it.
    let vtab = "humemdb_vec_mem_vec";
    let nbucket = (n / 100).max(16);
    let model = match &db
        .query(
            &format!(
                "SELECT vec1_train(vector, '{{distance:\"cos\", quantizer:\"opq\", codesize:64, nbucket:{nbucket}, nthread:4}}') \
                 FROM {vtab} WHERE rowid % 3 = 0"
            ),
            &[],
        )
        .unwrap()
        .to_values()[0][0]
    {
        Value::Blob(b) => b.clone(),
        other => panic!("{other:?}"),
    };
    db.execute(
        &format!("INSERT INTO {vtab}(cmd, arg) VALUES('rebuild', ?1)"),
        &[Value::Blob(model)],
    )
    .unwrap();

    let table = |share: f64| (share * BUCKETS as f64).round() as i64;
    let mut out = String::new();
    writeln!(
        out,
        "\n### Recall@10 of a filtered vector search (#160)\n\n{n} generated vectors of {DIM} dimensions in {CLUSTERS} clusters, a `vec1` IVF index of {nbucket} buckets, {QUERIES} queries, the filter column random and independent of the vector. Each cell is recall@10 against a brute-force ranking of the rows that pass, with the mean number of rows returned. The note's figures on 99,000 dbpedia vectors: 1.000, 0.103, and 0.009.\n\n| share of rows that pass | rows that pass | exact scan of the rows selected (SQL) | `SEARCH ... WHERE` (plan choice) | `vec1` IVF, filter in a join after the search | `queryNodes` then `WHERE` |\n|---|---:|---|---|---|---|"
    )
    .unwrap();

    let mut checks = Vec::new();
    for share in [0.01, 0.001] {
        let limit = table(share);
        let passing: Vec<usize> = (0..n).filter(|i| bucket[*i] < limit).collect();
        let (mut scan, mut search, mut join, mut after) = (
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
                            "SELECT m.id FROM memory m JOIN {vtab} v ON v.rowid = m.id WHERE m.bucket < ?1 \
                             ORDER BY vec1_cos_distance(v.vector, vec1_from_json(?2)), m.id LIMIT {K}"
                        ),
                        &[limit.into(), qj.clone().into()],
                    )
                    .unwrap()),
            );
            // the search that takes the filter: the plan choice scans the rows it selects
            count(
                &mut search,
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
            // the IVF index asked for 100 candidates, the filter in a join after it
            count(
                &mut join,
                ids(db
                    .query(
                        &format!(
                            "SELECT a.rowid FROM {vtab}(vec1_from_json(?1), '{{K:{CANDIDATES}, nprobe:{NPROBE}}}') a \
                             JOIN memory m ON m.id = a.rowid WHERE m.bucket < ?2 \
                             ORDER BY vec1_cos_distance(a.vector, vec1_from_json(?1)), a.rowid LIMIT {K}"
                        ),
                        &[qj.clone().into(), limit.into()],
                    )
                    .unwrap()),
            );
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
            join.cell(),
            after.cell()
        )
        .unwrap();
        checks.push((share, passing.len(), scan, search, join, after));
    }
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

    for (share, passing, scan, search, join, after) in checks {
        // fewer rows than the default threshold of the plan choice, so the search scans them
        assert!(
            passing as i64 <= Options::default().search_scan_up_to,
            "{share}: {passing} rows pass, more than the plan choice scans"
        );
        assert_eq!(scan.recall(), 0.5, "{share}: the exact scan is exact");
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
        // the filter in a join keeps the rows of the 100 candidates that pass: about
        // 100 * share rows, so about that many tenths of the recall (the note: 0.103, 0.009)
        let expected_rows = CANDIDATES as f64 * share;
        assert!(
            join.returned() < 3.0 * expected_rows + 1.0,
            "{share}: the join returned {} rows a query, {expected_rows} expected",
            join.returned()
        );
        assert!(
            join.recall() <= (3.0 * expected_rows + 1.0) / K as f64 && join.recall() < 0.5,
            "{share}: the join recall is {}, which an IVF search with the filter after it cannot reach",
            join.recall()
        );
        assert!(
            after.recall() <= join.recall() + 0.05 && after.recall() < 0.15,
            "{share}: the procedure with a WHERE after it: {}",
            after.recall()
        );
    }
}
