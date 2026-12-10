//! The search procedures (#85) beyond the recorded cases: Chinese, Japanese, and Korean text on a
//! `trigram` table with the `LIKE` fallback, a search inside the caller's open transaction, the
//! checks that name the fix when an index cannot be read, and the recall of a `vec1` IVF index
//! after inserts, updates, and deletes move the data away from its training sample. Needs vec1:
//! `tools/vec1.sh` builds it, as CI does.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use humemdb_conformance::cypher::{Compiler, adapt};
use humemdb_conformance::{Response, Suite, load_vec1};
use rusqlite::Connection;
use serde_json::{Value, json};

fn ids(r: &Response) -> BTreeSet<i64> {
    match r {
        Response::Rows { rows, .. } => rows.iter().map(|r| r[0].as_i64().unwrap()).collect(),
        other => panic!("{other:?}"),
    }
}

fn fixture() -> (Connection, Value) {
    let suite = Suite::load("search").unwrap();
    let f = &suite.fixtures["memory"];
    (f.open().unwrap(), f.mapping.clone())
}

const CJK: &str =
    "CALL db.index.fulltext.queryNodes('memory_cjk', $q) YIELD node RETURN node.id AS id";

#[test]
fn cjk_text_is_found_by_trigram_and_below_three_characters_by_like() {
    let (db, m) = fixture();
    let ad = adapt(&m);
    let cases: [(&str, &[i64]); 10] = [
        ("数据库", &[8, 10]), // Chinese, three characters: the trigram index
        ("北京", &[8, 9]),    // Chinese, two: LIKE
        ("学", &[8]),         // one character
        ("首都", &[9]),
        ("データベース", &[11]), // Japanese
        ("東京", &[11]),
        ("데이터베이스", &[12]), // Korean
        ("서울", &[12, 13]),
        ("수도", &[13]),
        ("%", &[]), // LIKE wildcards in the query are matched as text
    ];
    for (q, want) in cases {
        let got = ids(&Compiler.answer(CJK, &json!({ "q": q }), &ad, &db));
        assert_eq!(got, want.iter().copied().collect(), "{q}");
    }
    // the unicode61 index keeps a run of Han characters as one token, so a word inside it is
    // not found there: the reason for the trigram table
    let q = "CALL db.index.fulltext.queryNodes('memory_text', $q) YIELD node RETURN node.id AS id";
    assert!(ids(&Compiler.answer(q, &json!({"q": "数据库"}), &ad, &db)).is_empty());
}

#[test]
fn a_search_sees_the_rows_of_the_callers_open_transaction() {
    let (db, m) = fixture();
    let ad = adapt(&m);
    db.execute_batch(
        "BEGIN;
         INSERT INTO memory VALUES(20, 'a fresh database memory', 'fact', 1, vec1_from_json('[0.5, 0.5, 0.5, 0.5]'));
         INSERT INTO memory_text(rowid, text) VALUES(20, 'a fresh database memory');
         INSERT INTO memory_vec(rowid, vector) VALUES(20, vec1_from_json('[0.5, 0.5, 0.5, 0.5]'));",
    )
    .unwrap();
    let ft =
        "CALL db.index.fulltext.queryNodes('memory_text', 'fresh') YIELD node RETURN node.id AS id";
    assert_eq!(ids(&Compiler.answer(ft, &json!({}), &ad, &db)), [20].into());
    let v = "CALL db.index.vector.queryNodes('memory_embedding', 1, [0.5, 0.5, 0.5, 0.5]) YIELD node RETURN node.id AS id";
    assert_eq!(ids(&Compiler.answer(v, &json!({}), &ad, &db)), [20].into());
    db.execute_batch("ROLLBACK").unwrap();
    assert!(ids(&Compiler.answer(ft, &json!({}), &ad, &db)).is_empty());
}

#[test]
fn a_missing_extension_or_table_raises_the_error_that_names_the_fix() {
    let (_, m) = fixture();
    let ad = adapt(&m);
    // the caller's connection: the node tables, no FTS5 tables, and vec1 not loaded
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE memory(id INTEGER PRIMARY KEY, text TEXT NOT NULL, kind TEXT NOT NULL,
           topic_id INTEGER NOT NULL REFERENCES topic(id), embedding BLOB NOT NULL);",
    )
    .unwrap();
    let error = |q: &str| match Compiler.answer(q, &json!({"e": [1.0, 0.0, 0.0, 0.0]}), &ad, &db) {
        Response::Error { class, message } => (class, message),
        other => panic!("{other:?}"),
    };
    let (class, msg) = error(
        "CALL db.index.vector.queryNodes('memory_embedding', 3, $e) YIELD node RETURN node.id AS id",
    );
    assert_eq!(class, "ProcedureCallFailed");
    assert!(
        msg.contains("vec1") && msg.contains("load_extension"),
        "{msg}"
    );
    load_vec1(&db).unwrap();
    let (_, msg) = error(
        "CALL db.index.vector.queryNodes('memory_embedding', 3, $e) YIELD node RETURN node.id AS id",
    );
    assert!(
        msg.contains("CREATE VIRTUAL TABLE memory_vec USING vec1(vector)"),
        "{msg}"
    );
    let (class, msg) = error(
        "CALL db.index.fulltext.queryNodes('memory_text', 'x') YIELD node RETURN node.id AS id",
    );
    assert_eq!(class, "ProcedureCallFailed");
    assert!(
        msg.contains("CREATE VIRTUAL TABLE memory_text USING fts5(text"),
        "{msg}"
    );
}

/// xorshift64* and Box-Muller: the same vectors on every machine.
struct Rng(u64);

impl Rng {
    fn unit(&mut self) -> f64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        ((self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }

    fn gauss(&mut self) -> f64 {
        (-2.0 * self.unit().ln()).sqrt() * (std::f64::consts::TAU * self.unit()).cos()
    }

    /// A point near one of `centers`, as f32 values.
    fn near(&mut self, centers: &[Vec<f64>]) -> Vec<f32> {
        let c = &centers[(self.unit() * centers.len() as f64) as usize % centers.len()];
        c.iter().map(|x| (x + self.gauss()) as f32).collect()
    }
}

const DIM: usize = 32;
const K: usize = 10;

fn centers(rng: &mut Rng, shift: f64) -> Vec<Vec<f64>> {
    (0..16)
        .map(|_| {
            (0..DIM)
                .map(|i| 3.0 * rng.gauss() + if i < 8 { shift } else { 0.0 })
                .collect()
        })
        .collect()
}

fn cos(a: &[f32], b: &[f32]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(x, y)| *x as f64 * *y as f64).sum();
    let n = |v: &[f32]| v.iter().map(|x| *x as f64 * *x as f64).sum::<f64>().sqrt();
    dot / (n(a) * n(b))
}

fn text(v: &[f32]) -> String {
    serde_json::to_string(v).unwrap()
}

struct Drift {
    db: Connection,
    rows: std::collections::BTreeMap<i64, Vec<f32>>,
    ad: humemdb_conformance::cypher::Adapted,
}

impl Drift {
    fn put(&mut self, id: i64, v: Vec<f32>, update: bool) {
        if update {
            self.db
                .execute(
                    "UPDATE items_vec SET vector = vec1_from_json(?1) WHERE rowid = ?2",
                    (text(&v), id),
                )
                .unwrap();
        } else {
            self.db
                .execute("INSERT INTO items(id) VALUES(?1)", [id])
                .unwrap();
            self.db
                .execute(
                    "INSERT INTO items_vec(rowid, vector) VALUES(?1, vec1_from_json(?2))",
                    (id, text(&v)),
                )
                .unwrap();
        }
        self.rows.insert(id, v);
    }

    fn search(&self, q: &[f32]) -> Vec<i64> {
        let s = format!(
            "CALL db.index.vector.queryNodes('items_embedding', {K}, $e) YIELD node, score RETURN node.id AS id ORDER BY score DESC"
        );
        let p = json!({ "e": q.iter().map(|x| *x as f64).collect::<Vec<_>>() });
        match Compiler.answer(&s, &p, &self.ad, &self.db) {
            Response::Rows { rows, .. } => rows.iter().map(|r| r[0].as_i64().unwrap()).collect(),
            other => panic!("{other:?}"),
        }
    }

    /// Recall at K of the procedure against an exact scan of the rows, over `queries`.
    fn recall(&self, queries: &[Vec<f32>]) -> f64 {
        let mut hit = 0;
        for q in queries {
            let mut exact: Vec<(f64, i64)> =
                self.rows.iter().map(|(id, v)| (-cos(q, v), *id)).collect();
            exact.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let truth: BTreeSet<i64> = exact.iter().take(K).map(|x| x.1).collect();
            let got = self.search(q);
            assert!(
                got.iter().all(|id| self.rows.contains_key(id)),
                "a deleted row came back"
            );
            hit += got.iter().filter(|id| truth.contains(id)).count();
        }
        hit as f64 / (K * queries.len()) as f64
    }

    fn train(&self) {
        let model: Vec<u8> = self
            .db
            .query_row(
                "SELECT vec1_train(vector, '{distance:\"cos\", nbucket:32}') FROM items_vec",
                [],
                |r| r.get(0),
            )
            .unwrap();
        self.db
            .execute(
                "INSERT INTO items_vec(cmd, arg) VALUES('rebuild', ?1)",
                [model],
            )
            .unwrap();
    }
}

#[test]
fn vec1_recall_after_inserts_updates_and_deletes() {
    let db = Connection::open_in_memory().unwrap();
    // a connection of HumemDB has the functions that the compiled SQL calls (functions.rs)
    humemdb_conformance::register_functions(&db).unwrap();
    load_vec1(&db).unwrap();
    db.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY); CREATE VIRTUAL TABLE items_vec USING vec1(vector);")
        .unwrap();
    let ad = adapt(&json!({
        "nodes": [{"table": "items", "labels": ["Item"], "key": ["id"],
                   "properties": [{"name": "id", "column": "id", "type": "integer"}]}],
        "relationships": [],
        "search": [{"name": "items_embedding", "kind": "vector", "similarity": "cosine",
                    "table": "items", "search_table": "items_vec", "columns": ["vector"]}]
    }));
    let mut d = Drift {
        db,
        rows: Default::default(),
        ad,
    };
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let (a, b) = (centers(&mut rng, 0.0), centers(&mut rng, 6.0));
    d.db.execute_batch("BEGIN").unwrap();
    for id in 1..=3000 {
        let v = rng.near(&a);
        d.put(id, v, false);
    }
    d.db.execute_batch("COMMIT").unwrap();
    d.train();
    let qa: Vec<Vec<f32>> = (0..50).map(|_| rng.near(&a)).collect();
    let qb: Vec<Vec<f32>> = (0..50).map(|_| rng.near(&b)).collect();
    let trained = d.recall(&qa);
    // drift: 3,000 new rows and 500 moved rows from other clusters, 500 rows deleted
    d.db.execute_batch("BEGIN").unwrap();
    for id in 3001..=6000 {
        let v = rng.near(&b);
        d.put(id, v, false);
    }
    for id in 1..=500 {
        let v = rng.near(&b);
        d.put(id, v, true);
    }
    for id in 501..=1000 {
        d.db.execute("DELETE FROM items_vec WHERE rowid = ?1", [id])
            .unwrap();
        d.db.execute("DELETE FROM items WHERE id = ?1", [id])
            .unwrap();
        d.rows.remove(&id);
    }
    d.db.execute_batch("COMMIT").unwrap();
    let drifted_old = d.recall(&qa);
    let drifted_new = d.recall(&qb);
    // a moved row is found where it went
    for id in 1..=20 {
        let v = d.rows[&id].clone();
        assert!(
            d.search(&v).contains(&id),
            "updated row {id} not found at its new vector"
        );
    }
    d.train();
    let retrained = d.recall(&qb);
    d.db.execute(
        "INSERT INTO items_vec(cmd, arg) VALUES('rebuild', '{index:\"flat\", distance:\"cos\"}')",
        [],
    )
    .unwrap();
    let flat = d.recall(&qb);
    let mut table = String::from(
        "\n### vec1 recall@10 after data drift (#85)\n\n3,000 rows of 32 dimensions from 16 clusters, an IVF index of 32 buckets trained on them (vec1 defaults otherwise), 50 queries per row; vec1 trains from a random sample, so the figures move between runs. Drift: 3,000 rows inserted and 500 moved to 16 other clusters, 500 deleted.\n\n| state | queries from | recall@10 |\n|---|---|---:|\n",
    );
    for (state, from, r) in [
        ("trained on the rows", "the training clusters", trained),
        (
            "after the drift, not trained again",
            "the training clusters",
            drifted_old,
        ),
        (
            "after the drift, not trained again",
            "the new clusters",
            drifted_new,
        ),
        ("trained again", "the new clusters", retrained),
        ("flat index (exact)", "the new clusters", flat),
    ] {
        writeln!(table, "| {state} | {from} | {r:.3} |").unwrap();
    }
    println!("{table}");
    if let Some(p) = std::env::var_os("GITHUB_STEP_SUMMARY") {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new().append(true).open(p).unwrap();
        f.write_all(table.as_bytes()).unwrap();
    }
    assert_eq!(flat, 1.0, "the flat index is exact");
    // vec1 trains from a random sample, so the figures move between runs; training again on
    // the drifted rows must still help
    assert!(
        retrained > drifted_new,
        "{retrained} after training again, {drifted_new} before"
    );
}
