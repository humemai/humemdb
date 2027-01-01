//! What the tests share: a file with a table `t(id, label, v)` indexed as `i`, and exact answers to compare with.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use humemdb_vector::{Metric, Tuning, create_index, register_tuned};
use rusqlite::{Connection, Result, params};

pub const DIM: usize = 8;

/// splitmix64
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    #[allow(dead_code)] // not every test target draws one
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    pub fn vector(&mut self) -> Vec<f32> {
        (0..DIM)
            .map(|_| (self.next() >> 40) as f32 / 16_777_216.0 - 0.5)
            .collect()
    }
}

pub fn blob(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

/// A directory of one test, removed when it ends.
pub struct Dir(PathBuf);

impl Dir {
    pub fn new(name: &str) -> Dir {
        let p =
            Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }

    pub fn db(&self) -> PathBuf {
        self.0.join("db.sqlite")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The allowed ids of a search, as `humemdb_vector_ids` makes them.
#[allow(dead_code)] // not every test target filters
pub fn ids(ids: &[i64]) -> Vec<u8> {
    ids.iter().flat_map(|id| id.to_le_bytes()).collect()
}

/// A search for more than `compare_up_to` allowed rows walks the graph, and so does each search for all rows.
pub fn open_with(path: &Path, compare_up_to: usize, effort: usize) -> Connection {
    let c = Connection::open(path).unwrap();
    c.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
        .unwrap();
    // the tests kill processes, never the machine
    c.pragma_update(None, "synchronous", "OFF").unwrap();
    register_tuned(
        &c,
        Tuning {
            compare_up_to,
            search_list_size: Some(effort),
            ..Tuning::default()
        },
    )
    .unwrap();
    c
}

pub fn open(path: &Path) -> Connection {
    open_with(path, 0, 100)
}

#[allow(dead_code)] // not every test target makes it
pub fn create(c: &Connection, metric: Metric) {
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT UNIQUE, v BLOB, other INTEGER)",
    )
    .unwrap();
    create_index(c, "i", "t", "v", DIM, metric).unwrap();
}

pub fn insert(c: &Connection, id: i64, v: &[f32]) {
    c.prepare_cached("INSERT INTO t(id, v) VALUES(?1, ?2)")
        .unwrap()
        .execute(params![id, blob(v)])
        .unwrap();
}

pub fn search(c: &Connection, q: &[f32], k: usize) -> Result<Vec<(i64, f64)>> {
    let mut s =
        c.prepare_cached("SELECT rowid, distance FROM humemdb_vector_search('i', ?1, ?2)")?;
    let rows = s.query_map(params![blob(q), k as i64], |r| Ok((r.get(0)?, r.get(1)?)))?;
    rows.collect()
}

/// The `k` nearest rows of the table by comparing every one, without the index.
#[allow(dead_code)] // not every test target compares with it
pub fn nearest(c: &Connection, q: &[f32], k: usize, metric: Metric) -> Vec<i64> {
    let metric = match metric {
        Metric::Cosine => "cosine",
        Metric::L2 => "l2",
    };
    c.prepare_cached(
        "SELECT id FROM t WHERE v IS NOT NULL ORDER BY vector_distance(v, ?1, ?2) LIMIT ?3",
    )
    .unwrap()
    .query_map(params![blob(q), metric, k as i64], |r| r.get(0))
    .unwrap()
    .collect::<Result<_>>()
    .unwrap()
}

pub fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let (mut d, mut x, mut y) = (0.0, 0.0, 0.0);
    for (a, b) in a.iter().zip(b) {
        let (a, b) = (f64::from(*a), f64::from(*b));
        d += a * b;
        x += a * a;
        y += b * b;
    }
    if x == 0.0 || y == 0.0 {
        1.0
    } else {
        1.0 - d / f64::sqrt(x * y)
    }
}

/// The rows that `c` sees.
pub fn rows(c: &Connection) -> HashMap<i64, Vec<f32>> {
    let mut s = c
        .prepare_cached("SELECT id, v FROM t WHERE v IS NOT NULL")
        .unwrap();
    let rows = s
        .query_map([], |r| {
            let b: Vec<u8> = r.get(1)?;
            Ok((
                r.get(0)?,
                b.as_chunks::<4>()
                    .0
                    .iter()
                    .map(|b| f32::from_le_bytes(*b))
                    .collect(),
            ))
        })
        .unwrap();
    rows.collect::<Result<_>>().unwrap()
}

/// Checks an answer against the rows that `c` sees: every row of it is there, at its distance, in order, none twice, and as many as
/// asked for. Returns how many of the exact answer are among them, and how many that answer has.
pub fn check(c: &Connection, q: &[f32], k: usize, what: &str) -> (usize, usize) {
    let have = rows(c);
    let got = search(c, q, k).unwrap_or_else(|e| panic!("{what}: {e}"));
    assert_eq!(got.len(), k.min(have.len()), "{what}: {got:?}");
    let mut last = 0.0;
    let mut seen = std::collections::HashSet::new();
    for &(id, d) in &got {
        let v = have
            .get(&id)
            .unwrap_or_else(|| panic!("{what}: row {id} is not there"));
        assert!(
            (cosine(q, v) - d).abs() < 1e-9,
            "{what}: row {id} at {d}, not {}",
            cosine(q, v)
        );
        assert!(d >= last && seen.insert(id), "{what}: {got:?}");
        last = d;
    }
    let mut all: Vec<f64> = have.values().map(|v| cosine(q, v)).collect();
    all.sort_by(f64::total_cmp);
    all.truncate(k);
    let Some(&far) = all.last() else {
        return (0, 0);
    };
    (got.iter().filter(|g| g.1 <= far + 1e-12).count(), all.len())
}
