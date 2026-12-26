//! Random writes, transactions, and savepoints on several connections, each search compared with the exact answer in the view of the
//! connection that asks. A failure prints its seed.

mod common;

use common::{Dir, Rng, blob, check, create, open, open_with, search};
use humemdb_vector::{Metric, compared_all};
use rusqlite::{Connection, params};

const IDS: u64 = 600;

fn exists(c: &Connection, id: i64) -> bool {
    c.query_row("SELECT EXISTS (SELECT 1 FROM t WHERE id = ?1)", [id], |r| {
        r.get(0)
    })
    .unwrap()
}

/// One random write. Returns the row it wrote, with its vector, where one is sure to be there.
fn write(c: &Connection, r: &mut Rng) -> Option<(i64, Vec<f32>)> {
    let id = r.below(IDS) as i64 + 1;
    let v = r.vector();
    match r.below(20) {
        0..=7 => {
            c.execute(
                "INSERT OR REPLACE INTO t(id, v) VALUES(?1, ?2)",
                params![id, blob(&v)],
            )
            .unwrap();
            Some((id, v))
        }
        8..=10 => (c
            .execute("UPDATE t SET v = ?2 WHERE id = ?1", params![id, blob(&v)])
            .unwrap()
            == 1)
            .then_some((id, v)),
        11 => {
            let to = r.below(IDS) as i64 + 1;
            if exists(c, id) && !exists(c, to) {
                c.execute(
                    "UPDATE t SET id = ?2, v = ?3 WHERE id = ?1",
                    params![id, to, blob(&v)],
                )
                .unwrap();
                return Some((to, v));
            }
            None
        }
        12 => {
            c.execute("UPDATE t SET v = NULL WHERE id = ?1", [id])
                .unwrap();
            None
        }
        13 => {
            c.execute("UPDATE t SET other = 1 WHERE id = ?1", [id])
                .unwrap();
            None
        }
        14 => {
            c.execute("DELETE FROM t WHERE id BETWEEN ?1 AND ?1 + 20", [id])
                .unwrap();
            None
        }
        15 if r.below(30) == 0 => {
            c.execute("DELETE FROM t", []).unwrap();
            None
        }
        _ => {
            c.execute("DELETE FROM t WHERE id = ?1", [id]).unwrap();
            None
        }
    }
}

struct Tally {
    found: usize,
    of: usize,
}

fn run(seed: u64, tally: &mut Tally) {
    let dir = Dir::new(&format!("random-{seed}"));
    let mut r = Rng(seed);
    let conns: Vec<Connection> = {
        let first = open(&dir.db());
        create(&first, Metric::Cosine);
        std::iter::once(first)
            .chain((0..3).map(|_| open(&dir.db())))
            .collect()
    };
    // half of the runs start with many rows, and the graph is there for all of the run; the others with a few fewer than it starts at,
    // so that it starts in the middle, in a transaction that may be rolled back
    for id in 1..=if seed % 2 == 0 { 400 } else { 250 } {
        common::insert(&conns[0], id, &r.vector());
    }
    // the connection whose write transaction is open, and its savepoints
    let mut writer: Option<usize> = None;
    let mut savepoints = 0;
    let mut reading = [false; 4];
    for step in 0..900 {
        let at = r.below(4) as usize;
        let c = &conns[at];
        let what = format!("seed {seed}, step {step}, connection {at}");
        match r.below(100) {
            0..=44 => {
                if reading[at] || writer.is_some_and(|w| w != at) {
                    continue;
                }
                let wrote = write(c, &mut r);
                // a write is seen by the search after it, in the same transaction or not
                if let Some((id, v)) = wrote {
                    let got = search(c, &v, 3).unwrap();
                    assert!(
                        got.iter().any(|g| g.0 == id),
                        "{what}: row {id} is not found: {got:?}"
                    );
                }
            }
            45..=74 => {
                let k = 1 + r.below(12) as usize;
                let (found, of) = check(c, &r.vector(), k, &what);
                tally.found += found;
                tally.of += of;
            }
            75..=79 if writer.is_none() && !reading[at] => {
                c.execute_batch("BEGIN IMMEDIATE").unwrap();
                writer = Some(at);
                savepoints = 0;
            }
            80..=84 if writer == Some(at) => {
                if r.below(3) == 0 {
                    c.execute_batch("ROLLBACK").unwrap();
                } else {
                    c.execute_batch("COMMIT").unwrap();
                }
                writer = None;
            }
            85..=87 if writer == Some(at) => {
                savepoints += 1;
                c.execute_batch(&format!("SAVEPOINT s{savepoints}"))
                    .unwrap();
            }
            88..=91 if writer == Some(at) && savepoints > 0 => {
                let to = 1 + r.below(savepoints);
                if r.below(2) == 0 {
                    c.execute_batch(&format!("ROLLBACK TO s{to}")).unwrap();
                    savepoints = to;
                } else {
                    c.execute_batch(&format!("RELEASE s{to}")).unwrap();
                    savepoints = to - 1;
                }
            }
            92..=95 if writer != Some(at) => {
                if reading[at] {
                    c.execute_batch("COMMIT").unwrap();
                } else {
                    c.execute_batch("BEGIN").unwrap();
                    // the view is taken at the first read
                    c.query_row("SELECT count(*) FROM t", [], |_| Ok(()))
                        .unwrap();
                }
                reading[at] = !reading[at];
            }
            _ => {}
        }
    }
}

#[test]
fn searches_agree_with_exact_answers_under_writes_rollbacks_and_savepoints() {
    let mut tally = Tally { found: 0, of: 0 };
    let before = compared_all();
    let mut searches = 0;
    for seed in 1..=8 {
        run(seed, &mut tally);
        searches += 1;
    }
    let recall = tally.found as f64 / tally.of as f64;
    assert!(
        recall > 0.98,
        "recall {recall} of {} rows over seeds 1 to {searches}",
        tally.of
    );
    // the graph is walked: most of the thousands of searches do not compare every row. The odd seeds compare every row until their
    // graph starts.
    let all = compared_all() - before;
    assert!(all < 1600, "{all} searches compared every row");
}

/// A reader keeps its view while another connection replaces every row under it, and the memory copy moves on.
#[test]
fn an_open_reader_keeps_its_view() {
    let dir = Dir::new("reader");
    let mut r = Rng(42);
    let w = open(&dir.db());
    create(&w, Metric::Cosine);
    for id in 1..=300 {
        common::insert(&w, id, &r.vector());
    }
    let reader = open(&dir.db());
    let q = r.vector();
    reader.execute_batch("BEGIN").unwrap();
    let first = search(&reader, &q, 10).unwrap();
    let before = common::rows(&reader);
    let all = compared_all();
    for round in 0..3 {
        for id in 1..=100 {
            w.execute("DELETE FROM t WHERE id = ?1", [id + 100 * round])
                .unwrap();
            common::insert(&w, 1000 + id + 100 * round, &r.vector());
        }
        // the writer's search takes the memory copy past the reader's view
        check(&w, &q, 10, "writer");
        assert_eq!(search(&reader, &q, 10).unwrap(), first, "round {round}");
        assert_eq!(common::rows(&reader), before);
        check(&reader, &r.vector(), 10, "reader");
    }
    assert_eq!(compared_all(), all, "a search compared every row");
    reader.execute_batch("COMMIT").unwrap();
    check(&reader, &q, 10, "after");
}

/// More writes than the log keeps: the reader that is behind compares every row, and a writer that rolls back past them loads anew.
#[test]
fn a_view_older_than_the_log_compares_every_row() {
    let dir = Dir::new("old");
    let mut r = Rng(7);
    let w = open(&dir.db());
    create(&w, Metric::Cosine);
    w.execute_batch("BEGIN").unwrap();
    for id in 1..=300 {
        common::insert(&w, id, &r.vector());
    }
    w.execute_batch("COMMIT").unwrap();
    let reader = open_with(&dir.db(), 0, 100);
    reader.execute_batch("BEGIN").unwrap();
    let q = r.vector();
    let first = search(&reader, &q, 5).unwrap();
    w.execute_batch("BEGIN").unwrap();
    for i in 0..10_100 {
        let id = 1 + i % 200;
        w.execute(
            "UPDATE t SET v = ?2 WHERE id = ?1",
            params![id, blob(&r.vector())],
        )
        .unwrap();
    }
    w.execute_batch("COMMIT").unwrap();
    check(&w, &q, 5, "writer");
    assert_eq!(search(&reader, &q, 5).unwrap(), first);
}

/// Searches on other threads while one writes: no answer holds a row that was deleted before the search began.
#[test]
fn searches_beside_a_writer_on_other_threads() {
    let dir = Dir::new("threads");
    let mut r = Rng(3);
    let w = open(&dir.db());
    create(&w, Metric::Cosine);
    for id in 1..=400 {
        common::insert(&w, id, &r.vector());
    }
    let gone = std::sync::atomic::AtomicI64::new(0);
    std::thread::scope(|s| {
        for t in 0..3 {
            let (gone, path) = (&gone, dir.db());
            s.spawn(move || {
                let c = open(&path);
                let mut r = Rng(100 + t);
                loop {
                    let below = gone.load(std::sync::atomic::Ordering::SeqCst);
                    let got = search(&c, &r.vector(), 10).unwrap();
                    assert!(
                        got.iter().all(|g| g.0 > below),
                        "a deleted row: {got:?}, all to {below} are gone"
                    );
                    if below >= 300 {
                        break;
                    }
                }
            });
        }
        for id in 1..=300 {
            w.execute("DELETE FROM t WHERE id = ?1", [id]).unwrap();
            gone.store(id, std::sync::atomic::Ordering::SeqCst);
            common::insert(&w, 1000 + id, &r.vector());
        }
    });
}
