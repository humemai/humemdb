//! The work of a write does not grow with the rows of the node that it changes: counted, as the steps of SQLite's statements on the
//! writing connection and on the one that keeps the memory copy, and as the rows of the trees of rows that are looked at.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rusqlite::{Connection, params};

use super::index::{Meta, Shared};
use super::{Metric, Tuning, create_index, register_tuned};
use crate::ids::visits;

const DIM: usize = 4;
const DIFFERENT: i64 = 300;

fn blob(n: i64) -> Vec<u8> {
    let mut x = n as u64;
    (0..DIM)
        .flat_map(|_| {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            ((x >> 40) as f32 / 16_777_216.0 - 0.5).to_le_bytes()
        })
        .collect()
}

fn open(path: &Path) -> Connection {
    let c = Connection::open(path).unwrap();
    c.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
        .unwrap();
    c.pragma_update(None, "synchronous", "OFF").unwrap();
    register_tuned(
        &c,
        Tuning {
            compare_up_to: 0,
            build_threads: 1,
            ..Tuning::default()
        },
    )
    .unwrap();
    c
}

fn count(c: &mut Connection, steps: &Arc<AtomicU64>) {
    let steps = steps.clone();
    c.progress_handler(
        1,
        Some(move || {
            steps.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )
    .unwrap();
}

/// The work of writes that add a row to a node of `copies` rows and take rows of it away, each followed by a search on another
/// connection, which brings the memory copy up to date.
fn work(copies: i64) -> (u64, u64) {
    let path = std::env::temp_dir().join(format!("work-{copies}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let mut writer = open(&path);
    writer
        .execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
        .unwrap();
    let insert = "INSERT INTO t VALUES (?1, ?2)";
    for id in 1..=DIFFERENT {
        writer.execute(insert, params![id, blob(id)]).unwrap();
    }
    for id in 1..=copies {
        writer
            .execute(insert, params![DIFFERENT + id, blob(0)])
            .unwrap();
    }
    writer.execute_batch("COMMIT").unwrap();
    create_index(&writer, "i", "t", "v", DIM, Metric::L2).unwrap();
    // the steps on the writing connection and on the one that keeps the memory copy
    let steps = Arc::new(AtomicU64::new(0));
    let meta = Meta::read(&writer, "i").unwrap();
    let shared = Shared::of(&writer, &meta).unwrap();
    count(&mut writer, &steps);
    count(&mut shared.reader.lock(), &steps);
    let reader = open(&path);
    let search = || {
        let found: i64 = reader
            .query_row(
                "SELECT rowid FROM humemdb_vector_search('i', ?1, 1)",
                [blob(7)],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(found, 7);
    };
    let mut next = DIFFERENT + copies;
    let mut write = |round: i64| {
        next += 1;
        writer.execute(insert, params![next, blob(0)]).unwrap();
        // the smallest, which the node is saved with at first, one in the middle, and one that leaves and comes back
        let delete = "DELETE FROM t WHERE id = ?1";
        writer.execute(delete, [DIFFERENT + 1 + round]).unwrap();
        writer
            .execute(delete, [DIFFERENT + copies / 2 + round])
            .unwrap();
        for v in [blob(-1), blob(0)] {
            writer
                .execute("UPDATE t SET v = ?2 WHERE id = ?1", params![next, v])
                .unwrap();
        }
    };
    search();
    write(0);
    search();
    let (before, seen) = (steps.load(Ordering::Relaxed), visits::SEEN.get());
    for round in 1..=20 {
        write(round);
        search();
    }
    let work = (
        steps.load(Ordering::Relaxed) - before,
        visits::SEEN.get() - seen,
    );
    let named: i64 = writer
        .query_row("SELECT count(*) FROM humemdb_vector_i_same", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(named, copies - 22);
    drop((writer, reader, shared));
    std::fs::remove_file(&path).unwrap();
    work
}

#[test]
fn a_write_costs_the_same_whatever_the_rows_of_its_node() {
    let (few, many) = (work(100), work(10_000));
    assert!(few.0 > 0 && few.1 > 0, "{few:?}");
    eprintln!("few {few:?}, many {many:?}");
    // SQLite's trees and those of the rows grow by a few levels, nothing grows with the rows. The trees of the rows have a
    // random shape, so their count varies from run to run; what grew with the rows would be near 100 times as much
    assert!(
        many.0 < few.0 * 3 / 2 && many.1 < few.1 * 10,
        "few {few:?}, many {many:?}"
    );
}
