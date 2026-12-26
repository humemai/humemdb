//! The writes and vectors that are easy to get wrong.

mod common;

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::Duration;

use common::{DIM, Dir, Rng, blob, check, create, insert, open, open_with, search};
use humemdb_vector::{Metric, compared_all, drop_index};
use rusqlite::backup::Backup;
use rusqlite::{Connection, params};

fn filled(dir: &Dir, n: i64) -> (Connection, Rng) {
    let mut r = Rng(11);
    let c = open(&dir.db());
    create(&c, Metric::Cosine);
    for id in 1..=n {
        insert(&c, id, &r.vector());
    }
    (c, r)
}

/// The distinct vectors that the graph starts at.
const START: i64 = 256;

/// The whole answer for a query is right, and it came from the graph.
fn walked(c: &Connection, q: &[f32], k: usize) {
    let before = compared_all();
    let (found, of) = check(c, q, k, "walk");
    assert!(found * 10 >= of * 9, "{found} of {of}");
    assert_eq!(compared_all(), before, "every row was compared");
}

fn code_rows(c: &Connection) -> i64 {
    c.query_row("SELECT count(*) FROM humemdb_vector_i_code", [], |r| {
        r.get(0)
    })
    .unwrap()
}

#[test]
fn the_graph_starts_at_256_vectors_that_are_apart() {
    let dir = Dir::new("starts");
    let (c, mut r) = filled(&dir, START - 1);
    assert_eq!(code_rows(&c), 0);
    // copies and NULL do not count
    let copy = common::rows(&c)[&1].clone();
    for id in 1000..1100 {
        insert(&c, id, &copy);
    }
    c.execute("INSERT INTO t(id, v) VALUES(5000, NULL)", [])
        .unwrap();
    assert_eq!(code_rows(&c), 0);
    let before = compared_all();
    check(&c, &r.vector(), 10, "before the start");
    assert_eq!(compared_all(), before + 1);
    insert(&c, START, &r.vector());
    // every row with a vector, and the start point
    assert_eq!(code_rows(&c), START + 100 + 1);
    walked(&c, &r.vector(), 10);
}

#[test]
fn a_start_that_is_rolled_back_starts_again() {
    let dir = Dir::new("start-rollback");
    let (c, mut r) = filled(&dir, START - 1);
    c.execute_batch("BEGIN").unwrap();
    insert(&c, START, &r.vector());
    walked(&c, &r.vector(), 5);
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(code_rows(&c), 0);
    check(&c, &r.vector(), 5, "rolled back");
    insert(&c, START + 1, &r.vector());
    walked(&c, &r.vector(), 5);
}

#[test]
fn an_index_over_rows_that_are_there_already() {
    let dir = Dir::new("existing");
    let mut r = Rng(5);
    let c = open(&dir.db());
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT UNIQUE, v BLOB, other INTEGER)",
    )
    .unwrap();
    for id in 1..=300 {
        insert(&c, id, &r.vector());
    }
    humemdb_vector::create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    walked(&c, &r.vector(), 10);
    drop_index(&c, "i").unwrap();
    assert!(search(&c, &r.vector(), 1).is_err());
    insert(&c, 301, &r.vector());
    // a row of another length refuses the index as a whole
    c.execute("INSERT INTO t(id, v) VALUES(302, x'00000000')", [])
        .unwrap();
    assert!(humemdb_vector::create_index(&c, "i", "t", "v", DIM, Metric::Cosine).is_err());
    let left: i64 = c
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'humemdb_vector%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(left, 0);
}

#[test]
fn insert_or_replace_with_and_without_recursive_triggers() {
    for recursive in [false, true] {
        let dir = Dir::new(&format!("replace-{recursive}"));
        let (c, mut r) = filled(&dir, 300);
        c.pragma_update(None, "recursive_triggers", recursive)
            .unwrap();
        // on the key
        for id in 1..=20 {
            let v = r.vector();
            c.execute(
                "INSERT OR REPLACE INTO t(id, v) VALUES(?1, ?2)",
                params![id, blob(&v)],
            )
            .unwrap();
            assert_eq!(search(&c, &v, 1).unwrap()[0].0, id);
        }
        // on another unique column: without recursive triggers no trigger tells of the row that goes
        let v = r.vector();
        c.execute("UPDATE t SET label = 'a' WHERE id = 30", [])
            .unwrap();
        let old = common::rows(&c)[&30].clone();
        c.execute(
            "INSERT OR REPLACE INTO t(id, label, v) VALUES(400, 'a', ?1)",
            [blob(&v)],
        )
        .unwrap();
        assert!(
            search(&c, &old, 100).unwrap().iter().all(|g| g.0 != 30),
            "a replaced row"
        );
        check(&c, &old, 10, "replaced");
        check(&c, &v, 10, "new");
        // the key of the row that went can be used again
        insert(&c, 30, &old);
        assert_eq!(search(&c, &old, 1).unwrap()[0].0, 30);
    }
}

/// A row that REPLACE removes over another unique column has no delete trigger: the writes that follow take it out of the graph.
#[test]
fn rows_replaced_on_another_column_do_not_pile_up() {
    let dir = Dir::new("replaced-many");
    let (c, mut r) = filled(&dir, 300);
    for i in 0..1000 {
        c.execute(
            "INSERT OR REPLACE INTO t(label, v) VALUES('a', ?1)",
            [blob(&r.vector())],
        )
        .unwrap();
        // and an update that puts one row in the place of another
        if i % 10 == 0 {
            c.execute(
                "UPDATE OR REPLACE t SET label = 'a', v = ?1 WHERE id = ?2",
                params![blob(&r.vector()), 1 + i / 10],
            )
            .unwrap();
        }
    }
    let live = common::rows(&c).len() as i64;
    assert!(live <= 301, "{live}");
    let nodes = code_rows(&c);
    assert!(
        nodes <= live + live / 6 + 1,
        "{nodes} nodes for {live} rows"
    );
    for _ in 0..20 {
        walked(&c, &r.vector(), 10);
    }
}

/// How many of 30 walks of an l2 index find 9 of the 10 rows that comparing every row finds.
fn right_walks(dir: &Dir, c: &Connection, mut query: impl FnMut() -> Vec<f32>) -> usize {
    let exact = open_with(&dir.db(), usize::MAX, 0);
    (0..30)
        .filter(|_| {
            let q = query();
            let right = search(&exact, &q, 10).unwrap();
            let before = compared_all();
            let got = search(c, &q, 10).unwrap();
            assert_eq!(compared_all(), before, "every row was compared");
            got.iter().filter(|g| right.contains(g)).count() >= 9
        })
        .count()
}

/// Positions in metres, say: large numbers that are close to each other beside their length.
#[test]
fn l2_data_far_from_the_origin_starts_a_graph() {
    let dir = Dir::new("offset");
    let mut r = Rng(3);
    let c = open(&dir.db());
    create(&c, Metric::L2);
    let mut at = || -> Vec<f32> {
        r.vector()
            .iter()
            .map(|x| 5_000_000.0 + x * 4000.0)
            .collect()
    };
    for id in 1..=400 {
        insert(&c, id, &at());
    }
    assert_eq!(code_rows(&c), 400 + 1);
    let found = right_walks(&dir, &c, at);
    assert!(found >= 27, "{found}");
}

#[cfg(unix)]
#[test]
fn a_file_put_in_the_place_of_another_gets_a_copy_of_its_own() {
    let (dir, other) = (Dir::new("moved"), Dir::new("moved-other"));
    filled(&dir, 300).0.close().unwrap();
    filled(&other, 400).0.close().unwrap();
    // without a write-ahead log, whose file beside the database would be taken for the new file's
    let plain = |path: &std::path::Path| {
        let c = open(path);
        c.query_row("PRAGMA journal_mode = DELETE", [], |_| Ok(()))
            .unwrap();
        c
    };
    plain(&other.db()).close().unwrap();
    let mut r = Rng(23);
    let old = plain(&dir.db());
    walked(&old, &r.vector(), 10);
    std::fs::rename(other.db(), dir.db()).unwrap();
    // `old` is still open on the file that was there, and holds its copy
    let c = plain(&dir.db());
    walked(&c, &r.vector(), 10);
}

/// Nothing is dropped by its name alone, and nothing outside the database of the index.
#[test]
fn drop_index_drops_only_an_index() {
    let dir = Dir::new("drop-only");
    let (c, _) = filled(&dir, 40);
    c.execute_batch(
        "CREATE TABLE humemdb_vector_items_code(x); CREATE TABLE humemdb_vector_items_meta(k, v);
         CREATE TEMP TABLE humemdb_vector_i_code(x);",
    )
    .unwrap();
    assert!(drop_index(&c, "items").is_err());
    assert!(drop_index(&c, "none").is_err());
    drop_index(&c, "i").unwrap();
    let left: i64 = c
        .query_row(
            "SELECT (SELECT count(*) FROM main.sqlite_schema WHERE name LIKE 'humemdb_vector_items%') \
             + (SELECT count(*) FROM temp.sqlite_schema WHERE name = 'humemdb_vector_i_code')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(left, 3);
}

/// An error that rolls the whole transaction back from inside a write of the index is returned, not waited on.
#[test]
fn a_full_database_fails_the_write_and_no_more() {
    let dir = Dir::new("full");
    let (c, mut r) = filled(&dir, 300);
    let pages: i64 = c.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
    c.query_row(
        &format!("PRAGMA max_page_count = {}", pages + 3),
        [],
        |_| Ok(()),
    )
    .unwrap();
    let mut id = 1000;
    let error = loop {
        id += 1;
        if let Err(e) = c.execute(
            "INSERT INTO t(id, v) VALUES(?1, ?2)",
            params![id, blob(&r.vector())],
        ) {
            break e;
        }
        assert!(id < 100_000, "the database never filled");
    };
    assert!(error.to_string().contains("full"), "{error}");
    c.query_row("PRAGMA max_page_count = 1000000", [], |_| Ok(()))
        .unwrap();
    insert(&c, id, &r.vector());
    walked(&c, &r.vector(), 10);
}

/// A name that looks like the start of the index's own tables.
#[test]
fn an_index_named_like_its_tables_is_walked() {
    let dir = Dir::new("prefixed");
    let mut r = Rng(3);
    let c = open(&dir.db());
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    for id in 1..=300 {
        insert(&c, id, &r.vector());
    }
    humemdb_vector::create_index(&c, "humemdb_vector_docs", "t", "v", DIM, Metric::Cosine).unwrap();
    let before = compared_all();
    let found: i64 = c
        .query_row(
            "SELECT count(*) FROM humemdb_vector_search('humemdb_vector_docs', ?1, 10)",
            [blob(&r.vector())],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!((found, compared_all()), (10, before));
}

/// SQLite's incremental writes of a blob run no trigger: the indexed column cannot be opened for them.
#[test]
fn a_vector_cannot_be_rewritten_behind_the_index() {
    let dir = Dir::new("blob-write");
    let (c, _) = filled(&dir, 40);
    let e = c.blob_open(rusqlite::MAIN_DB, "t", "v", 1, false).err();
    assert!(e.is_some_and(|e| e.to_string().contains("indexed column")));
    c.blob_open(rusqlite::MAIN_DB, "t", "v", 1, true).unwrap();
    drop_index(&c, "i").unwrap();
    c.blob_open(rusqlite::MAIN_DB, "t", "v", 1, false).unwrap();
}

#[test]
fn an_exclusive_lock_is_refused() {
    let dir = Dir::new("exclusive");
    let (c, mut r) = filled(&dir, 40);
    c.close().unwrap();
    let c = open(&dir.db());
    c.query_row("PRAGMA locking_mode = EXCLUSIVE", [], |_| Ok(()))
        .unwrap();
    let e = c
        .execute("INSERT INTO t(id, v) VALUES(99, ?1)", [blob(&r.vector())])
        .unwrap_err();
    assert!(e.to_string().contains("EXCLUSIVE"), "{e}");
}

#[test]
fn delete_without_where_and_again() {
    let dir = Dir::new("delete-all");
    let (c, mut r) = filled(&dir, 300);
    c.execute("DELETE FROM t", []).unwrap();
    assert!(search(&c, &r.vector(), 10).unwrap().is_empty());
    assert_eq!(code_rows(&c), 1, "the start point only");
    for id in 1..=50 {
        insert(&c, id, &r.vector());
    }
    walked(&c, &r.vector(), 10);
}

#[test]
fn an_update_of_the_vector_and_of_the_key() {
    let dir = Dir::new("update");
    let (c, mut r) = filled(&dir, 300);
    let v = r.vector();
    c.execute("UPDATE t SET v = ?1 WHERE id = 5", [blob(&v)])
        .unwrap();
    assert_eq!(search(&c, &v, 1).unwrap()[0].0, 5);
    c.execute("UPDATE t SET id = 1005 WHERE id = 5", [])
        .unwrap();
    assert_eq!(search(&c, &v, 1).unwrap()[0].0, 1005);
    c.execute("UPDATE t SET rowid = 2005 WHERE rowid = 1005", [])
        .unwrap();
    assert_eq!(search(&c, &v, 1).unwrap()[0].0, 2005);
    assert_eq!(code_rows(&c), 301);
    walked(&c, &v, 10);
}

#[test]
fn keys_zero_and_below() {
    let dir = Dir::new("key-zero");
    let (c, mut r) = filled(&dir, 300);
    let (a, b) = (r.vector(), r.vector());
    insert(&c, 0, &a);
    insert(&c, -5, &b);
    let other = open(&dir.db());
    for _ in 0..30 {
        insert(&c, 1000 + i64::from(r.below(1 << 20) as u32), &r.vector());
        // a second connection takes each write in from the tables, the start point's links among them
        assert_eq!(search(&other, &a, 1).unwrap()[0].0, 0);
        assert_eq!(search(&other, &b, 1).unwrap()[0].0, -5);
    }
    walked(&other, &a, 10);
}

#[test]
fn null_and_wrong_vectors() {
    let dir = Dir::new("null");
    let (c, mut r) = filled(&dir, 300);
    c.execute("UPDATE t SET v = NULL WHERE id = 1", []).unwrap();
    c.execute("INSERT INTO t(id, v) VALUES(400, NULL)", [])
        .unwrap();
    assert!(
        search(&c, &r.vector(), 100)
            .unwrap()
            .iter()
            .all(|g| g.0 != 1 && g.0 != 400)
    );
    for bad in [
        "x'00000000'",
        "'text'",
        "1",
        "zeroblob(36)",
        "x'0000c07f00000000000000000000000000000000000000000000000000000000'",
    ] {
        let e = c
            .execute(&format!("INSERT INTO t(id, v) VALUES(470, {bad})"), [])
            .unwrap_err();
        assert!(e.to_string().contains("vector"), "{bad}: {e}");
    }
    // a statement that fails on its third row leaves neither the table nor the index changed
    let q = r.vector();
    let before = search(&c, &q, 60).unwrap();
    let sql = "INSERT INTO t(id, v) VALUES(470, ?1), (471, ?2), (472, x'00')";
    assert!(
        c.execute(sql, params![blob(&q), blob(&r.vector())])
            .is_err()
    );
    assert_eq!(search(&c, &q, 60).unwrap(), before);
    assert_eq!(code_rows(&c), 300);
    check(&c, &r.vector(), 10, "after the errors");
    assert!(
        c.query_row(
            "SELECT count(*) FROM humemdb_vector_search('i', x'00', 1)",
            [],
            |_| Ok(())
        )
        .is_err()
    );
    let none: i64 = c
        .query_row(
            "SELECT count(*) FROM humemdb_vector_search('i', NULL, 1)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(none, 0);
}

#[test]
fn a_zero_vector_with_cosine() {
    let dir = Dir::new("zero");
    let (c, mut r) = filled(&dir, 300);
    insert(&c, 1000, &[0.0; DIM]);
    walked(&c, &r.vector(), 10);
    check(&c, &[0.0; DIM], 10, "a zero query");
    assert_eq!(
        search(&c, &r.vector(), 301)
            .unwrap()
            .iter()
            .find(|g| g.0 == 1000)
            .unwrap()
            .1,
        1.0
    );
    c.execute("DELETE FROM t WHERE id = 1000", []).unwrap();
    check(&c, &r.vector(), 10, "after");
}

#[test]
fn l2_distances() {
    let dir = Dir::new("l2");
    let mut r = Rng(9);
    let c = open(&dir.db());
    create(&c, Metric::L2);
    for id in 1..=300 {
        insert(&c, id, &r.vector());
    }
    let v = common::rows(&c)[&7].clone();
    let got = search(&c, &v, 5).unwrap();
    assert_eq!(got[0], (7, 0.0));
    let q = r.vector();
    let mut all: Vec<(f64, i64)> = common::rows(&c)
        .iter()
        .map(|(id, v)| {
            (
                v.iter()
                    .zip(&q)
                    .map(|(a, b)| f64::from(a - b).powi(2))
                    .sum::<f64>()
                    .sqrt(),
                *id,
            )
        })
        .collect();
    all.sort_by(|a, b| a.0.total_cmp(&b.0));
    let got = search(&c, &q, 5).unwrap();
    let same = got
        .iter()
        .filter(|g| all[..5].iter().any(|a| a.1 == g.0))
        .count();
    assert!(same >= 4, "{got:?} {:?}", &all[..5]);
}

#[test]
fn allowed_ids() {
    let dir = Dir::new("allowed");
    let (c, mut r) = filled(&dir, 300);
    let q = r.vector();
    let ask = |ids: &str, k: i64| -> Vec<i64> {
        let mut s = c
            .prepare("SELECT rowid FROM humemdb_vector_search('i', ?1, ?2, ?3)")
            .unwrap();
        s.query_map(params![blob(&q), k, ids], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let some: Vec<i64> = (1..=300).step_by(3).collect();
    let got = ask(&format!("{some:?}"), 10);
    let mut best: Vec<(f64, i64)> = some
        .iter()
        .map(|id| (common::cosine(&q, &common::rows(&c)[id]), *id))
        .collect();
    best.sort_by(|a, b| a.0.total_cmp(&b.0));
    assert_eq!(got.len(), 10);
    assert!(got.iter().all(|id| some.contains(id)));
    assert!(
        got.iter()
            .filter(|id| best[..10].iter().any(|b| b.1 == **id))
            .count()
            >= 9
    );
    assert_eq!(ask("[4, 5, 9999]", 10).len(), 2);
    assert!(ask("[]", 10).is_empty());
    // a permission list that is NULL
    let none: i64 = c
        .query_row(
            "SELECT count(*) FROM humemdb_vector_search('i', ?1, 10, NULL)",
            [blob(&q)],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(none, 0);
}

#[test]
fn many_copies_of_one_vector_first() {
    let dir = Dir::new("copies-first");
    let mut r = Rng(21);
    let c = open(&dir.db());
    create(&c, Metric::Cosine);
    let one = r.vector();
    c.execute_batch("BEGIN").unwrap();
    for id in 1..=256 {
        insert(&c, id, &one);
    }
    for id in 257..=1256 {
        insert(&c, id, &r.vector());
    }
    c.execute_batch("COMMIT").unwrap();
    let (mut found, mut of) = (0, 0);
    let before = compared_all();
    for _ in 0..50 {
        let (f, o) = check(&c, &r.vector(), 10, "after 256 copies");
        found += f;
        of += o;
    }
    assert!(found * 100 >= of * 95, "{found} of {of}");
    assert!(compared_all() - before < 10);
}

#[test]
fn half_of_the_rows_identical_and_half_of_those_deleted() {
    let dir = Dir::new("half");
    let mut r = Rng(22);
    let c = open(&dir.db());
    create(&c, Metric::Cosine);
    let one = r.vector();
    c.execute_batch("BEGIN").unwrap();
    for id in 1..=2000 {
        if id % 2 == 0 {
            insert(&c, id, &one);
        } else {
            insert(&c, id, &r.vector());
        }
    }
    c.execute_batch("COMMIT").unwrap();
    c.execute("DELETE FROM t WHERE id % 4 = 0", []).unwrap();
    let before = compared_all();
    let got = search(&c, &one, 100).unwrap();
    assert_eq!(compared_all(), before, "every row was compared");
    assert_eq!(got.len(), 100);
    assert!(
        got.iter().all(|g| g.0 % 4 == 2 && g.1.abs() < 1e-9),
        "{got:?}"
    );
}

/// Rows around 40 centres. A row is found by its own vector right after its insert, and still after many more.
#[test]
fn a_row_is_found_right_after_its_insert() {
    const DIMS: usize = 64;
    let dir = Dir::new("found");
    let mut r = Rng(64);
    let c = open_with(&dir.db(), 0, 50);
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    humemdb_vector::create_index(&c, "i", "t", "v", DIMS, Metric::Cosine).unwrap();
    let mut uniform = move |scale: f32| -> Vec<f32> {
        (0..DIMS)
            .map(|_| ((r.next() >> 40) as f32 / 16_777_216.0 - 0.5) * scale)
            .collect()
    };
    let add =
        |a: &[f32], b: Vec<f32>| -> Vec<f32> { a.iter().zip(b).map(|(a, b)| a + b).collect() };
    let centres: Vec<Vec<f32>> = (0..40).map(|_| uniform(1.0)).collect();
    let rows: Vec<Vec<f32>> = (0..5000)
        .map(|i| add(&centres[i % 40], uniform(0.5)))
        .collect();
    c.execute_batch("BEGIN").unwrap();
    for (id, v) in (1..).zip(&rows) {
        insert(&c, id, v);
    }
    c.execute_batch("COMMIT").unwrap();

    let found = |id: i64, v: &[f32]| search(&c, v, 10).unwrap().iter().any(|g| g.0 == id);
    let before = compared_all();
    let mut added = Vec::new();
    for i in 0..300 {
        let old = &rows[i * 13 % rows.len()];
        let v = match i % 3 {
            0 => old.clone(),
            1 => add(old, uniform(0.02)),
            _ => add(&centres[i % 40], uniform(0.5)),
        };
        let id = 10_000 + i as i64;
        insert(&c, id, &v);
        assert!(found(id, &v), "row {id} is not found at once");
        added.push((id, v));
    }
    for (id, v) in &added {
        assert!(found(*id, v), "row {id} is not found after the others");
    }
    assert_eq!(compared_all(), before, "every row was compared");
}

/// Many rows of one vector, then most of the rows around them go: a walk still finds them all, not a few and farther rows.
#[test]
fn identical_rows_are_all_found_after_the_rows_around_them_are_deleted() {
    const DIMS: usize = 64;
    let dir = Dir::new("identical");
    let mut r = Rng(3);
    let c = open(&dir.db());
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    humemdb_vector::create_index(&c, "i", "t", "v", DIMS, Metric::Cosine).unwrap();
    let mut vector = move || -> Vec<f32> { (0..DIMS / DIM).flat_map(|_| r.vector()).collect() };
    let one = vector();
    c.execute_batch("BEGIN").unwrap();
    for id in 1..=500 {
        insert(&c, id, &one);
    }
    let others: Vec<(i64, Vec<f32>)> = (501..=5500).map(|id| (id, vector())).collect();
    for (id, v) in &others {
        insert(&c, *id, v);
    }
    // all but the farthest tenth of the other rows
    let mut near: Vec<(f64, i64)> = others
        .iter()
        .map(|(id, v)| (common::cosine(&one, v), *id))
        .collect();
    near.sort_by(|a, b| a.0.total_cmp(&b.0));
    for (_, id) in &near[..4500] {
        c.execute("DELETE FROM t WHERE id = ?1", [id]).unwrap();
    }
    c.execute_batch("COMMIT").unwrap();
    let before = compared_all();
    let got = search(&c, &one, 100).unwrap();
    assert_eq!(compared_all(), before, "every row was compared");
    let at_zero = got.iter().filter(|g| g.1.abs() < 1e-9).count();
    assert_eq!(at_zero, 100);
}

/// Rows that are nearly the same do not count for the start: codes trained on them would be of no use for what comes later.
#[test]
fn rows_that_are_nearly_the_same_do_not_start_the_graph() {
    for metric in [Metric::Cosine, Metric::L2] {
        let dir = Dir::new(&format!("near-{metric:?}"));
        let mut r = Rng(9);
        let c = open(&dir.db());
        create(&c, metric);
        let base = r.vector();
        for id in 1..=300 {
            let v: Vec<f32> = base
                .iter()
                .zip(r.vector())
                .map(|(a, b)| a + b * 2e-6)
                .collect();
            insert(&c, id, &v);
        }
        assert_eq!(code_rows(&c), 0, "{metric:?}");
        for id in 1001..=2000 {
            insert(&c, id, &r.vector());
        }
        assert_eq!(code_rows(&c), 1300 + 1, "{metric:?}");
        // the exact answers of the same index, and the walked ones
        let exact = open_with(&dir.db(), usize::MAX, 0);
        let (mut found, mut of) = (0, 0);
        for _ in 0..50 {
            let q = r.vector();
            let right = search(&exact, &q, 10).unwrap();
            let got = search(&c, &q, 10).unwrap();
            found += got.iter().filter(|g| right.contains(g)).count();
            of += right.len();
        }
        assert!(found * 10 >= of * 9, "{metric:?}: {found} of {of}");
    }
}

#[test]
fn a_backup_restored_over_the_open_file() {
    let dir = Dir::new("restored");
    let other_dir = Dir::new("restored-other");
    let (mut c, mut r) = filled(&dir, 300);
    // another file that starts as a copy of this one and then goes its own way
    let mut other = open(&other_dir.db());
    copy(&c, &mut other);
    // the memory copy of the first file takes in 20 writes
    for id in 301..=320 {
        insert(&c, id, &r.vector());
    }
    walked(&c, &r.vector(), 10);
    // the other one gets one write more, so the numbers of its log run past those the copy holds
    let new: Vec<Vec<f32>> = (0..21).map(|_| r.vector()).collect();
    for (id, v) in (401..).zip(&new) {
        insert(&other, id, v);
    }
    copy(&other, &mut c);
    for (id, v) in (401..).zip(&new) {
        assert_eq!(search(&c, v, 1).unwrap()[0].0, id);
    }
}

fn copy(from: &Connection, to: &mut Connection) {
    Backup::new(from, to)
        .unwrap()
        .run_to_completion(1000, Duration::ZERO, None)
        .unwrap();
}

#[test]
fn reopen_after_close() {
    let dir = Dir::new("reopen");
    let (c, mut r) = filled(&dir, 300);
    let q = r.vector();
    let first = search(&c, &q, 10).unwrap();
    c.close().unwrap();
    assert!(
        !dir.db().with_extension("sqlite-wal").exists(),
        "the last close cleans up"
    );
    let c = open(&dir.db());
    assert_eq!(search(&c, &q, 10).unwrap(), first);
    walked(&c, &q, 10);
    insert(&c, 500, &q);
    assert_eq!(search(&c, &q, 1).unwrap()[0].0, 500);
}

#[test]
fn a_connection_without_the_functions_cannot_write() {
    let dir = Dir::new("other");
    let (c, mut r) = filled(&dir, 40);
    let other = Connection::open(dir.db()).unwrap();
    let e = other
        .execute("INSERT INTO t(id, v) VALUES(99, ?1)", [blob(&r.vector())])
        .unwrap_err();
    assert!(e.to_string().contains("humemdb_vector_row"), "{e}");
    assert!(
        c.query_row("SELECT humemdb_vector_row('i', 1)", [], |_| Ok(()))
            .is_err()
    );
    c.execute_batch("DROP TABLE t; CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT UNIQUE, v BLOB, other INTEGER)").unwrap();
    assert!(
        search(&c, &r.vector(), 1)
            .unwrap_err()
            .to_string()
            .contains("no longer follows")
    );
}

#[test]
fn a_very_large_k_asks_for_every_row() {
    let dir = Dir::new("large-k");
    let (c, mut r) = filled(&dir, 300);
    let mut s = c
        .prepare("SELECT count(*) FROM humemdb_vector_search('i', ?1, 9223372036854775807)")
        .unwrap();
    assert_eq!(
        s.query_row([blob(&r.vector())], |r| r.get::<_, i64>(0))
            .unwrap(),
        300
    );
}

#[test]
fn names_in_other_cases_missing_columns_and_renames() {
    let dir = Dir::new("names");
    let (c, mut r) = filled(&dir, 50);
    let n: i64 = c
        .query_row(
            "SELECT count(*) FROM humemdb_vector_search('I', ?1, 3)",
            [blob(&r.vector())],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 3);
    c.execute_batch("CREATE TABLE u(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    let e = humemdb_vector::create_index(&c, "j", "u", "vv", DIM, Metric::L2).unwrap_err();
    assert!(e.to_string().contains("no column"), "{e}");
    // a column that is renamed: its old name is not read as a string
    c.execute_batch("ALTER TABLE t RENAME COLUMN v TO w")
        .unwrap();
    let e = c
        .execute("INSERT INTO t(id, w) VALUES(99, ?1)", [blob(&r.vector())])
        .unwrap_err();
    assert!(e.to_string().contains("no longer follows"), "{e}");
    assert!(
        search(&c, &r.vector(), 1)
            .unwrap_err()
            .to_string()
            .contains("no longer follows")
    );
    c.execute_batch("ALTER TABLE t RENAME COLUMN w TO v; ALTER TABLE t RENAME TO old; CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    assert!(
        search(&c, &r.vector(), 1)
            .unwrap_err()
            .to_string()
            .contains("no longer follows")
    );
    assert!(
        c.execute("INSERT INTO old(id, v) VALUES(99, ?1)", [blob(&r.vector())])
            .is_err()
    );
    drop_index(&c, "i").unwrap();
    insert(&c, 1, &r.vector());
    // a column that takes the name of the indexed one, which the triggers still watch under its new name
    humemdb_vector::create_index(&c, "i", "t", "v", DIM, Metric::L2).unwrap();
    c.execute_batch("ALTER TABLE t RENAME COLUMN v TO w; ALTER TABLE t ADD COLUMN v BLOB")
        .unwrap();
    let e = search(&c, &r.vector(), 1).unwrap_err();
    assert!(e.to_string().contains("no longer follows"), "{e}");
    drop_index(&c, "i").unwrap();
}

#[test]
fn a_row_without_an_id_does_not_stand_for_the_whole_table() {
    let dir = Dir::new("no-id");
    let (c, _) = filled(&dir, 40);
    c.execute_batch("BEGIN; UPDATE t SET other = 1").unwrap();
    let e = c
        .execute(
            "INSERT INTO humemdb_vector_row(name, id) VALUES('i', NULL)",
            [],
        )
        .unwrap_err();
    assert!(e.to_string().contains("has an id"), "{e}");
}

#[test]
fn tables_without_an_integer_key_are_refused() {
    let dir = Dir::new("keys");
    let c = open(&dir.db());
    c.execute_batch(
        "CREATE TABLE a(v BLOB); CREATE TABLE b(id TEXT PRIMARY KEY, v BLOB);
         CREATE TABLE d(id INTEGER PRIMARY KEY, v BLOB) WITHOUT ROWID; CREATE TABLE e(x INTEGER, y INTEGER, v BLOB, PRIMARY KEY(x, y));",
    )
    .unwrap();
    // `DESC` makes it a key beside the rowid, which may hold NULL and is renumbered by VACUUM
    c.execute_batch("CREATE TABLE f(id INTEGER PRIMARY KEY DESC, v BLOB)")
        .unwrap();
    for t in ["a", "b", "d", "e", "f", "none"] {
        assert!(
            humemdb_vector::create_index(&c, "i", t, "v", DIM, Metric::L2).is_err(),
            "{t}"
        );
    }
}

/// The child of the next test: writes until it is killed, inside a transaction.
#[test]
fn killed_writer_child() {
    let Some(path) = std::env::var_os("HUMEMDB_VECTOR_KILL") else {
        return;
    };
    let c = open(path.as_ref());
    // small, so that pages of the open transaction are in the log of the file when the process dies
    c.pragma_update(None, "cache_size", 10).unwrap();
    let mut r = Rng(31);
    c.execute_batch("BEGIN").unwrap();
    c.execute("DELETE FROM t WHERE id <= 100", []).unwrap();
    // until it is killed
    for id in 1000..1_000_000 {
        insert(&c, id, &r.vector());
        if id == 1300 {
            println!("written");
        }
    }
}

#[test]
fn reopen_after_a_killed_writer() {
    let dir = Dir::new("killed");
    let (c, mut r) = filled(&dir, 300);
    let q = r.vector();
    let first = search(&c, &q, 10).unwrap();
    c.close().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "killed_writer_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("HUMEMDB_VECTOR_KILL", dir.db())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let out = BufReader::new(child.stdout.take().unwrap());
    assert!(
        out.lines().any(|l| l.unwrap().contains("written")),
        "the child did not write"
    );
    child.kill().unwrap();
    child.wait().unwrap();
    let c = open(&dir.db());
    assert_eq!(search(&c, &q, 10).unwrap(), first);
    assert_eq!(code_rows(&c), 301);
    walked(&c, &q, 10);
    insert(&c, 500, &q);
    assert_eq!(search(&c, &q, 1).unwrap()[0].0, 500);
}
