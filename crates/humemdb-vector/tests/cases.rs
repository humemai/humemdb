//! The writes and vectors that are easy to get wrong.

mod common;

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::Duration;

use common::{DIM, Dir, Rng, blob, check, create, insert, nearest, open, open_with, search};
use humemdb_vector::{
    GraphSettings, Metric, Tuning, VectorType, Vectors, compared_all, create_index,
    create_index_with, drop_index, graph_settings, register_tuned, vector_type,
};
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
    // a node for each different vector, and the start point; the copies share the node of their row
    assert_eq!(code_rows(&c), START + 1);
    let copies: i64 = c
        .query_row("SELECT count(*) FROM humemdb_vector_i_same", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(copies, 100);
    walked(&c, &r.vector(), 10);
}

#[test]
fn a_start_that_is_rolled_back_starts_again() {
    let dir = Dir::new("start-rollback");
    let (c, mut r) = filled(&dir, START - 1);
    c.execute_batch("BEGIN").unwrap();
    // so many that a search has the next write put them into the graph
    for id in START..START + 1_100 {
        insert(&c, id, &r.vector());
    }
    check(&c, &r.vector(), 5, "the rows wait");
    assert_eq!(code_rows(&c), 0);
    insert(&c, START + 1_100, &r.vector());
    assert_eq!(code_rows(&c), START + 1_101);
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

/// Rows so far out that all of them have one code: only their vectors tell which is the nearest, so all of them are read.
#[test]
fn the_nearest_of_many_rows_of_one_code_is_found() {
    let dir = Dir::new("one-code");
    let c = open(&dir.db());
    create(&c, Metric::L2);
    let mut r = Rng(12);
    for id in 1..=300 {
        insert(&c, id, &r.vector());
    }
    let far = |i: i64| -> Vec<f32> { vec![1e17 + i as f32 * 1e12; DIM] };
    for i in 0..100 {
        insert(&c, 1000 + i, &far(i));
    }
    let before = compared_all();
    for i in 0..100 {
        assert_eq!(search(&c, &far(i), 1).unwrap()[0].0, 1000 + i);
    }
    assert_eq!(compared_all(), before);
}

/// A connection whose view is older than the copy in memory, of a row that was another in that view and then changed back.
#[test]
fn a_row_changed_and_changed_back_is_found_in_the_view_between() {
    let dir = Dir::new("back");
    let (c, mut r) = filled(&dir, 300);
    let reader = open(&dir.db());
    let was = r.vector();
    // the farthest from it: a walk that ranks row 5 by `was` does not come near it
    let between: Vec<f32> = was.iter().map(|x| -x).collect();
    let set = |v: &[f32]| {
        c.execute("UPDATE t SET v = ?1 WHERE id = 5", [blob(v)])
            .unwrap();
    };
    set(&was);
    search(&reader, &was, 1).unwrap();
    set(&between);
    reader.execute_batch("BEGIN").unwrap();
    reader
        .query_row("SELECT count(*) FROM t", [], |_| Ok(()))
        .unwrap();
    set(&was);
    walked(&reader, &between, 1);
    assert_eq!(search(&reader, &between, 1).unwrap()[0].0, 5);
    reader.execute_batch("COMMIT").unwrap();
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
    (0..30)
        .filter(|_| {
            let q = query();
            let right = nearest(c, &q, 10, Metric::L2);
            let before = compared_all();
            let got = search(c, &q, 10).unwrap();
            assert_eq!(
                compared_all(),
                before,
                "every row was compared {}",
                dir.db().display()
            );
            got.iter().filter(|g| right.contains(&g.0)).count() >= 9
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

/// An error that rolls the whole transaction back from inside a write of the index is returned, not waited on, and the index is
/// right afterwards, on the same connection and on a new one.
#[test]
fn a_full_database_fails_the_write_and_no_more() {
    for in_transaction in [false, true] {
        let dir = Dir::new(&format!("full-{in_transaction}"));
        let (c, mut r) = filled(&dir, 300);
        let pages: i64 = c.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
        c.query_row(
            &format!("PRAGMA max_page_count = {}", pages + 3),
            [],
            |_| Ok(()),
        )
        .unwrap();
        if in_transaction {
            c.execute_batch("BEGIN").unwrap();
        }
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
        if in_transaction && !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap();
        }
        c.query_row("PRAGMA max_page_count = 1000000", [], |_| Ok(()))
            .unwrap();
        insert(&c, id, &r.vector());
        walked(&c, &r.vector(), 10);
        c.close().unwrap();
        walked(&open(&dir.db()), &r.vector(), 10);
    }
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
fn a_computed_vector_follows_the_columns_it_is_computed_from() {
    let dir = Dir::new("computed");
    let c = open(&dir.db());
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, j TEXT, v AS (vector_from_json(j)));
         INSERT INTO t(id, j) VALUES (1, '[1, 0]'), (2, '[0, 1]')",
    )
    .unwrap();
    create_index(&c, "i", "t", "v", 2, Metric::Cosine).unwrap();
    for id in 3..400 {
        c.execute(
            "INSERT INTO t(id, j) VALUES (?1, ?2)",
            params![id, format!("[-1, {id}]")],
        )
        .unwrap();
    }
    c.execute("UPDATE t SET j = '[1, 0.001]' WHERE id = 300", [])
        .unwrap();
    let nearest = search(&c, &[1.0, 0.0], 2).unwrap();
    assert_eq!(nearest.iter().map(|n| n.0).collect::<Vec<_>>(), [1, 300]);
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

/// A join has a row many times: its id is kept once, and not only at the end.
#[test]
fn an_allowed_id_that_comes_often_is_kept_once() {
    let dir = Dir::new("often");
    let c = open(&dir.db());
    let ids: Vec<u8> = c
        .query_row(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 299999)
             SELECT humemdb_vector_ids(i * 7 % 1000) FROM n",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ids, common::ids(&(0..1000).collect::<Vec<i64>>()));
}

#[test]
fn allowed_ids() {
    let dir = Dir::new("allowed");
    let (c, mut r) = filled(&dir, 300);
    let q = r.vector();
    let ask = |ids: &[i64], k: i64| -> Vec<i64> {
        let mut s = c
            .prepare("SELECT rowid FROM humemdb_vector_search('i', ?1, ?2, ?3)")
            .unwrap();
        s.query_map(params![blob(&q), k, common::ids(ids)], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let some: Vec<i64> = (1..=300).step_by(3).collect();
    let got = ask(&some, 10);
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
    assert_eq!(ask(&[9999, 5, 4, 5], 10).len(), 2);
    assert!(ask(&[], 10).is_empty());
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

/// An index made over a table of many copies, more than the build holds at a time.
#[test]
fn an_index_made_over_many_copies_has_all_of_them() {
    let dir = Dir::new("build-copies");
    let mut r = Rng(23);
    let c = open(&dir.db());
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    let copied: Vec<Vec<f32>> = (0..3).map(|_| r.vector()).collect();
    c.execute_batch("BEGIN").unwrap();
    for id in 1..=12000 {
        insert(&c, id, &copied[id as usize % 3]);
    }
    for id in 12001..=13000 {
        insert(&c, id, &r.vector());
    }
    c.execute_batch("COMMIT").unwrap();
    humemdb_vector::create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    for (at, one) in (0..).zip(&copied) {
        let before = compared_all();
        let got = search(&c, one, 4000).unwrap();
        assert_eq!(compared_all(), before, "every row was compared");
        assert_eq!(got.len(), 4000);
        assert!(
            got.iter().all(|g| g.0 % 3 == at && g.1.abs() < 1e-9),
            "the copies of vector {at}"
        );
    }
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
        let (mut found, mut of) = (0, 0);
        for _ in 0..50 {
            let q = r.vector();
            let right = nearest(&c, &q, 10, metric);
            let got = search(&c, &q, 10).unwrap();
            found += got.iter().filter(|g| right.contains(&g.0)).count();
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
    // what the index does not follow, it can
    assert_eq!(other.execute("UPDATE t SET other = 1", []).unwrap(), 40);
    assert!(
        other
            .execute("UPDATE t SET oid = 98 WHERE id = 1", [])
            .is_err()
    );
    assert!(
        c.query_row("SELECT humemdb_vector_row('i')", [], |_| Ok(()))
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
fn a_table_named_like_a_part_of_the_index_takes_no_write() {
    let dir = Dir::new("shadow");
    let (c, mut r) = filled(&dir, 300);
    // the name of the function, which no table stands in for
    c.execute_batch("CREATE TABLE humemdb_vector_row(name, id, whole, incarnation)")
        .unwrap();
    let v = r.vector();
    insert(&c, 301, &v);
    assert_eq!(search(&c, &v, 1).unwrap()[0].0, 301);
    c.execute_batch("CREATE TABLE humemdb_vector_transaction(x)")
        .unwrap();
    let e = c
        .execute("INSERT INTO t(id, v) VALUES(302, ?1)", [blob(&v)])
        .unwrap_err();
    assert!(e.to_string().contains("humemdb_vector_transaction"), "{e}");
    // nor does one that would take the row that says to listen
    c.execute_batch(
        "DROP TABLE humemdb_vector_transaction; CREATE TABLE humemdb_vector_transaction(humemdb_listens)",
    )
    .unwrap();
    let e = c
        .execute("INSERT INTO t(id, v) VALUES(302, ?1)", [blob(&v)])
        .unwrap_err();
    assert!(e.to_string().contains("humemdb_vector_transaction"), "{e}");
    let rows: i64 = c
        .query_row("SELECT count(*) FROM humemdb_vector_transaction", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(rows, 0);
    // a temporary table of that name is not in the way
    c.execute_batch(
        "DROP TABLE humemdb_vector_transaction; CREATE TEMP TABLE humemdb_vector_transaction(humemdb_listens)",
    )
    .unwrap();
    c.execute("INSERT INTO t(id, v) VALUES(302, ?1)", [blob(&v)])
        .unwrap();
    // a view under the name of the search is refused when an index is made
    c.execute_batch(
        "DROP TABLE humemdb_vector_transaction; CREATE VIEW Humemdb_Vector_Search AS SELECT 1",
    )
    .unwrap();
    let e = create_index(&c, "j", "t", "v", DIM, Metric::L2).unwrap_err();
    assert!(e.to_string().contains("Humemdb_Vector_Search"), "{e}");
}

#[test]
fn a_table_that_only_looks_like_a_meta_table_is_not_dropped() {
    let dir = Dir::new("looks");
    let c = open(&dir.db());
    c.execute_batch(
        "CREATE TABLE humemdb_vector_i_meta(k TEXT PRIMARY KEY, v);
         INSERT INTO humemdb_vector_i_meta VALUES('mine', 1)",
    )
    .unwrap();
    assert!(drop_index(&c, "i").is_err());
    let rows: i64 = c
        .query_row("SELECT count(*) FROM humemdb_vector_i_meta", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(rows, 1);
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

/// Numbers coded with a range of their own do not go stale: rows of another size or place than the first are found as well.
#[test]
fn rows_unlike_the_first_ones_are_found_as_well() {
    // (name, metric, one row far out among the first, scale of the later rows, their offset, one dimension larger than the others)
    for (name, metric, outlier, scale, offset, wide) in [
        ("same", Metric::L2, 0.0, 1.0, 0.0, 1.0),
        ("larger", Metric::L2, 0.0, 100.0, 0.0, 1.0),
        ("smaller", Metric::L2, 0.0, 0.01, 0.0, 1.0),
        ("offset", Metric::L2, 0.0, 1.0, 100.0, 1.0),
        ("outlier", Metric::L2, 1e6, 1.0, 0.0, 1.0),
        ("turned", Metric::Cosine, 0.0, 1.0, 2.0, 1.0),
        ("wide-l2", Metric::L2, 0.0, 1.0, 0.0, 100.0),
        ("wide-cosine", Metric::Cosine, 0.0, 1.0, 0.0, 100.0),
    ] {
        let dir = Dir::new(&format!("unlike-{name}"));
        let mut r = Rng(3);
        let c = open(&dir.db());
        create(&c, metric);
        let mut at = |scale: f32, offset: f32| -> Vec<f32> {
            let mut v: Vec<f32> = r.vector().iter().map(|x| offset + x * scale).collect();
            v[0] *= wide;
            v
        };
        c.execute_batch("BEGIN").unwrap();
        let mut id = 0;
        if outlier != 0.0 {
            id += 1;
            insert(&c, id, &[outlier; DIM]);
        }
        for _ in 0..256 {
            id += 1;
            insert(&c, id, &at(1.0, 0.0));
        }
        for _ in 0..2000 {
            id += 1;
            insert(&c, id, &at(scale, offset));
        }
        c.execute_batch("COMMIT").unwrap();
        let found = if metric == Metric::L2 {
            right_walks(&dir, &c, || at(scale, offset))
        } else {
            (0..30)
                .filter(|_| {
                    let before = compared_all();
                    let (found, of) = check(&c, &at(scale, offset), 10, name);
                    assert_eq!(compared_all(), before, "{name}: every row was compared");
                    found + 1 >= of
                })
                .count()
        };
        assert!(found >= 27, "{name}: {found} of 30");
    }
}

/// The start point and the l2 center are set once, from the first rows. Data that moves on, until no row is left that is like the
/// first ones, is still found: each step puts a row a little further away and deletes the oldest.
#[test]
fn rows_that_move_away_from_the_first_ones_step_by_step_are_found() {
    for metric in [Metric::L2, Metric::Cosine] {
        let dir = Dir::new(&format!("moves-{metric:?}"));
        let mut r = Rng(11);
        let c = open(&dir.db());
        create(&c, metric);
        let at = |r: &mut Rng, id: i64| -> Vec<f32> {
            let away = id as f32 * 0.01;
            r.vector()
                .iter()
                .enumerate()
                .map(|(d, x)| x + if d % 2 == 0 { away } else { -away })
                .collect()
        };
        let window = 1000;
        for id in 1..=8 * window {
            let v = at(&mut r, id);
            insert(&c, id, &v);
            if id > window {
                c.execute("DELETE FROM t WHERE id = ?1", [id - window])
                    .unwrap();
            }
            if id % (2 * window) == 0 {
                let right = (0..30)
                    .filter(|i| {
                        let q = at(&mut r, id - i * 30);
                        let want = nearest(&c, &q, 10, metric);
                        let before = compared_all();
                        let got = search(&c, &q, 10).unwrap();
                        assert_eq!(compared_all(), before, "every row was compared");
                        got.iter().filter(|g| want.contains(&g.0)).count() >= 9
                    })
                    .count();
                println!("{metric:?} after {id} rows: {right} of 30");
                assert!(right >= 27, "{metric:?} after {id} rows: {right} of 30");
            }
        }
    }
}

/// An embedding that failed is often all zeros. For cosine such a row is at distance 1 from everything: many of them do not take the
/// places of nearer rows, also where those are not very near.
#[test]
fn many_zero_vectors_with_cosine_push_no_row_out() {
    let dir = Dir::new("zeros");
    let mut r = Rng(5);
    let c = open(&dir.db());
    create(&c, Metric::Cosine);
    let at = |r: &mut Rng, first: f32| {
        let mut v: Vec<f32> = r.vector().iter().map(|x| x * 0.1).collect();
        v[0] += first;
        v
    };
    for id in 1..=400 {
        insert(&c, id, &at(&mut r, 1.0));
        insert(&c, 1000 + id, &[0.0; DIM]);
        // a few rows on the other side of zero, where nothing of the rest is
        if id % 10 == 0 {
            insert(&c, 500 + id, &at(&mut r, -1.0));
        }
    }
    for (first, second) in [(0.3, 1.0), (-0.3, 1.0), (-1.0, 0.0), (-1.0, 1.0)] {
        let mut right = 0;
        for _ in 0..30 {
            let mut q = at(&mut r, first);
            q[1] += second;
            let want = nearest(&c, &q, 10, Metric::Cosine);
            assert!(want.iter().all(|id| *id < 1000), "{want:?}");
            let before = compared_all();
            let got = search(&c, &q, 10).unwrap();
            assert_eq!(compared_all(), before, "every row was compared");
            right += usize::from(got.iter().filter(|g| want.contains(&g.0)).count() >= 9);
        }
        println!("{first} {second}: {right} of 30");
        assert!(right >= 27, "{first} {second}: {right} of 30");
    }
}

/// The ways SQLite writes an integer: in a record, 8 bytes; as a key of a row, in groups of 7 bits.
fn as_sqlite_writes(id: i64) -> [Vec<u8>; 2] {
    let mut varint = vec![(id & 0x7f) as u8];
    let mut rest = id >> 7;
    while rest > 0 {
        varint.insert(0, (rest & 0x7f) as u8 | 0x80);
        rest >>= 7;
    }
    [id.to_be_bytes().to_vec(), varint]
}

/// With `secure_delete`, which HumemDB sets, nothing of a deleted row is left in the file: not its vector, its code, or its id.
#[test]
fn a_deleted_row_leaves_nothing_in_the_file() {
    // fewer rows than the graph starts at, and more
    for rows in [10i64, 400] {
        let dir = Dir::new(&format!("erased-{rows}"));
        let mut r = Rng(29);
        let c = open(&dir.db());
        c.query_row("PRAGMA secure_delete = ON", [], |_| Ok(()))
            .unwrap();
        create(&c, Metric::L2);
        // ids whose bytes are not found by chance
        let id = |n: i64| 0x005a_c3e1_9b7d_4000 + n;
        for n in 0..rows {
            insert(&c, id(n), &r.vector());
        }
        let vectors = common::rows(&c);
        let mut traces: Vec<(String, Vec<u8>)> = Vec::new();
        // some deleted, one set to NULL, one given another vector
        let gone: Vec<i64> = (0..rows).step_by(3).map(id).collect();
        for &g in gone.iter().chain([&id(1), &id(2)]) {
            traces.push((format!("vector of {g}"), blob(&vectors[&g])));
            let code: Option<Vec<u8>> = c
                .query_row(
                    "SELECT code FROM humemdb_vector_i_code WHERE id = ?1",
                    [g],
                    |r| r.get(0),
                )
                .ok();
            traces.extend(code.map(|code| (format!("code of {g}"), code)));
        }
        let mut ids = Vec::new();
        for &g in &gone {
            ids.extend(as_sqlite_writes(g).map(|b| (format!("id {g}"), b)));
            c.execute("DELETE FROM t WHERE id = ?1", [g]).unwrap();
        }
        c.execute("UPDATE t SET v = NULL WHERE id = ?1", [id(1)])
            .unwrap();
        c.execute(
            "UPDATE t SET v = ?1 WHERE id = ?2",
            params![blob(&r.vector()), id(2)],
        )
        .unwrap();
        c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();
        let file = std::fs::read(dir.db()).unwrap();
        let left = |file: &[u8], traces: &[(String, Vec<u8>)]| -> Vec<String> {
            traces
                .iter()
                .filter(|(_, b)| file.windows(b.len()).any(|w| w == b))
                .map(|t| t.0.clone())
                .collect()
        };
        assert_eq!(left(&file, &traces), Vec::<String>::new(), "{rows} rows");
        // SQLite keeps the keys of deleted rows of a table, the caller's own too, to steer by in its b-tree until the pages are
        // written anew: ids are looked for after a VACUUM, which shows that no row holds one
        c.execute_batch("VACUUM; PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let file = std::fs::read(dir.db()).unwrap();
        assert_eq!(left(&file, &ids), Vec::<String>::new(), "{rows} rows");
        // the point where a walk starts is no row's code
        let copies: i64 = c
            .query_row(
                "SELECT count(*) FROM humemdb_vector_i_code WHERE slot > 0 AND code = \
                 (SELECT code FROM humemdb_vector_i_code WHERE slot = 0)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(copies, 0);
    }
}

// Compare against the live table, including the distance of each returned ID.
// The 1% filter takes the exact path. At 10% the index compares codes, and
// without a filter it walks the graph. Only the latter two can stop early.
fn check_rescoring(c: &Connection, metric: Metric, q: &[f32], expected: i64) {
    let metric = match metric {
        Metric::Cosine => "cosine",
        Metric::L2 => "l2",
    };
    for divisor in [1, 10, 100] {
        let live: Vec<(i64, f64)> = c
            .prepare_cached(
                "SELECT id, vector_distance(v, ?1, ?2) FROM t
                 WHERE id % ?3 = 0 ORDER BY 2, id",
            )
            .unwrap()
            .query_map(params![blob(q), metric, divisor], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(live[0].0, expected);
        let allowed = common::ids(&live.iter().map(|(id, _)| *id).collect::<Vec<_>>());
        for k in [3, 10] {
            let before = compared_all();
            let got = if divisor == 1 {
                search(c, q, k).unwrap()
            } else {
                c.prepare_cached(
                    "SELECT rowid, distance FROM humemdb_vector_search('i', ?1, ?2, ?3)",
                )
                .unwrap()
                .query_map(params![blob(q), k as i64, allowed], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
            };
            assert_eq!(compared_all() - before, u64::from(divisor == 100));
            assert_eq!(got.len(), k);
            assert_eq!(got[0], live[0]);
            assert!(got.windows(2).all(|pair| pair[0].1 < pair[1].1));
            assert!(got.iter().all(|hit| live.contains(hit)));
            if divisor == 100 {
                assert_eq!(got, live[..k]);
            }
        }
    }
}

fn width(quantization_bits: u8) -> GraphSettings {
    GraphSettings {
        quantization_bits,
        ..GraphSettings::default()
    }
}

#[test]
fn rescoring_after_edits_and_reopen() {
    for metric in [Metric::Cosine, Metric::L2] {
        for bits in [4, 8, 32] {
            let dir = Dir::new("edited-rescoring");
            let mut rng = Rng(1228);
            let c = Connection::open(dir.db()).unwrap();
            register_tuned(
                &c,
                Tuning {
                    build_threads: 1,
                    ..Tuning::default()
                },
            )
            .unwrap();
            c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
                .unwrap();
            for id in 1..=2400 {
                insert(&c, id, &rng.vector());
            }
            c.execute_batch("COMMIT").unwrap();
            create_index_with(&c, "i", "t", "v", DIM, metric, width(bits)).unwrap();
            let moved = rng.vector();
            let reused = rng.vector();
            c.execute_batch("BEGIN").unwrap();
            c.execute("UPDATE t SET v = ?1 WHERE id = 100", [blob(&moved)])
                .unwrap();
            c.execute("DELETE FROM t WHERE id IN (200, 300)", [])
                .unwrap();
            insert(&c, 300, &reused);
            c.execute_batch("COMMIT; BEGIN").unwrap();
            c.execute("UPDATE t SET v = ?1 WHERE id = 100", [blob(&reused)])
                .unwrap();
            c.execute("DELETE FROM t WHERE id = 300", []).unwrap();
            insert(&c, 200, &moved);
            c.execute_batch("ROLLBACK").unwrap();

            assert_eq!(Tuning::default().miss_floor, 20);
            let check = |c: Connection| {
                assert_eq!(graph_settings(&c, "i").unwrap(), width(bits));
                assert_eq!(
                    c.query_row("SELECT count(*) FROM t WHERE id = 200", [], |r| r
                        .get::<_, i64>(0))
                        .unwrap(),
                    0
                );
                check_rescoring(&c, metric, &moved, 100);
                check_rescoring(&c, metric, &reused, 300);
                if bits == 8 {
                    let short = Connection::open(dir.db()).unwrap();
                    register_tuned(
                        &short,
                        Tuning {
                            miss_floor: 5,
                            ..Tuning::default()
                        },
                    )
                    .unwrap();
                    check_rescoring(&short, metric, &moved, 100);
                    check_rescoring(&short, metric, &reused, 300);
                }
            };
            check(c);
            let reopened = Connection::open(dir.db()).unwrap();
            register_tuned(&reopened, Tuning::default()).unwrap();
            check(reopened);
        }
    }
}

#[test]
fn code_width_is_per_index_and_survives_reopen() {
    let dir = Dir::new("widths");
    let c = open_with(&dir.db(), 400, 400);
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    assert_eq!(graph_settings(&c, "missing").unwrap(), width(8));
    let widths = GraphSettings::QUANTIZATION_BITS;
    let mut r = Rng(8);
    for id in 1..=300 {
        insert(&c, id, &r.vector());
    }
    for bits in widths {
        let name = format!("i{bits}");
        create_index_with(&c, &name, "t", "v", DIM, Metric::L2, width(bits)).unwrap();
    }
    let q = r.vector();
    insert(&c, 301, &q);
    let check = |c: &Connection, expected: i64| {
        for bits in widths {
            let name = format!("i{bits}");
            assert_eq!(graph_settings(c, &name).unwrap(), width(bits));
            let (min, max): (i64, i64) = c.query_row(
                &format!("SELECT min(length(code)), max(length(code)) FROM humemdb_vector_{name}_code"),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            ).unwrap();
            assert_eq!(min, max);
            // a spherical code has 6 bytes of corrections beside its numbers, a MinMax code 20 of its range
            let beside = match bits {
                1 | 2 => 6,
                4 | 8 => 20,
                _ => 0,
            };
            assert_eq!(min, beside + DIM as i64 * i64::from(bits) / 8);
            let actual: (i64, f64) = c
                .query_row(
                    "SELECT rowid, distance FROM humemdb_vector_search(?1, ?2, 1)",
                    params![name, blob(&q)],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(actual, (expected, 0.0));
        }
    };
    check(&c, 301);
    drop(c);
    let c = open_with(&dir.db(), 400, 400);
    check(&c, 301);
    c.execute("UPDATE t SET v = ?1 WHERE id = 301", [blob(&r.vector())])
        .unwrap();
    insert(&c, 302, &q);
    check(&c, 302);
    drop(c);
    check(&open_with(&dir.db(), 400, 400), 302);
}

#[test]
fn malformed_widths_are_refused_by_graph_operations() {
    let dir = Dir::new("bad-widths");
    let (c, mut r) = filled(&dir, 300);
    for (format, bits) in [(2, 1), (6, 3)] {
        c.execute(
            "UPDATE humemdb_vector_i_meta SET v = ?1 WHERE k = 'format'",
            [format],
        )
        .unwrap();
        c.execute(
            "INSERT OR REPLACE INTO humemdb_vector_i_meta VALUES('bits', ?1)",
            [bits],
        )
        .unwrap();
        assert!(search(&c, &r.vector(), 1).is_err());
        assert!(
            c.execute("INSERT INTO t(id, v) VALUES(999, ?1)", [blob(&r.vector())])
                .is_err()
        );
    }
    c.execute_batch("UPDATE humemdb_vector_i_meta SET v = 6 WHERE k = 'format'; UPDATE humemdb_vector_i_meta SET v = 2 WHERE k = 'bits'; DELETE FROM humemdb_vector_i_meta WHERE k = 'type'")
        .unwrap();
    assert!(search(&c, &r.vector(), 1).is_err());
    c.execute_batch("DELETE FROM humemdb_vector_i_meta WHERE k IN ('bits', 'format')")
        .unwrap();
    assert_eq!(graph_settings(&c, "i").unwrap(), width(8));
    assert!(search(&c, &r.vector(), 1).is_err());
}

#[test]
fn an_index_of_another_format_is_refused() {
    let dir = Dir::new("newer");
    let (c, mut r) = filled(&dir, 300);
    // 2 to 5 are those of 0.12.0 and before
    for (format, says) in [
        (8, "newer"),
        // that of codes of 1 and 2 bits, which this index does not have
        (7, "damaged"),
        (5, "create it again"),
        (4, "create it again"),
        (3, "create it again"),
        (2, "create it again"),
        (1, "create it again"),
    ] {
        c.execute(
            "UPDATE humemdb_vector_i_meta SET v = ?1 WHERE k = 'format'",
            [format],
        )
        .unwrap();
        for e in [
            search(&c, &r.vector(), 1).unwrap_err(),
            c.execute("INSERT INTO t(id, v) VALUES(999, ?1)", [blob(&r.vector())])
                .unwrap_err(),
        ] {
            assert!(e.to_string().contains(says), "{e}");
        }
    }
    // one of the first format has no table of rows that wait, and the formats before this one have another log
    c.execute_batch(
        "DROP TABLE humemdb_vector_i_wait; DROP TABLE humemdb_vector_i_log; \
         CREATE TABLE humemdb_vector_i_log(seq INTEGER PRIMARY KEY, token INTEGER NOT NULL, slots BLOB, gone INTEGER)",
    )
    .unwrap();
    drop_index(&c, "i").unwrap();
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    walked(&c, &r.vector(), 10);
}

/// A graph that cannot code the query is left: the search reads the rows, and so does the next one.
#[test]
fn a_filtered_search_that_cannot_use_the_graph_reads_the_rows() {
    let dir = Dir::new("no-code");
    let mut r = Rng(12);
    let c = open(&dir.db());
    create(&c, Metric::L2);
    for id in 1..=600 {
        let v = r.vector();
        insert(&c, id, &v);
    }
    c.execute(
        "UPDATE humemdb_vector_i_meta SET v = ?1 WHERE k = 'center'",
        [blob(&[f32::NAN; DIM])],
    )
    .unwrap();
    drop(c);
    let q = r.vector();
    let allowed: Vec<i64> = (1..=300).collect();
    for compare_up_to in [0, 1000] {
        let c = common::open_with(&dir.db(), compare_up_to, 100);
        let want: Vec<i64> = nearest(&c, &q, 600, Metric::L2)
            .into_iter()
            .filter(|id| *id <= 300)
            .take(10)
            .collect();
        for _ in 0..2 {
            let got: Vec<i64> = c
                .prepare_cached(
                    "SELECT rowid FROM humemdb_vector_search('i', ?1, 10, ?2) ORDER BY distance",
                )
                .unwrap()
                .query_map(params![blob(&q), common::ids(&allowed)], |r| r.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(got, want, "{compare_up_to}");
        }
    }
}

/// A filtered search after many changes finds the nearest of the allowed rows, by the walk and by comparing their codes.
#[test]
fn a_filtered_search_after_many_changes() {
    let dir = Dir::new("filtered-churn");
    let (c, mut r) = filled(&dir, 1000);
    let comparing = common::open_with(&dir.db(), usize::MAX, 20);
    c.execute_batch("BEGIN").unwrap();
    for id in 1..=1000 {
        match id % 3 {
            0 => {
                c.execute("DELETE FROM t WHERE id = ?1", [id]).unwrap();
                insert(&c, 1000 + id, &r.vector());
            }
            1 => {
                c.execute(
                    "UPDATE t SET v = ?1 WHERE id = ?2",
                    params![blob(&r.vector()), id],
                )
                .unwrap();
            }
            _ => {}
        }
    }
    c.execute_batch("COMMIT").unwrap();
    let rows = common::rows(&c);
    let (mut found, mut of) = ([0, 0], 0);
    for round in 0..40 {
        let q = r.vector();
        let allowed: Vec<i64> = rows
            .keys()
            .copied()
            .filter(|_| r.below(4) < 1 + round % 3)
            .collect();
        let mut right: Vec<(f64, i64)> = allowed
            .iter()
            .map(|id| (common::cosine(&q, &rows[id]), *id))
            .collect();
        right.sort_by(|a, b| a.0.total_cmp(&b.0));
        right.truncate(10);
        let before = compared_all();
        for (c, found) in [&c, &comparing].into_iter().zip(&mut found) {
            let got: Vec<i64> = c
                .prepare("SELECT rowid FROM humemdb_vector_search('i', ?1, 10, ?2)")
                .unwrap()
                .query_map(params![blob(&q), common::ids(&allowed)], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert!(got.iter().all(|id| allowed.contains(id)));
            *found += right.iter().filter(|x| got.contains(&x.1)).count();
        }
        assert_eq!(compared_all(), before);
        of += right.len();
    }
    assert!(found[0] * 100 >= of * 95, "{found:?} of {of}");
    assert!(found[1] * 100 >= of * 99, "{found:?} of {of}");
}

/// An interrupt at any point of a write or a search is an error and no more.
#[test]
fn an_interrupted_write_or_search_leaves_the_index_right() {
    let dir = Dir::new("interrupted");
    let (mut c, mut r) = filled(&dir, 300);
    let (mut failed, mut id) = (0, 1000);
    for every in [1, 3, 10, 30, 100, 300, 1000, 3000] {
        for in_transaction in [false, true] {
            if in_transaction {
                c.execute_batch("BEGIN").unwrap();
            }
            id += 1;
            c.progress_handler(every, Some(|| true)).unwrap();
            let results = [
                c.execute(
                    "INSERT INTO t(id, v) VALUES(?1, ?2)",
                    params![id, blob(&r.vector())],
                )
                .map(drop),
                c.execute("DELETE FROM t WHERE id = ?1", [id - 900])
                    .map(drop),
                search(&c, &r.vector(), 10).map(drop),
            ];
            c.progress_handler(0, None::<fn() -> bool>).unwrap();
            for e in results.into_iter().filter_map(Result::err) {
                assert!(e.to_string().contains("interrupt"), "{e}");
                failed += 1;
            }
            if !c.is_autocommit() {
                c.execute_batch("COMMIT").unwrap();
            }
            walked(&c, &r.vector(), 10);
        }
    }
    assert!(failed > 0);
}

/// Many changes in one transaction go into the graph together as it commits, on several threads. Before that a search finds them, and an
/// interrupt of the commit takes all of them back.
#[test]
fn many_changes_in_one_transaction() {
    let dir = Dir::new("many");
    let (mut c, mut r) = filled(&dir, 3_000);
    // a connection that is behind, and catches up from the log
    let other = open(&dir.db());
    walked(&other, &r.vector(), 10);
    let wait = |c: &Connection| -> i64 {
        c.query_row("SELECT count(*) FROM humemdb_vector_i_wait", [], |r| {
            r.get(0)
        })
        .unwrap()
    };
    let before = common::rows(&c);
    for commits in [false, true] {
        c.execute_batch("BEGIN; DELETE FROM t WHERE id % 3 = 0")
            .unwrap();
        for id in (1..=3_000).filter(|id| id % 3 == 1) {
            c.execute(
                "UPDATE t SET v = ?2 WHERE id = ?1",
                params![id, blob(&r.vector())],
            )
            .unwrap();
        }
        let v = r.vector();
        insert(&c, 5_000, &v);
        c.execute_batch("SAVEPOINT s").unwrap();
        for id in 6_000..6_100 {
            insert(&c, id, &v);
        }
        c.execute_batch("ROLLBACK TO s; RELEASE s").unwrap();
        assert_eq!(wait(&c), 2_001);
        assert_eq!(search(&c, &v, 1).unwrap()[0].0, 5_000);
        check(&c, &r.vector(), 10, "before the commit");
        for id in 7_000..8_000 {
            insert(&c, id, &r.vector());
        }
        if !commits {
            c.progress_handler(50, Some(|| true)).unwrap();
            let e = c.execute_batch("COMMIT").unwrap_err();
            c.progress_handler(0, None::<fn() -> bool>).unwrap();
            assert!(e.to_string().contains("interrupt"), "{e}");
            if !c.is_autocommit() {
                c.execute_batch("ROLLBACK").unwrap();
            }
            assert_eq!(common::rows(&c), before);
            assert_eq!(code_rows(&c), 3_001);
            walked(&c, &r.vector(), 10);
            continue;
        }
        c.execute_batch("COMMIT").unwrap();
    }
    assert_eq!(wait(&c), 0);
    // each row once, and the start point
    assert_eq!(code_rows(&c), 3_002);
    let lost: i64 = c
        .query_row(
            "SELECT count(*) FROM t WHERE id NOT IN (SELECT id FROM humemdb_vector_i_code)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(lost, 0);
    for c in [&c, &other, &open(&dir.db())] {
        let (mut found, mut of) = (0, 0);
        for _ in 0..30 {
            let (f, o) = check(c, &r.vector(), 10, "after the commit");
            (found, of) = (found + f, of + o);
        }
        assert!(found * 100 >= of * 95, "{found} of {of}");
    }
    // the memory copy counts the rows as the table does: a search for all but one of them walks no graph that is short
    let rows = common::rows(&c).len();
    assert_eq!(search(&c, &r.vector(), rows).unwrap().len(), rows);
}

/// Rows that take the place of others without a trigger, many in one transaction with rows that are deleted: each is taken out once.
#[test]
fn many_rows_that_replace_others_in_one_transaction() {
    let dir = Dir::new("many-replaced");
    let (c, mut r) = filled(&dir, 1_000);
    c.execute_batch("UPDATE t SET label = 'l' || id").unwrap();
    c.execute_batch("BEGIN; DELETE FROM t WHERE id <= 200")
        .unwrap();
    for id in 201..=600 {
        c.execute(
            "INSERT OR REPLACE INTO t(id, label, v) VALUES(?1, 'l' || ?2, ?3)",
            params![id + 5_000, id, blob(&r.vector())],
        )
        .unwrap();
    }
    c.execute_batch("COMMIT").unwrap();
    // 600 written rows looked at every slot
    assert_eq!(code_rows(&c), 801);
    walked(&c, &r.vector(), 10);
    assert_eq!(search(&c, &r.vector(), 800).unwrap().len(), 800);
}

/// Rows that go and come again and again do not grow the graph.
#[test]
fn cycles_of_deletes_and_inserts_do_not_grow_the_index() {
    let dir = Dir::new("cycles");
    let (c, mut r) = filled(&dir, 600);
    let size = |c: &Connection| -> (i64, i64) {
        c.query_row(
            "SELECT (SELECT max(slot) FROM humemdb_vector_i_code), page_count FROM pragma_page_count",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    let mut early = (0, 0);
    let mut next = 601;
    // the log of writes grows until it holds 10,000 of them
    for cycle in 1..=24 {
        c.execute_batch(
            "BEGIN; DELETE FROM t WHERE id IN (SELECT id FROM t ORDER BY id LIMIT 300)",
        )
        .unwrap();
        for _ in 0..300 {
            insert(&c, next, &r.vector());
            next += 1;
        }
        c.execute_batch("COMMIT").unwrap();
        if cycle == 20 {
            early = size(&c);
        }
    }
    let late = size(&c);
    assert!(
        late.0 * 5 <= early.0 * 6 && late.1 * 5 <= early.1 * 6,
        "{early:?} then {late:?}"
    );
    walked(&c, &r.vector(), 10);
}

/// The largest and smallest numbers that `f32` holds.
#[test]
fn huge_and_tiny_numbers() {
    for metric in [Metric::Cosine, Metric::L2] {
        let dir = Dir::new(&format!("extreme-{metric:?}"));
        let (mut r, c) = (Rng(41), open(&dir.db()));
        create(&c, metric);
        for id in 1..=300 {
            insert(&c, id, &r.vector());
        }
        for (id, x) in (1000..).zip([1e-45f32, 1e-30, 1e17, 3e38, -3e38]) {
            let mut v = r.vector();
            v[0] = x;
            v[1] = if x.abs() > 1.0 { -x } else { x };
            if metric == Metric::L2 && x.abs() > 1e18 {
                let put = c.execute("INSERT INTO t(id, v) VALUES(?1, ?2)", params![id, blob(&v)]);
                assert!(put.unwrap_err().to_string().contains("too long"), "{x}");
                assert!(search(&c, &v, 5).is_err(), "{x}");
                continue;
            }
            insert(&c, id, &v);
            // (for cosine, the two largest point the same way: several rows are at distance 0)
            let got = search(&c, &v, 5).unwrap();
            assert!(got.iter().any(|g| g.0 == id), "{metric:?} {x}: {got:?}");
            assert!(got[0].1.is_finite(), "{metric:?} {x}: {got:?}");
        }
        let right = (0..30)
            .filter(|_| {
                let q = r.vector();
                let want = nearest(&c, &q, 10, metric);
                let got = search(&c, &q, 10).unwrap();
                got.iter().filter(|g| want.contains(&g.0)).count() >= 9
            })
            .count();
        assert!(right >= 27, "{metric:?}: {right}");
        let mut v = r.vector();
        v[0] = f32::INFINITY;
        assert!(
            c.execute("INSERT INTO t(id, v) VALUES(2000, ?1)", [blob(&v)])
                .is_err()
        );
    }
}

#[test]
fn the_index_stays_through_vacuum_and_other_changes_of_the_schema() {
    let dir = Dir::new("schema");
    let (c, mut r) = filled(&dir, 300);
    walked(&c, &r.vector(), 10);
    let other = open(&dir.db());
    for (who, sql) in [
        (&c, "VACUUM"),
        (&c, "ALTER TABLE t ADD COLUMN more TEXT"),
        (&other, "CREATE TABLE x(a); CREATE INDEX x_a ON x(a)"),
        (&other, "VACUUM"),
    ] {
        who.execute_batch(sql).unwrap();
        walked(&c, &r.vector(), 10);
        walked(&other, &r.vector(), 10);
    }
    let v = r.vector();
    insert(&c, 500, &v);
    assert_eq!(search(&other, &v, 1).unwrap()[0].0, 500);
}

#[test]
fn a_k_of_zero_or_less() {
    let dir = Dir::new("k");
    let (c, mut r) = filled(&dir, 300);
    let q = r.vector();
    assert!(search(&c, &q, 0).unwrap().is_empty());
    let e = c
        .prepare("SELECT rowid FROM humemdb_vector_search('i', ?1, -1)")
        .unwrap()
        .query_row([blob(&q)], |r| r.get::<_, i64>(0))
        .unwrap_err();
    assert!(e.to_string().contains("negative"), "{e}");
}

/// A join of the search with its table runs the search once, as the outer loop.
#[test]
fn a_join_runs_the_search_once() {
    let dir = Dir::new("join");
    let (c, mut r) = filled(&dir, 300);
    for analyzed in [false, true] {
        if analyzed {
            c.execute_batch("ANALYZE").unwrap();
        }
        for from in [
            "humemdb_vector_search('i', ?1, 5) AS s JOIN t ON t.id = s.rowid",
            "t JOIN humemdb_vector_search('i', ?1, 5) AS s ON t.id = s.rowid",
        ] {
            let plan: Vec<String> = c
                .prepare(&format!("EXPLAIN QUERY PLAN SELECT t.id FROM {from}"))
                .unwrap()
                .query_map([blob(&r.vector())], |r| r.get(3))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert!(
                plan[0].contains("VIRTUAL TABLE"),
                "{analyzed} {from}: {plan:?}"
            );
        }
    }
}

/// What another process wrote is seen, also when it wrote more than the log keeps.
#[test]
fn writing_child() {
    let Some(path) = std::env::var_os("HUMEMDB_VECTOR_WRITE") else {
        return;
    };
    let c = open(path.as_ref());
    let mut r = Rng(53);
    c.execute_batch("BEGIN; DELETE FROM t WHERE id <= 50")
        .unwrap();
    for id in 1000..1100 {
        insert(&c, id, &r.vector());
    }
    let more: usize = std::env::var("HUMEMDB_VECTOR_MORE")
        .unwrap()
        .parse()
        .unwrap();
    for i in 0..more {
        c.execute(
            "UPDATE t SET v = ?1 WHERE id = ?2",
            params![blob(&r.vector()), 100 + (i % 200) as i64],
        )
        .unwrap();
    }
    c.execute_batch("COMMIT").unwrap();
}

#[test]
fn the_writes_of_another_process_are_seen() {
    for more in [0, 10_100] {
        let dir = Dir::new(&format!("processes-{more}"));
        let (c, mut r) = filled(&dir, 300);
        walked(&c, &r.vector(), 10);
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "writing_child", "--test-threads=1"])
            .env("HUMEMDB_VECTOR_WRITE", dir.db())
            .env("HUMEMDB_VECTOR_MORE", more.to_string())
            .output()
            .unwrap();
        assert!(child.status.success(), "{child:?}");
        for (id, v) in common::rows(&c)
            .into_iter()
            .filter(|x| x.0 >= 1000)
            .take(20)
        {
            assert_eq!(search(&c, &v, 1).unwrap()[0].0, id);
        }
        for _ in 0..10 {
            walked(&c, &r.vector(), 10);
        }
    }
}

/// A table of an attached database that has an index of its own is not written into the index of `main` by mistake.
#[test]
fn a_write_through_attach_fails() {
    let (dir, other) = (Dir::new("attach"), Dir::new("attach-other"));
    let (c, _) = filled(&dir, 40);
    let (o, mut r) = filled(&other, 40);
    o.close().unwrap();
    c.execute("ATTACH ?1 AS o", [other.db().to_str().unwrap()])
        .unwrap();
    let written = c.execute("INSERT INTO o.t(id, v) VALUES(99, ?1)", [blob(&r.vector())]);
    assert!(written.is_err(), "{written:?}");
    // a copy of the file itself, in a transaction that writes to `main`
    let copied = Dir::new("attach-copy");
    let mut copy_of = Connection::open(copied.db()).unwrap();
    copy(&c, &mut copy_of);
    copy_of.close().unwrap();
    c.execute("ATTACH ?1 AS same", [copied.db().to_str().unwrap()])
        .unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let e = c
        .execute(
            "INSERT INTO same.t(id, v) VALUES(99, ?1)",
            [blob(&r.vector())],
        )
        .unwrap_err();
    assert!(e.to_string().contains("attached database"), "{e}");
    insert(&c, 99, &r.vector());
    c.execute_batch("COMMIT").unwrap();
    let there: i64 = c
        .query_row("SELECT count(*) FROM same.t WHERE id = 99", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(there, 0);
}

/// A row that REPLACE takes away without a trigger leaves the vectors that are counted, also where the new row has none.
#[test]
fn a_row_replaced_by_one_without_a_vector_is_not_kept() {
    let dir = Dir::new("replaced-null");
    let (c, mut r) = filled(&dir, 10);
    c.execute(
        "INSERT INTO t(id, label, v) VALUES(50, 'a', ?1)",
        [blob(&r.vector())],
    )
    .unwrap();
    c.execute(
        "INSERT OR REPLACE INTO t(id, label, v) VALUES(51, 'a', NULL)",
        [],
    )
    .unwrap();
    let ids: (i64, i64) = c
        .query_row(
            "SELECT count(*), max(id) FROM humemdb_vector_i_first",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(ids, (10, 10));
}

/// In a transaction that goes on, too.
#[test]
fn a_statement_with_one_wrong_vector_writes_none_of_its_rows() {
    let dir = Dir::new("one-wrong");
    let (c, mut r) = filled(&dir, 300);
    c.execute_batch("BEGIN").unwrap();
    let put = c.execute(
        "INSERT INTO t(id, v) VALUES(400, ?1), (401, x'00')",
        [blob(&r.vector())],
    );
    assert!(put.is_err());
    c.execute_batch("COMMIT").unwrap();
    assert_eq!(common::rows(&c).len(), 300);
    assert_eq!(code_rows(&c), 301);
    walked(&c, &r.vector(), 10);
}

/// Vectors of one size, whatever it is, are told apart by their codes.
#[test]
fn l2_data_of_any_size_is_walked_right() {
    for size in [1e-30f32, 1e-13, 1e17] {
        let dir = Dir::new(&format!("size-{size:e}"));
        let mut r = Rng(5);
        let c = open(&dir.db());
        create(&c, Metric::L2);
        let mut at = || -> Vec<f32> { r.vector().iter().map(|x| x * size).collect() };
        c.execute_batch("BEGIN").unwrap();
        for id in 1..=1000 {
            insert(&c, id, &at());
        }
        c.execute_batch("COMMIT").unwrap();
        let found = right_walks(&dir, &c, at);
        assert!(found >= 27, "{size}: {found}");
    }
}

#[test]
fn a_database_in_memory_compares_every_row() {
    let c = Connection::open_in_memory().unwrap();
    humemdb_vector::register(&c, 0).unwrap();
    let mut r = Rng(12);
    create(&c, Metric::Cosine);
    for id in 1..=300 {
        insert(&c, id, &r.vector());
    }
    c.execute_batch("DELETE FROM t WHERE id % 3 = 0; UPDATE t SET v = (SELECT v FROM t WHERE id = 1) WHERE id = 2")
        .unwrap();
    assert_eq!(code_rows(&c), 0);
    check(&c, &r.vector(), 10, "in memory");
    // copied to a file it gets its graph with the next rows
    let dir = Dir::new("from-memory");
    let mut file = open(&dir.db());
    Backup::new(&c, &mut file)
        .unwrap()
        .run_to_completion(1000, Duration::ZERO, None)
        .unwrap();
    for id in 301..=600 {
        insert(&file, id, &r.vector());
    }
    assert!(code_rows(&file) > 0);
    walked(&file, &r.vector(), 10);
}

#[test]
fn the_first_vector_gives_the_dimensions() {
    let dir = Dir::new("dimensions");
    let c = open(&dir.db());
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES(1, NULL)",
    )
    .unwrap();
    humemdb_vector::create_index(&c, "i", "t", "v", None, Metric::Cosine).unwrap();
    let q = [1.0; DIM];
    assert!(search(&c, &q, 3).unwrap().is_empty());
    // an empty blob is no vector, also while no vector has said how long one is
    let e = c.execute("INSERT INTO t VALUES(2, x'')", []).unwrap_err();
    assert!(e.to_string().contains("holds finite 32-bit"), "{e}");
    let short: Vec<u8> = blob(&q)[..12].to_vec();
    // taken back with its transaction
    c.execute_batch("BEGIN").unwrap();
    c.execute("INSERT INTO t VALUES(2, ?1)", [&short]).unwrap();
    c.execute_batch("ROLLBACK").unwrap();
    insert(&c, 2, &q);
    assert_eq!(search(&c, &q, 3).unwrap().len(), 1);
    assert!(c.execute("INSERT INTO t VALUES(3, ?1)", [&short]).is_err());
    let e = search(&c, &q[..3], 1).unwrap_err();
    assert!(
        e.to_string().contains("the query vector has 3 floats"),
        "{e}"
    );

    c.execute_batch("CREATE TABLE u(id INTEGER PRIMARY KEY, v BLOB); INSERT INTO u VALUES(1, x'')")
        .unwrap();
    assert!(humemdb_vector::create_index(&c, "j", "u", "v", None, Metric::L2).is_err());
}

/// A table with a text key, its key table, and triggers that keep the two together, as HumemDB makes them.
#[test]
fn rows_with_a_text_key_are_found_by_the_integers_of_a_key_table() {
    let dir = Dir::new("text-keys");
    let c = open(&dir.db());
    c.execute_batch(
        "CREATE TABLE doc(id TEXT PRIMARY KEY, v BLOB) WITHOUT ROWID;
         CREATE TABLE ids(rid INTEGER PRIMARY KEY AUTOINCREMENT, key NOT NULL UNIQUE);
         CREATE TRIGGER a AFTER INSERT ON doc BEGIN INSERT INTO ids(key) VALUES(NEW.id); END;
         CREATE TRIGGER d AFTER DELETE ON doc BEGIN DELETE FROM ids WHERE key = OLD.id; END;
         CREATE TRIGGER u AFTER UPDATE ON doc BEGIN DELETE FROM ids WHERE key = OLD.id; INSERT INTO ids(key) VALUES(NEW.id); END;",
    )
    .unwrap();
    let mut r = Rng(13);
    let put = "INSERT INTO doc VALUES(?1, ?2)";
    for i in 0..200 {
        c.execute(put, params![format!("k{i}"), blob(&r.vector())])
            .unwrap();
    }
    let keys = humemdb_vector::Keys {
        table: "ids",
        column: "id",
    };
    humemdb_vector::create_index_over_keys(&c, "i", "doc", keys, "v", DIM, Metric::Cosine).unwrap();
    for i in 200..400 {
        c.execute(put, params![format!("k{i}"), blob(&r.vector())])
            .unwrap();
    }
    assert_eq!(code_rows(&c), 401);
    let nearest = |q: &[f32]| -> Option<String> {
        let before = compared_all();
        let found = search(&c, q, 1).unwrap();
        assert_eq!(compared_all(), before, "every row was compared");
        c.query_row(
            "SELECT key FROM ids WHERE rid = ?1",
            [found.first()?.0],
            |r| r.get(0),
        )
        .ok()
    };
    let q = r.vector();
    c.execute_batch("BEGIN").unwrap();
    c.execute("UPDATE doc SET v = ?1 WHERE id = 'k7'", [blob(&q)])
        .unwrap();
    assert_eq!(nearest(&q).as_deref(), Some("k7"));
    c.execute_batch("ROLLBACK").unwrap();
    assert_ne!(nearest(&q).as_deref(), Some("k7"));
    c.execute(
        "UPDATE doc SET v = ?1, id = 'new' WHERE id = 'k7'",
        [blob(&q)],
    )
    .unwrap();
    assert_eq!(nearest(&q).as_deref(), Some("new"));
    c.execute_batch("ALTER TABLE doc RENAME TO docs").unwrap();
    humemdb_vector::table_renamed(&c, "i", "docs").unwrap();
    c.execute_batch("VACUUM").unwrap();
    assert_eq!(nearest(&q).as_deref(), Some("new"));
    c.execute_batch("DELETE FROM docs WHERE id = 'new'")
        .unwrap();
    assert_ne!(nearest(&q).as_deref(), Some("new"));
    assert_eq!(code_rows(&c), 400);
}

/// The commit writes to the tables of the index, and the user still sees the row of their own insert.
#[test]
fn the_last_inserted_row_is_the_users() {
    let dir = Dir::new("rowid");
    let (c, mut r) = filled(&dir, 300);
    insert(&c, 7_000, &r.vector());
    assert_eq!(c.last_insert_rowid(), 7_000);
    c.execute_batch("BEGIN").unwrap();
    insert(&c, 8_000, &r.vector());
    c.execute("DELETE FROM t WHERE id = 5", []).unwrap();
    c.execute_batch("COMMIT").unwrap();
    assert_eq!(c.last_insert_rowid(), 8_000);
    walked(&c, &r.vector(), 10);
}

/// The statement that reads the meta table was prepared before, and finds only as it runs that the table is gone.
#[test]
fn an_index_dropped_in_the_transaction_that_wrote_to_it() {
    let dir = Dir::new("dropped");
    let (c, mut r) = filled(&dir, 300);
    insert(&c, 7_000, &r.vector());
    c.execute_batch("BEGIN").unwrap();
    insert(&c, 7_001, &r.vector());
    drop_index(&c, "i").unwrap();
    c.execute_batch("COMMIT").unwrap();
    // and one of the same name that is made in its place
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    c.execute_batch("BEGIN").unwrap();
    insert(&c, 7_002, &r.vector());
    drop_index(&c, "i").unwrap();
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    insert(&c, 7_003, &r.vector());
    c.execute_batch("COMMIT").unwrap();
    assert_eq!(code_rows(&c), 305);
    walked(&c, &r.vector(), 10);
}

/// The `k` nearest of the rows `ids`.
fn among(c: &Connection, q: &[f32], k: i64, ids: &[i64]) -> Vec<(i64, f64)> {
    c.prepare("SELECT rowid, distance FROM humemdb_vector_search('i', ?1, ?2, ?3)")
        .unwrap()
        .query_map(params![blob(q), k, common::ids(ids)], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// A filter that selects many rows and none with a vector finds none, and so does one more search with it.
#[test]
fn a_filter_that_selects_only_rows_without_a_vector() {
    let dir = Dir::new("only-null");
    let (c, mut r) = filled(&dir, 300);
    c.execute_batch(
        "INSERT INTO t(id) WITH RECURSIVE n(i) AS (SELECT 5000 UNION ALL SELECT i + 1 FROM n WHERE i < 5400) SELECT i FROM n",
    )
    .unwrap();
    let mut ids: Vec<i64> = (5_000..=5_400).collect();
    let q = r.vector();
    for _ in 0..2 {
        assert_eq!(among(&c, &q, 10, &ids), []);
    }
    // with a few that have one, those are found
    ids.splice(0..0, 1..=5);
    assert_eq!(among(&c, &q, 10, &ids).len(), 5);
    walked(&c, &q, 10);
}

/// The graph still has the rows that a transaction changed where they were: they do not take the places of the ones that are near now.
#[test]
fn rows_moved_away_in_the_transaction_hide_no_other() {
    let dir = Dir::new("moved-away");
    let (c, mut r) = filled(&dir, 3_000);
    let q = r.vector();
    let near = search(&c, &q, 600).unwrap();
    c.execute_batch("BEGIN").unwrap();
    let away: Vec<f32> = q.iter().map(|x| -x).collect();
    for (id, _) in &near[..500] {
        c.execute(
            "UPDATE t SET v = ?2 WHERE id = ?1",
            params![id, blob(&away)],
        )
        .unwrap();
    }
    let exact: Vec<i64> = near[500..510].iter().map(|n| n.0).collect();
    let all: Vec<i64> = (1..=3_000).collect();
    for allowed in [None, Some(&all[..])] {
        let found = match allowed {
            None => search(&c, &q, 10).unwrap(),
            Some(ids) => among(&c, &q, 10, ids),
        };
        let right = found.iter().filter(|f| exact.contains(&f.0)).count();
        assert!(right >= 9, "{right} of 10");
    }
    c.execute_batch("ROLLBACK").unwrap();
    walked(&c, &q, 10);
}

/// The graph that a copy of a file has in memory would fall behind.
#[test]
fn a_copy_in_memory_of_a_file_with_a_graph_takes_no_write() {
    let dir = Dir::new("into-memory");
    let (c, mut r) = filled(&dir, 300);
    let mut m = Connection::open_in_memory().unwrap();
    copy(&c, &mut m);
    humemdb_vector::register(&m, 200).unwrap();
    let e = m
        .execute("DELETE FROM t WHERE id = 1", [])
        .unwrap_err()
        .to_string();
    assert!(e.contains("must be a file"), "{e}");
    walked(&c, &r.vector(), 10);
}

/// An interrupt that comes while the graph is being written: the commit fails, does not hang, and leaves everything as it was.
#[test]
fn an_interrupt_while_the_commit_writes_the_graph() {
    let dir = Dir::new("stopped");
    let (c, mut r) = filled(&dir, 1_000);
    let before = common::rows(&c);
    let mut stopped = 0;
    for wait in 0..60 {
        c.execute_batch("BEGIN").unwrap();
        for id in 5_000..5_600 {
            insert(&c, id, &r.vector());
        }
        let handle = c.get_interrupt_handle();
        let done = std::thread::scope(|s| {
            s.spawn(move || {
                std::thread::sleep(Duration::from_millis(wait * 3));
                handle.interrupt();
            });
            c.execute_batch("COMMIT")
        });
        if let Err(e) = done {
            assert!(e.to_string().contains("interrupt"), "{e}");
            stopped += 1;
            if !c.is_autocommit() {
                c.execute_batch("ROLLBACK").unwrap();
            }
            assert_eq!(common::rows(&c), before);
        } else {
            c.execute("DELETE FROM t WHERE id >= 5000", []).unwrap();
        }
        walked(&c, &r.vector(), 10);
    }
    assert!(stopped > 0);
}

/// Deleted together, the rows around the start point of the graph do not cut the rest off from it.
#[test]
fn all_rows_near_the_start_point_deleted_in_one_transaction() {
    for rounds in [1, 2, 3] {
        let dir = Dir::new("around-start");
        let (c, mut r) = filled(&dir, 3_000);
        let links = |slot: i64| -> Vec<i64> {
            let b: Vec<u8> = c
                .query_row(
                    "SELECT links FROM humemdb_vector_i_link WHERE slot = ?1",
                    [slot],
                    |r| r.get(0),
                )
                .unwrap();
            let slots = b.as_chunks::<4>().0.iter();
            slots.map(|b| u32::from_le_bytes(*b).into()).collect()
        };
        let mut near = std::collections::BTreeSet::from([0]);
        for _ in 0..rounds {
            near = near
                .iter()
                .flat_map(|s| links(*s))
                .chain(near.clone())
                .collect();
        }
        c.execute_batch("BEGIN").unwrap();
        for slot in near.iter().filter(|s| **s != 0) {
            c.execute(
                "DELETE FROM t WHERE id = (SELECT id FROM humemdb_vector_i_code WHERE slot = ?1)",
                [slot],
            )
            .unwrap();
        }
        c.execute_batch("COMMIT").unwrap();
        eprintln!("{rounds}: {} of 3000 deleted", near.len() - 1);
        for _ in 0..20 {
            walked(&c, &r.vector(), 10);
        }
    }
}

const FLOAT16: Vectors = Vectors {
    dimensions: Some(DIM),
    vector_type: VectorType::Float16,
};

fn insert16(c: &Connection, id: i64, v: &[f32]) {
    c.prepare_cached("INSERT INTO t(id, v) VALUES(?1, vector16(?2))")
        .unwrap()
        .execute(params![id, blob(v)])
        .unwrap();
}

#[test]
fn vector16_makes_the_bytes_that_python_gives_and_the_other_functions_read_them() {
    let dir = Dir::new("vector16");
    let c = open(&dir.db());
    let one = |sql: &str| -> rusqlite::Result<rusqlite::types::Value> {
        c.query_row(&format!("SELECT {sql}"), [], |r| r.get(0))
    };
    let same = |a: &str, b: &str| assert_eq!(one(a).unwrap(), one(b).unwrap(), "{a} and {b}");
    // struct.pack('<4e', 1, -2, 0.1, 65504) and the byte 5
    let bytes = "x'003c00c0662eff7b05'";
    same("vector16('[1, -2, 0.1, 65504]')", bytes);
    same("vector16(vector_from_json('[1, -2, 0.1, 65504]'))", bytes);
    same(&format!("vector16({bytes})"), bytes);
    same("vector16(NULL)", "NULL");
    same("vector16('[65519, 1e-30]')", "vector16('[65504, 0]')");
    same(
        &format!("vector_to_json({bytes})"),
        "'[1,-2,0.099975586,65504]'",
    );
    for metric in ["cosine", "l2", "ip"] {
        same(
            &format!("vector_distance(vector16('[1, 2]'), '[3, 0.5]', '{metric}')"),
            &format!("vector_distance('[1, 2]', vector16('[3, 0.5]'), '{metric}')"),
        );
        same(
            &format!("vector_distance(vector16('[1, 2]'), vector16('[3, 0.5]'), '{metric}')"),
            &format!("vector_distance('[1, 2]', '[3, 0.5]', '{metric}')"),
        );
    }
    same(
        "humemdb_vector_score(vector16('[1, 2]'), '[3, 0.5]', 'euclidean')",
        "humemdb_vector_score('[1, 2]', '[3, 0.5]', 'euclidean')",
    );
    for (sql, says) in [
        (
            "vector16('[1, 65520]')",
            "65520 is too large for a float16 vector",
        ),
        ("vector16('[-1e30]')", "too large"),
        ("vector16(x'0000c07f')", "NaN"),
        ("vector16(x'0000807f')", "NaN or an infinite value"),
        // NaN and infinity as float16 numbers
        ("vector16(x'007e05')", "NaN"),
        ("vector16(x'007c05')", "NaN or an infinite value"),
        ("vector16('[]')", "at least one number"),
        ("vector16(x'')", "at least one number"),
        ("vector16('text')", "JSON array"),
        ("vector16(1)", "an integer"),
        ("vector16(x'05')", "1 bytes is neither"),
        ("vector16(x'003c04')", "last byte 5"),
        (
            "vector_distance(x'003c04', '[1]', 'l2')",
            "3 bytes is neither",
        ),
        ("vector_to_json(x'003c')", "2 bytes is neither"),
    ] {
        let e = one(sql).unwrap_err().to_string();
        assert!(e.contains(says), "{sql}: {e}");
    }
}

/// The same rows in both types: the exact answers agree as far as float16 rounds, and the graph finds as many of them.
#[test]
fn a_float16_index_finds_what_a_float32_one_finds() {
    const N: i64 = 5_000;
    const D: usize = 64;
    let dir = Dir::new("both");
    let c = open(&dir.db());
    let mut r = Rng(77);
    // around 50 centers, as embeddings lie
    let mut wide = |scale: f32| -> Vec<f32> {
        (0..D / DIM)
            .flat_map(|_| r.vector())
            .map(|x| x * scale)
            .collect()
    };
    let centers: Vec<Vec<f32>> = (0..50).map(|_| wide(1.0)).collect();
    let mut near = |i: usize| -> Vec<f32> {
        let off = wide(0.7);
        centers[i % 50]
            .iter()
            .zip(off)
            .map(|(a, b)| a + b)
            .collect()
    };
    for (metric, name) in [(Metric::Cosine, "cosine"), (Metric::L2, "l2")] {
        c.execute_batch(
            "DROP TABLE IF EXISTS f; DROP TABLE IF EXISTS h;
             CREATE TABLE f(id INTEGER PRIMARY KEY, v BLOB); CREATE TABLE h(id INTEGER PRIMARY KEY, v BLOB); BEGIN",
        )
        .unwrap();
        for id in 1..=N {
            c.execute(
                "INSERT INTO f VALUES(?1, ?2)",
                params![id, blob(&near(id as usize))],
            )
            .unwrap();
        }
        c.execute_batch("INSERT INTO h SELECT id, vector16(v) FROM f; COMMIT")
            .unwrap();
        create_index(&c, &format!("f_{name}"), "f", "v", D, metric).unwrap();
        let half = Vectors {
            dimensions: Some(D),
            vector_type: VectorType::Float16,
        };
        create_index(&c, &format!("h_{name}"), "h", "v", half, metric).unwrap();
        assert_eq!(
            vector_type(&c, &format!("h_{name}")).unwrap(),
            VectorType::Float16
        );
        assert_eq!(
            vector_type(&c, &format!("f_{name}")).unwrap(),
            VectorType::Float32
        );
        let answer = |sql: String, q: &[f32]| -> Vec<(i64, f64)> {
            c.prepare_cached(&sql)
                .unwrap()
                .query_map([blob(q)], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        let exact = |t: &str| {
            format!("SELECT id, vector_distance(v, ?1, '{name}') AS d FROM {t} ORDER BY d LIMIT 10")
        };
        let graph = |t: &str| {
            format!("SELECT rowid, distance FROM humemdb_vector_search('{t}_{name}', ?1, 10)")
        };
        let (mut found32, mut found16, mut same) = (0, 0, 0);
        for i in 0..200 {
            let q = near(i);
            let (e32, e16) = (answer(exact("f"), &q), answer(exact("h"), &q));
            for (a, b) in e32.iter().zip(&e16) {
                assert!((a.1 - b.1).abs() < 2e-3, "{name}: {a:?} {b:?}");
            }
            let among = |found: &[(i64, f64)]| {
                found
                    .iter()
                    .filter(|f| e32.iter().any(|e| e.0 == f.0))
                    .count()
            };
            same += among(&e16);
            let before = compared_all();
            found32 += among(&answer(graph("f"), &q));
            found16 += among(&answer(graph("h"), &q));
            assert_eq!(compared_all(), before, "every row was compared");
        }
        println!(
            "{name}: recall@10 float32 {found32}/2000, float16 {found16}/2000, exact float16 {same}/2000"
        );
        assert!(found16 + 20 >= found32, "{name}: {found16} {found32}");
        assert!(same >= 1_980, "{name}: {same}");
    }
}

#[test]
fn a_float16_index_through_writes_transactions_and_a_reopen() {
    let dir = Dir::new("half-writes");
    let mut r = Rng(3);
    let c = open(&dir.db());
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT UNIQUE, v BLOB, other INTEGER)",
    )
    .unwrap();
    create_index(&c, "i", "t", "v", FLOAT16, Metric::Cosine).unwrap();
    let first = |c: &Connection, q: &[f32]| search(c, q, 1).unwrap()[0].0;
    // the graph starts on the way
    let vectors: Vec<Vec<f32>> = (0..=400).map(|_| r.vector()).collect();
    for id in 1..=400 {
        insert16(&c, id, &vectors[id as usize]);
    }
    assert_eq!(code_rows(&c), 401);
    let near = |c: &Connection, id: i64| assert_eq!(first(c, &vectors[id as usize]), id);
    (1..=400).step_by(37).for_each(|id| near(&c, id));
    let bytes: i64 = c
        .query_row("SELECT max(length(v)) FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(bytes, 2 * DIM as i64 + 1);
    let moved = r.vector();
    c.execute_batch("BEGIN").unwrap();
    c.execute("UPDATE t SET v = vector16(?1) WHERE id = 5", [blob(&moved)])
        .unwrap();
    c.execute("DELETE FROM t WHERE id = 6", []).unwrap();
    assert_eq!(first(&c, &moved), 5);
    assert_ne!(first(&c, &vectors[6]), 6);
    c.execute_batch("ROLLBACK").unwrap();
    near(&c, 5);
    near(&c, 6);
    c.execute("UPDATE t SET v = vector16(?1) WHERE id = 5", [blob(&moved)])
        .unwrap();
    c.execute("DELETE FROM t WHERE id = 6", []).unwrap();
    // a query of any form
    let ids: Vec<i64> = ["?1", "vector16(?1)", "vector_from_json(vector_to_json(?1))"]
        .iter()
        .map(|q| {
            c.query_row(
                &format!("SELECT rowid FROM humemdb_vector_search('i', {q}, 1)"),
                [blob(&moved)],
                |r| r.get(0),
            )
            .unwrap()
        })
        .collect();
    assert_eq!(ids, [5, 5, 5]);
    drop(c);
    let c = open(&dir.db());
    assert_eq!(first(&c, &moved), 5);
    assert_ne!(first(&c, &vectors[6]), 6);
    insert16(&c, 500, &vectors[6]);
    assert_eq!(first(&c, &vectors[6]), 500);
    // the other type is refused in each direction, and nothing of the statement stays
    let e = c
        .execute("INSERT INTO t(id, v) VALUES(600, ?1)", [blob(&moved)])
        .unwrap_err()
        .to_string();
    assert!(e.contains("write it with vector16(?)"), "{e}");
    let e = c
        .execute("INSERT INTO t(id, v) VALUES(600, vector16('[1, 2]'))", [])
        .unwrap_err()
        .to_string();
    assert!(e.contains("17 bytes (8 floats)"), "{e}");
    let e = create_index(&c, "j", "t", "v", DIM, Metric::Cosine)
        .unwrap_err()
        .to_string();
    assert!(e.contains("index of float32 vectors"), "{e}");
    drop_index(&c, "i").unwrap();
    c.execute("UPDATE t SET v = vector_from_json(vector_to_json(v))", [])
        .unwrap();
    let e = create_index(&c, "i", "t", "v", FLOAT16, Metric::Cosine)
        .unwrap_err()
        .to_string();
    assert!(e.contains("vector16(?)"), "{e}");
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    assert_eq!(first(&c, &moved), 5);
    let e = c
        .execute("UPDATE t SET v = vector16(v) WHERE id = 5", [])
        .unwrap_err()
        .to_string();
    assert!(e.contains("vector_from_json(vector_to_json(?))"), "{e}");
}

#[test]
fn an_index_that_does_not_say_its_type_is_damaged() {
    let dir = Dir::new("no-type");
    let (c, mut r) = filled(&dir, 300);
    for damage in [
        "UPDATE humemdb_vector_i_meta SET v = 'int4' WHERE k = 'type'",
        "DELETE FROM humemdb_vector_i_meta WHERE k = 'type'",
    ] {
        c.execute(damage, []).unwrap();
        let e = search(&c, &r.vector(), 1).unwrap_err().to_string();
        assert!(e.contains("damaged"), "{e}");
    }
}

#[test]
fn the_first_vector_gives_the_dimensions_of_a_float16_index() {
    let dir = Dir::new("half-dimensions");
    let c = open(&dir.db());
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    let any = Vectors {
        dimensions: None,
        ..FLOAT16
    };
    create_index(&c, "i", "t", "v", any, Metric::L2).unwrap();
    // of the wrong type, and no vector: neither gives the dimensions
    for bad in ["x'0000803f'", "x'003c04'", "x'05'", "x''"] {
        let e = c
            .execute(&format!("INSERT INTO t VALUES(1, {bad})"), [])
            .unwrap_err();
        assert!(e.to_string().contains("vector16(?)"), "{bad}: {e}");
    }
    insert16(&c, 1, &[1.0; DIM]);
    assert_eq!(search(&c, &[1.0; DIM], 3).unwrap(), [(1, 0.0)]);
    assert!(
        c.execute("INSERT INTO t VALUES(2, vector16('[1]'))", [])
            .is_err()
    );
}
