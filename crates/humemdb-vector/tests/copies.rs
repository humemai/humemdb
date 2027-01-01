//! Many rows with one vector: they are at one distance from every query, more of them than the search list is long, and the rows
//! near them must be found nonetheless.

mod common;

use std::path::Path;

use common::{DIM, Dir, Rng, blob, check, ids, insert, open, search};
use humemdb_vector::{
    GraphSettings, Metric, Tuning, compared_all, create_index, create_index_with, register_tuned,
};
use rusqlite::{Connection, params};

const ROWS: i64 = 4000;

fn threaded(path: &Path, threads: usize) -> Connection {
    let c = open(path);
    register_tuned(
        &c,
        Tuning {
            compare_up_to: 0,
            search_list_size: Some(100),
            build_threads: threads,
            ..Tuning::default()
        },
    )
    .unwrap();
    c
}

/// Rows 1 to [`ROWS`] without an index: every 10th is a copy of one vector, four times as many as a search list holds.
fn table(c: &Connection, r: &mut Rng) -> Vec<f32> {
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT UNIQUE, v BLOB, other INTEGER); BEGIN",
    )
    .unwrap();
    let copy = r.vector();
    for id in 1..=ROWS {
        match id % 10 {
            1 => insert(c, id, &copy),
            _ => insert(c, id, &r.vector()),
        }
    }
    c.execute_batch("COMMIT").unwrap();
    copy
}

/// Each row that is no copy is among the 10 nearest to its own vector, and a search for the copy gives copies.
fn all_found(c: &Connection, copy: &[f32], what: &str) {
    let rows = common::rows(c);
    let before = compared_all();
    let mut missed: Vec<i64> = rows
        .iter()
        .filter(|(_, v)| *v != copy)
        .filter(|(id, v)| !search(c, v, 10).unwrap().iter().any(|g| g.0 == **id))
        .map(|(id, _)| *id)
        .collect();
    missed.sort_unstable();
    assert!(missed.is_empty(), "{what}: not found: {missed:?}");
    let got = search(c, copy, 10).unwrap();
    assert!(got.iter().all(|g| rows[&g.0] == copy), "{what}: {got:?}");
    assert_eq!(got.len(), 10, "{what}");
    assert_eq!(compared_all(), before, "{what}: every row was compared");
}

#[test]
fn copies_of_one_vector_hide_no_row() {
    for seed in [17, 1, 2] {
        for threads in [1, 4] {
            let dir = Dir::new("copies");
            let mut r = Rng(seed);
            let c = threaded(&dir.db(), threads);
            let copy = table(&c, &mut r);
            create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
            all_found(&c, &copy, &format!("seed {seed}, {threads} threads"));
        }
    }
}

#[test]
fn copies_that_were_written_after_the_index_hide_no_row() {
    let dir = Dir::new("copies-written");
    let mut r = Rng(17);
    let c = threaded(&dir.db(), 1);
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT UNIQUE, v BLOB, other INTEGER)",
    )
    .unwrap();
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    let copy = r.vector();
    c.execute_batch("BEGIN").unwrap();
    for id in 1..=ROWS {
        match id % 10 {
            1 => insert(&c, id, &copy),
            _ => insert(&c, id, &r.vector()),
        }
    }
    c.execute_batch("COMMIT").unwrap();
    all_found(&c, &copy, "written");

    // some of the copies go, some become vectors of their own, and some rows become copies
    c.execute_batch("DELETE FROM t WHERE id % 30 = 1").unwrap();
    all_found(&c, &copy, "after deletes");
    let update = "UPDATE t SET v = ?2 WHERE id = ?1";
    c.execute_batch("BEGIN").unwrap();
    for id in (11..=ROWS).step_by(30) {
        c.execute(update, params![id, blob(&r.vector())]).unwrap();
    }
    for id in (5..=ROWS).step_by(40) {
        c.execute(update, params![id, blob(&copy)]).unwrap();
    }
    c.execute_batch("COMMIT").unwrap();
    all_found(&c, &copy, "after updates");
    let before = compared_all();
    let of = check(&c, &copy, 150, "more copies than the search list holds");
    assert_eq!(of, (150, 150));
    assert_eq!(compared_all(), before, "every row was compared");

    // a filter that leaves too many rows to compare: the walk collects the allowed ones
    let rows = common::rows(&c);
    let mut allowed: Vec<i64> = rows
        .keys()
        .copied()
        .filter(|id| id % 2 == 0 || id % 10 == 1)
        .collect();
    allowed.sort_unstable();
    let list = ids(&allowed);
    let mut q = c
        .prepare("SELECT rowid FROM humemdb_vector_search('i', ?1, 10, ?2)")
        .unwrap();
    let mut among = |v: &[f32]| -> Vec<i64> {
        q.query_map(params![blob(v), list], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    let before = compared_all();
    for &id in allowed.iter().filter(|id| rows[id] != copy) {
        assert!(among(&rows[&id]).contains(&id), "row {id} with a filter");
    }
    let got = among(&copy);
    assert_eq!(got.len(), 10);
    assert!(
        got.iter()
            .all(|id| allowed.binary_search(id).is_ok() && rows[id] == copy),
        "{got:?}"
    );
    assert_eq!(compared_all(), before, "every row was compared");
}

/// Codes that are the vectors, and other degrees and build lists than the default, with and without codes: copies are one node all
/// the same, through the build and the writes after it.
#[test]
fn copies_hide_no_row_with_other_settings_of_the_graph() {
    let settings = [(32, 32, 64), (32, 16, 128), (8, 16, 128), (4, 96, 32)];
    for (quantization_bits, max_degree, build_list_size) in settings {
        let graph = GraphSettings {
            quantization_bits,
            max_degree,
            build_list_size,
        };
        let what = format!("{graph:?}");
        let dir = Dir::new("copies-settings");
        let mut r = Rng(17);
        let c = threaded(&dir.db(), 1);
        let copy = table(&c, &mut r);
        create_index_with(&c, "i", "t", "v", DIM, Metric::Cosine, graph).unwrap();
        all_found(&c, &copy, &what);
        one_node_for_each_vector(&c, false, &what);
        c.execute_batch("BEGIN; DELETE FROM t WHERE id % 30 = 1")
            .unwrap();
        for id in (5..=ROWS).step_by(40) {
            c.execute(
                "UPDATE t SET v = ?2 WHERE id = ?1",
                params![id, blob(&copy)],
            )
            .unwrap();
        }
        for id in ROWS + 1..=ROWS + 100 {
            insert(&c, id, if id % 2 == 0 { &copy } else { &[1.0; DIM] });
        }
        c.execute_batch("COMMIT").unwrap();
        one_node_for_each_vector(&c, false, &what);
        // read from the file alone
        drop(c);
        let c = threaded(&dir.db(), 1);
        assert_eq!(found(&c, &copy, 150), exact(&c, &copy, 150), "{what}");
        assert_eq!(
            found(&c, &[1.0; DIM], 10),
            exact(&c, &[1.0; DIM], 10),
            "{what}"
        );
    }
}

/// A search list that was set is the most rows that are read, whether their nodes have one row or very many: a search for a copy
/// still gets the rows asked for, from the smallest id on, and the graph answers.
#[test]
fn a_set_search_list_counts_the_copies() {
    let dir = Dir::new("copies-list");
    let mut r = Rng(17);
    let c = threaded(&dir.db(), 1);
    let copy = table(&c, &mut r);
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    for (list, oversampling) in [(Some(20), None), (Some(20), Some(2)), (Some(1), None)] {
        register_tuned(
            &c,
            Tuning {
                compare_up_to: 0,
                search_list_size: list,
                oversampling,
                ..Tuning::default()
            },
        )
        .unwrap();
        let before = compared_all();
        for k in [1, 10, 20, 150] {
            assert_eq!(
                found(&c, &copy, k),
                exact(&c, &copy, k),
                "{list:?}, {oversampling:?}, k {k}"
            );
        }
        assert_eq!(compared_all(), before, "{list:?}: every row was compared");
    }
}

/// The `k` first rows by distance and then id, of the table alone.
fn exact(c: &Connection, q: &[f32], k: usize) -> Vec<i64> {
    c.prepare_cached(
        "SELECT id FROM t WHERE v IS NOT NULL ORDER BY vector_distance(+v, ?1, 'cosine'), id LIMIT ?2",
    )
    .unwrap()
    .query_map(params![blob(q), k as i64], |r| r.get(0))
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

fn found(c: &Connection, q: &[f32], k: usize) -> Vec<i64> {
    search(c, q, k).unwrap().into_iter().map(|g| g.0).collect()
}

fn list<T: rusqlite::types::FromSql>(c: &Connection, sql: &str) -> Vec<T> {
    c.prepare(sql)
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// The tables of the index name each row of the table that has a vector once, the rows of one vector at one slot, and no two slots
/// have one vector. Rows that `gone` says left the table without a trigger may still be named.
fn one_node_for_each_vector(c: &Connection, gone: bool, what: &str) {
    let named: Vec<(i64, i64)> = c
        .prepare(
            "SELECT slot, id FROM humemdb_vector_i_code WHERE slot > 0 \
             UNION ALL SELECT slot, id FROM humemdb_vector_i_same ORDER BY id",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let rows = common::rows(c);
    let mut ids: Vec<i64> = named.iter().map(|n| n.1).collect();
    ids.dedup();
    assert_eq!(ids.len(), named.len(), "{what}: a row is named twice");
    let mut of_slot = std::collections::HashMap::new();
    let mut of_vector = std::collections::HashMap::new();
    let mut there = 0;
    for (slot, id) in named {
        let Some(v) = rows.get(&id) else {
            assert!(gone, "{what}: row {id} is named and gone");
            continue;
        };
        there += 1;
        let v = blob(v);
        assert_eq!(
            *of_slot.entry(slot).or_insert_with(|| v.clone()),
            v,
            "{what}: slot {slot} has two vectors"
        );
        assert_eq!(
            *of_vector.entry(v).or_insert(slot),
            slot,
            "{what}: row {id} is not at the node of its vector"
        );
    }
    assert_eq!(there, rows.len(), "{what}: a row is not named");
    let hashed: Vec<i64> = list(c, "SELECT slot FROM humemdb_vector_i_hash ORDER BY slot");
    let slots: Vec<i64> = list(
        c,
        "SELECT slot FROM humemdb_vector_i_code WHERE slot > 0 ORDER BY slot",
    );
    assert_eq!(hashed, slots, "{what}");
}

/// Writes of all kinds on rows that take their vectors from a few, in transactions and savepoints that are rolled back or not, and
/// on two connections. A walk with a list longer than the graph answers as the table does: the same rows in the same order.
#[test]
fn rows_of_few_vectors_are_written_in_every_way() {
    for (seed, threads) in [(3, 1), (4, 4)] {
        let dir = Dir::new("copies-random");
        let mut r = Rng(seed);
        let open = || {
            let c = common::open_with(&dir.db(), 0, 5000);
            register_tuned(
                &c,
                Tuning {
                    compare_up_to: 0,
                    search_list_size: Some(5000),
                    build_threads: threads,
                    ..Tuning::default()
                },
            )
            .unwrap();
            c
        };
        let c = open();
        c.execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT UNIQUE, v BLOB, other INTEGER); BEGIN",
        )
        .unwrap();
        let pool: Vec<Vec<f32>> = (0..400).map(|_| r.vector()).collect();
        let pick = |r: &mut Rng| {
            // half of the rows take one of three vectors
            let n = if r.below(2) == 0 {
                r.below(3)
            } else {
                r.below(400)
            };
            pool[n as usize].clone()
        };
        for id in 1..=1500 {
            let v = if id <= 400 {
                pool[id as usize - 1].clone()
            } else {
                pick(&mut r)
            };
            insert(&c, id, &v);
        }
        c.execute_batch("COMMIT; UPDATE t SET label = 'l' || id")
            .unwrap();
        create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
        one_node_for_each_vector(&c, false, "built");
        let other = open();
        // reads as the file was before a round, while the memory copy is ahead of it
        let behind = open();
        let mut replaced = false;
        let check = |c: &Connection, r: &mut Rng, what: &str| {
            let before = compared_all();
            for q in [&pool[0], &pool[1], &pick(r), &r.vector()] {
                for k in [1, 10, 120] {
                    assert_eq!(found(c, q, k), exact(c, q, k), "{what}, k {k}");
                }
            }
            assert_eq!(compared_all(), before, "{what}: every row was compared");
        };
        check(&c, &mut r, "built");
        let mut next = 1500;
        for round in 0..60 {
            let what = format!("seed {seed}, round {round}");
            let w = if r.below(2) == 0 { &c } else { &other };
            let transaction = r.below(3) != 0;
            behind.execute_batch("BEGIN").unwrap();
            let had = exact(&behind, &pool[0], 2000);
            if transaction {
                w.execute_batch("BEGIN").unwrap();
            }
            for _ in 0..1 + r.below(if round % 10 == 9 { 1500 } else { 40 }) {
                let id = 1 + r.below(next as u64) as i64;
                match r.below(8) {
                    0 | 1 => {
                        next += 1;
                        insert(w, next, &pick(&mut r));
                    }
                    2 | 3 => {
                        w.execute("DELETE FROM t WHERE id = ?1", [id]).unwrap();
                    }
                    4 | 5 => {
                        w.execute(
                            "UPDATE t SET v = ?2 WHERE id = ?1",
                            params![id, blob(&pick(&mut r))],
                        )
                        .unwrap();
                    }
                    6 => {
                        // takes the row of this label out without a trigger
                        next += 1;
                        replaced = true;
                        w.execute(
                            "INSERT OR REPLACE INTO t(id, label, v) VALUES(?1, 'l' || ?2, ?3)",
                            params![next, id, blob(&pick(&mut r))],
                        )
                        .unwrap();
                    }
                    _ => {
                        next += 1;
                        w.execute(
                            "UPDATE OR IGNORE t SET id = ?2 WHERE id = ?1",
                            params![id, next],
                        )
                        .unwrap();
                    }
                }
                if transaction && r.below(200) == 0 {
                    w.execute_batch("SAVEPOINT s").unwrap();
                    for _ in 0..30 {
                        next += 1;
                        insert(w, next, &pick(&mut r));
                        w.execute("DELETE FROM t WHERE id = ?1", [next - 7])
                            .unwrap();
                    }
                    check(w, &mut r, &what);
                    w.execute_batch("ROLLBACK TO s; RELEASE s").unwrap();
                }
            }
            check(w, &mut r, &what);
            if transaction {
                let end = if r.below(3) == 0 {
                    "ROLLBACK"
                } else {
                    "COMMIT"
                };
                w.execute_batch(end).unwrap();
            }
            one_node_for_each_vector(w, replaced, &what);
            check(&c, &mut r, &what);
            check(&other, &mut r, &what);
            assert_eq!(exact(&behind, &pool[0], 2000), had, "{what}");
            for q in [&pool[0], &pool[1], &pool[2]] {
                for k in [1, 10, 120] {
                    assert_eq!(found(&behind, q, k), exact(&behind, q, k), "{what}: behind");
                }
            }
            behind.execute_batch("COMMIT").unwrap();
        }
        // read from the file alone
        drop((c, other, behind));
        check(&open(), &mut r, "read anew");
    }
}

/// The memory copy takes the rows of a node one by one. Writes that it takes in at once, of rows that leave a node and come back,
/// of the row that the node is saved with, and of a node that goes and is made anew, leave it as the table is. A connection that is
/// behind still finds each row with the vector that it had.
#[test]
fn rows_leave_a_node_and_come_back_between_two_reads() {
    let dir = Dir::new("copies-behind");
    let mut r = Rng(11);
    let c = threaded(&dir.db(), 1);
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
        .unwrap();
    for id in 1..=300 {
        insert(&c, id, &r.vector());
    }
    let (v, w) = (r.vector(), r.vector());
    for id in 1001..=1010 {
        insert(&c, id, &v);
    }
    c.execute_batch("COMMIT").unwrap();
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    let (reading, behind) = (threaded(&dir.db(), 1), threaded(&dir.db(), 1));
    let same = |c: &Connection, what: &str| {
        let before = compared_all();
        for q in [&v, &w] {
            for k in [1, 5, 40] {
                assert_eq!(found(c, q, k), exact(c, q, k), "{what}, k {k}");
            }
        }
        assert_eq!(compared_all(), before, "{what}: every row was compared");
    };
    let set = |id: i64, to: &[f32]| {
        c.execute("UPDATE t SET v = ?2 WHERE id = ?1", params![id, blob(to)])
            .unwrap();
    };
    let delete = |from: i64, to: i64| {
        c.execute("DELETE FROM t WHERE id BETWEEN ?1 AND ?2", [from, to])
            .unwrap();
    };
    let steps: [(&str, &dyn Fn()); 5] = [
        ("a row away and back", &|| {
            set(1005, &w);
            set(1005, &v);
        }),
        ("the row the node is saved with away and back", &|| {
            set(1001, &w);
            set(1001, &v);
        }),
        ("rows go, and one takes the number of another", &|| {
            delete(1001, 1003);
            insert(&c, 1011, &v);
            delete(1011, 1011);
            insert(&c, 1012, &v);
            set(1012, &w);
        }),
        ("the node goes and is made anew", &|| {
            delete(1001, 1100);
            for id in 1021..=1025 {
                insert(&c, id, &v);
            }
        }),
        ("one row of the node is left, then more", &|| {
            delete(1022, 1025);
            insert(&c, 1030, &v);
            insert(&c, 1002, &v);
            delete(1021, 1021);
        }),
    ];
    for (what, write) in steps {
        same(&reading, what);
        behind.execute_batch("BEGIN").unwrap();
        let had = (exact(&behind, &v, 40), exact(&behind, &w, 40));
        write();
        same(&reading, what);
        assert_eq!(
            (exact(&behind, &v, 40), exact(&behind, &w, 40)),
            had,
            "{what}"
        );
        same(&behind, what);
        behind.execute_batch("COMMIT").unwrap();
        one_node_for_each_vector(&c, false, what);
    }
}

/// More rows asked for than there are different vectors: every copy is returned, the nearest vector first and each from its smallest
/// id, as the table itself orders them. Down to the last row of a node.
#[test]
fn more_rows_than_different_vectors() {
    let dir = Dir::new("copies-few");
    let mut r = Rng(5);
    let c = threaded(&dir.db(), 1);
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    c.execute_batch("BEGIN").unwrap();
    for id in 1..=300 {
        insert(&c, id, &r.vector());
    }
    let three = [r.vector(), r.vector(), r.vector()];
    for id in 1001..=1900 {
        insert(&c, id, &three[id as usize % 3]);
    }
    // smaller than every id of its node
    insert(&c, -4, &three[0]);
    c.execute_batch("COMMIT; DELETE FROM t WHERE id BETWEEN 1 AND 300")
        .unwrap();
    let all = |c: &Connection, what: &str| {
        let before = compared_all();
        for q in &three {
            // fewer than the rows, so that the graph is walked
            for k in [1, 10, 350, 800] {
                assert_eq!(found(c, q, k), exact(c, q, k), "{what}, k {k}");
            }
        }
        assert_eq!(compared_all(), before, "{what}: every row was compared");
        one_node_for_each_vector(c, false, what);
    };
    all(&c, "three vectors");
    assert_eq!(found(&c, &three[0], 2), [-4, 1002]);
    // the row that the code of its node is saved with goes, and then its smallest
    for id in [1002, -4, 1005] {
        c.execute("DELETE FROM t WHERE id = ?1", [id]).unwrap();
        all(&c, "one row less");
    }
    c.execute("DELETE FROM t WHERE id % 3 = 0", []).unwrap();
    assert_eq!(
        list::<i64>(&c, "SELECT count(*) FROM humemdb_vector_i_code"),
        [3]
    );
    assert_eq!(
        found(&c, &three[0], 500).len(),
        exact(&c, &three[0], 500).len()
    );
    c.execute("DELETE FROM t", []).unwrap();
    assert_eq!(found(&c, &three[0], 5), Vec::<i64>::new());
    for table in ["same", "hash"] {
        assert_eq!(
            list::<i64>(
                &c,
                &format!("SELECT count(*) FROM humemdb_vector_i_{table}")
            ),
            [0]
        );
    }
}
