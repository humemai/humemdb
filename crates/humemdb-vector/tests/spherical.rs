//! Indexes of 1, 2, and 4 bits, whose codes need a quantizer that is trained on rows and saved with them: it is there with its codes
//! or not at all, and it is made anew where the rows move away from it.

// not every helper of the shared module is used here
#[allow(dead_code)]
mod common;

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

use common::*;
use humemdb_vector::{Metric, compared_all, create_index_with, drop_index};
use humemdb_vector_form::GraphSettings;
use rusqlite::{Connection, params};

/// Dimensions at which codes of 1 bit say something about a row.
const WIDE: usize = 64;

/// A vector around `at` in each of its first `WIDE / 2` numbers, and around `-at` in the others.
fn vector(r: &mut Rng, at: f32) -> Vec<f32> {
    (0..WIDE)
        .map(|d| {
            let noise = (r.next() >> 40) as f32 / 16_777_216.0 - 0.5;
            noise + if d < WIDE / 2 { at } else { -at }
        })
        .collect()
}

/// A place that the first rows are around, and one far from it, for both metrics.
const HERE: f32 = 0.5;
const THERE: f32 = 20.0;

fn away(r: &mut Rng, metric: Metric) -> Vec<f32> {
    let mut v = vector(r, if metric == Metric::L2 { THERE } else { 0.0 });
    if metric == Metric::Cosine {
        // another direction: the even numbers against the odd ones
        for (d, x) in v.iter_mut().enumerate() {
            *x += if d % 2 == 0 { 3.0 } else { -3.0 };
        }
    }
    v
}

fn settings(bits: u8) -> GraphSettings {
    GraphSettings {
        quantization_bits: bits,
        ..GraphSettings::default()
    }
}

/// A table of `n` rows around [`HERE`] with an index `i` of `bits` bits over it.
fn filled(dir: &Dir, metric: Metric, bits: u8, n: i64) -> (Connection, Rng) {
    let c = open(&dir.db());
    let mut r = Rng(1419);
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
        .unwrap();
    for id in 1..=n {
        insert(&c, id, &vector(&mut r, HERE));
    }
    create_index_with(&c, "i", "t", "v", WIDE, metric, settings(bits)).unwrap();
    c.execute_batch("COMMIT").unwrap();
    (c, r)
}

fn add(c: &Connection, ids: std::ops::Range<i64>, mut v: impl FnMut() -> Vec<f32>) {
    for id in ids {
        insert(c, id, &v());
    }
}

/// The trained quantizer as it is saved, and every code of the graph.
type Saved = (Option<Vec<u8>>, Vec<(i64, Vec<u8>)>);

fn saved(c: &Connection) -> Saved {
    let quantizer = c
        .query_row(
            "SELECT max(v) FROM humemdb_vector_i_meta WHERE k = 'quantizer'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let codes = c
        .prepare("SELECT slot, code FROM humemdb_vector_i_code ORDER BY slot")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    (quantizer, codes)
}

/// The part that walks must find at least: codes of 1 bit say far less about rows of nothing but noise than codes of 2.
fn enough(bits: u8) -> f64 {
    if bits == 1 { 0.7 } else { 0.9 }
}

/// The first `n` rows go and `n` rows far from them come: what the table holds moves on.
fn move_away(c: &Connection, r: &mut Rng, metric: Metric, n: i64) {
    c.execute("DELETE FROM t WHERE id <= ?1", [n]).unwrap();
    add(c, 10_000..10_000 + n, || away(r, metric));
}

/// The part of the 10 nearest rows of 40 queries around the rows that `q` makes that walks of the graph find.
fn recall(c: &Connection, metric: Metric, mut q: impl FnMut() -> Vec<f32>) -> f64 {
    let mut found = 0;
    for _ in 0..40 {
        let q = q();
        let want = nearest(c, &q, 10, metric);
        let before = compared_all();
        let got = search(c, &q, 10).unwrap();
        assert_eq!(compared_all(), before, "every row was compared");
        found += got.iter().filter(|g| want.contains(&g.0)).count();
    }
    found as f64 / 400.0
}

#[test]
fn codes_of_one_two_and_four_bits_find_the_nearest_rows() {
    for metric in [Metric::Cosine, Metric::L2] {
        for bits in [1, 2, 4] {
            let dir = Dir::new(&format!("sph-{metric:?}-{bits}"));
            let (c, mut r) = filled(&dir, metric, bits, 2_000);
            let (quantizer, codes) = saved(&c);
            assert!(quantizer.is_some());
            let len = WIDE * usize::from(bits) / 8 + 6;
            assert!(codes.iter().all(|c| c.1.len() == len), "{metric:?} {bits}");
            // rows that are written one by one afterwards, too
            add(&c, 2_001..2_200, || vector(&mut r, HERE));
            let found = recall(&c, metric, || vector(&mut r, HERE));
            assert!(found > enough(bits), "{metric:?} {bits}: {found}");
            drop(c);
            let c = open(&dir.db());
            let found = recall(&c, metric, || vector(&mut r, HERE));
            assert!(found > enough(bits), "{metric:?} {bits} reopened: {found}");
        }
    }
}

/// The same rows give the same quantizer and the same codes.
#[test]
fn the_same_rows_give_the_same_codes() {
    let made = |name: &str| {
        let dir = Dir::new(name);
        let (c, _) = filled(&dir, Metric::Cosine, 1, 600);
        saved(&c)
    };
    assert_eq!(made("same-a"), made("same-b"));
}

#[test]
fn no_quantizer_below_the_rows_that_start_a_graph() {
    let dir = Dir::new("sph-small");
    let (c, mut r) = filled(&dir, Metric::L2, 1, 0);
    assert_eq!(saved(&c), (None, Vec::new()));
    assert!(search(&c, &vector(&mut r, HERE), 10).unwrap().is_empty());
    add(&c, 1..256, || vector(&mut r, HERE));
    assert_eq!(saved(&c).0, None);
    let q = vector(&mut r, HERE);
    let got: Vec<i64> = search(&c, &q, 10)
        .unwrap()
        .into_iter()
        .map(|g| g.0)
        .collect();
    assert_eq!(got, nearest(&c, &q, 10, Metric::L2));
    // a start that is rolled back leaves none
    c.execute_batch("BEGIN").unwrap();
    insert(&c, 256, &vector(&mut r, HERE));
    insert(&c, 257, &vector(&mut r, HERE));
    let other = open(&dir.db());
    assert_eq!(saved(&other).0, None);
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(saved(&c), (None, Vec::new()));
    add(&c, 256..300, || vector(&mut r, HERE));
    assert!(saved(&c).0.is_some());
    assert_eq!(saved(&other), saved(&c));
    assert!(recall(&other, Metric::L2, || vector(&mut r, HERE)) > enough(1));
    drop_index(&c, "i").unwrap();
}

/// Rows that move far from those the quantizer was trained on make it be trained anew, with every code, and other connections
/// go on with the two as they are saved. Rows like the first ones leave it as it is.
#[test]
fn rows_that_move_away_train_the_quantizer_anew() {
    for metric in [Metric::Cosine, Metric::L2] {
        for bits in [1, 2, 4] {
            let dir = Dir::new(&format!("drift-{metric:?}-{bits}"));
            let (c, mut r) = filled(&dir, metric, bits, 600);
            let other = open(&dir.db());
            let at_first = enough(bits);
            assert!(recall(&other, metric, || vector(&mut r, HERE)) > at_first);
            let first = saved(&c);
            c.execute_batch("BEGIN").unwrap();
            add(&c, 1_000..1_400, || vector(&mut r, HERE));
            c.execute_batch("COMMIT").unwrap();
            assert_eq!(saved(&c).0, first.0, "{metric:?} {bits}: rows of one kind");

            let before = saved(&c);
            c.execute_batch("BEGIN").unwrap();
            move_away(&c, &mut r, metric, 2_000);
            // the others see what was there until the commit
            assert_eq!(saved(&other), before);
            assert!(recall(&other, metric, || vector(&mut r, HERE)) > at_first);
            c.execute_batch("ROLLBACK").unwrap();
            assert_eq!(saved(&c), before, "{metric:?} {bits}: rolled back");
            assert!(recall(&c, metric, || vector(&mut r, HERE)) > at_first);

            c.execute_batch("BEGIN").unwrap();
            move_away(&c, &mut r, metric, 2_000);
            c.execute_batch("COMMIT").unwrap();
            let after = saved(&c);
            assert_ne!(after.0, before.0, "{metric:?} {bits}: not trained anew");
            assert_eq!(saved(&other), after);
            for c in [&c, &other, &open(&dir.db())] {
                let found = recall(c, metric, || away(&mut r, metric));
                assert!(found > enough(bits), "{metric:?} {bits}: {found}");
            }
            // writes go on over what was made anew
            add(&c, 20_000..20_100, || away(&mut r, metric));
            assert!(recall(&other, metric, || away(&mut r, metric)) > enough(bits));
        }
    }
}

/// Within one transaction: rows are put into the graph where a search had to compare many of them, which trains the quantizer
/// anew, and the transaction goes on with it, or rolls all of it back.
#[test]
fn a_quantizer_made_anew_within_a_transaction() {
    for end in ["COMMIT", "ROLLBACK"] {
        let dir = Dir::new(&format!("within-{end}"));
        let (c, mut r) = filled(&dir, Metric::L2, 1, 600);
        let other = open(&dir.db());
        let before = saved(&c);
        c.execute_batch("BEGIN; SAVEPOINT a").unwrap();
        move_away(&c, &mut r, Metric::L2, 2_000);
        search(&c, &vector(&mut r, HERE), 10).unwrap();
        insert(&c, 4_000, &away(&mut r, Metric::L2));
        assert_ne!(saved(&c).0, before.0, "not trained anew");
        assert_eq!(saved(&other), before);
        let q = away(&mut r, Metric::L2);
        insert(&c, 4_001, &q);
        assert_eq!(search(&c, &q, 1).unwrap()[0].0, 4_001);
        c.execute_batch("ROLLBACK TO a").unwrap();
        assert_eq!(saved(&c), before);
        assert!(recall(&c, Metric::L2, || vector(&mut r, HERE)) > enough(1));

        move_away(&c, &mut r, Metric::L2, 2_000);
        search(&c, &vector(&mut r, HERE), 10).unwrap();
        insert(&c, 4_000, &away(&mut r, Metric::L2));
        add(&c, 4_001..4_100, || away(&mut r, Metric::L2));
        c.execute_batch(end).unwrap();
        assert_eq!(saved(&c).0 != before.0, end == "COMMIT");
        assert_eq!(saved(&other), saved(&c));
        let at = if end == "COMMIT" { THERE } else { HERE };
        for c in [&c, &other] {
            let found = recall(c, Metric::L2, || vector(&mut r, at));
            assert!(found > enough(1), "{end}: {found}");
        }
    }
}

/// The child of the next test: trains the quantizer anew in a transaction and waits to be killed.
#[test]
fn killed_retraining_child() {
    let Some(path) = std::env::var_os("HUMEMDB_VECTOR_RETRAIN") else {
        return;
    };
    let c = open(path.as_ref());
    // small, so that pages of the open transaction are in the log of the file when the process dies
    c.pragma_update(None, "cache_size", 10).unwrap();
    let mut r = Rng(31);
    let before = saved(&c);
    c.execute_batch("BEGIN").unwrap();
    move_away(&c, &mut r, Metric::L2, 2_000);
    search(&c, &vector(&mut r, HERE), 10).unwrap();
    insert(&c, 4_000, &away(&mut r, Metric::L2));
    assert_ne!(saved(&c).0, before.0);
    println!("trained");
    std::thread::sleep(std::time::Duration::from_secs(600));
}

#[test]
fn a_kill_while_the_quantizer_is_made_anew_leaves_the_old_one() {
    let dir = Dir::new("sph-killed");
    let (c, mut r) = filled(&dir, Metric::L2, 2, 600);
    let before = saved(&c);
    c.close().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "killed_retraining_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("HUMEMDB_VECTOR_RETRAIN", dir.db())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let out = BufReader::new(child.stdout.take().unwrap());
    assert!(
        out.lines().any(|l| l.unwrap().contains("trained")),
        "the child did not train"
    );
    child.kill().unwrap();
    child.wait().unwrap();
    let c = open(&dir.db());
    assert_eq!(saved(&c), before);
    assert!(recall(&c, Metric::L2, || vector(&mut r, HERE)) > enough(2));
}

/// 0.13.0 made MinMax codes of 1 and 2 bits, in format 6.
#[test]
fn an_index_of_one_bit_of_an_older_version_is_refused_until_it_is_made_anew() {
    let dir = Dir::new("sph-older");
    let (c, mut r) = filled(&dir, Metric::Cosine, 1, 300);
    let format: i64 = c
        .query_row(
            "SELECT v FROM humemdb_vector_i_meta WHERE k = 'format'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(format, 7);
    c.execute(
        "UPDATE humemdb_vector_i_meta SET v = 6 WHERE k = 'format'",
        [],
    )
    .unwrap();
    let write = c
        .execute(
            "INSERT INTO t(id, v) VALUES(999, ?1)",
            params![blob(&vector(&mut r, HERE))],
        )
        .unwrap_err();
    for e in [search(&c, &vector(&mut r, HERE), 1).unwrap_err(), write] {
        assert!(e.to_string().contains("create it again"), "{e}");
    }
    drop_index(&c, "i").unwrap();
    create_index_with(&c, "i", "t", "v", WIDE, Metric::Cosine, settings(1)).unwrap();
    assert!(recall(&c, Metric::Cosine, || vector(&mut r, HERE)) > enough(1));
}

/// A code keeps the sum of its numbers in 16 bits.
#[test]
fn vectors_too_long_for_a_code_are_refused_when_the_index_is_made() {
    let dir = Dir::new("sph-long");
    let c = open(&dir.db());
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    let e = create_index_with(&c, "i", "t", "v", 21_846, Metric::L2, settings(2)).unwrap_err();
    assert!(e.to_string().contains("at most 21845"), "{e}");
    create_index_with(&c, "i", "t", "v", 21_845, Metric::L2, settings(2)).unwrap();
}

#[test]
fn few_dimensions() {
    for dim in [1, 2, 3, 7, 9] {
        for bits in [1, 2, 4] {
            let dir = Dir::new(&format!("sph-dim-{dim}-{bits}"));
            let c = open(&dir.db());
            let mut r = Rng(9);
            c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
                .unwrap();
            let mut at = || -> Vec<f32> { vector(&mut r, 0.0)[..dim].to_vec() };
            add(&c, 1..400, &mut at);
            create_index_with(&c, "i", "t", "v", dim, Metric::L2, settings(bits)).unwrap();
            add(&c, 400..500, &mut at);
            c.execute_batch("COMMIT").unwrap();
            let q = at();
            let got = search(&c, &q, 5).unwrap();
            assert_eq!(got.len(), 5, "{dim} {bits}");
        }
    }
}

/// Rows of two places in turn, so that every other slot holds one of either. Where the rows of one place go, every other slot
/// is empty, and the drift must still be seen.
#[test]
fn drift_is_seen_where_every_other_slot_is_empty() {
    let dir = Dir::new("sph-holes");
    let c = open(&dir.db());
    let mut r = Rng(1419);
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
        .unwrap();
    for id in 1..=2_000 {
        let at = if id % 2 == 1 { HERE } else { -THERE };
        insert(&c, id, &vector(&mut r, at));
    }
    create_index_with(&c, "i", "t", "v", WIDE, Metric::L2, settings(2)).unwrap();
    c.execute_batch("COMMIT").unwrap();
    let before = saved(&c).0;
    c.execute("DELETE FROM t WHERE id % 2 = 1", []).unwrap();
    assert_ne!(saved(&c).0, before);
}

/// A query farther out than a code can hold is compared with every row, and finds the nearest.
#[test]
fn a_query_that_no_code_can_hold_compares_every_row() {
    for bits in [1, 2, 4] {
        let dir = Dir::new(&format!("sph-far-query-{bits}"));
        let (c, mut r) = filled(&dir, Metric::L2, bits, 600);
        let q = vector(&mut r, 1_000.0);
        let want = nearest(&c, &q, 10, Metric::L2);
        let before = compared_all();
        let got = search(&c, &q, 10).unwrap();
        assert_eq!(compared_all(), before + 1);
        assert!(got.iter().all(|g| want.contains(&g.0)), "{bits}");
    }
}

/// Rows of two places in turn again, and rows written that change nothing: every look takes rows of both places, and the
/// quantizer stays.
#[test]
fn rows_of_two_places_in_turn_are_no_drift() {
    let dir = Dir::new("sph-turns");
    let c = open(&dir.db());
    let mut r = Rng(1419);
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
        .unwrap();
    for id in 1..=2_000 {
        let at = if id % 2 == 1 { HERE } else { -THERE };
        insert(&c, id, &vector(&mut r, at));
    }
    create_index_with(&c, "i", "t", "v", WIDE, Metric::L2, settings(2)).unwrap();
    c.execute_batch("COMMIT").unwrap();
    let before = saved(&c).0;
    c.execute(
        "INSERT INTO t SELECT id + 10000, v FROM t WHERE id <= 1000",
        [],
    )
    .unwrap();
    assert_eq!(saved(&c).0, before);
}

/// A saved quantizer that was cut short is not read: every row is compared, and the nearest are found.
#[test]
fn a_saved_quantizer_cut_short_compares_every_row() {
    let dir = Dir::new("sph-cut");
    let (c, mut r) = filled(&dir, Metric::L2, 2, 600);
    c.execute(
        "UPDATE humemdb_vector_i_meta SET v = substr(v, 1, 3) WHERE k = 'quantizer'",
        [],
    )
    .unwrap();
    drop(c);
    let c = open(&dir.db());
    let q = vector(&mut r, HERE);
    let before = compared_all();
    let got: Vec<i64> = search(&c, &q, 10)
        .unwrap()
        .into_iter()
        .map(|g| g.0)
        .collect();
    assert_eq!(compared_all(), before + 1);
    assert_eq!(got, nearest(&c, &q, 10, Metric::L2));
}
