//! The settings of the graph: codes of float32 (`quantization_bits` 32), `max_degree`, and `build_list_size`.

#[allow(dead_code)] // the other test targets use the rest
mod common;

use std::process::Command;

use common::{DIM, Dir, Rng, blob, ids, insert, nearest, open_with, search};
use humemdb_vector::{
    GraphSettings, Metric, Tuning, VectorType, Vectors, compared_all, create_index_with,
    drop_index, graph_settings, register_tuned,
};
use rusqlite::{Connection, params};

const FULL: GraphSettings = GraphSettings {
    quantization_bits: 32,
    max_degree: 32,
    build_list_size: 64,
};

/// A file whose graphs are built and written on one thread, so that the same rows give the same links.
fn open(dir: &Dir) -> Connection {
    open_tuned(
        dir,
        Tuning {
            compare_up_to: 0,
            build_threads: 1,
            ..Tuning::default()
        },
    )
}

fn open_tuned(dir: &Dir, tuning: Tuning) -> Connection {
    let c = Connection::open(dir.db()).unwrap();
    c.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
        .unwrap();
    c.pragma_update(None, "synchronous", "OFF").unwrap();
    register_tuned(&c, tuning).unwrap();
    c
}

fn table(c: &Connection, rows: i64, rng: &mut Rng) {
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
        .unwrap();
    for id in 1..=rows {
        insert(c, id, &rng.vector());
    }
    c.execute_batch("COMMIT").unwrap();
}

fn index(c: &Connection, metric: Metric, ty: VectorType, graph: GraphSettings) {
    let vectors = Vectors {
        dimensions: Some(DIM),
        vector_type: ty,
    };
    create_index_with(c, "i", "t", "v", vectors, metric, graph).unwrap();
}

fn one<T: rusqlite::types::FromSql>(c: &Connection, sql: &str) -> T {
    c.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// The fewest and the most bytes of a code.
fn code_bytes(c: &Connection) -> (i64, i64) {
    let sql = "SELECT min(length(code)), max(length(code)) FROM humemdb_vector_i_code";
    c.query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
}

fn links(c: &Connection) -> Vec<(i64, Vec<u8>)> {
    c.prepare("SELECT slot, links FROM humemdb_vector_i_link ORDER BY slot")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn most_links(c: &Connection) -> i64 {
    one(
        c,
        "SELECT max(length(links)) / 4 FROM humemdb_vector_i_link",
    )
}

/// The answers for a few queries, from the graph, are those of a comparison of every row, and so are those among a third of
/// the rows.
fn check(c: &Connection, metric: Metric, ty: VectorType) {
    let mut rng = Rng(77);
    let third: Vec<i64> = one::<String>(c, "SELECT group_concat(id) FROM t WHERE id % 3 = 0")
        .split(',')
        .map(|id| id.parse().unwrap())
        .collect();
    for _ in 0..10 {
        let q = rng.vector();
        let before = compared_all();
        let got: Vec<i64> = search(c, &q, 10).unwrap().iter().map(|r| r.0).collect();
        let allowed: Vec<i64> = c
            .prepare_cached("SELECT rowid FROM humemdb_vector_search('i', ?1, 10, ?2)")
            .unwrap()
            .query_map(params![blob(&q), ids(&third)], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(compared_all(), before, "the graph answers");
        // float16 rows are compared as stored, by the index and here
        let every = nearest(c, &q, usize::MAX >> 1, metric);
        assert_eq!(got, every[..10], "{metric:?} {ty:?}");
        let among: Vec<i64> = every
            .into_iter()
            .filter(|id| id % 3 == 0)
            .take(10)
            .collect();
        assert_eq!(allowed, among, "filtered, {metric:?} {ty:?}");
    }
}

#[test]
fn codes_of_32_bits_are_the_vectors_through_every_write() {
    for metric in [Metric::Cosine, Metric::L2] {
        for ty in [VectorType::Float32, VectorType::Float16] {
            let dir = Dir::new(&format!("full-{metric:?}-{ty:?}"));
            let c = open(&dir);
            let put = match ty {
                VectorType::Float32 => "?2",
                VectorType::Float16 => "vector16(?2)",
            };
            let mut rng = Rng(5);
            let write = |c: &Connection, sql: &str, id: i64, rng: &mut Rng| {
                c.execute(&sql.replace("?2", put), params![id, blob(&rng.vector())])
                    .unwrap();
            };
            let new = "INSERT INTO t(id, v) VALUES(?1, ?2)";
            c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
                .unwrap();
            for id in 1..=900 {
                write(&c, new, id, &mut rng);
            }
            c.execute_batch("COMMIT").unwrap();
            index(&c, metric, ty, FULL);
            let full = DIM as i64 * 4;
            let settled = |c: &Connection| {
                assert_eq!(graph_settings(c, "i").unwrap(), FULL);
                assert_eq!(code_bytes(c), (full, full));
                let format: i64 = one(c, "SELECT v FROM humemdb_vector_i_meta WHERE k = 'format'");
                assert_eq!(format, 5);
                check(c, metric, ty);
            };
            settled(&c);
            for id in 901..=1000 {
                write(&c, new, id, &mut rng);
            }
            for id in 1..=100 {
                write(&c, "UPDATE t SET v = ?2 WHERE id = ?1", id, &mut rng);
            }
            c.execute("DELETE FROM t WHERE id % 7 = 0", []).unwrap();
            settled(&c);
            // the copy in memory goes with the last connection, and is loaded again
            drop(c);
            let c = open(&dir);
            settled(&c);
            // made anew
            drop_index(&c, "i").unwrap();
            index(&c, metric, ty, FULL);
            settled(&c);
        }
    }
}

#[test]
fn another_process_reads_and_writes_an_index_of_32_bits() {
    if let Some(path) = std::env::var_os("HUMEMDB_VECTOR_OTHER") {
        let c = open_with(std::path::Path::new(&path), 0, 100);
        check(&c, Metric::L2, VectorType::Float32);
        insert(&c, 5000, &[3.0; DIM]);
        return;
    }
    let dir = Dir::new("other-process");
    let c = open(&dir);
    table(&c, 900, &mut Rng(5));
    index(&c, Metric::L2, VectorType::Float32, FULL);
    check(&c, Metric::L2, VectorType::Float32);
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "another_process_reads_and_writes_an_index_of_32_bits",
        ])
        .env("HUMEMDB_VECTOR_OTHER", dir.db())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && said.contains("1 passed"),
        "{said}"
    );
    assert_eq!(search(&c, &[3.0; DIM], 1).unwrap(), [(5000, 0.0)]);
}

#[test]
fn max_degree_bounds_the_links_of_every_write() {
    for max_degree in [8, 32, 96] {
        let dir = Dir::new(&format!("degree-{max_degree}"));
        let graph = GraphSettings {
            max_degree,
            ..GraphSettings::default()
        };
        let mut rng = Rng(5);
        let c = open(&dir);
        table(&c, 1500, &mut rng);
        index(&c, Metric::L2, VectorType::Float32, graph);
        let bounded = |c: &Connection| {
            assert_eq!(graph_settings(c, "i").unwrap(), graph);
            let most = most_links(c);
            assert!(most <= i64::from(max_degree), "{most} of {max_degree}");
            // a prune fills a list up to 7/8 of the most
            assert!(
                most >= i64::from(max_degree * 7 / 8),
                "{most} of {max_degree}"
            );
        };
        bounded(&c);
        drop(c);
        let c = open(&dir);
        c.execute("DELETE FROM t WHERE id % 5 = 0", []).unwrap();
        for id in 1501..=1800 {
            insert(&c, id, &rng.vector());
        }
        bounded(&c);
        check(&c, Metric::L2, VectorType::Float32);
    }
}

#[test]
fn build_list_size_is_that_of_the_build_and_of_later_inserts() {
    let graph = |build_list_size| GraphSettings {
        build_list_size,
        ..GraphSettings::default()
    };
    let built = |name: &str, n: u16| {
        let dir = Dir::new(name);
        let c = open(&dir);
        table(&c, 1500, &mut Rng(5));
        index(&c, Metric::L2, VectorType::Float32, graph(n));
        (dir, c)
    };
    let (_a, short) = built("list-short", 8);
    let (_b, long) = built("list-long", 256);
    assert_eq!(graph_settings(&long, "i").unwrap(), graph(256));
    assert_ne!(links(&short), links(&long), "the build");

    // two equal graphs, one of which is then told another length: only its inserts differ
    let (_c, as_made) = built("list-as-made", 64);
    let (told_dir, told) = built("list-told", 64);
    assert_eq!(
        links(&as_made),
        links(&told),
        "a build on one thread repeats"
    );
    told.execute_batch(
        "INSERT INTO humemdb_vector_i_meta VALUES('build_list_size', 256);
         UPDATE humemdb_vector_i_meta SET v = 5 WHERE k = 'format'",
    )
    .unwrap();
    drop(told);
    let told = open(&told_dir);
    for c in [&as_made, &told] {
        let mut rng = Rng(9);
        for id in 1501..=1600 {
            insert(c, id, &rng.vector());
        }
    }
    assert_ne!(links(&as_made), links(&told), "the inserts");
}

#[test]
fn settings_without_sense_are_refused() {
    let dir = Dir::new("refused");
    let c = open(&dir);
    table(&c, 900, &mut Rng(5));
    for (quantization_bits, max_degree, build_list_size) in [
        (16, 32, 64),
        (8, 7, 64),
        (8, 513, 64),
        (8, 32, 7),
        (8, 32, 4097),
    ] {
        let graph = GraphSettings {
            quantization_bits,
            max_degree,
            build_list_size,
        };
        let e = create_index_with(&c, "i", "t", "v", DIM, Metric::L2, graph).unwrap_err();
        assert!(e.to_string().contains("max_degree"), "{e}");
    }
    // the ends of the ranges are taken
    for (max_degree, build_list_size) in [(8, 8), (512, 4096)] {
        let graph = GraphSettings {
            max_degree,
            build_list_size,
            ..FULL
        };
        index(&c, Metric::L2, VectorType::Float32, graph);
        check(&c, Metric::L2, VectorType::Float32);
        drop_index(&c, "i").unwrap();
    }
    index(
        &c,
        Metric::L2,
        VectorType::Float32,
        GraphSettings::default(),
    );
    // a saved setting that no index can have, and one of a format that has no such setting
    for (key, value, format) in [("max_degree", 4, 5), ("max_degree", 64, 2)] {
        c.execute(
            "INSERT OR REPLACE INTO humemdb_vector_i_meta VALUES(?1, ?2)",
            params![key, value],
        )
        .unwrap();
        c.execute(
            "UPDATE humemdb_vector_i_meta SET v = ?1 WHERE k = 'format'",
            [format],
        )
        .unwrap();
        let e = search(&c, &[0.0; DIM], 1).unwrap_err();
        assert!(e.to_string().contains("damaged"), "{e}");
    }
}

/// The share of the ten nearest rows that a search finds where the codes alone pick them, with no rescoring.
#[test]
fn recall_of_32_bits_is_at_least_that_of_8() {
    let found = |quantization_bits| {
        let dir = Dir::new(&format!("recall-{quantization_bits}"));
        let c = open_tuned(
            &dir,
            Tuning {
                compare_up_to: 0,
                build_threads: 1,
                oversampling: Some(0),
                search_list_size: Some(100),
                ..Tuning::default()
            },
        );
        let mut rng = Rng(5);
        table(&c, 3000, &mut rng);
        let graph = GraphSettings {
            quantization_bits,
            ..GraphSettings::default()
        };
        index(&c, Metric::L2, VectorType::Float32, graph);
        (0..100)
            .map(|_| {
                let q = rng.vector();
                let want = nearest(&c, &q, 10, Metric::L2);
                let got = search(&c, &q, 10).unwrap();
                got.iter().filter(|(id, _)| want.contains(id)).count()
            })
            .sum::<usize>()
    };
    let (full, eight, one) = (found(32), found(8), found(1));
    println!("found of 1000: {full} at 32 bits, {eight} at 8, {one} at 1");
    assert!(full >= eight, "{full} < {eight}");
    assert!(full > one, "{full} <= {one}");
    assert!(full >= 990, "{full}");
}
