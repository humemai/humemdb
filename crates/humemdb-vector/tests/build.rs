//! `create_index` over rows that are there: the graph is built on several threads, in the one statement and transaction of the call.

mod common;

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::Duration;

use common::{DIM, Dir, Rng, blob, check, insert, open, search};
use humemdb_vector::{Metric, compared_all, create_index, drop_index};
use rusqlite::{Connection, ErrorCode, params};

/// Rows 1 to `n` of a table without an index: every 50th is NULL, every 10th a copy of one vector.
fn table(c: &Connection, n: i64, r: &mut Rng) {
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT UNIQUE, v BLOB, other INTEGER); BEGIN",
    )
    .unwrap();
    let copy = r.vector();
    for id in 1..=n {
        match id {
            id if id % 50 == 0 => {
                c.execute("INSERT INTO t(id) VALUES(?1)", [id]).unwrap();
            }
            id if id % 10 == 1 => insert(c, id, &copy),
            id => insert(c, id, &r.vector()),
        }
    }
    c.execute_batch("COMMIT").unwrap();
}

fn count(c: &Connection, sql: &str) -> i64 {
    c.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// Nothing of an index is in the file.
fn none_left(c: &Connection) {
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'humemdb_vector%'"
        ),
        0
    );
}

#[test]
fn a_graph_built_on_threads_answers_like_the_table() {
    let dir = Dir::new("built");
    let mut r = Rng(17);
    let c = open(&dir.db());
    table(&c, 6000, &mut r);
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    // 120 rows are NULL; a node for the 600 copies, one for each other row, and the start point
    assert_eq!(
        count(&c, "SELECT count(*) FROM humemdb_vector_i_code"),
        6000 - 120 - 600 + 2
    );
    assert_eq!(
        count(&c, "SELECT count(*) FROM humemdb_vector_i_same"),
        600 - 1
    );

    let before = compared_all();
    let (mut found, mut of) = (0, 0);
    for _ in 0..50 {
        let (f, o) = check(&c, &r.vector(), 10, "built");
        found += f;
        of += o;
    }
    assert!(found * 100 >= of * 95, "{found} of {of}");
    let rows = common::rows(&c);
    let mut missed = 0;
    for (id, v) in rows.iter().filter(|(id, _)| *id % 10 != 1) {
        missed += usize::from(!search(&c, v, 10).unwrap().iter().any(|g| g.0 == *id));
    }
    assert_eq!(missed, 0, "{missed} rows are not found");
    assert_eq!(compared_all(), before, "every row was compared");

    // and it goes on as any index: the file alone holds it
    c.execute("DELETE FROM t WHERE id % 3 = 0", []).unwrap();
    let new = r.vector();
    insert(&c, 7000, &new);
    let other = open(&dir.db());
    assert_eq!(search(&other, &new, 1).unwrap()[0].0, 7000);
    check(&other, &r.vector(), 10, "after writes");
}

#[test]
fn a_build_that_is_rolled_back_leaves_nothing() {
    let dir = Dir::new("build-rollback");
    let mut r = Rng(18);
    let c = open(&dir.db());
    table(&c, 3000, &mut r);
    c.execute_batch("BEGIN").unwrap();
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    check(&c, &r.vector(), 10, "inside");
    c.execute_batch("ROLLBACK").unwrap();
    none_left(&c);
    assert!(search(&c, &r.vector(), 10).is_err());
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    check(&c, &r.vector(), 10, "again");
}

#[test]
fn no_index_is_made_or_dropped_while_a_statement_runs() {
    let dir = Dir::new("build-busy");
    let mut r = Rng(23);
    let c = open(&dir.db());
    table(&c, 300, &mut r);
    let mut q = c.prepare("SELECT id FROM t").unwrap();
    let mut rows = q.query([]).unwrap();
    assert!(rows.next().unwrap().is_some());
    assert!(create_index(&c, "i", "t", "v", DIM, Metric::Cosine).is_err());
    none_left(&c);
    drop(rows);
    create_index(&c, "i", "t", "v", DIM, Metric::Cosine).unwrap();
    let mut rows = q.query([]).unwrap();
    assert!(rows.next().unwrap().is_some());
    assert!(drop_index(&c, "i").is_err());
    drop(rows);
    drop_index(&c, "i").unwrap();
    none_left(&c);
}

#[test]
fn a_row_that_is_no_vector_fails_the_build() {
    let dir = Dir::new("build-error");
    let mut r = Rng(19);
    let c = open(&dir.db());
    table(&c, 3000, &mut r);
    c.execute("UPDATE t SET v = x'00' WHERE id = 2222", [])
        .unwrap();
    assert!(create_index(&c, "i", "t", "v", DIM, Metric::Cosine).is_err());
    none_left(&c);
    insert(&c, 4000, &r.vector());
}

const DIMS: usize = 64;
/// Rows whose build takes seconds, so that what happens a moment after its start happens in the middle of it.
const MANY: i64 = 30_000;

fn many(c: &Connection) {
    let mut r = Rng(20);
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); BEGIN")
        .unwrap();
    for id in 1..=MANY {
        let v: Vec<f32> = (0..DIMS / DIM).flat_map(|_| r.vector()).collect();
        c.prepare_cached("INSERT INTO t(id, v) VALUES(?1, ?2)")
            .unwrap()
            .execute(params![id, blob(&v)])
            .unwrap();
    }
    c.execute_batch("COMMIT").unwrap();
}

#[test]
fn an_interrupted_build_leaves_nothing() {
    let dir = Dir::new("build-interrupt");
    let c = open(&dir.db());
    many(&c);
    let handle = c.get_interrupt_handle();
    let interrupter = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        handle.interrupt();
    });
    let e = create_index(&c, "i", "t", "v", DIMS, Metric::Cosine).unwrap_err();
    interrupter.join().unwrap();
    assert_eq!(
        e.sqlite_error_code(),
        Some(ErrorCode::OperationInterrupted),
        "{e}"
    );
    none_left(&c);
    assert_eq!(count(&c, "SELECT count(*) FROM t"), MANY);
    c.execute_batch("DELETE FROM t WHERE id = 1").unwrap();
}

/// The child of the next test: builds until it is killed.
#[test]
fn killed_build_child() {
    let Some(path) = std::env::var_os("HUMEMDB_VECTOR_KILL_BUILD") else {
        return;
    };
    let c = open(path.as_ref());
    println!("building");
    create_index(&c, "i", "t", "v", DIMS, Metric::Cosine).unwrap();
    println!("built");
}

#[test]
fn a_killed_build_leaves_nothing() {
    let dir = Dir::new("build-kill");
    let c = open(&dir.db());
    many(&c);
    c.close().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "killed_build_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("HUMEMDB_VECTOR_KILL_BUILD", dir.db())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(
        out.any(|l| l.unwrap().contains("building")),
        "the child did not start"
    );
    std::thread::sleep(Duration::from_millis(300));
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(
        !out.any(|l| l.unwrap().contains("built")),
        "the build was over before the kill"
    );
    let c = open(&dir.db());
    none_left(&c);
    assert_eq!(count(&c, "SELECT count(*) FROM t"), MANY);
    create_index(&c, "i", "t", "v", DIMS, Metric::Cosine).unwrap();
}
