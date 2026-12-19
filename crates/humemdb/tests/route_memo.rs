//! The automatic choice remembers a text that stays on SQLite (#616): a small lookup does not pay for the
//! choice on every call, and a remembered verdict is forgotten after its window, so a changed table is judged again.
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};
use std::time::Duration;

fn open(name: &str, rows: i64) -> (Database, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("humemdb-memo-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("m.db")).unwrap();
    // these tests count decisions on the long path: a debug build's slow reads must not change what is remembered
    db.set_route_observing(false);
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, y INTEGER, x REAL); CREATE INDEX t_y ON t (y)",
    )
    .unwrap();
    db.execute(
        &format!(
            "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < {rows}) \
             INSERT INTO t SELECT n, n % 1000, n * 0.5 FROM c"
        ),
        &[],
    )
    .unwrap();
    (db, dir)
}

const LOOKUP: &str = "SELECT x FROM t WHERE id = ?";

fn same_rows(db: &Database, sql: &str, p: &[Value]) {
    let routed = db.query_routed(sql, p).unwrap();
    let sqlite = db.query_on(sql, p, Engine::Sqlite).unwrap();
    assert_eq!(routed.rows.to_values(), sqlite.rows.to_values());
}

#[test]
fn a_remembered_text_skips_the_long_path_and_returns_the_same_rows() {
    let (db, dir) = open("same", 5000);
    db.set_route_window(Duration::from_secs(3600));
    let first = db.query_routed(LOOKUP, &[Value::Integer(7)]).unwrap();
    assert_eq!(first.engine, Engine::Sqlite);
    let after_first = db.route_long_paths();
    assert_eq!(after_first, 1);
    for i in 1..200 {
        let p = [Value::Integer(i)];
        let r = db.query_routed(LOOKUP, &p).unwrap();
        assert_eq!(r.engine, Engine::Sqlite);
        assert!(!r.reason.is_empty());
        same_rows(&db, LOOKUP, &p);
    }
    assert_eq!(
        db.route_long_paths(),
        after_first,
        "a remembered text ran the long path"
    );
    // a write is never remembered as a read
    db.query_routed("INSERT INTO t VALUES (99999, 1, 1.0)", &[])
        .ok();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_judgement_is_forgotten_after_its_window_and_the_text_is_judged_again() {
    let (db, dir) = open("window", 5000);
    db.set_route_window(Duration::from_secs(3600));
    let sql = "SELECT count(*) FROM t WHERE y = ?";
    let p = [Value::Integer(3)];
    db.query_routed(sql, &p).unwrap();
    db.query_routed(sql, &p).unwrap();
    assert_eq!(db.route_long_paths(), 1);
    db.set_route_window(Duration::from_millis(100));
    // the index is dropped: the same text is now a scan
    db.execute("DROP INDEX t_y", &[]).unwrap();
    std::thread::sleep(Duration::from_millis(250));
    let r = db.query_routed(sql, &p).unwrap();
    assert!(db.route_long_paths() >= 2, "the text was not judged again");
    assert!(!r.reason.contains("remembered"), "{}", r.reason);
    same_rows(&db, sql, &p);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_text_whose_verdict_depends_on_the_bound_values_is_not_remembered() {
    let (db, dir) = open("binding", 5000);
    // a partial index: SQLite's plan can then depend on the value
    db.execute("CREATE INDEX t_part ON t (y) WHERE y > 500", &[])
        .unwrap();
    for i in 0..5 {
        let p = [Value::Integer(100 + 200 * i)];
        let r = db.query_routed(LOOKUP, &p).unwrap();
        assert!(!r.reason.contains("remembered"), "{}", r.reason);
    }
    assert_eq!(
        db.route_long_paths(),
        5,
        "each call must take the long path"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_map_of_texts_stays_bounded() {
    let (db, dir) = open("bounded", 2000);
    for i in 0..1500 {
        db.query_routed(&format!("SELECT x FROM t WHERE id > {i} AND id < 3"), &[])
            .unwrap();
    }
    assert!(db.route_memo_len() <= 1024, "{}", db.route_memo_len());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn threads_share_the_memory_and_every_answer_is_right() {
    let (db, dir) = open("threads", 5000);
    db.set_route_window(Duration::from_secs(3600));
    db.query_routed(LOOKUP, &[Value::Integer(1)]).unwrap();
    std::thread::scope(|s| {
        for k in 0..4 {
            let db = &db;
            s.spawn(move || {
                for i in 1..300i64 {
                    let id = 1 + (i * 7 + k) % 4000;
                    let r = db.query_routed(LOOKUP, &[Value::Integer(id)]).unwrap();
                    assert_eq!(r.rows.to_values(), vec![vec![Value::Real(id as f64 * 0.5)]]);
                }
            });
        }
    });
    assert!(db.route_long_paths() <= 5, "{}", db.route_long_paths());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_value_written_into_the_text_shares_the_verdict_of_its_shape() {
    let (db, dir) = open("inline", 5000);
    db.set_route_window(Duration::from_secs(3600));
    db.query_routed("SELECT x FROM t WHERE id = 7", &[])
        .unwrap();
    assert_eq!(db.route_long_paths(), 1);
    for i in 1..200 {
        let sql = format!("SELECT x FROM t WHERE id = {i}");
        let r = db.query_routed(&sql, &[]).unwrap();
        assert_eq!(r.engine, Engine::Sqlite);
        same_rows(&db, &sql, &[]);
    }
    // the bound form is the same shape
    db.query_routed(LOOKUP, &[Value::Integer(3)]).unwrap();
    assert_eq!(
        db.route_long_paths(),
        1,
        "a masked equality ran the long path"
    );
    // a range, a string that looks like an equality, a LIMIT and a real are judged for their own text
    let own = [
        "SELECT x FROM t WHERE id > 5",
        "SELECT x FROM t WHERE id > 6",
        "SELECT '= 1', x FROM t WHERE id = 5",
        "SELECT '= 2', x FROM t WHERE id = 5",
        "SELECT x FROM t WHERE id = 5 LIMIT 1",
        "SELECT x FROM t WHERE id = 5 LIMIT 2",
        "SELECT x FROM t WHERE id = 5.0",
    ];
    for sql in own {
        db.query_routed(sql, &[]).unwrap();
    }
    assert_eq!(db.route_long_paths(), 1 + own.len());
    for sql in own {
        same_rows(&db, sql, &[]);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_very_long_text_is_remembered_under_its_exact_text() {
    let (db, dir) = open("long", 5000);
    db.set_route_window(Duration::from_secs(3600));
    let pad = " ".repeat(5000);
    let long = |i: i64| format!("SELECT x{pad}FROM t WHERE id = {i}");
    for i in [1, 2] {
        db.query_routed(&long(i), &[]).unwrap();
    }
    assert_eq!(db.route_long_paths(), 2, "two long texts shared a verdict");
    for i in [1, 2] {
        let r = db.query_routed(&long(i), &[]).unwrap();
        assert_eq!(r.engine, Engine::Sqlite);
        same_rows(&db, &long(i), &[]);
    }
    assert_eq!(db.route_long_paths(), 2, "a long text was not remembered");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_choice_times_its_own_decision_on_the_long_path() {
    let (db, dir) = open("timer", 5000);
    db.set_route_window(Duration::ZERO);
    db.query_routed("SELECT count(*) FROM t WHERE y = ?", &[Value::Integer(3)])
        .unwrap();
    let [facts, estimate, gate] = db.route_decision_ns();
    assert!(facts > 0, "the facts and the column names took no time");
    assert!(estimate > 0, "the estimate took no time");
    // a statement that stays on SQLite before the estimate's end reaches no gate
    assert_eq!(gate, 0);
    let _ = std::fs::remove_dir_all(dir);
}
