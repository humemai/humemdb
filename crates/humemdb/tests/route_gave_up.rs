//! A read that the exact aggregate gave up on is remembered (#719): its repeat goes straight to SQLite
//! while the data is the same, and is tried on the copy again after any commit (also one by another
//! handle on the file). The count of the long path of the choice is the count of tries on DuckDB.
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};

/// `g` is the group, `x` a REAL. Group 1 holds an infinite value, which the exact aggregate cannot prove
/// a sum of, so every sum of group 1 raises; group 2 sums fine.
fn open(name: &str) -> (Database, std::path::PathBuf, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("humemdb-gaveup-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("g.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, x REAL);
         CREATE TABLE other (id INTEGER PRIMARY KEY, y INTEGER);
         INSERT INTO t VALUES (1, 1, 1.5), (2, 1, 9e999), (3, 2, 2.5), (4, 2, 0.25), (5, 3, 4.0);",
    )
    .unwrap();
    (db, path, dir)
}

const BY_PARAM: &str = "SELECT sum(x) FROM t WHERE g = ?";

fn on_duck(db: &Database, sql: &str, p: &[Value]) -> humemdb::Routed {
    let r = db.query_on(sql, p, Engine::DuckDb).unwrap();
    let want = db.query_on(sql, p, Engine::Sqlite).unwrap();
    assert_eq!(r.rows.to_values(), want.rows.to_values(), "{sql} {p:?}");
    r
}

#[test]
fn a_repeat_of_a_read_that_gave_up_does_not_run_on_duckdb_again() {
    let (db, _, dir) = open("repeat");
    let p = [Value::Integer(1)];
    let first = on_duck(&db, BY_PARAM, &p);
    assert_eq!(first.engine, Engine::Sqlite);
    assert!(first.reason.contains("gave up"), "{}", first.reason);
    assert_eq!(db.route_long_paths(), 1);
    for _ in 0..5 {
        let r = on_duck(&db, BY_PARAM, &p);
        assert_eq!(r.engine, Engine::Sqlite);
        assert!(r.reason.contains("remembered"), "{}", r.reason);
    }
    assert_eq!(db.route_long_paths(), 1, "a repeat ran on DuckDB again");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn another_value_is_not_affected_by_a_raise_for_this_one() {
    let (db, _, dir) = open("values");
    // with a bound value
    on_duck(&db, BY_PARAM, &[Value::Integer(1)]);
    let ok = on_duck(&db, BY_PARAM, &[Value::Integer(2)]);
    assert_eq!(ok.engine, Engine::DuckDb, "{}", ok.reason);
    assert_eq!(db.route_long_paths(), 2);
    // with the value written in the text, where the memo shares one key for the two texts
    on_duck(&db, "SELECT sum(x) FROM t WHERE g = 1", &[]);
    let ok = on_duck(&db, "SELECT sum(x) FROM t WHERE g = 2", &[]);
    assert_eq!(ok.engine, Engine::DuckDb, "{}", ok.reason);
    let again = on_duck(&db, "SELECT sum(x) FROM t WHERE g = 1", &[]);
    assert!(again.reason.contains("remembered"), "{}", again.reason);
    assert_eq!(db.route_long_paths(), 4);
    // the value that did not raise runs on DuckDB again and again
    let ok = on_duck(&db, "SELECT sum(x) FROM t WHERE g = 2", &[]);
    assert_eq!(ok.engine, Engine::DuckDb);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_change_of_the_data_makes_the_read_run_on_duckdb_again() {
    let (db, path, dir) = open("change");
    let p = [Value::Integer(1)];
    on_duck(&db, BY_PARAM, &p);
    on_duck(&db, BY_PARAM, &p);
    assert_eq!(db.route_long_paths(), 1);
    let mut tries = 1;
    // an insert, an update and a delete in the table, by this handle
    for write in [
        "INSERT INTO t VALUES (10, 1, 0.5)",
        "UPDATE t SET x = 0.75 WHERE id = 10",
        "DELETE FROM t WHERE id = 10",
    ] {
        db.execute(write, &[]).unwrap();
        let r = on_duck(&db, BY_PARAM, &p);
        tries += 1;
        assert_eq!(db.route_long_paths(), tries, "{write}: not tried again");
        assert!(r.reason.contains("gave up"), "{write}: {}", r.reason);
        on_duck(&db, BY_PARAM, &p);
        assert_eq!(
            db.route_long_paths(),
            tries,
            "{write}: not remembered again"
        );
    }
    // the same, by another handle on the file (what another process looks like)
    let other = Database::open(&path).unwrap();
    for write in [
        "INSERT INTO t VALUES (11, 1, 0.5)",
        "UPDATE t SET x = 0.75 WHERE id = 11",
        "DELETE FROM t WHERE id = 11",
    ] {
        other.execute(write, &[]).unwrap();
        on_duck(&db, BY_PARAM, &p);
        tries += 1;
        assert_eq!(db.route_long_paths(), tries, "{write} by another handle");
    }
    // the infinite value goes: the sum is proven, and DuckDB answers
    other.execute("DELETE FROM t WHERE id = 2", &[]).unwrap();
    let r = on_duck(&db, BY_PARAM, &p);
    assert_eq!(r.engine, Engine::DuckDb, "{}", r.reason);
    let _ = std::fs::remove_dir_all(dir);
}

/// The choice made and documented: the position of the change log is one for the file, so a write to
/// another table also makes the read run on DuckDB again, once. The answer is right either way.
#[test]
fn a_write_to_an_unrelated_table_also_lets_the_read_try_again_once() {
    let (db, _, dir) = open("unrelated");
    let p = [Value::Integer(1)];
    on_duck(&db, BY_PARAM, &p);
    on_duck(&db, BY_PARAM, &p);
    assert_eq!(db.route_long_paths(), 1);
    db.execute("INSERT INTO other VALUES (1, 1)", &[]).unwrap();
    let r = on_duck(&db, BY_PARAM, &p);
    assert!(r.reason.contains("gave up"), "{}", r.reason);
    assert_eq!(db.route_long_paths(), 2);
    on_duck(&db, BY_PARAM, &p);
    assert_eq!(db.route_long_paths(), 2);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn only_the_give_up_of_the_aggregate_is_remembered() {
    let (db, _, dir) = open("other-errors");
    // an integer sum that stays inside 64 bits is proven, so nothing is remembered for it
    let sql = "SELECT sum(id) FROM t WHERE g = ?";
    let p = [Value::Integer(1)];
    let r = on_duck(&db, sql, &p);
    assert_eq!(r.engine, Engine::DuckDb, "{}", r.reason);
    on_duck(&db, sql, &p);
    assert_eq!(db.route_long_paths(), 2);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_memory_of_gave_up_reads_stays_bounded() {
    let (db, _, dir) = open("bounded");
    for i in 0..1100 {
        let sql = format!("SELECT sum(x) FROM t WHERE g = 1 AND id <> {i}");
        on_duck(&db, &sql, &[]);
    }
    assert!(db.route_memo_len() <= 1024, "{}", db.route_memo_len());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_huge_value_is_not_remembered() {
    let (db, _, dir) = open("huge");
    db.execute_batch("CREATE TABLE s (id INTEGER PRIMARY KEY, name TEXT, x REAL); INSERT INTO s VALUES (1, 'a', 9e999)")
        .unwrap();
    let big = [Value::Text("b".repeat(1 << 20))];
    let sql = "SELECT sum(x) FROM s WHERE name <> ?";
    // the copy is tried and gives up, the key would be too long, so nothing is remembered and it is tried again
    let first = on_duck(&db, sql, &big);
    assert!(first.reason.contains("gave up"), "{}", first.reason);
    assert_eq!(db.route_memo_len(), 0);
    on_duck(&db, sql, &big);
    assert_eq!(db.route_long_paths(), 2);
    let _ = std::fs::remove_dir_all(dir);
}
