//! Every storage class in every declared type, and many rows of every type: what the analytical copy holds
//! is what SQLite holds, or the build says why it cannot (#877).
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};
use std::path::PathBuf;

fn scratch(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("humemdb-copy-values-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

const DECLARED: [&str; 7] = ["INTEGER", "REAL", "NUMERIC", "TEXT", "BLOB", "DATE", ""];

const LITERALS: [&str; 24] = [
    "NULL",
    "0",
    "-7",
    "-9223372036854775808",
    "9007199254740993",
    "1.5",
    "-0.0",
    "9e999",
    "1e300",
    "''",
    "'abc'",
    "'12'",
    "'1.5'",
    "'a' || char(0) || 'b'",
    "'a text longer than twelve bytes, ünïcode'",
    "x''",
    "x'61'",
    "x'000102030405060708090a0b0c0d0e0f'",
    "CAST(x'ff' AS TEXT)",
    "'2026-01-02'",
    "'2026-1-2'",
    "' 2026-01-02 '",
    "'2026-01-02 10:00:00'",
    "'infinity'",
];

/// What the copy must hold for a SQLite value of this class in a column of this declared type, or a
/// part of the refusal. `None` for a date that DuckDB reads from text: it is pinned in `DATES`.
fn expected(declared: &str, class: &str, value: &Value) -> Option<Result<Value, &'static str>> {
    let column = match declared {
        "INTEGER" => "BIGINT",
        "REAL" | "NUMERIC" => "DOUBLE",
        "BLOB" => "BLOB",
        "DATE" => "DATE",
        _ => "VARCHAR",
    };
    Some(match (class, column, value) {
        ("null", _, _) => Ok(Value::Null),
        ("integer", "BIGINT", v) => Ok(v.clone()),
        ("integer", "DOUBLE", Value::Integer(i)) => {
            let f = *i as f64;
            if f as i128 == i128::from(*i) {
                Ok(Value::Real(f))
            } else {
                Err("a DOUBLE does not hold exactly")
            }
        }
        ("integer", "VARCHAR", Value::Integer(i)) => Ok(Value::Text(i.to_string())),
        ("integer", _, _) => Err("holds an integer"),
        ("real", "DOUBLE", v) => Ok(v.clone()),
        ("real", "VARCHAR", Value::Real(f)) => Ok(Value::Text(f.to_string())),
        ("real", _, _) => Err("holds a real number"),
        ("text", "VARCHAR", v) => Ok(v.clone()),
        ("text", "DATE", _) => return None,
        ("text", _, _) => Err("holds text"),
        ("blob", "BLOB", v) => Ok(v.clone()),
        ("blob", "VARCHAR", _) => Err("a blob in a text column"),
        ("blob", _, _) => Err("holds a blob"),
        other => panic!("{other:?}"),
    })
}

/// What the copy holds for these texts in a DATE column, which is not the text that SQLite holds (a time is
/// dropped, and `infinity` is read back as a day far ahead), so no read of such a column is answered from the
/// copy (`a_date_column_is_not_read_from_the_copy`). Any other text stops the build with DuckDB's error.
const DATES: [(&str, &str); 5] = [
    ("2026-01-02", "2026-01-02"),
    ("2026-1-2", "2026-01-02"),
    (" 2026-01-02 ", "2026-01-02"),
    ("2026-01-02 10:00:00", "2026-01-02"),
    ("infinity", "5881580-07-11"),
];

fn exact(a: &Value, b: &Value) -> bool {
    match (a, b) {
        // the sign of zero is a part of the value
        (Value::Real(x), Value::Real(y)) => x.to_bits() == y.to_bits(),
        _ => a == b,
    }
}

#[test]
fn every_storage_class_in_every_declared_type() {
    let mut wrong = Vec::new();
    for (d, declared) in DECLARED.iter().enumerate() {
        for (l, literal) in LITERALS.iter().enumerate() {
            let dir = scratch(&format!("{d}-{l}"));
            let db = Database::open(dir.join("m.db")).unwrap();
            db.execute(
                &format!("CREATE TABLE t (id INTEGER PRIMARY KEY, v {declared})"),
                &[],
            )
            .unwrap();
            db.execute(&format!("INSERT INTO t VALUES (1, {literal})"), &[])
                .unwrap();
            let class = match db
                .query("SELECT typeof(v) FROM t", &[])
                .unwrap()
                .to_values()
                .remove(0)
                .remove(0)
            {
                Value::Text(t) => t,
                other => panic!("{other:?}"),
            };
            let invalid = literal.starts_with("CAST(x'ff'") && class == "text";
            let stored = if invalid {
                Value::Null
            } else {
                db.query("SELECT v FROM t", &[]).unwrap().to_values()[0][0].clone()
            };
            // a DATE column of SQLite comes back from `query` as a date, the value in it is a text
            let stored = match stored {
                Value::Date(s) | Value::DateTime(s) => Value::Text(s),
                v => v,
            };
            let want = if invalid && matches!(*declared, "TEXT" | "DATE" | "") {
                Some(Err("not valid UTF-8"))
            } else {
                expected(declared, &class, &stored)
            };
            let got = db.analytical_internal("SELECT v FROM t", &[]);
            let what = format!("{declared:?} {literal} ({class})");
            match (want, got) {
                (Some(Ok(w)), Ok(rows)) => {
                    let g = rows.to_values()[0][0].clone();
                    if !exact(&g, &w) {
                        wrong.push(format!("{what}: {g:?}, not {w:?}"));
                    }
                }
                (Some(Err(part)), Err(e)) => {
                    if !e.to_string().contains(part) {
                        wrong.push(format!("{what}: {e}"));
                    }
                }
                (None, got) => {
                    let text = match &stored {
                        Value::Text(t) => t.as_str(),
                        other => panic!("{other:?}"),
                    };
                    match (DATES.iter().find(|d| d.0 == text), got) {
                        (Some((_, date)), Ok(rows)) => {
                            let g = rows.to_values()[0][0].clone();
                            if g != Value::Date((*date).into()) {
                                wrong.push(format!("{what}: {g:?}, not {date}"));
                            }
                        }
                        (None, Err(e)) => {
                            if !e.to_string().to_lowercase().contains("date") {
                                wrong.push(format!("{what}: {e}"));
                            }
                        }
                        (_, got) => wrong.push(format!(
                            "{what}: {:?}",
                            got.map(|r| r.to_values()).map_err(|e| e.to_string())
                        )),
                    }
                }
                (want, got) => wrong.push(format!(
                    "{what}: {:?}, not {want:?}",
                    got.map(|r| r.to_values()).map_err(|e| e.to_string())
                )),
            }
            drop(db);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// More rows than a page of the build and than a DuckDB vector, with NULLs that fall differently in every
/// column, empty values beside NULLs, and a dozen values of more than a megabyte.
#[test]
fn many_rows_hold_what_sqlite_holds() {
    let dir = scratch("many");
    let db = Database::open(dir.join("m.db")).unwrap();
    db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, r REAL, s TEXT, b BLOB, d DATE, a)",
        &[],
    )
    .unwrap();
    db.execute(
        "WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 60000) \
         INSERT INTO t SELECT n, \
           CASE WHEN n % 3 = 0 THEN NULL ELSE n * 1000003 END, \
           CASE WHEN n % 5 = 0 THEN NULL ELSE n / 7.0 END, \
           CASE n % 11 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'x' || n \
             ELSE 'a longer text of the row number ' || n END, \
           CASE n % 13 WHEN 0 THEN NULL WHEN 1 THEN x'' ELSE CAST('blob ' || n AS BLOB) END, \
           CASE WHEN n % 7 = 0 THEN NULL ELSE date('2000-01-01', '+' || (n % 9000) || ' days') END, \
           CASE n % 4 WHEN 0 THEN NULL WHEN 1 THEN n WHEN 2 THEN n + 0.5 ELSE 'any ' || n END \
         FROM g",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO t (id, s, b) SELECT 100000 + id, replace(hex(zeroblob(600000)), '0', 'y'), zeroblob(1500000) \
         FROM t WHERE id <= 12",
        &[],
    )
    .unwrap();
    let q = "SELECT id, i, r, s, b, d, a FROM t ORDER BY id";
    let lite = db.query(q, &[]).unwrap().to_values();
    let duck = db.analytical_internal(q, &[]).unwrap().to_values();
    assert_eq!(lite.len(), duck.len());
    for (l, d) in lite.iter().zip(&duck) {
        // `a` has no declared type: every value in it is text in the copy
        let mut want = l.clone();
        want[6] = match &want[6] {
            Value::Integer(i) => Value::Text(i.to_string()),
            Value::Real(f) => Value::Text(f.to_string()),
            v => v.clone(),
        };
        if let Value::Text(t) = &want[5] {
            want[5] = Value::Date(t.clone());
        }
        assert!(
            want.iter().zip(d).all(|(w, g)| exact(g, w)),
            "row {:?}",
            want[0]
        );
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A text that is no date, written after the copy was built: the catch-up says which text and why, as the
/// build does, and the copy is whole again once the row is right.
#[test]
fn a_catch_up_names_the_text_that_is_no_date() {
    let dir = scratch("date");
    let db = Database::open(dir.join("m.db")).unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE)", &[])
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, '2026-01-02')", &[])
        .unwrap();
    let q = "SELECT count(*) FROM t";
    db.analytical_internal(q, &[]).unwrap();
    db.execute("INSERT INTO t VALUES (2, 'no day at all')", &[])
        .unwrap();
    let e = db.analytical_internal(q, &[]).unwrap_err().to_string();
    assert!(e.contains("no day at all"), "{e}");
    db.execute("UPDATE t SET d = '2026-01-03' WHERE id = 2", &[])
        .unwrap();
    let rows = db.analytical_internal(q, &[]).unwrap().to_values();
    assert_eq!(rows[0][0], Value::Integer(2));
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The values above differ from SQLite's, so the router answers a read of a DATE column from SQLite, also when
/// DuckDB is asked for.
#[test]
fn a_date_column_is_not_read_from_the_copy() {
    let dir = scratch("routed-date");
    let db = Database::open(dir.join("m.db")).unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE)", &[])
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, '2026-01-02 10:00:00')", &[])
        .unwrap();
    for q in ["SELECT d FROM t", "SELECT * FROM t", "SELECT max(d) FROM t"] {
        let routed = db.query_on(q, &[], Engine::DuckDb).unwrap();
        assert_eq!(routed.engine, Engine::Sqlite, "{q}: {}", routed.reason);
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
