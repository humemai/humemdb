//! The date functions and `sum` of a condition on the copy (#1409): each read runs on both engines
//! and gives the same cells, a REAL by its bits, and each form or value that could differ stays on SQLite.
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};
use std::path::PathBuf;

fn scratch(name: &str) -> (PathBuf, Database) {
    let dir = std::env::temp_dir().join(format!("humemdb-forms-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("a.db")).unwrap();
    (dir, db)
}

fn cells(rows: &humemdb::Rows) -> Vec<String> {
    let cell = |v: &Value| match v {
        Value::Real(f) => format!("Real({:016x})", f.to_bits()),
        v => format!("{v:?}"),
    };
    rows.to_values()
        .iter()
        .map(|r| r.iter().map(cell).collect::<Vec<_>>().join(" | "))
        .collect()
}

/// `sql` runs on the copy and gives what SQLite gives.
#[track_caller]
fn same(db: &Database, sql: &str, params: &[Value]) {
    let want = db.query_on(sql, params, Engine::Sqlite).unwrap();
    let got = db.query_on(sql, params, Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::DuckDb, "{sql}: {}", got.reason);
    assert_eq!(want.rows.columns, got.rows.columns, "{sql}");
    let (a, b) = (cells(&want.rows), cells(&got.rows));
    assert_eq!(a.len(), b.len(), "{sql}");
    for (x, y) in a.iter().zip(&b) {
        assert_eq!(x, y, "{sql}");
    }
}

/// `sql` stays on SQLite, for a reason that holds `why`, and gives SQLite's answer.
#[track_caller]
fn stays(db: &Database, sql: &str, why: &str) {
    let want = db.query_on(sql, &[], Engine::Sqlite).unwrap();
    let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{sql}");
    assert!(got.reason.contains(why), "{sql}: {}", got.reason);
    assert_eq!(cells(&want.rows), cells(&got.rows), "{sql}");
}

const ITEMS: &str = "
    CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, name TEXT, n INTEGER, r REAL, k INTEGER);
    INSERT INTO t VALUES
        (1, 1, 'pear', 5, 0.5, 2), (2, 1, 'Apple', NULL, 1.5, 1), (3, 1, '10', -3, 2.5, NULL),
        (4, 2, '', 9223372036854775807, NULL, 1), (5, 2, '9', -9223372036854775808, -1.0, 3),
        (6, 3, NULL, NULL, NULL, NULL), (7, 3, NULL, NULL, 3.0, 4),
        (8, 4, 'é, ''q'' \\ x', 0, 4.0, 1), (9, 4, '𝄞', 7, 4.5, 2), (10, 4, 'a' || char(0) || 'b', 8, 5.0, 3),
        (11, 5, '', 1, 1.0, 1), (12, 6, '', 2, 1.0, 1), (13, 6, '', 2, 1.0, 2), (14, 6, 'z', 2, 1.0, 3);
";

#[test]
fn a_sum_of_conditions_is_sqlites() {
    let (dir, db) = scratch("sum");
    db.execute_batch(ITEMS).unwrap();
    for sql in [
        "SELECT sum(n > 0) FROM t",
        "SELECT g, sum(n > 0), sum(name = '9'), sum(n IS NULL), sum(k IS NOT NULL) FROM t GROUP BY g ORDER BY g",
        "SELECT g, sum(NOT n > 0), sum(n > 0 AND k > 1), sum(n > 0 OR k > 1) FROM t GROUP BY g ORDER BY g",
        "SELECT sum(n BETWEEN 0 AND 5), sum(k IN (1, 2)), sum(k NOT IN (1, 2)) FROM t",
        "SELECT sum(EXISTS (SELECT 1 FROM t u WHERE u.g = t.k)), sum(k IN (SELECT g FROM t)) FROM t",
        // no rows, and NULL alone: NULL, not 0
        "SELECT sum(n > 0) FROM t WHERE id > 99",
        "SELECT sum(n > 0) FROM t WHERE g = 3",
        "SELECT g, sum(n > 0) FILTER (WHERE id > 5) FROM t GROUP BY g ORDER BY g",
        "SELECT id, sum(n > 0) OVER () FROM t ORDER BY id",
        "SELECT id, sum(n > 0) OVER (PARTITION BY g ORDER BY id), sum(k = 1) OVER (ORDER BY g) FROM t ORDER BY id",
        // beside what a sum of integers that may overflow is refused for
        "SELECT g, coalesce(sum(n > 0), 0), sum(n > 0) * 100, 100.0 * sum(n > 0) / count(*) FROM t GROUP BY g ORDER BY g",
        "SELECT g FROM t GROUP BY g HAVING sum(n > 0) > 0 AND g > 0 ORDER BY g",
        "SELECT x.g, x.c FROM (SELECT g, sum(n > 0) AS c FROM t GROUP BY g) x ORDER BY x.g",
        "WITH x AS (SELECT sum(n > 0) AS c FROM t) SELECT c FROM x",
        "SELECT sum(x.c) FROM (SELECT n > 0 AS c FROM t) x",
        "SELECT g, sum(CASE WHEN n > 0 THEN 1 ELSE 0 END), sum(CASE WHEN n > 0 THEN 1 END) FROM t GROUP BY g ORDER BY g",
        "SELECT x.c FROM (SELECT coalesce(sum(CASE WHEN n > 0 THEN 1 ELSE 0 END), 0) AS c FROM t) x",
    ] {
        same(&db, sql, &[]);
    }
    same(&db, "SELECT sum(?) FROM t", &[Value::Boolean(true)]);
    for (sql, why) in [
        ("SELECT sum(DISTINCT n > 0) FROM t", "DISTINCT"),
        ("SELECT avg(n > 0) FROM t", "not known to be an INTEGER"),
        (
            "SELECT x.c FROM (SELECT sum(k) AS c FROM t) x",
            "in a subquery",
        ),
        (
            "SELECT x.c FROM (SELECT sum(CASE WHEN n > 0 THEN 2 ELSE 0 END) AS c FROM t) x",
            "in a subquery",
        ),
    ] {
        stays(&db, sql, why);
    }
    let _ = std::fs::remove_dir_all(dir);
}

const DATE_READ: &str = "SELECT id, date(d), julianday(d), strftime('%Y', d), strftime('%m', d), strftime('%d', d), \
    strftime('%Y-%m', d), strftime('%Y-%m-%d', d), CAST(strftime('%Y', d) AS INTEGER) FROM d ORDER BY id";
const EPOCH_READ: &str = "SELECT id, date(s, 'unixepoch'), julianday(s, 'unixepoch'), strftime('%Y', s, 'unixepoch'), \
    strftime('%m', s, 'unixepoch'), strftime('%d', s, 'unixepoch'), strftime('%Y-%m-%d', s, 'UnixEpoch') FROM e ORDER BY id";

/// Every `HUMEMDB_DATE_STEP`th day of the years 0 to 9999 (97 by default; 1 is every day), with a time of each form,
/// and seconds of the years 1 to 9999.
#[test]
fn date_functions_are_sqlites_over_the_years() {
    let (dir, db) = scratch("dates");
    let step: i64 = std::env::var("HUMEMDB_DATE_STEP")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(97);
    assert!(step > 0, "HUMEMDB_DATE_STEP is a positive number of days");
    db.execute("CREATE TABLE d (id INTEGER PRIMARY KEY, d TEXT)", &[])
        .unwrap();
    // 3652425 days from 0000-01-01 to 9999-12-31
    db.execute(
        "WITH RECURSIVE c(i) AS (SELECT 0 UNION ALL SELECT i + ?1 FROM c WHERE i + ?1 < 3652425) \
         INSERT INTO d (d) SELECT date(1721059.5 + i) || CASE i % 5 WHEN 0 THEN '' \
           WHEN 1 THEN printf(' %02d:%02d', i % 24, i % 60) \
           WHEN 2 THEN printf('T%02d:%02d:%02d', i % 24, i % 59, i % 60) \
           WHEN 3 THEN ' 23:59:59' ELSE printf(' %02d:%02d:%02d', (i / 7) % 24, (i / 3) % 60, i % 53) END FROM c",
        &[Value::Integer(step)],
    )
    .unwrap();
    db.execute_batch(
        "INSERT INTO d (d) VALUES (NULL), ('0000-01-01'), ('0000-02-29'), ('0000-03-01'), ('1582-10-10'), \
         ('1900-02-28'), ('2000-02-29'), ('2024-02-29 00:00:00'), ('9999-12-31 23:59:59')",
    )
    .unwrap();
    same(&db, DATE_READ, &[]);
    for sql in [
        "SELECT julianday('2024-03-01') - julianday(d) FROM d ORDER BY id",
        "SELECT CAST(julianday(d) - julianday('2000-01-01 12:30') AS INTEGER) FROM d ORDER BY id",
        "SELECT count(*), min(date(d)), max(julianday(d)), avg(julianday(d)) FROM d",
        "SELECT strftime('%Y', d) AS y, count(*) FROM d GROUP BY y ORDER BY y",
        "SELECT count(*) FROM d WHERE date(d) >= date('2024-01-01T10:00') AND julianday(d) < julianday('2030-01-01')",
    ] {
        same(&db, sql, &[]);
    }

    db.execute("CREATE TABLE e (id INTEGER PRIMARY KEY, s INTEGER)", &[])
        .unwrap();
    db.execute(
        "WITH RECURSIVE c(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM c WHERE i < 20000) \
         INSERT INTO e (s) SELECT -62135596800 + i * 15778476000 / 1000 + i % 86401 FROM c \
         WHERE -62135596800 + i * 15778476000 / 1000 + i % 86401 <= 253402300799",
        &[],
    )
    .unwrap();
    db.execute_batch(
        "INSERT INTO e (s) VALUES (NULL), (-62135596800), (-86401), (-86400), (-1), (0), (1), (86399), (86400), \
         (1700000000), (253402300799)",
    )
    .unwrap();
    same(&db, EPOCH_READ, &[]);
    // a column that DuckDB types with 32 bits
    same(
        &db,
        "SELECT date(q.s, 'unixepoch'), julianday(q.s, 'unixepoch'), strftime('%Y-%m', q.s, 'unixepoch') \
         FROM (SELECT 1700000000 AS s) q",
        &[],
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_date_that_the_engines_may_read_otherwise_stays_on_sqlite() {
    let (dir, db) = scratch("odd");
    db.execute(
        "CREATE TABLE d (id INTEGER PRIMARY KEY, d TEXT, s INTEGER, r REAL)",
        &[],
    )
    .unwrap();
    for odd in [
        "2024-02-30",
        "2023-02-29",
        "2024-13-01",
        "2024-00-10",
        "2024-1-5",
        "20240105",
        "2024-01-05 24:00",
        "2024-01-05 10",
        "2024-01-05 10:60",
        "2024-01-05 10:00:60",
        "2024-01-05 10:00:00.5",
        "2024-01-05 23:59:59.9999",
        "2024-01-05T10:00:00Z",
        "2024-01-05 10:00+02:00",
        " 2024-01-05",
        "2024-01-05 ",
        "2024-01-05x",
        "2024-01-05\n",
        "2024-01-05\u{0}",
        "+2024-01-05",
        "-2024-01-05",
        "12:00",
        "now",
        "2460000.5",
        "0",
        "",
        "２０２４-01-05",
    ] {
        db.execute("DELETE FROM d", &[]).unwrap();
        db.execute("INSERT INTO d (d) VALUES (?)", &[Value::from(odd)])
            .unwrap();
        for sql in [
            "SELECT date(d) FROM d",
            "SELECT julianday(d) FROM d",
            "SELECT strftime('%Y', d) FROM d",
        ] {
            // 'now' is another value at each call
            if odd != "now" {
                stays(&db, sql, "no date of the usual form");
            }
        }
    }
    for s in [-62135596801_i64, 253402300800, i64::MAX, i64::MIN] {
        db.execute("DELETE FROM d", &[]).unwrap();
        db.execute("INSERT INTO d (s) VALUES (?)", &[Value::Integer(s)])
            .unwrap();
        stays(
            &db,
            "SELECT date(s, 'unixepoch') FROM d",
            "outside the years",
        );
        stays(
            &db,
            "SELECT julianday(s, 'unixepoch') FROM d",
            "outside the years",
        );
    }
    db.execute("DELETE FROM d", &[]).unwrap();
    db.execute("INSERT INTO d VALUES (1, '2024-01-05', 5, 5.5)", &[])
        .unwrap();
    for (sql, why) in [
        ("SELECT date(d, '+1 month') FROM d", "modifier"),
        ("SELECT date(d, 'start of month') FROM d", "modifier"),
        (
            "SELECT date(s, 'unixepoch', 'localtime') FROM d",
            "modifier",
        ),
        ("SELECT date(s) FROM d", "TEXT"),
        ("SELECT julianday(r) FROM d", "TEXT"),
        ("SELECT date(r, 'unixepoch') FROM d", "INTEGER column"),
        ("SELECT date(d, 'unixepoch') FROM d", "INTEGER column"),
        ("SELECT date(s / 2, 'unixepoch') FROM d", "INTEGER column"),
        ("SELECT date(date(d)) FROM d", "column alone"),
        ("SELECT date('2024-02-30') FROM d", "written value"),
        ("SELECT date(5) FROM d", "written value"),
        ("SELECT date(NULL) FROM d", "written value"),
        ("SELECT datetime(d) FROM d", "not on the list"),
        ("SELECT strftime('%H', d) FROM d", "format"),
    ] {
        stays(&db, sql, why);
    }
    // the time of the call differs from one run to the next
    for sql in [
        "SELECT julianday('now') - julianday(d) FROM d",
        "SELECT date() FROM d",
        "SELECT julianday() FROM d",
    ] {
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}: {}", got.reason);
    }
    let _ = std::fs::remove_dir_all(dir);
}
