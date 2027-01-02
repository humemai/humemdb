//! `group_concat`, the date functions, and `sum` of a condition on the copy (#1409): each read runs on both engines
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
fn group_concat_with_a_total_order_is_sqlites() {
    let (dir, db) = scratch("concat");
    db.execute_batch(ITEMS).unwrap();
    for sql in [
        "SELECT g, group_concat(name ORDER BY id) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(name, ' / ' ORDER BY id DESC) FROM t GROUP BY g ORDER BY g",
        "SELECT g, string_agg(name, '' ORDER BY id) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(n ORDER BY id) FROM t GROUP BY g ORDER BY g",
        "SELECT g, GROUP_CONCAT(name, '''' ORDER BY name) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(name ORDER BY name DESC) FROM t GROUP BY g ORDER BY g",
        "SELECT group_concat(n ORDER BY n) FROM t",
        "SELECT g, group_concat(name ORDER BY k, id) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(name ORDER BY k NULLS LAST, id DESC) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(name ORDER BY k DESC NULLS FIRST, id) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(name ORDER BY r, id) FROM t GROUP BY g ORDER BY g",
        // ties in the order, and rows that tie hold the same value
        "SELECT g, group_concat(name ORDER BY g) FROM t WHERE g = 6 AND name = '' GROUP BY g",
        "SELECT g, group_concat(n ORDER BY g) FROM t WHERE g = 6 GROUP BY g",
        "SELECT g, group_concat(name ORDER BY id) FILTER (WHERE n > 0) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(name ORDER BY r) FILTER (WHERE id < 5 OR id = 9) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(name || ':' || n ORDER BY id) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(CASE WHEN n > 0 THEN name ELSE '-' END ORDER BY id), count(*), sum(n > 0) \
         FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(name ORDER BY id), group_concat(n ORDER BY name, id) FROM t GROUP BY g ORDER BY g",
        "SELECT g, group_concat(name ORDER BY id) AS names FROM t GROUP BY g ORDER BY names, g",
        // no rows
        "SELECT group_concat(name ORDER BY id) FROM t WHERE id > 99",
        "SELECT g, group_concat(name ORDER BY id) FROM t WHERE id > 99 GROUP BY g",
        "SELECT group_concat(name ORDER BY id) FROM t WHERE name IS NULL",
        "SELECT group_concat(name ORDER BY id) FROM t WHERE name = ''",
        "SELECT g, coalesce(group_concat(name ORDER BY id), '-') FROM t GROUP BY g ORDER BY g",
    ] {
        same(&db, sql, &[]);
    }
    same(
        &db,
        "SELECT group_concat(name ORDER BY id) FROM t WHERE g = ?",
        &[Value::Integer(1)],
    );
    for (sql, why) in [
        ("SELECT group_concat(name) FROM t", "without `ORDER BY`"),
        (
            "SELECT group_concat(name, ';') FROM t",
            "without `ORDER BY`",
        ),
        (
            "SELECT group_concat(DISTINCT name ORDER BY name) FROM t",
            "DISTINCT",
        ),
        ("SELECT group_concat(r ORDER BY id) FROM t", "REAL"),
        ("SELECT group_concat(n > 1 ORDER BY id) FROM t", "REAL"),
        (
            "SELECT group_concat(name, name ORDER BY id) FROM t",
            "separator",
        ),
        (
            "SELECT group_concat(name, NULL ORDER BY id) FROM t",
            "separator",
        ),
        ("SELECT group_concat(name ORDER BY 1) FROM t", "constant"),
        (
            "SELECT group_concat(name ORDER BY name COLLATE NOCASE) FROM t",
            "COLLATE",
        ),
        // where DuckDB may never read the text, and so not its length
        (
            "SELECT EXISTS (SELECT group_concat(name ORDER BY id) FROM t)",
            "result column",
        ),
        (
            "SELECT count(*) FROM (SELECT group_concat(name ORDER BY id) FROM t GROUP BY g) x",
            "result column",
        ),
        (
            "WITH x AS (SELECT group_concat(name ORDER BY id) AS s FROM t) SELECT s FROM x",
            "result column",
        ),
        (
            "SELECT group_concat(name ORDER BY id) FROM t UNION ALL SELECT 'x'",
            "result column",
        ),
        (
            "SELECT g, group_concat(name ORDER BY id) FROM t GROUP BY g HAVING g > 1 ORDER BY g",
            "result column",
        ),
        (
            "SELECT g, group_concat(name ORDER BY id) FROM t GROUP BY g ORDER BY g LIMIT 2",
            "result column",
        ),
        (
            "SELECT g FROM t GROUP BY g ORDER BY group_concat(name ORDER BY id), g",
            "result column",
        ),
        (
            "SELECT CASE WHEN 0 THEN group_concat(name ORDER BY id) END FROM t",
            "result column",
        ),
        // two values tie
        ("SELECT group_concat(name ORDER BY g) FROM t", "rows tie"),
        ("SELECT group_concat(name ORDER BY k) FROM t", "rows tie"),
    ] {
        stays(&db, sql, why);
    }
    // `-0.0` and `0.0` tie in both engines
    db.execute("CREATE TABLE z (r REAL, s TEXT)", &[]).unwrap();
    db.execute(
        "INSERT INTO z VALUES (?, 'a'), (?, 'b')",
        &[Value::Real(0.0), Value::Real(-0.0)],
    )
    .unwrap();
    stays(&db, "SELECT group_concat(s ORDER BY r) FROM z", "rows tie");
    let _ = std::fs::remove_dir_all(dir);
}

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

/// Random rows with many ties: every `group_concat` that the copy answers is SQLite's, and one that it does not has a
/// group in which two values tie.
#[test]
fn random_group_concats_are_sqlites() {
    let (dir, db) = scratch("random");
    db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, s TEXT, n INTEGER, r REAL)",
        &[],
    )
    .unwrap();
    let mut seed = 7_u64;
    let mut next = |n: u64| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 33) % n
    };
    let texts = [
        "", "a", "A", "a ", "10", "9", "é", "e\u{301}", "𝄞", ",", "a\u{0}", "a\u{0}b",
    ];
    let numbers = [-1, 0, 1, 2, 10, i64::MIN, i64::MAX];
    let reals = [-1.5, 0.0, -0.0, 1.0, 1e300, f64::INFINITY];
    let (mut copy, mut tied) = (0, 0);
    for _ in 0..40 {
        db.execute("DELETE FROM t", &[]).unwrap();
        for _ in 0..next(12) {
            let null = next(4);
            db.execute(
                "INSERT INTO t (g, s, n, r) VALUES (?, ?, ?, ?)",
                &[
                    Value::Integer(next(3) as i64),
                    if null == 0 {
                        Value::Null
                    } else {
                        Value::from(texts[next(12) as usize])
                    },
                    if null == 1 {
                        Value::Null
                    } else {
                        Value::Integer(numbers[next(7) as usize])
                    },
                    if null == 2 {
                        Value::Null
                    } else {
                        Value::Real(reals[next(6) as usize])
                    },
                ],
            )
            .unwrap();
        }
        for value in ["s", "n"] {
            for order in [
                "s",
                "n",
                "r",
                "s DESC, n",
                "r DESC NULLS FIRST, s",
                "n NULLS LAST",
                "id DESC",
                "g",
            ] {
                for filter in ["", " FILTER (WHERE n > 0)"] {
                    let sql = format!(
                        "SELECT g, group_concat({value}, '|' ORDER BY {order}){filter}, sum(n > 0) FROM t \
                         GROUP BY g ORDER BY g"
                    );
                    let want = db.query_on(&sql, &[], Engine::Sqlite).unwrap();
                    let got = db.query_on(&sql, &[], Engine::DuckDb).unwrap();
                    assert_eq!(cells(&want.rows), cells(&got.rows), "{sql}");
                    if got.engine == Engine::DuckDb {
                        copy += 1;
                    } else {
                        assert!(got.reason.contains("rows tie"), "{sql}: {}", got.reason);
                        tied += 1;
                    }
                }
            }
        }
    }
    assert!(copy > 500 && tied > 100, "{copy} on the copy, {tied} tied");
    let _ = std::fs::remove_dir_all(dir);
}

/// A restricted database takes no value of 128 MiB or more, the NUL after its bytes counted.
#[test]
fn a_group_concat_at_the_length_limit_is_sqlites_error() {
    let (dir, db) = scratch("long");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)", &[])
        .unwrap();
    drop(db);
    let mut options = humemdb::Options::default();
    options.restricted = true;
    let db = Database::open_with(dir.join("a.db"), options).unwrap();
    // with two bytes between them, 128 MiB exactly
    for _ in 0..2 {
        db.execute(
            "INSERT INTO t (s) VALUES (?)",
            &[Value::from("a".repeat((64 << 20) - 1))],
        )
        .unwrap();
    }
    let sql = "SELECT group_concat(s, '::' ORDER BY id) FROM t";
    for engine in [Engine::Sqlite, Engine::DuckDb] {
        let error = db.query_on(sql, &[], engine).unwrap_err().to_string();
        assert!(error.contains("too big"), "{error}");
    }
    // one byte less fits
    let sql = "SELECT group_concat(s, ':' ORDER BY id) FROM t";
    same(&db, sql, &[]);
    // the record of a row holds a sort key beside the value: 65 MiB twice is too big, the text of it is not
    db.execute("DELETE FROM t", &[]).unwrap();
    db.execute(
        "INSERT INTO t (s) VALUES (?)",
        &[Value::from("a".repeat(65 << 20))],
    )
    .unwrap();
    let sql = "SELECT group_concat(s, ',' ORDER BY s) FROM t";
    for engine in [Engine::Sqlite, Engine::DuckDb] {
        let error = db.query_on(sql, &[], engine).unwrap_err().to_string();
        assert!(error.contains("too big"), "{error}");
    }
    let _ = std::fs::remove_dir_all(dir);
}
