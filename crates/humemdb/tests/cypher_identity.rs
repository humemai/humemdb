//! A node held in a list is the node a pattern matched when its label and key are the same (#820).
//! The held node is its JSON map, and its key crosses JSON before it is compared with the stored
//! column: a key whose JSON form differs from the stored form would never match itself, and
//! `NOT q IN keep` would then delete every row. One test per kind of key: the statement keeps the
//! rows of `keep` (those with `rank <= 2`), and either does exactly that or is refused.

use humemdb::Database;

/// Runs the delete over a table of `rank` and the key columns, and returns the ranks that are left.
/// `Err` holds the refusal: a statement that is refused deletes nothing.
fn left_after(columns: &str, mapping: &str, rows: &[&str]) -> Result<Vec<i64>, String> {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(&format!("CREATE TABLE t(rank INTEGER, {columns});"))
        .unwrap();
    for r in rows {
        db.execute_batch(&format!("INSERT INTO t VALUES ({r});"))
            .unwrap();
    }
    db.execute_batch(&format!(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (t LABEL T PROPERTIES ({mapping}));"
    ))
    .unwrap();
    let all = || -> Vec<i64> {
        let mut v: Vec<i64> = db
            .cypher("MATCH (p:T) RETURN p.rank", &[])
            .unwrap()
            .to_values()
            .iter()
            .map(|r| match &r[0] {
                humemdb::Value::Integer(i) => *i,
                other => panic!("{other:?}"),
            })
            .collect();
        v.sort();
        v
    };
    let before = all();
    let done = db.cypher(
        "MATCH (p:T) WHERE p.rank <= 2 WITH collect(p) AS keep
         MATCH (q:T) WHERE NOT q IN keep DETACH DELETE q",
        &[],
    );
    match done {
        Ok(_) => Ok(all()),
        Err(e) => {
            assert_eq!(all(), before, "a refused statement changes nothing");
            Err(e.to_string())
        }
    }
}

fn exact_or_refused(left: Result<Vec<i64>, String>, kept: &[i64], _all: &[i64]) {
    match left {
        Ok(v) => {
            eprintln!("deleted exactly the rows outside keep");
            assert_eq!(v, kept, "the rows kept are the rows of `keep`")
        }
        Err(e) => eprintln!("refused: {e}"),
    }
}

#[test]
fn a_text_key_with_a_nul_or_non_ascii_characters() {
    let left = left_after(
        "k TEXT PRIMARY KEY",
        "rank, k",
        &[
            "1, 'a' || char(0) || 'b'",
            "2, 'é日本'",
            "3, 'a' || char(0) || 'c'",
            "4, 'plain'",
        ],
    );
    exact_or_refused(left, &[1, 2], &[1, 2, 3, 4]);
}

#[test]
fn a_float_key() {
    let left = left_after(
        "k REAL PRIMARY KEY",
        "rank, k",
        &["1, 1.0", "2, 1e300", "3, 0.1", "4, -0.0"],
    );
    exact_or_refused(left, &[1, 2], &[1, 2, 3, 4]);
}

#[test]
fn an_integer_key_beyond_two_to_the_53() {
    let left = left_after(
        "k INTEGER PRIMARY KEY",
        "rank, k",
        &[
            "1, 9007199254740993",
            "2, 9223372036854775807",
            "3, 9007199254740992",
            "4, -9223372036854775808",
        ],
    );
    exact_or_refused(left, &[1, 2], &[1, 2, 3, 4]);
}

#[test]
fn a_boolean_key() {
    let left = left_after(
        "k INTEGER PRIMARY KEY",
        "rank, CAST(k AS BOOLEAN) AS k",
        &["1, 1", "3, 0"],
    );
    exact_or_refused(left, &[1], &[1, 3]);
}

#[test]
fn a_date_key() {
    let left = left_after(
        "k TEXT PRIMARY KEY",
        "rank, CAST(k AS DATE) AS k",
        &["1, '2026-01-31'", "2, '2026-02-01'", "3, '2026-03-01'"],
    );
    exact_or_refused(left, &[1, 2], &[1, 2, 3]);
}

#[test]
fn a_datetime_key() {
    let left = left_after(
        "k TEXT PRIMARY KEY",
        "rank, CAST(k AS TIMESTAMP WITH TIME ZONE) AS k",
        &[
            "1, '2026-01-31T09:30:00+00:00'",
            "2, '2026-01-31T09:30:00.250000+00:00'",
            "3, '2026-03-01T00:00:00+00:00'",
        ],
    );
    exact_or_refused(left, &[1, 2], &[1, 2, 3]);
}

#[test]
fn a_local_datetime_key() {
    let left = left_after(
        "k TEXT PRIMARY KEY",
        "rank, CAST(k AS TIMESTAMP) AS k",
        &[
            "1, '2026-01-31T09:30:00'",
            "2, '2026-02-01T00:00:00'",
            "3, '2026-03-01T00:00:00'",
        ],
    );
    exact_or_refused(left, &[1, 2], &[1, 2, 3]);
}

#[test]
fn a_composite_key() {
    let left = left_after(
        "a INTEGER, b TEXT, PRIMARY KEY (a, b)",
        "rank, a, b",
        &["1, 1, 'x'", "2, 1, 'y'", "3, 2, 'x'", "4, 2, 'y'"],
    );
    exact_or_refused(left, &[1, 2], &[1, 2, 3, 4]);
}
