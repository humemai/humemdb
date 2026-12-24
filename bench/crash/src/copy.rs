//! The analytical copy under faults (#158, feature `analytics`): a small workload of single
//! statements, a forced read through the copy after each, and the check that after a fault the
//! copy gives exactly SQLite's answer (or is refused, and then rebuilt). The expected answer is
//! a replay of the first `k` statements on a plain in-memory SQLite, so the check does not ask
//! the code under test what is right.

use std::path::Path;

use humemdb::{Database, Value};

use crate::FILE;

/// The tables of the workload, made before round 1 and not counted as a round.
const DDL: &str = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, v INTEGER, tag TEXT);\
                   CREATE TABLE note (a INTEGER, b TEXT)";

/// Round `r` (1 to 8) is one statement, so one commit. Round 4 changes the schema (the copy must
/// be built again, over the old one), round 6 deletes and round 3 and 8 update.
pub const ROUNDS: [&str; 8] = [
    "INSERT INTO ledger (v, tag) VALUES (10, 'a'), (20, 'b'), (30, 'c')",
    "INSERT INTO note (a, b) VALUES (1, 'x'), (2, 'y')",
    "UPDATE ledger SET v = v + 5 WHERE id % 2 = 1",
    "ALTER TABLE note ADD COLUMN c INTEGER DEFAULT 7",
    "INSERT INTO ledger (v, tag) VALUES (40, 'd'), (50, 'e')",
    "DELETE FROM ledger WHERE id = 2",
    "INSERT INTO note (a, b, c) VALUES (3, 'z', 9)",
    "UPDATE note SET c = c + 1",
];

/// The queries both engines answer in the same words, valid after `k` rounds.
pub fn queries(k: usize) -> Vec<&'static str> {
    let mut q = vec![
        "SELECT count(*), CAST(coalesce(sum(v), 0) AS BIGINT), CAST(coalesce(sum(id * v), 0) AS BIGINT), \
         coalesce(max(tag), '') FROM ledger",
        "SELECT a, b FROM note ORDER BY a, b",
    ];
    if k >= 4 {
        q.push("SELECT count(*), CAST(coalesce(sum(c), 0) AS BIGINT) FROM note");
    }
    q
}

fn norm(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) if f.fract() == 0.0 => format!("{}", *f as i64),
        Value::Real(f) => f.to_string(),
        Value::Text(t) => format!("'{t}'"),
        other => format!("{other:?}"),
    }
}

fn digest(rows: &humemdb::Rows) -> String {
    rows.to_values()
        .iter()
        .map(|r| r.iter().map(norm).collect::<Vec<_>>().join(","))
        .collect::<Vec<_>>()
        .join(";")
}

/// What SQLite answers after the first `k` rounds: a replay on a plain in-memory connection.
pub fn expected(k: usize) -> Vec<String> {
    let c = rusqlite::Connection::open_in_memory().expect("memory db");
    c.execute_batch(DDL).expect("ddl");
    for s in &ROUNDS[..k] {
        c.execute_batch(s).expect("round");
    }
    queries(k)
        .iter()
        .map(|q| {
            let mut st = c.prepare(q).expect("prepare");
            let n = st.column_count();
            let rows: Vec<String> = st
                .query_map([], |r| {
                    (0..n)
                        .map(|i| {
                            r.get_ref(i).map(|v| match v {
                                rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                                rusqlite::types::ValueRef::Integer(i) => i.to_string(),
                                rusqlite::types::ValueRef::Real(f) => f.to_string(),
                                rusqlite::types::ValueRef::Text(t) => {
                                    format!("'{}'", String::from_utf8_lossy(t))
                                }
                                rusqlite::types::ValueRef::Blob(_) => "BLOB".into(),
                            })
                        })
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .map(|v| v.join(","))
                })
                .expect("query")
                .collect::<rusqlite::Result<_>>()
                .expect("rows");
            rows.join(";")
        })
        .collect()
}

/// How a read through the copy ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Read {
    /// Every query gave SQLite's answer.
    Same,
    /// The copy was refused with this error (a file that is not a copy, say): not an answer.
    Refused(String),
}

/// SQLite's answers on `db` against the replay of `k` rounds, then the copy's: a difference is
/// the error (a wrong answer, or a lost commit when SQLite itself differs).
pub fn read(db: &Database, k: usize) -> Result<Read, String> {
    let want = expected(k);
    for (q, w) in queries(k).iter().zip(&want) {
        let got = db.query(q, &[]).map_err(|e| format!("SQLite {q}: {e}"))?;
        if &digest(&got) != w {
            return Err(format!(
                "SQLite after {k} rounds: {q}\n  got  {}\n  want {w}",
                digest(&got)
            ));
        }
    }
    for (q, w) in queries(k).iter().zip(&want) {
        match db.analytical_internal(q, &[]) {
            Ok(rows) if &digest(&rows) == w => {}
            Ok(rows) => {
                return Err(format!(
                    "WRONG ANSWER from the copy after {k} rounds: {q}\n  got  {}\n  want {w}",
                    digest(&rows)
                ));
            }
            Err(e) => return Ok(Read::Refused(e.to_string())),
        }
    }
    Ok(Read::Same)
}

/// Run round `r` (1 to 8) on `db`.
pub fn round(db: &Database, r: usize) -> Result<(), String> {
    db.execute(ROUNDS[r - 1], &[])
        .map(|_| ())
        .map_err(|e| format!("round {r}: {e}"))
}

/// The name of the worker's database: [`FILE`], unless `HUMEMDB_COPY_FILE` gives another one (#856).
fn file() -> String {
    std::env::var("HUMEMDB_COPY_FILE").unwrap_or_else(|_| FILE.to_owned())
}

/// The files of the copy beside `file`, as they are on disk now.
pub fn side_files(dir: &Path) -> Vec<std::path::PathBuf> {
    [
        "-duckdb",
        "-duckdb.wal",
        "-duckdb.lock",
        "-duckdb.building",
        "-duckdb.building.wal",
        "-duckdb.making",
        "-duckdb.making.wal",
    ]
    .iter()
    .map(|s| dir.join(format!("{FILE}{s}")))
    .collect()
}

/// The process the test kills: rounds 1 to `rounds`, each a commit, then a read through the copy
/// that must equal SQLite. Markers on standard output: `C r` after the commit of round r, `R r`
/// after a read that agreed, `E r` after a read that failed with an error (the process goes on),
/// `X r` after a wrong answer (exit 3), and `H n` at the end (hits of the armed point).
pub fn worker(dir: &Path, rounds: usize) -> Result<(), String> {
    let db = Database::open(dir.join(file())).map_err(|e| format!("open: {e}"))?;
    db.execute_batch(DDL).map_err(|e| e.to_string())?;
    for r in 1..=rounds {
        round(&db, r)?;
        println!("C {r}");
        match read(&db, r) {
            Ok(Read::Same) => println!("R {r}"),
            Ok(Read::Refused(why)) => println!("E {r} {}", why.replace('\n', " ")),
            Err(e) => {
                println!("X {r} {}", e.replace('\n', " "));
                std::process::exit(3);
            }
        }
    }
    println!("H {}", humemdb::failpoints::hits());
    Ok(())
}
