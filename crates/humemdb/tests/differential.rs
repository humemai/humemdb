//! Differential tests of the routed read (#651): every statement that the router sends to DuckDB is
//! also run on SQLite, and the answers must be the same, cell by cell: the same type and the same
//! value (a REAL by its bits, the sign of a zero aside: SQLite does not keep `-0.0`), and for a statement SQLite refuses, no answer from the copy. There is no
//! tolerance: a REAL is compared by its bits (`sum` and `avg` of a REAL are asked of the copy as `fsum`, which
//! adds as SQLite does). A statement that stays on SQLite is trivially the same, so each part counts how
//! many statements reached the copy and fails when too few did (a generator that never routes
//! proves nothing).
//!
//! Parts: the review cases of #645 as fixed statements; a seeded fuzz of type edges (overflow, REAL
//! against INTEGER past 2^53, affinity, NULLs, text order); a mixed-type table and a collation; JSON
//! functions over documents, on SQLite and as hand-written DuckDB SQL.
//!
//! Size: a short seeded part runs in the pull request tier (`HUMEMDB_DIFF_STATEMENTS`, default 300
//! statements for each of 3 seeds); the slow tier sets `HUMEMDB_DIFF_STATEMENTS` and
//! `HUMEMDB_DIFF_SEEDS` (`first..last`) higher (`.github/workflows/differential-soak.yml`).
#![cfg(feature = "analytics")]

use humemdb::{Database, Engine, Value};
use std::path::PathBuf;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("humemdb-diff-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n) as usize
    }
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.next(xs.len() as u64)]
    }
}

#[derive(Default)]
struct Tally {
    routed: usize,
    kept: usize,
    refused: usize,
}

/// How the copy's answer differs from SQLite's, `None` when it is the same.
fn disagreement(sql: &str, want: &humemdb::Rows, got: &humemdb::Rows) -> Option<String> {
    if want.columns != got.columns {
        return Some(format!(
            "columns {:?} against {:?}",
            want.columns, got.columns
        ));
    }
    cells(sql, want.to_values(), got.to_values())
}

fn cells(sql: &str, mut a: Vec<Vec<Value>>, mut b: Vec<Vec<Value>>) -> Option<String> {
    // the words of the statement outside its string literals
    let lower: String = sql
        .to_lowercase()
        .split('\'')
        .step_by(2)
        .collect::<Vec<_>>()
        .join(" ");
    if a.len() != b.len() {
        return Some(format!("{} rows against {}", a.len(), b.len()));
    }
    if !lower.contains("order by") {
        a.sort_by_cached_key(|r| format!("{r:?}"));
        b.sort_by_cached_key(|r| format!("{r:?}"));
    }
    for (ra, rb) in a.iter().zip(&b) {
        for (x, y) in ra.iter().zip(rb) {
            let same = match (x, y) {
                (Value::Real(p), Value::Real(q)) => {
                    p.to_bits() == q.to_bits() || (*p == 0.0 && *q == 0.0)
                }
                (p, q) => std::mem::discriminant(p) == std::mem::discriminant(q) && p == q,
            };
            if !same {
                return Some(format!("{x:?} against {y:?} in {ra:?} against {rb:?}"));
            }
        }
    }
    None
}

/// What one statement did on the two engines.
enum Outcome {
    /// The same answer, and the copy ran it.
    Routed,
    /// The same answer, and the router kept it on SQLite.
    Kept,
    /// Both refuse it.
    Refused,
    /// A different answer, or one engine raises where the other answers; the text says which.
    Mismatch(String),
}

/// Run `sql` on SQLite and through the router with DuckDB asked for.
fn check(db: &Database, sql: &str, params: &[Value]) -> Outcome {
    let want = db.query_on(sql, params, Engine::Sqlite);
    let got = db.query_on(sql, params, Engine::DuckDb);
    match (want, got) {
        (Err(_), Err(_)) => Outcome::Refused,
        (Err(e), Ok(g)) => Outcome::Mismatch(format!(
            "SQLite raises `{e}` and the router answers on {:?}: {sql} {params:?}",
            g.engine
        )),
        (Ok(_), Err(e)) => Outcome::Mismatch(format!(
            "SQLite answers and the router raises `{e}`: {sql} {params:?}"
        )),
        (Ok(w), Ok(g)) => {
            if let Some(why) = disagreement(sql, &w.rows, &g.rows) {
                return Outcome::Mismatch(format!(
                    "DIFFERENT ANSWER on {:?}: {sql} {params:?}: {why}",
                    g.engine
                ));
            }
            if g.engine == Engine::DuckDb {
                Outcome::Routed
            } else {
                Outcome::Kept
            }
        }
    }
}

/// `check`, and panic with the statement when the engines differ.
fn diff(db: &Database, sql: &str, params: &[Value], t: &mut Tally) {
    match check(db, sql, params) {
        Outcome::Routed => t.routed += 1,
        Outcome::Kept => t.kept += 1,
        Outcome::Refused => t.refused += 1,
        Outcome::Mismatch(m) => panic!("{m}"),
    }
}

fn int(i: i64) -> Value {
    Value::Integer(i)
}

// ---------------------------------------------------------------------------------------------
// the review cases of #645
// ---------------------------------------------------------------------------------------------

#[test]
fn the_review_cases_of_645_answer_as_sqlite_does() {
    let dir = scratch("645");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE m (w REAL, hits INTEGER);
         CREATE TABLE codes (code TEXT, n INTEGER);
         INSERT INTO m VALUES (5e15, 10000000000000001), (5e15, 3);
         INSERT INTO codes VALUES ('05', 5), ('5', 5), ('5.0', 1), (NULL, NULL), ('x', 0);",
    )
    .unwrap();
    let mut t = Tally::default();
    let big = Value::Real(5e15);
    // the sum of two REALs of 5e15 is 1e16, and 10000000000000001 is an integer that DOUBLE cannot hold
    for op in [
        "=",
        "<>",
        "IS",
        "IS NOT",
        "IS DISTINCT FROM",
        "IS NOT DISTINCT FROM",
        "<",
        ">=",
    ] {
        diff(
            &db,
            &format!(
                "SELECT count(*) FROM m WHERE hits {op} (SELECT sum(w) FROM (SELECT 5e15 AS w FROM m) s)"
            ),
            &[],
            &mut t,
        );
        diff(
            &db,
            &format!(
                "SELECT count(*) FROM m WHERE hits {op} (SELECT sum(w) FROM (SELECT ? AS w FROM m) s)"
            ),
            std::slice::from_ref(&big),
            &mut t,
        );
        diff(
            &db,
            &format!("SELECT count(*) FROM m WHERE hits {op} (SELECT sum(w) FROM m)"),
            &[],
            &mut t,
        );
        // a TEXT column against a small REAL: text affinity on one side, a number on the other
        diff(
            &db,
            &format!("SELECT count(*) FROM codes WHERE code {op} 5.0"),
            &[],
            &mut t,
        );
        diff(
            &db,
            &format!("SELECT count(*) FROM codes WHERE code {op} ?"),
            &[Value::Real(5.0)],
            &mut t,
        );
        diff(
            &db,
            &format!("SELECT count(*) FROM codes WHERE code {op} 5"),
            &[],
            &mut t,
        );
        diff(
            &db,
            &format!("SELECT count(*) FROM codes WHERE n {op} '5'"),
            &[],
            &mut t,
        );
    }
    // a fractional LIMIT or OFFSET is a datatype error in SQLite, with or without a unary plus
    for sql in [
        "SELECT hits FROM m ORDER BY hits LIMIT +1.5",
        "SELECT hits FROM m ORDER BY hits LIMIT 1 OFFSET +1.5",
        "SELECT hits FROM m ORDER BY hits LIMIT -(-1.5)",
        "SELECT hits FROM m ORDER BY hits LIMIT 1.5",
    ] {
        diff(&db, sql, &[], &mut t);
    }
    for sql in [
        "SELECT hits FROM m ORDER BY hits LIMIT +?",
        "SELECT hits FROM m ORDER BY hits LIMIT ?",
        "SELECT hits FROM m ORDER BY hits LIMIT 1 OFFSET +?",
    ] {
        diff(&db, sql, &[Value::Real(1.5)], &mut t);
        diff(&db, sql, &[Value::Real(1.0)], &mut t);
        diff(&db, sql, &[Value::Text("1".into())], &mut t);
        diff(&db, sql, &[int(1)], &mut t);
    }
    // found by the shadow mode (#651): DuckDB has views named like SQLite's system tables
    for sql in [
        "SELECT name, type FROM sqlite_schema ORDER BY name, type",
        "SELECT count(*) FROM sqlite_master",
        "SELECT count(*) FROM \"sqlite_schema\"",
    ] {
        diff(&db, sql, &[], &mut t);
    }
    eprintln!(
        "645: routed {} kept {} refused {}",
        t.routed, t.kept, t.refused
    );
    let _ = std::fs::remove_dir_all(dir);
}

// ---------------------------------------------------------------------------------------------
// a seeded fuzz of type edges
// ---------------------------------------------------------------------------------------------

const INT_EDGES: [i64; 14] = [
    0,
    1,
    -1,
    2,
    5,
    10,
    9_007_199_254_740_991,
    9_007_199_254_740_992,
    9_007_199_254_740_993,
    -9_007_199_254_740_993,
    i64::MAX,
    i64::MIN,
    i64::MAX - 1,
    4_611_686_018_427_387_904,
];
const REAL_EDGES: [f64; 14] = [
    0.0,
    -0.0,
    0.5,
    5.0,
    5e15,
    1e16,
    9_007_199_254_740_992.0,
    9_007_199_254_740_994.0,
    1e300,
    -1e300,
    f64::MAX,
    0.1,
    1e-300,
    3.0,
];
const TEXT_EDGES: [&str; 12] = [
    "", "05", "5", " 5", "abc", "5.0", "1e3", "Abc", "é", "É", "a%", "-0",
];
const INT_COLS: [&str; 3] = ["id", "i", "j"];
const REAL_COLS: [&str; 2] = ["r", "s"];
const CMP: [&str; 11] = [
    "=",
    "<>",
    "!=",
    "<",
    "<=",
    ">",
    ">=",
    "IS",
    "IS NOT",
    "IS DISTINCT FROM",
    "IS NOT DISTINCT FROM",
];
const ARITH: [&str; 6] = ["+", "-", "*", "/", "%", "||"];
const AGGS: [&str; 6] = ["count", "sum", "avg", "min", "max", "total"];

const FUZZ_SCHEMA: &str = "
    CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
";

fn fuzz_data(db: &Database, g: &mut Lcg, rows: usize) {
    for _ in 0..rows {
        let ii = |g: &mut Lcg| match g.next(9) {
            0 => Value::Null,
            1..=4 => Value::Integer(*g.pick(&INT_EDGES)),
            _ => Value::Integer(g.next(20) as i64 - 5),
        };
        let rr = |g: &mut Lcg| match g.next(8) {
            0 => Value::Null,
            1..=4 => Value::Real(*g.pick(&REAL_EDGES)),
            _ => Value::Real(g.next(64) as f64 / 8.0),
        };
        let tt = match g.next(6) {
            0 => Value::Null,
            _ => Value::from(*g.pick(&TEXT_EDGES)),
        };
        let dd = match g.next(5) {
            0 => Value::Null,
            _ => Value::from(format!("2026-0{}-1{}", 1 + g.next(9), g.next(9))),
        };
        // `s` stays within 2^53 so that sums over it are exact; `r` holds the extremes
        let benign = match g.next(6) {
            0 => Value::Null,
            1 => Value::Real(-0.0),
            _ => Value::Real(g.next(4096) as f64 / 8.0 - 100.0),
        };
        let params = [ii(g), ii(g), rr(g), benign, tt, dd];
        db.execute(
            "INSERT INTO e (i, j, r, s, t, d) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            &params,
        )
        .unwrap();
    }
}

fn lit_int(g: &mut Lcg) -> String {
    match g.next(4) {
        0 => format!("{}", g.next(12) as i64 - 3),
        _ => format!("{}", g.pick(&INT_EDGES)),
    }
}

fn lit_real(g: &mut Lcg) -> String {
    const R: [&str; 12] = [
        "0.5",
        "5.0",
        "5e15",
        "1e16",
        "9007199254740993.0",
        "-0.0",
        "1.5",
        "0.1",
        "1e300",
        "2.5e-3",
        "9007199254740992.0",
        "123456789012345.6",
    ];
    g.pick(&R).to_string()
}

fn param(g: &mut Lcg, params: &mut Vec<Value>) -> String {
    params.push(match g.next(6) {
        0 => Value::Null,
        1 => Value::Integer(*g.pick(&INT_EDGES)),
        2 => Value::Real(*g.pick(&REAL_EDGES)),
        3 => Value::from(*g.pick(&TEXT_EDGES)),
        4 => Value::Integer(g.next(10) as i64),
        _ => Value::Real(g.next(40) as f64 / 8.0),
    });
    "?".into()
}

/// A scalar operand: a column, a literal, a binding, a subquery, or arithmetic on two operands.
fn operand(g: &mut Lcg, depth: u32, params: &mut Vec<Value>, qual: &str) -> String {
    match g.next(if depth > 0 { 16 } else { 13 }) {
        0..=2 => format!("{qual}{}", g.pick(&INT_COLS)),
        3 | 4 => format!("{qual}{}", g.pick(&REAL_COLS)),
        5 => format!("{qual}t"),
        6 => format!("{qual}d"),
        7 => lit_int(g),
        8 => lit_real(g),
        9 => format!("'{}'", g.pick(&TEXT_EDGES)),
        10 => param(g, params),
        11 => {
            let f = *g.pick(&["max", "min", "sum", "avg", "count"]);
            let col = if f == "avg" || f == "sum" {
                *g.pick(&["i", "j", "s", "id"])
            } else {
                *g.pick(&["i", "j", "r", "s", "t", "id"])
            };
            format!("(SELECT {f}({col}) FROM e)")
        }
        12 => "NULL".into(),
        13 | 14 => {
            let (a, b) = (
                operand(g, depth - 1, params, qual),
                operand(g, depth - 1, params, qual),
            );
            format!("({a} {} {b})", g.pick(&ARITH))
        }
        _ => format!("-{}", operand(g, depth - 1, params, qual)),
    }
}

fn predicate(g: &mut Lcg, depth: u32, params: &mut Vec<Value>, qual: &str) -> String {
    match g.next(if depth > 0 { 9 } else { 6 }) {
        0..=2 => {
            let (a, b) = (operand(g, 1, params, qual), operand(g, 1, params, qual));
            format!("{a} {} {b}", g.pick(&CMP))
        }
        3 => format!(
            "{} IS {}NULL",
            operand(g, 1, params, qual),
            if g.next(2) == 0 { "NOT " } else { "" }
        ),
        4 => {
            let (a, b, c) = (
                operand(g, 0, params, qual),
                operand(g, 0, params, qual),
                operand(g, 0, params, qual),
            );
            format!("{a} BETWEEN {b} AND {c}")
        }
        5 => {
            let (a, b, c) = (
                operand(g, 0, params, qual),
                operand(g, 0, params, qual),
                operand(g, 0, params, qual),
            );
            format!("{a} IN ({b}, {c})")
        }
        6 => format!(
            "({} AND {})",
            predicate(g, depth - 1, params, qual),
            predicate(g, depth - 1, params, qual)
        ),
        7 => format!(
            "({} OR {})",
            predicate(g, depth - 1, params, qual),
            predicate(g, depth - 1, params, qual)
        ),
        _ => format!("NOT ({})", predicate(g, depth - 1, params, qual)),
    }
}

fn statement(g: &mut Lcg) -> (String, Vec<Value>) {
    let mut p = Vec::new();
    // the parameters are numbered in the order the text is written, so the text is built in order
    let sql = match g.next(10) {
        0 => {
            let (a, b) = (operand(g, 2, &mut p, ""), operand(g, 1, &mut p, ""));
            let w = predicate(g, 1, &mut p, "");
            format!("SELECT {a}, {b} FROM e WHERE {w} ORDER BY 1, 2")
        }
        1 => {
            let agg = |g: &mut Lcg, p: &mut Vec<Value>| {
                let f = *g.pick(&AGGS);
                // sum and avg of the REAL column `r` (magnitudes from 1e-300 to 1e308) differ beyond rounding:
                // SQLite adds with compensation, DuckDB does not (see `a_sum_of_reals_beyond_2_53...`)
                let arg = match f {
                    "sum" | "avg" | "total" => g.pick(&["i", "j", "s", "id", "r"]).to_string(),
                    _ if g.next(5) == 0 => operand(g, 1, p, ""),
                    _ => g.pick(&["i", "j", "r", "s", "t", "id", "d"]).to_string(),
                };
                format!("{f}({arg})")
            };
            let (a, b) = (agg(g, &mut p), agg(g, &mut p));
            let w = predicate(g, 1, &mut p, "");
            format!("SELECT count(*), {a}, {b} FROM e WHERE {w}")
        }
        2 => {
            let key = *g.pick(&["i", "j", "r", "s", "t", "d"]);
            let f = *g.pick(&["sum", "avg", "min", "max", "count"]);
            let col = if f == "avg" || f == "sum" {
                *g.pick(&["i", "j", "s", "r"])
            } else {
                *g.pick(&["i", "j", "r", "s", "t"])
            };
            let w = predicate(g, 1, &mut p, "");
            format!(
                "SELECT {key}, {f}({col}), count(*) FROM e WHERE {w} GROUP BY {key} ORDER BY 1, 2, 3"
            )
        }
        3 => {
            let (x, y) = (
                *g.pick(&["i", "j", "r", "s", "t", "id"]),
                *g.pick(&["i", "j", "r", "s", "t", "id"]),
            );
            let op = *g.pick(&CMP);
            let w = predicate(g, 0, &mut p, "a.");
            format!(
                "SELECT a.id, b.id FROM e a JOIN e b ON a.{x} {op} b.{y} WHERE {w} ORDER BY 1, 2 LIMIT 40"
            )
        }
        4 => {
            let (l, o) = (operand(g, 0, &mut p, ""), operand(g, 0, &mut p, ""));
            format!("SELECT id FROM e ORDER BY id LIMIT {l} OFFSET {o}")
        }
        5 => {
            let col = *g.pick(&["i", "j", "r", "s", "t", "d", "id"]);
            let w = predicate(g, 1, &mut p, "");
            format!("SELECT DISTINCT {col} FROM e WHERE {w} ORDER BY 1")
        }
        7 => {
            // an expression that may be a REAL as an operand of `||`: the engines write the number
            // differently (#651, found by the soak)
            let real = |g: &mut Lcg| {
                let (x, y) = (*g.pick(&INT_COLS), *g.pick(&REAL_COLS));
                match g.next(5) {
                    4 => format!("-{y}"),
                    0 => format!("({x} {} {y})", g.pick(&["+", "-", "*"])),
                    1 => format!("(({y}))"),
                    2 => format!("-({y} * {x})"),
                    _ => format!("({y} + {})", g.pick(&REAL_COLS)),
                }
            };
            let plain = |g: &mut Lcg, p: &mut Vec<Value>| match g.next(4) {
                0 => g.pick(&INT_COLS).to_string(),
                1 => "'1e3'".to_string(),
                2 => format!("(t || {})", g.pick(&INT_COLS)),
                _ => param(g, p),
            };
            let (a, b) = if g.next(2) == 0 {
                (real(g), plain(g, &mut p))
            } else {
                let b = real(g);
                (plain(g, &mut p), b)
            };
            let w = predicate(g, 0, &mut p, "");
            format!("SELECT ({a} || {b}), id FROM e WHERE {w} ORDER BY 1, 2")
        }
        8 => {
            // text against a signed, computed or function number, in a comparison, `IN` or `BETWEEN`:
            // SQLite compares by what is stored, DuckDB casts the text (#651, found by the soak)
            let text = |g: &mut Lcg, p: &mut Vec<Value>| match g.next(5) {
                0 => "t".to_string(),
                1 => format!("('' || {})", g.pick(&INT_COLS)),
                2 => "(t || 'a')".to_string(),
                3 => "'5'".to_string(),
                _ => {
                    p.push(Value::from(*g.pick(&["5", " 5", "Abc", ""])));
                    "?".to_string()
                }
            };
            let number = |g: &mut Lcg| {
                let (x, y) = (*g.pick(&INT_COLS), *g.pick(&INT_COLS));
                match g.next(8) {
                    0 => format!("-{x}"),
                    1 => format!("+{x}"),
                    2 => format!("({x} + {y})"),
                    3 => format!("abs({x})"),
                    4 => "length(t)".to_string(),
                    5 => format!("{x} * 2"),
                    6 => format!("(- {x})"),
                    _ => x.to_string(),
                }
            };
            // one in four of each kind pairs alike, so that the template also reaches the copy
            let (a, b) = match g.next(4) {
                0 => (text(g, &mut p), text(g, &mut p)),
                1 => (number(g), number(g)),
                2 => {
                    // the same column as text and as a signed number: they are equal on a row of 0
                    let x = *g.pick(&INT_COLS);
                    (format!("('' || {x})"), format!("-{x}"))
                }
                _ => (text(g, &mut p), number(g)),
            };
            let op = *g.pick(&CMP);
            let w = match g.next(5) {
                0 => format!("{a} {op} {b}"),
                1 => format!("{b} {op} {a}"),
                2 => format!("{a} IN ({b}, 5)"),
                3 => format!("{a} BETWEEN {b} AND 9"),
                _ => format!("{b} BETWEEN {a} AND 'zz'"),
            };
            format!("SELECT j, count(s), count(*) FROM e WHERE {w} GROUP BY j ORDER BY 1, 2, 3")
        }
        6 => {
            // an INTEGER column against arithmetic over a REAL column (#680)
            let (x, y) = (*g.pick(&INT_COLS), *g.pick(&INT_COLS));
            let r = *g.pick(&REAL_COLS);
            let (op, a) = (*g.pick(&CMP), *g.pick(&["+", "-", "*"]));
            let side = if g.next(2) == 0 {
                format!("{x} {op} {y} {a} {r}")
            } else {
                format!("{y} {a} {r} {op} {x}")
            };
            format!("SELECT id FROM e WHERE {side} ORDER BY id")
        }
        _ => {
            let col = *g.pick(&["i", "j", "r", "s", "t", "d"]);
            let dir = *g.pick(&["ASC", "DESC"]);
            let w = predicate(g, 0, &mut p, "");
            format!("SELECT {col}, id FROM e WHERE {w} ORDER BY 1 {dir}, 2")
        }
    };
    (sql, p)
}

fn env_num(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn seeds() -> std::ops::Range<u64> {
    match std::env::var("HUMEMDB_DIFF_SEEDS").ok().and_then(|v| {
        let (a, b) = v.split_once("..")?;
        Some(a.parse().ok()?..b.parse().ok()?)
    }) {
        Some(r) => r,
        None => 1..4,
    }
}

#[test]
fn a_seeded_fuzz_of_type_edges_answers_as_sqlite_does() {
    let statements = env_num("HUMEMDB_DIFF_STATEMENTS", 300);
    assert!(
        statements > 0 && !seeds().is_empty(),
        "no statements or no seeds: the test would prove nothing"
    );
    let mut total = Tally::default();
    for seed in seeds() {
        let dir = scratch(&format!("fuzz{seed}"));
        let db = Database::open(dir.join("f.db")).unwrap();
        db.execute_batch(FUZZ_SCHEMA).unwrap();
        let mut g = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        fuzz_data(&db, &mut g, 40);
        let mut t = Tally::default();
        for n in 0..statements {
            // a few writes between reads, so that the copy catches up
            if n % 50 == 49 {
                fuzz_data(&db, &mut g, 3);
                db.execute(
                    "UPDATE e SET i = ?1 WHERE id % 7 = ?2",
                    &[int(*g.pick(&INT_EDGES)), int(g.next(7) as i64)],
                )
                .unwrap();
            }
            let (sql, params) = statement(&mut g);
            diff(&db, &sql, &params, &mut t);
        }
        eprintln!(
            "seed {seed}: routed {} kept {} both refused {}",
            t.routed, t.kept, t.refused
        );
        total.routed += t.routed;
        total.kept += t.kept;
        total.refused += t.refused;
        let _ = std::fs::remove_dir_all(dir);
    }
    assert!(
        total.routed > 0 && total.routed * 20 >= total.routed + total.kept,
        "the generator reached the copy {} times of {}: it tests nothing",
        total.routed,
        total.routed + total.kept
    );
}

/// A bug found by the fuzz (#651): `sum` and `avg` of REAL values of very different magnitude or
/// beyond 2^53. SQLite adds with compensation, DuckDB adds plainly. The router asks the copy for `fsum`,
/// which gives SQLite's bits, and `avg` of a REAL column as `fsum(x) / count(x)`; the comparison has no
/// tolerance.
#[test]
fn a_sum_of_reals_beyond_2_53_is_the_same_on_both_engines() {
    let dir = scratch("cancel");
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch("CREATE TABLE y (amount REAL);").unwrap();
    // SQLite: 1.0000000000000004e16, 9007199254740994.0, 1.0, 0.3333333333333333; DuckDB: 1e16,
    // 9007199254740992.0, 0.0, 0.0
    let cases: [(&str, &[f64]); 4] = [
        ("sum", &[1e16, 1.0, 1.0, 1.0]),
        ("sum", &[9_007_199_254_740_992.0, 1.0, 1.0]),
        ("sum", &[1e300, 1.0, -1e300]),
        ("avg", &[1e300, 1.0, -1e300]),
    ];
    let mut t = Tally::default();
    for (f, vals) in cases {
        db.execute("DELETE FROM y", &[]).unwrap();
        for v in vals {
            db.execute("INSERT INTO y VALUES (?)", &[Value::Real(*v)])
                .unwrap();
        }
        diff(&db, &format!("SELECT {f}(amount) FROM y"), &[], &mut t);
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// #678: the forms around `sum` and `avg` of a REAL column that the rewrite to `fsum` must keep equal to
/// SQLite's: NULLs, all NULL, an empty table, infinities, GROUP BY, HAVING, ORDER BY, aliases, a window, a
/// `DISTINCT`, an expression. A form that the router does not rewrite stays on SQLite; none may differ.
#[test]
fn sum_and_avg_of_a_real_column_in_every_form_answer_as_sqlite_does() {
    let dir = scratch("fsum678");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE y (id INTEGER PRIMARY KEY, g INTEGER, amount REAL, other REAL);
         CREATE TABLE empty_y (id INTEGER PRIMARY KEY, g INTEGER, amount REAL);
         CREATE TABLE nulls (id INTEGER PRIMARY KEY, g INTEGER, amount REAL);
         INSERT INTO nulls (g, amount) VALUES (1, NULL), (1, NULL), (2, NULL);
         CREATE TABLE inf (id INTEGER PRIMARY KEY, g INTEGER, amount REAL);
         INSERT INTO inf (g, amount) VALUES (1, 1e999), (1, -1e999), (2, 1e999), (2, 5.5), (3, -1e999), (3, 2.5);",
    )
    .unwrap();
    let rows: [(i64, Option<f64>, f64); 9] = [
        (1, Some(1e300), 1.0),
        (1, Some(1.0), 2.0),
        (1, Some(-1e300), 3.0),
        (2, None, 0.5),
        (2, Some(9_007_199_254_740_992.0), 4.0),
        (2, Some(1.0), 5.0),
        (2, Some(1.0), 6.0),
        (3, Some(0.1), 7.0),
        (3, Some(0.2), 8.0),
    ];
    for (g, a, o) in rows {
        db.execute(
            "INSERT INTO y (g, amount, other) VALUES (?, ?, ?)",
            &[int(g), a.map_or(Value::Null, Value::Real), Value::Real(o)],
        )
        .unwrap();
    }
    let mut t = Tally::default();
    let mut routed = Vec::new();
    for sql in [
        "SELECT sum(amount), avg(amount) FROM y",
        "SELECT SUM(amount), AVG( amount ) FROM y",
        "SELECT g, sum(amount), avg(amount), count(amount) FROM y GROUP BY g ORDER BY g",
        "SELECT g, sum(amount) AS total, avg(amount) AS mean FROM y GROUP BY g ORDER BY total, g",
        "SELECT g FROM y GROUP BY g HAVING sum(amount) > 1 ORDER BY g",
        "SELECT g FROM y GROUP BY g HAVING avg(amount) < 100 ORDER BY avg(amount), g",
        "SELECT g, sum(amount) FROM y WHERE other > 1.5 GROUP BY g ORDER BY 2 DESC, 1",
        "SELECT sum(other), avg(other), sum(amount) + 1, avg(amount) * 2 FROM y",
        "SELECT sum(amount), avg(amount) FROM empty_y",
        "SELECT g, sum(amount), avg(amount) FROM empty_y GROUP BY g",
        "SELECT sum(amount), avg(amount), count(*) FROM nulls",
        "SELECT g, sum(amount), avg(amount) FROM nulls GROUP BY g ORDER BY g",
        "SELECT sum(amount), avg(amount) FROM inf",
        "SELECT g, sum(amount), avg(amount) FROM inf GROUP BY g ORDER BY g",
        "SELECT sum(DISTINCT amount), avg(DISTINCT amount) FROM y",
        "SELECT sum(amount * other), avg(amount * other) FROM y",
        "SELECT sum(amount) OVER (), g FROM y ORDER BY g, id",
        "SELECT sum(y.amount), avg(y.amount) FROM y",
        "SELECT sum(amount), avg(amount) FROM y a JOIN empty_y b ON a.id = b.id",
        "SELECT sum(g), avg(g) FROM y",
        "SELECT count(*) FROM y WHERE amount > (SELECT avg(amount) FROM y)",
    ] {
        match check(&db, sql, &[]) {
            Outcome::Routed => {
                t.routed += 1;
                routed.push(sql);
            }
            Outcome::Kept => t.kept += 1,
            Outcome::Refused => t.refused += 1,
            Outcome::Mismatch(m) => panic!("{m}"),
        }
    }
    eprintln!("routed {} of {}: {routed:#?}", t.routed, t.routed + t.kept);
    assert!(
        t.routed >= 12,
        "the rewritten forms must reach the copy: {routed:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

// ---------------------------------------------------------------------------------------------
// a table that mixes types in a column, and a declared collation
// ---------------------------------------------------------------------------------------------

#[test]
fn a_column_that_mixes_types_and_a_collation_never_change_an_answer() {
    let dir = scratch("mixed");
    let db = Database::open(dir.join("m.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE w (id INTEGER PRIMARY KEY, i INTEGER, r REAL, t TEXT, n NUMERIC, u);
         INSERT INTO w (i, r, t, n, u) VALUES
           (1, 1.5, 'a', 1, 1), ('abc', 'x', 'B', '7', 'z'), (3000000000, 2, 'b', 2.5, 2.5),
           (NULL, NULL, NULL, NULL, NULL), ('12', '3.5', '5', '5', x'00'), (9007199254740993, 9007199254740993, '', 3, 'q');",
    )
    .unwrap();
    let mut t = Tally::default();
    for sql in [
        "SELECT count(*), sum(i), min(i), max(i) FROM w",
        "SELECT i, count(*) FROM w GROUP BY i ORDER BY 1, 2",
        "SELECT t, count(*) FROM w GROUP BY t ORDER BY 1, 2",
        "SELECT id FROM w WHERE i > 5 ORDER BY id",
        "SELECT id FROM w WHERE r < 3 ORDER BY id",
        "SELECT id FROM w WHERE n = 5 ORDER BY id",
        "SELECT id FROM w WHERE u = 2 ORDER BY id",
        "SELECT id, i, r FROM w ORDER BY i, r, id",
        "SELECT * FROM w ORDER BY id",
        "SELECT count(*) FROM w WHERE t = 5",
        "SELECT count(*) FROM w WHERE t < 'b'",
        "SELECT t FROM w ORDER BY t, id",
        "SELECT t FROM w ORDER BY t COLLATE NOCASE, id",
        "SELECT count(*) FROM w WHERE t = 'a' COLLATE NOCASE",
        "SELECT count(*) FROM w WHERE t LIKE 'A'",
    ] {
        diff(&db, sql, &[], &mut t);
    }
    // a declared collation changes equality and order for the whole database
    let db2 = Database::open(dir.join("c.db")).unwrap();
    db2.execute_batch(
        "CREATE TABLE tagged (id INTEGER PRIMARY KEY, tag TEXT COLLATE NOCASE, n INTEGER);
         INSERT INTO tagged (tag, n) VALUES ('work', 1), ('Work', 2), ('HOME', 3), ('home', 4), ('é', 5), ('É', 6);",
    )
    .unwrap();
    for sql in [
        "SELECT count(*) FROM tagged WHERE tag = 'work'",
        "SELECT tag, count(*) FROM tagged GROUP BY tag ORDER BY 1, 2",
        "SELECT DISTINCT tag FROM tagged ORDER BY 1",
        "SELECT tag FROM tagged ORDER BY tag, id",
        "SELECT n, count(*) FROM tagged GROUP BY n ORDER BY 1",
        "SELECT max(tag), min(tag) FROM tagged",
    ] {
        diff(&db2, sql, &[], &mut t);
    }
    let _ = std::fs::remove_dir_all(dir);
}

// ---------------------------------------------------------------------------------------------
// JSON functions over documents
// ---------------------------------------------------------------------------------------------

fn json_doc(g: &mut Lcg) -> String {
    let amount = match g.next(8) {
        0 => "null".to_string(),
        1 => format!("\"{}\"", g.pick(&["12", "abc", "3.5", ""])),
        2 => "9007199254740993".to_string(),
        3 => "true".to_string(),
        4 => format!("{}.5", g.next(100)),
        _ => format!("{}", g.next(1000)),
    };
    let tags: Vec<String> = (0..g.next(4))
        .map(|_| format!("\"{}\"", g.pick(&["a", "b", "c", "é"])))
        .collect();
    let kind = match g.next(5) {
        0 => String::new(),
        _ => format!(
            ",\"kind\":\"{}\"",
            g.pick(&["note", "fact", "chat", "Note"])
        ),
    };
    let nested = if g.next(3) == 0 {
        String::new()
    } else {
        format!(",\"o\":{{\"n\":{},\"s\":\"x\"}}", g.next(50))
    };
    format!(
        "{{\"amount\":{amount},\"tags\":[{}]{kind}{nested}}}",
        tags.join(",")
    )
}

/// SQLite's value as a `Value`, and DuckDB's cell as the same.
fn from_duck(v: duckdb::types::Value) -> Value {
    use duckdb::types::Value as D;
    match v {
        D::Null => Value::Null,
        D::Boolean(b) => Value::Integer(i64::from(b)),
        D::TinyInt(x) => Value::Integer(x.into()),
        D::SmallInt(x) => Value::Integer(x.into()),
        D::Int(x) => Value::Integer(x.into()),
        D::BigInt(x) => Value::Integer(x),
        D::HugeInt(x) => Value::Integer(i64::try_from(x).expect("hugeint beyond i64")),
        D::Float(x) => Value::Real(x.into()),
        D::Double(x) => Value::Real(x),
        D::Text(s) => Value::Text(s),
        other => panic!("a DuckDB cell this test does not read: {other:?}"),
    }
}

/// Pairs of (SQLite SQL, DuckDB SQL, how they differ today when they do not give the same answer).
/// The DuckDB form is the hand-written translation that a router would need; the field read is
/// cast to the type SQLite gives it.
const JSON_PAIRS: [(&str, &str); 13] = [
    (
        "SELECT sum(json_extract(body, '$.amount')) FROM docs WHERE json_type(body, '$.amount') IN ('integer', 'real')",
        "SELECT fsum(CAST(json_extract_string(body, '$.amount') AS DOUBLE)) FROM docs WHERE json_type(body, '$.amount') IN ('UBIGINT', 'BIGINT', 'DOUBLE')",
    ),
    (
        "SELECT count(*) FROM docs WHERE json_extract(body, '$.amount') IS NULL",
        "SELECT count(*) FROM docs WHERE json_extract_string(body, '$.amount') IS NULL",
    ),
    (
        "SELECT json_extract(body, '$.kind'), count(*) FROM docs GROUP BY 1 ORDER BY 1, 2",
        "SELECT json_extract_string(body, '$.kind'), count(*) FROM docs GROUP BY 1 ORDER BY 1 NULLS FIRST, 2",
    ),
    (
        "SELECT json_array_length(body, '$.tags'), count(*) FROM docs GROUP BY 1 ORDER BY 1, 2",
        "SELECT CAST(json_array_length(body, '$.tags') AS BIGINT), count(*) FROM docs GROUP BY 1 ORDER BY 1, 2",
    ),
    (
        "SELECT sum(json_extract(body, '$.o.n')) FROM docs",
        "SELECT sum(CAST(json_extract_string(body, '$.o.n') AS BIGINT)) FROM docs",
    ),
    (
        "SELECT avg(json_extract(body, '$.o.n')) FROM docs",
        "SELECT fsum(CAST(json_extract_string(body, '$.o.n') AS DOUBLE)) / count(CAST(json_extract_string(body, '$.o.n') AS DOUBLE)) FROM docs",
    ),
    (
        "SELECT max(json_extract(body, '$.kind')), min(json_extract(body, '$.kind')) FROM docs",
        "SELECT max(json_extract_string(body, '$.kind')), min(json_extract_string(body, '$.kind')) FROM docs",
    ),
    (
        "SELECT body ->> '$.kind', count(*) FROM docs GROUP BY 1 ORDER BY 1, 2",
        "SELECT body ->> '$.kind', count(*) FROM docs GROUP BY 1 ORDER BY 1 NULLS FIRST, 2",
    ),
    (
        "SELECT count(*) FROM docs WHERE json_extract(body, '$.o.n') > 25",
        "SELECT count(*) FROM docs WHERE CAST(json_extract_string(body, '$.o.n') AS BIGINT) > 25",
    ),
    (
        "SELECT count(*) FROM docs WHERE json_extract(body, '$.kind') = 'note'",
        "SELECT count(*) FROM docs WHERE json_extract_string(body, '$.kind') = 'note'",
    ),
    (
        "SELECT count(*) FROM docs WHERE json_type(body, '$.amount') IN ('integer', 'real')",
        "SELECT count(*) FROM docs WHERE json_type(body, '$.amount') IN ('UBIGINT', 'BIGINT', 'DOUBLE')",
    ),
    (
        "SELECT count(*) FROM docs, json_each(docs.body, '$.tags') WHERE json_each.value = 'a'",
        "SELECT count(*) FROM docs, json_each(docs.body, '$.tags') AS j WHERE j.value = '\"a\"'",
    ),
    (
        "SELECT json_valid(body), count(*) FROM docs GROUP BY 1",
        "SELECT CAST(json_valid(body) AS BIGINT), count(*) FROM docs GROUP BY 1",
    ),
];

/// Pairs known to differ, each with the reason: SQLite reads text as a number where it can (and as 0
/// where it cannot) inside `sum`, DuckDB raises on the first string that is not a number. These bound
/// what a translation of a document read may do: the field must be tested for a numeric `json_type`
/// first, as the first pair of `JSON_PAIRS` does. Printed, not asserted.
const JSON_KNOWN_DIFFERENT: [(&str, &str, &str); 1] = [(
    "SELECT sum(json_extract(body, '$.amount')) FROM docs",
    "SELECT sum(CAST(json_extract_string(body, '$.amount') AS DOUBLE)) FROM docs",
    "a string in the field: SQLite adds its numeric prefix (0 for 'abc'), DuckDB raises",
)];

/// Statements that read JSON from the document table: whichever engine runs them, SQLite's answer.
const JSON_ROUTED: [&str; 8] = [
    "SELECT sum(json_extract(body, '$.o.n')) FROM docs",
    "SELECT count(*) FROM docs WHERE json_extract(body, '$.kind') = 'note'",
    "SELECT body ->> '$.kind', count(*) FROM docs GROUP BY 1 ORDER BY 1, 2",
    "SELECT json_extract(body, '$.kind'), count(*) FROM docs GROUP BY 1 ORDER BY 1, 2",
    "SELECT count(*) FROM docs, json_each(docs.body, '$.tags')",
    "SELECT json_group_array(id) FROM docs",
    "SELECT avg(json_extract(body, '$.amount')) FROM docs",
    "SELECT max(json_extract(body, '$.amount')) FROM docs",
];

#[test]
fn json_functions_over_documents_answer_as_sqlite_does() {
    let dir = scratch("json");
    let db = Database::open(dir.join("j.db")).unwrap();
    db.execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    let duck = duckdb::Connection::open_in_memory().unwrap();
    duck.execute_batch("CREATE TABLE docs (id BIGINT, body VARCHAR)")
        .unwrap();
    let mut g = Lcg(651);
    for id in 1..=200 {
        let d = json_doc(&mut g);
        db.execute(
            "INSERT INTO docs (id, body) VALUES (?1, ?2)",
            &[int(id), Value::from(d.clone())],
        )
        .unwrap();
        duck.execute("INSERT INTO docs VALUES (?, ?)", duckdb::params![id, d])
            .unwrap();
    }
    let mut t = Tally::default();
    for sql in JSON_ROUTED {
        diff(&db, sql, &[], &mut t);
    }
    // the hand-written DuckDB form against SQLite's, cell by cell; the list of the pairs that differ
    // is the finding that bounds a document translation (a pair that raises on DuckDB counts too)
    let mut differing = Vec::new();
    for (lite, quack) in JSON_PAIRS {
        let want = db.query_on(lite, &[], Engine::Sqlite);
        let got = (|| -> Result<Vec<Vec<Value>>, duckdb::Error> {
            let mut st = duck.prepare(quack)?;
            let n = st.column_count();
            let rows = st.query_map([], |r| {
                (0..n)
                    .map(|k| Ok(from_duck(r.get::<_, duckdb::types::Value>(k)?)))
                    .collect::<Result<Vec<_>, _>>()
            })?;
            rows.collect()
        })();
        match (want, got) {
            (Ok(w), Ok(g)) => {
                if let Some(why) = cells(lite, w.rows.to_values(), g) {
                    differing.push(format!("{lite}\n    DuckDB: {quack}\n    {why}"));
                }
            }
            (Err(e), Ok(_)) => {
                differing.push(format!("{lite}\n    SQLite raises {e}, DuckDB answers"))
            }
            (Ok(_), Err(e)) => differing.push(format!("{lite}\n    DuckDB raises {e}")),
            (Err(_), Err(_)) => {}
        }
    }
    for (lite, quack, why) in JSON_KNOWN_DIFFERENT {
        let w = db
            .query_on(lite, &[], Engine::Sqlite)
            .map(|r| r.rows.to_values());
        let g = duck.prepare(quack).and_then(|mut st| {
            st.query_map([], |r| r.get::<_, duckdb::types::Value>(0).map(from_duck))?
                .collect::<Result<Vec<_>, _>>()
        });
        eprintln!(
            "JSON KNOWN DIFFERENCE ({why}): SQLite {w:?}, DuckDB {g:?}\n    {lite}\n    {quack}"
        );
    }
    for d in &differing {
        eprintln!("JSON PAIR DIFFERS: {d}");
    }
    assert!(
        differing.is_empty(),
        "{} of {} JSON pairs give a different answer on DuckDB (listed above)",
        differing.len(),
        JSON_PAIRS.len()
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// #680: an INTEGER column against arithmetic over a REAL column is a REAL comparison. SQLite compares an
/// integer beyond 2^53 with it exactly, DuckDB as DOUBLE, so the statement stays on SQLite.
#[test]
fn an_integer_against_arithmetic_on_a_real_column_answers_as_sqlite_does() {
    let dir = scratch("arith680");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL);
         INSERT INTO e (i, j, r) VALUES (9007199254740993, 0, 9007199254740992.0);
         CREATE TABLE t1 (w REAL);
         CREATE TABLE t2 (w INTEGER);
         INSERT INTO t1 VALUES (1.5e20);
         INSERT INTO t2 VALUES (7);",
    )
    .unwrap();
    let mut t = Tally::default();
    for sql in [
        "SELECT i FROM e WHERE i = j + r",
        "SELECT i FROM e WHERE j + r = i",
        "SELECT i FROM e WHERE i > j * r",
        "SELECT i FROM e WHERE i = (j + r)",
        "SELECT i FROM e WHERE i = j - r AND id > 0",
        // a column that is REAL in one table and INTEGER in another is still maybe REAL
        "SELECT i FROM e WHERE r IN (9007199254740993, 5)",
        "SELECT w || 'x' FROM t1",
        "SELECT w || 'x' FROM t2",
    ] {
        diff(&db, sql, &[], &mut t);
        let routed = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        if sql.contains("i = j + r") || sql.contains("j + r = i") || sql.contains("w ||") {
            assert_eq!(routed.engine, Engine::Sqlite, "{sql} must stay on SQLite");
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// #690: a computed INTEGER operand against a REAL column is the same comparison as a bare INTEGER column
/// (#680): SQLite compares an integer beyond 2^53 with a REAL exactly, DuckDB as DOUBLE.
#[test]
fn a_computed_integer_against_a_real_column_answers_as_sqlite_does() {
    let dir = scratch("int690");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL);
         INSERT INTO e (i, j, r) VALUES (9007199254740993, 0, 9007199254740992.0), (5, 1, 5.0), (-9007199254740993, 2, -9007199254740992.0);",
    )
    .unwrap();
    let mut t = Tally::default();
    let must_stay = [
        "SELECT id FROM e WHERE i + 0 = r ORDER BY 1",
        "SELECT id FROM e WHERE r = i * 1 ORDER BY 1",
        "SELECT id FROM e WHERE (i - 0) <= r ORDER BY 1",
        "SELECT id FROM e WHERE i + j > r ORDER BY 1",
        "SELECT id FROM e WHERE -i < -r ORDER BY 1",
        "SELECT id FROM e WHERE i * 1 BETWEEN r AND r ORDER BY 1",
        "SELECT id FROM e WHERE r BETWEEN i + 0 AND i + 0 ORDER BY 1",
        "SELECT id FROM e WHERE (i + 0) IN (9007199254740992.0, 5.0) ORDER BY 1",
        "SELECT id FROM e WHERE i + 0 = (SELECT max(r) FROM e) ORDER BY 1",
    ];
    for sql in must_stay {
        diff(&db, sql, &[], &mut t);
        let r = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(r.engine, Engine::Sqlite, "{sql} must stay on SQLite");
    }
    // integers only, and a REAL only beside a REAL, stay on the copy
    for sql in [
        "SELECT id FROM e WHERE i + 0 = j ORDER BY 1",
        "SELECT id FROM e WHERE i * 1 BETWEEN j AND j + 9 ORDER BY 1",
        "SELECT id FROM e WHERE r + 1 > r ORDER BY 1",
    ] {
        let before = t.routed;
        diff(&db, sql, &[], &mut t);
        assert_eq!(t.routed, before + 1, "{sql} must reach the copy");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// The statements that the random-query soak found on 03976c74 (nine times in 20 minutes): a unary minus on an
/// INTEGER column beside a REAL one, beyond 2^53 (#690).
#[test]
fn a_negated_integer_against_a_real_column_answers_as_sqlite_does() {
    let dir = scratch("neg690");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
         INSERT INTO e (id, i, j, r, s, t, d) VALUES (113, -9007199254740993, -1, 9007199254740992.0, 7.375, 'a%', '2026-03-10');
         INSERT INTO e (id, i, j, r, s, t, d) VALUES (114, 0, -9007199254740993, 9007199254740992.0, 1.5, 'b', '2026-03-11');",
    )
    .unwrap();
    let mut t = Tally::default();
    for sql in [
        "SELECT count(*), count(r), count(r) FROM e WHERE -i != r",
        // soak kit c, the other shape: a sum, not a sign
        "SELECT count(*), avg(r), sum(r) FROM e WHERE (i IS NULL OR r >= (0 + i))",
        "SELECT count(*) FROM e WHERE r >= i + 0 AND r <= j * 1",
        "SELECT count(*) FROM e WHERE r BETWEEN -i AND 0 + i",
        "SELECT count(*) FROM e WHERE -i IN (9007199254740992.0)",
        "SELECT count(*) FROM e WHERE r < i - j",
        "SELECT count(*), min(s), max(r) FROM e WHERE NOT (-i <> r)",
        "SELECT count(*) FROM e WHERE -i <= r",
        "SELECT i, max(t), count(*) FROM e WHERE -i = r GROUP BY i ORDER BY 1, 2, 3",
        "SELECT t, id FROM e WHERE r = -i ORDER BY 1 ASC, 2",
        "SELECT DISTINCT t FROM e WHERE NOT (r >= -i) ORDER BY 1",
        "SELECT s, id FROM e WHERE r < -j ORDER BY 1 ASC, 2",
        "SELECT id FROM e WHERE r = abs(i) ORDER BY 1",
        "SELECT id FROM e WHERE r = coalesce(i, 0) ORDER BY 1",
        "SELECT id FROM e WHERE r = CASE WHEN id > 0 THEN i ELSE 0 END ORDER BY 1",
        "SELECT id FROM e WHERE r = (SELECT min(i) FROM e) ORDER BY 1",
        "SELECT id FROM e WHERE r = (SELECT -i FROM e WHERE id = 113) ORDER BY 1",
        "WITH c AS (SELECT -i AS x FROM e) SELECT count(*) FROM e, c WHERE r = c.x",
        "SELECT count(*) FROM e, (SELECT i + 0 AS x FROM e) q WHERE e.r = q.x",
    ] {
        diff(&db, sql, &[], &mut t);
        if let Ok(r) = db.query_on(sql, &[], Engine::DuckDb) {
            assert_eq!(r.engine, Engine::Sqlite, "{sql} must stay on SQLite");
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

// ---------------------------------------------------------------------------------------------
// the soak run: hours of the seeded fuzz, for the slow tier and the study kit (#651)
// ---------------------------------------------------------------------------------------------

static SHRINK_RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The statement with its numbers masked: what counts as one distinct mismatch.
fn shape(sql: &str) -> String {
    let mut out = String::new();
    let mut digits = false;
    for c in sql.chars() {
        if c.is_ascii_digit() {
            if !digits {
                out.push('#');
            }
            digits = true;
        } else {
            digits = false;
            out.push(c);
        }
    }
    out
}

fn sql_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i) => i.to_string(),
        Value::Real(x) => format!("{x:?}"),
        Value::Text(t) => format!("'{}'", t.replace('\'', "''")),
        other => format!("'{}'", format!("{other:?}").replace('\'', "''")),
    }
}

const E_COLUMNS: &str = "id, i, j, r, s, t, d";

/// A fresh database holding exactly these rows of `e`.
fn database_with(rows: &[Vec<Value>]) -> (Database, PathBuf) {
    let n = SHRINK_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = scratch(&format!("shrink{n}"));
    let db = Database::open(dir.join("s.db")).unwrap();
    db.execute_batch(FUZZ_SCHEMA).unwrap();
    for r in rows {
        db.execute(
            &format!("INSERT INTO e ({E_COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)"),
            r,
        )
        .unwrap();
    }
    (db, dir)
}

/// The fewest rows (removing chunks that halve down to single rows) that still make `sql` differ on a
/// fresh copy. `None` when the mismatch does not reproduce on a fresh copy (it needed the history of the
/// run: writes and catch-ups in between).
fn shrink(rows: Vec<Vec<Value>>, differs: &dyn Fn(&Database) -> bool) -> Option<Vec<Vec<Value>>> {
    let still = |rs: &[Vec<Value>]| {
        let (db, dir) = database_with(rs);
        let bad = differs(&db);
        let _ = std::fs::remove_dir_all(dir);
        bad
    };
    if !still(&rows) {
        return None;
    }
    let mut cur = rows;
    let mut n = (cur.len() / 2).max(1);
    loop {
        let mut changed = false;
        let mut i = 0;
        while i < cur.len() {
            let mut t = cur.clone();
            t.drain(i..(i + n).min(cur.len()));
            if still(&t) {
                cur = t;
                changed = true;
            } else {
                i += n;
            }
        }
        if n == 1 && !changed {
            return Some(cur);
        }
        if n > 1 {
            n /= 2;
        }
    }
}

#[derive(Default)]
struct Soak {
    cases: usize,
    batches: usize,
    mismatches: usize,
    routed: usize,
    kept: usize,
    distinct: std::collections::BTreeSet<String>,
}

/// One seed: a database, its statements, and at the first mismatch that no named rule explains, a shrunk
/// finding appended to `findings`; the batch then stops.
fn soak_batch(seed: u64, statements: u64, findings: &std::path::Path, st: &mut Soak) {
    use std::io::Write;
    let dir = scratch(&format!("soak{seed}"));
    let db = Database::open(dir.join("f.db")).unwrap();
    db.execute_batch(FUZZ_SCHEMA).unwrap();
    let mut g = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    fuzz_data(&db, &mut g, 40);
    st.batches += 1;
    for n in 0..statements {
        if n % 50 == 49 {
            fuzz_data(&db, &mut g, 3);
            db.execute(
                "UPDATE e SET i = ?1 WHERE id % 7 = ?2",
                &[int(*g.pick(&INT_EDGES)), int(g.next(7) as i64)],
            )
            .unwrap();
        }
        let (sql, params) = statement(&mut g);
        st.cases += 1;
        let why = match check(&db, &sql, &params) {
            Outcome::Mismatch(why) => why,
            Outcome::Routed => {
                st.routed += 1;
                continue;
            }
            Outcome::Kept => {
                st.kept += 1;
                continue;
            }
            Outcome::Refused => continue,
        };
        st.mismatches += 1;
        let all = db
            .query_on(
                &format!("SELECT {E_COLUMNS} FROM e ORDER BY id"),
                &[],
                Engine::Sqlite,
            )
            .unwrap()
            .rows
            .to_values();
        let total = all.len();
        let kept = shrink(all.clone(), &|db| {
            matches!(check(db, &sql, &params), Outcome::Mismatch(_))
        });
        let new = st.distinct.insert(shape(&sql));
        let rows = kept.as_ref().unwrap_or(&all);
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(findings)
            .unwrap();
        writeln!(
            f,
            "=== seed {seed} statement {n}: {} ===\n{why}\nrows: {} of {total}{}\n{}\nINSERT INTO e ({E_COLUMNS}) VALUES\n  {};\n",
            if new { "NEW SHAPE" } else { "repeat of a shape" },
            rows.len(),
            if kept.is_some() {
                " (shrunk, reproduced on a fresh copy)"
            } else {
                " (not reproduced on a fresh copy: needs the run's history; all rows kept)"
            },
            FUZZ_SCHEMA.trim(),
            rows.iter()
                .map(|r| format!(
                    "({})",
                    r.iter().map(sql_literal).collect::<Vec<_>>().join(", ")
                ))
                .collect::<Vec<_>>()
                .join(",\n  ")
        )
        .unwrap();
        if new {
            println!("SHAPE {}", shape(&sql));
        }
        println!(
            "MISMATCH seed={seed} statement={n} {} rows={}",
            if new { "new-shape" } else { "repeat" },
            rows.len()
        );
        break;
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// Seeds `HUMEMDB_SOAK_FIRST_SEED`, +1, ... for `HUMEMDB_SOAK_SECONDS` (default 60), each a batch of
/// `HUMEMDB_SOAK_STATEMENTS` (default 2000). Prints `BATCH seed=N` for every batch and one `FINAL` line.
/// A batch stops at its first mismatch (shrunk into `HUMEMDB_SOAK_FINDINGS`) and the run goes on with the
/// next seed. Run with `--ignored`.
#[test]
#[ignore = "a soak run: HUMEMDB_SOAK_SECONDS, HUMEMDB_SOAK_FIRST_SEED, HUMEMDB_SOAK_STATEMENTS, HUMEMDB_SOAK_FINDINGS"]
fn soak() {
    let seconds = env_num("HUMEMDB_SOAK_SECONDS", 60);
    let first = env_num("HUMEMDB_SOAK_FIRST_SEED", 1);
    let statements = env_num("HUMEMDB_SOAK_STATEMENTS", 2000);
    assert!(statements > 0, "no statements: the run would prove nothing");
    let findings = std::env::var("HUMEMDB_SOAK_FINDINGS")
        .map(PathBuf::from)
        .unwrap_or_else(|_| scratch("findings").join("findings.txt"));
    let start = std::time::Instant::now();
    let mut st = Soak::default();
    let mut seed = first;
    while start.elapsed().as_secs() < seconds {
        println!("BATCH seed={seed}");
        soak_batch(seed, statements, &findings, &mut st);
        seed += 1;
    }
    println!(
        "FINAL cases={} routed={} batches={} seeds={first}..{seed} mismatches={} distinct_mismatches={} seconds={}",
        st.cases,
        st.routed,
        st.batches,
        st.mismatches,
        st.distinct.len(),
        start.elapsed().as_secs()
    );
    // a run that never reached the copy proves nothing (the short fuzz has the same guard)
    assert!(
        st.routed > 0 && st.routed * 20 >= st.routed + st.kept,
        "the soak reached the copy {} times of {}: it tested nothing",
        st.routed,
        st.routed + st.kept
    );
}

#[test]
fn the_shrinker_keeps_only_the_rows_that_matter() {
    // `sum(r)` of 1e300, 1, -1e300 is 1.0 in SQLite and 0.0 on the copy (#678); the other rows do not matter
    let real = |x: f64| Value::Real(x);
    let row = |id: i64, r: f64| {
        vec![
            int(id),
            int(id),
            int(0),
            real(r),
            real(0.5),
            Value::Null,
            Value::Null,
        ]
    };
    let mut rows: Vec<Vec<Value>> = (1..=9).map(|k| row(k, 0.0)).collect();
    rows[1] = row(2, 1e300);
    rows[4] = row(5, 1.0);
    rows[7] = row(8, -1e300);
    // the plain DuckDB `sum`, as hand-written SQL, against SQLite's (the router asks for `fsum`, #678)
    let sql = "SELECT sum(r) FROM e";
    let kept = shrink(rows, &|db| {
        let want = db.query_on(sql, &[], Engine::Sqlite).unwrap().rows;
        let got = db.analytical_internal(sql, &[]).unwrap();
        cells(sql, want.to_values(), got.to_values()).is_some()
    })
    .expect("the mismatch reproduces");
    let ids: Vec<&Value> = kept.iter().map(|r| &r[0]).collect();
    assert_eq!(ids, [&int(2), &int(5), &int(8)]);
}

/// A REAL written as text through `||`: SQLite prints `2.0e+300`, DuckDB `2e+300` (and other digits
/// differ too), so an operand of `||` that may be a REAL keeps the statement on SQLite, whatever its
/// shape: a bracketed expression, either side, nested, with a sign, a call, an alias, a subquery. The
/// first six statements are the mismatches that the soak found on a long run.
#[test]
fn a_real_expression_beside_the_concatenation_answers_as_sqlite_does() {
    let dir = scratch("concat");
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch(FUZZ_SCHEMA).unwrap();
    for (i, j, r, s, t) in [
        (1, 2, 1e300, 0.5, "Abc"),
        (-3, 7, 0.1, -12.25, "x"),
        (4, 0, 5e15, 3.0, "Abc"),
        (0, 5, -1e300, 1.0 / 8.0, "y"),
        (9, -2, 1e-300, 100.0, "Abc"),
        (6, 3, 3.0, -0.0, "z"),
    ] {
        db.execute(
            "INSERT INTO e (i, j, r, s, t, d) VALUES (?1, ?2, ?3, ?4, ?5, '2026-01-01')",
            &[
                int(i),
                int(j),
                Value::Real(r),
                Value::Real(s),
                Value::from(t),
            ],
        )
        .unwrap();
    }
    let int_only = [
        "SELECT (i || j), id FROM e ORDER BY 1, 2",
        "SELECT ((i + j) || (j || id)), NULL FROM e ORDER BY 1, 2",
        "SELECT (i * 2) || '-' FROM e ORDER BY 1",
        "SELECT t || '-' || id FROM e ORDER BY 1",
        "SELECT 'a' || main.e.id FROM main.e ORDER BY 1",
    ];
    let count_alone = "SELECT 'n' || (SELECT count(*) FROM e)";
    let must_stay = [
        (
            "SELECT ((j * r) || id), '1e3' FROM e WHERE r <= 4 ORDER BY 1, 2",
            vec![],
        ),
        (
            "SELECT ((i - s) || 0), 5 FROM e WHERE (i || j) IS NULL OR id > 0 ORDER BY 1, 2",
            vec![],
        ),
        (
            "SELECT (j || (s * ?)), id FROM e WHERE t IS NOT NULL ORDER BY 1, 2",
            vec![int(-1)],
        ),
        (
            "SELECT (t || (r + s)), NULL FROM e WHERE t <> ? ORDER BY 1, 2",
            vec![Value::from("Abc")],
        ),
        (
            "SELECT ((i + s) || (j || id)), NULL FROM e WHERE r IS NOT NULL ORDER BY 1, 2",
            vec![],
        ),
        (
            "SELECT ((r - i) || 1), j FROM e WHERE j > ? ORDER BY 1, 2",
            vec![int(0)],
        ),
        // the same hole in other shapes: both sides, nested brackets, a sign, a call, an alias, a subquery
        ("SELECT 'a' || (r) FROM e ORDER BY 1", vec![]),
        ("SELECT (((r))) || 'a' FROM e ORDER BY 1", vec![]),
        ("SELECT 'a' || -(r * 2) FROM e ORDER BY 1", vec![]),
        ("SELECT 'a' || -r FROM e ORDER BY 1", vec![]),
        // the seventh statement of the soak: a sign before a REAL column, no brackets
        (
            "SELECT (id || -r), 5 FROM e WHERE i IS NULL OR id > 0 ORDER BY 1, 2",
            vec![],
        ),
        ("SELECT (id || - -r), 5 FROM e ORDER BY 1, 2", vec![]),
        (
            "SELECT (j + 0) || sum(r) FROM e GROUP BY j ORDER BY 1",
            vec![],
        ),
        ("SELECT 'a' || max(r) FROM e", vec![]),
        ("SELECT 'a' || avg(i) FROM e", vec![]),
        ("SELECT r + 0 AS x FROM e ORDER BY x || 'a', id", vec![]),
        ("SELECT r + 0 x FROM e ORDER BY x || 'a'", vec![]),
        (
            "SELECT 'a' || (SELECT max(r) FROM e) FROM e ORDER BY 1",
            vec![],
        ),
        // review: a subquery whose result is more than one `count`, and a derived table column
        ("SELECT 'a' || (SELECT count(*) + max(r) FROM e)", vec![]),
        (
            "SELECT q.x || 'a' FROM (SELECT r AS x FROM e) q ORDER BY 1",
            vec![],
        ),
        // review round 2: a schema-qualified name, and a derived table column named after an aggregate
        ("SELECT 'a' || main.e.r FROM main.e ORDER BY 1", vec![]),
        ("SELECT main.e.r || 'a' FROM main.e ORDER BY 1", vec![]),
        (
            "SELECT q.\"max(r)\" || 'a' FROM (SELECT max(r) FROM e) q",
            vec![],
        ),
        (
            "SELECT id FROM e WHERE (r * 1) || 'a' = '1e+300a' ORDER BY 1",
            vec![],
        ),
    ];
    let mut t = Tally::default();
    for sql in int_only {
        diff(&db, sql, &[], &mut t);
    }
    let before = t.routed;
    diff(&db, count_alone, &[], &mut t);
    assert_eq!(t.routed, before + 1, "{count_alone} must reach the copy");
    assert!(
        t.routed > 0,
        "a `||` over integers must still reach the copy: {} routed",
        t.routed
    );
    for (sql, params) in must_stay {
        diff(&db, sql, &params, &mut t);
        let r = db
            .query_on(sql, &params, Engine::DuckDb)
            .unwrap_or_else(|e| panic!("{sql} must answer on SQLite: {e}"));
        assert_eq!(r.engine, Engine::Sqlite, "{sql} must stay on SQLite");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// Text against a number that is signed, computed or a function result: SQLite compares by what is
/// stored (text is above any number), DuckDB casts the text, so `('' || j) != -i` differs on rows where
/// `j = -i`. Found by the soak (seed 310601). Every operand is classed as a number, as text or as unsure;
/// a comparison, `IN` and `BETWEEN` are routed only when all operands are numbers or all are text.
#[test]
fn text_against_a_signed_or_computed_number_answers_as_sqlite_does() {
    let dir = scratch("textnum");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(FUZZ_SCHEMA).unwrap();
    for (i, j, t) in [
        (-5, 5, "5"),
        (5, -5, " 5"),
        (0, 0, "Abc"),
        (3, 4, ""),
        (-7, 7, "-7"),
        (2, 2, "x"),
    ] {
        db.execute(
            "INSERT INTO e (i, j, r, s, t, d) VALUES (?1, ?2, 1.5, 2.5, ?3, '2026-01-01')",
            &[int(i), int(j), Value::from(t)],
        )
        .unwrap();
    }
    let must_stay = [
        (
            "SELECT j, count(s), count(*) FROM e WHERE ('' || j) != -i GROUP BY j ORDER BY 1, 2, 3",
            vec![],
        ),
        ("SELECT id FROM e WHERE ('' || j) = -i ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE t = -i ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE -i = t ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE t = +j ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE t = (i + j) ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE t = i * 2 ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE t = abs(i) ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE t = length(t) ORDER BY 1", vec![]),
        (
            "SELECT id FROM e WHERE (t || 'a') = length(t) ORDER BY 1",
            vec![],
        ),
        (
            "SELECT id FROM e WHERE t = (SELECT max(i) FROM e) ORDER BY 1",
            vec![],
        ),
        ("SELECT id FROM e WHERE ('' || j) < - -i ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE t IN (-i, 5) ORDER BY 1", vec![]),
        (
            "SELECT id FROM e WHERE ('' || j) IN (5, -5) ORDER BY 1",
            vec![],
        ),
        (
            "SELECT id FROM e WHERE ('' || j) BETWEEN -i AND 9 ORDER BY 1",
            vec![],
        ),
        (
            "SELECT id FROM e WHERE -i BETWEEN t AND 'zz' ORDER BY 1",
            vec![],
        ),
        ("SELECT id FROM e WHERE t = ? ORDER BY 1", vec![int(5)]),
        // review: brackets and qualifiers around an INTEGER against a REAL, and a subquery that is not a number
        ("SELECT id FROM e WHERE (i) = r ORDER BY 1", vec![]),
        (
            "SELECT id FROM e WHERE e.i BETWEEN r AND r ORDER BY 1",
            vec![],
        ),
        ("SELECT id FROM e WHERE main.e.i = (r) ORDER BY 1", vec![]),
        (
            "SELECT id FROM e WHERE (SELECT count(*) || 'a' FROM e) = '6a' ORDER BY 1",
            vec![],
        ),
        ("SELECT id FROM e WHERE rowid = '5' ORDER BY 1", vec![]),
        (
            "SELECT id FROM e WHERE (SELECT count(*) FROM e UNION ALL SELECT 'x') = 6 ORDER BY 1",
            vec![],
        ),
        (
            "SELECT id FROM e WHERE i = ? ORDER BY 1",
            vec![Value::from("5")],
        ),
        (
            "SELECT j, count(*) FROM e GROUP BY j HAVING ('' || j) != -j ORDER BY 1",
            vec![],
        ),
        (
            "SELECT a.id, b.id FROM e a JOIN e b ON ('' || a.j) = -b.i ORDER BY 1, 2",
            vec![],
        ),
    ];
    let must_route = [
        ("SELECT id FROM e WHERE t = 'x' ORDER BY 1", vec![]),
        (
            "SELECT id FROM e WHERE t = ? ORDER BY 1",
            vec![Value::from("5")],
        ),
        ("SELECT id FROM e WHERE ('' || j) != '5' ORDER BY 1", vec![]),
        (
            "SELECT id FROM e WHERE t IN ('x', 'Abc') ORDER BY 1",
            vec![],
        ),
        (
            "SELECT id FROM e WHERE t BETWEEN 'a' AND 'z' ORDER BY 1",
            vec![],
        ),
        ("SELECT id FROM e WHERE t >= 'a' ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE i = -j ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE i < j + 1 ORDER BY 1", vec![]),
        ("SELECT id FROM e WHERE i = ? ORDER BY 1", vec![int(5)]),
        ("SELECT id FROM e WHERE i IN (1, -5) ORDER BY 1", vec![]),
        (
            "SELECT id FROM e WHERE i BETWEEN -5 AND j ORDER BY 1",
            vec![],
        ),
        (
            "SELECT j, count(*) FROM e GROUP BY j HAVING count(*) > 0 ORDER BY 1",
            vec![],
        ),
    ];
    let mut t = Tally::default();
    for (sql, params) in must_stay {
        diff(&db, sql, &params, &mut t);
        let r = db
            .query_on(sql, &params, Engine::DuckDb)
            .unwrap_or_else(|e| panic!("{sql} must answer on SQLite: {e}"));
        assert_eq!(r.engine, Engine::Sqlite, "{sql} must stay on SQLite");
    }
    for (sql, params) in must_route {
        let before = t.routed;
        diff(&db, sql, &params, &mut t);
        assert_eq!(t.routed, before + 1, "{sql} must reach the copy");
    }
    let _ = std::fs::remove_dir_all(dir);
}
