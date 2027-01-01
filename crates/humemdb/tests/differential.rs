//! Differential tests of the routed read (#651): every statement that the router sends to DuckDB is
//! also run on SQLite, and the answers must be the same, cell by cell: the same type and the same
//! value (a REAL by its bits, the sign of a zero aside: SQLite does not keep `-0.0`), and for a statement SQLite refuses, no answer from the copy. There is no
//! tolerance: a REAL is compared by its bits (`sum` and `avg` of a REAL go to the exact aggregates of `exact_sum.rs`, which return SQLite's bits or raise, #678). A statement that stays on SQLite is trivially the same, so each part counts how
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
//!
//! The generator has two arms. `differential/grammar.rs` writes reads by grammar over random schemas whose names
//! collide, and shrinks what differs; `statement` below writes forms around type edges over fixed tables. The soak
//! (`soak`, ignored) runs both.
#![cfg(feature = "analytics")]

#[path = "differential/grammar.rs"]
mod grammar;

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
// `sum` and `avg` of a column named after its source
// ---------------------------------------------------------------------------------------------

#[test]
fn a_sum_or_avg_of_a_column_of_a_join_answers_as_sqlite_does() {
    let dir = scratch("qualified");
    let db = Database::open(dir.join("q.db")).unwrap();
    // `u.v` has the name of `m.v` and another type; group 4 has no row in `m`, group 5 only NULLs
    db.execute_batch(
        "CREATE TABLE g (id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE m (g INTEGER, v REAL, n INTEGER);
         CREATE TABLE u (id INTEGER, v TEXT);
         INSERT INTO g VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e'), (6, 'f'), (7, 'g');
         INSERT INTO m VALUES (1, 0.1, 1), (1, 0.2, 2), (1, 0.3, NULL), (2, 1e300, 9223372036854775807),
             (2, 1.0, 1), (2, -1e300, -9223372036854775808), (3, 9e999, 5), (3, -9e999, 6), (5, NULL, NULL),
             (6, -0.0, 0), (7, 9e999, 9007199254740993), (NULL, 5.0, 5);
         INSERT INTO u VALUES (1, '05'), (2, 'abc'), (3, NULL);",
    )
    .unwrap();
    let mut t = Tally::default();
    for f in ["sum", "avg"] {
        for col in ["m.v", "m.n"] {
            for join in ["JOIN", "LEFT JOIN"] {
                for only in ["", " WHERE g.id = 1", " WHERE g.id > 3", " WHERE g.id > 9"] {
                    let from = format!("FROM g {join} m ON m.g = g.id{only}");
                    diff(&db, &format!("SELECT {f}({col}) {from}"), &[], &mut t);
                    diff(
                        &db,
                        &format!(
                            "SELECT g.name, count(*), {f}({col}) {from} GROUP BY g.name ORDER BY 2 DESC, 1"
                        ),
                        &[],
                        &mut t,
                    );
                }
            }
        }
        // the type is that of the named source: text is not summed
        let sql = format!("SELECT {f}(u.v) FROM m JOIN u ON u.id = m.g");
        assert!(matches!(check(&db, &sql, &[]), Outcome::Kept), "{sql}");
    }
    assert!(t.routed >= 30, "routed {}, kept {}", t.routed, t.kept);
    let _ = std::fs::remove_dir_all(dir);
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

const INT_EDGES: [i64; 15] = [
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
    // an integer that a DOUBLE of 1e16 rounds to (#627 review)
    10_000_000_000_000_001,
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
// the Boolean words (#823): SQLite reads the leading number of a text used as a condition (`'true'` is 0), DuckDB casts it
const TEXT_EDGES: [&str; 20] = [
    "", "05", "5", " 5", "abc", "5.0", "1e3", "Abc", "é", "É", "a%", "-0", "true", "false", "t",
    "f", "y", "no", "0", "1",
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

// `k` and `bare` hold BLOB columns, and the table `tag` has the name of the column `k.tag` (#857)
const FUZZ_SCHEMA: &str = "
    CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
    CREATE TABLE k (id INTEGER PRIMARY KEY, tag TEXT, data BLOB, other BLOB);
    CREATE TABLE tag (v TEXT);
    CREATE TABLE bare (raw BLOB);
    CREATE TABLE f (id INTEGER PRIMARY KEY, i TEXT, j REAL, r INTEGER, s INTEGER, t REAL, b INTEGER);
    INSERT INTO k (tag, data, other) VALUES ('a', x'61', x'62'), ('zz', x'ff', x'ff'),
        ('15', x'00', x''), (NULL, NULL, x'5c'), ('5', x'c3a9', NULL);
    INSERT INTO tag VALUES ('a'), ('5'), (NULL);
    INSERT INTO bare VALUES (x'61');
    CREATE TABLE days (id INTEGER PRIMARY KEY, d TEXT, v REAL);
    INSERT INTO days (d, v) VALUES ('1995-03-15', 0.1), ('1996-02-29', 0.2), ('1996-12-31', 2.5), ('2000-01-01 23:59', -1.5),
        ('1998-09-02T00:00:00', 7.25), (NULL, 1.0), ('1995-04-30', NULL), ('1995-07-04', 3.0);
";

/// `IN` with a table name that is also a column, and BLOB values in and outside expressions.
fn table_names_and_blobs(g: &mut Lcg, p: &mut Vec<Value>) -> String {
    let not = if g.next(2) == 0 { "NOT " } else { "" };
    let x = *g.pick(&["tag", "'a'", "'zz'", "id"]);
    let blob = |g: &mut Lcg, p: &mut Vec<Value>| {
        let bytes: [&[u8]; 4] = [b"a", b"\xff", b"\0", b""];
        p.push(Value::Blob(g.pick(&bytes).to_vec()));
        "?"
    };
    let operand = |g: &mut Lcg, p: &mut Vec<Value>| match g.next(6) {
        0 => "data",
        1 => "other",
        2 => "tag",
        3 => "id",
        4 => "'x'",
        _ => blob(g, p),
    };
    match g.next(7) {
        0 => format!("SELECT id, {x} {not}IN tag FROM k ORDER BY id"),
        1 => format!("SELECT count(*) FROM k WHERE {x} {not}IN tag"),
        2 => {
            let (a, b) = (operand(g, p), operand(g, p));
            format!("SELECT id, {a} || {b} FROM k ORDER BY id")
        }
        3 => "SELECT c || 'x' FROM (SELECT data AS c, id FROM k) q ORDER BY id".to_string(),
        4 => "SELECT id, (SELECT * FROM bare) || tag FROM k ORDER BY id".to_string(),
        5 => {
            let cmp = *g.pick(&["=", "<>", "<", "IS"]);
            format!("SELECT id FROM k WHERE data {cmp} other ORDER BY id")
        }
        _ => "SELECT id, data, other FROM k ORDER BY id".to_string(),
    }
}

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
        // `f` has the names of `e` with other types (#857)
        let params = [tt_of(g), rr(g), ii(g), ii(g), rr(g), ii(g)];
        db.execute(
            "INSERT INTO f (i, j, r, s, t, b) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            &params,
        )
        .unwrap();
    }
}

fn tt_of(g: &mut Lcg) -> Value {
    match g.next(6) {
        0 => Value::Null,
        _ => Value::from(*g.pick(&TEXT_EDGES)),
    }
}

/// The classes of statements that only types allow (#857), one of each shape with random columns.
fn typed_shape(g: &mut Lcg) -> String {
    let class = g.next(TYPED_CLASSES.len() as u64);
    let (_, shapes) = TYPED_CLASSES[class];
    let shape = g_pick(g, shapes);
    fill_shape(g, shape)
}

fn g_pick<'a>(g: &mut Lcg, shapes: &[&'a str]) -> &'a str {
    shapes[g.next(shapes.len() as u64)]
}

/// `{n}` a numeric column or expression of `e`, `{c}` any column of `e`, `{k}` a number, `{o}` a comparison,
/// `{g}` an aggregate of one column.
fn fill_shape(g: &mut Lcg, shape: &str) -> String {
    let mut out = shape.to_string();
    while let Some(at) = out.find('{') {
        let word = match &out[at + 1..at + 2] {
            "n" => (*g.pick(&[
                "i", "j", "r", "s", "id", "i * j", "i + j", "i - 1", "r * s", "r - r", "r * 0",
                "-i", "i / 2", "j + r",
            ]))
            .to_string(),
            "c" => (*g.pick(&["i", "j", "r", "s", "t", "id"])).to_string(),
            "k" => (*g.pick(&[
                "0",
                "1",
                "-3",
                "2.5",
                "9007199254740993",
                "'05'",
                "'a'",
                "5",
            ]))
            .to_string(),
            "o" => (*g.pick(&["=", "<>", "<", "<=", ">", ">="])).to_string(),
            _ => (*g.pick(&["min", "max", "count"])).to_string(),
        };
        out.replace_range(at..at + 3, &word);
    }
    out
}

/// Each class of statement that the types allow and the token rules refused.
const TYPED_CLASSES: [(&str, &[&str]); 19] = [
    (
        "tables of WITH",
        &[
            "WITH c AS (SELECT i, {n} AS x FROM e) SELECT i, count(*), max(x) FROM c GROUP BY i ORDER BY i",
            "WITH c AS (SELECT id, {c} AS x FROM e), d AS (SELECT id, x FROM c WHERE id {o} 7) SELECT c.id, d.x FROM c JOIN d ON d.id = c.id ORDER BY c.id",
            "WITH c(k, x) AS MATERIALIZED (SELECT i, sum(r) FROM e GROUP BY i) SELECT k, x, (SELECT max(x) FROM c) FROM c ORDER BY k",
            "WITH e AS (SELECT * FROM e WHERE id > {k}) SELECT count(*), min(i) FROM e",
            "WITH c AS (SELECT i FROM e) SELECT id FROM e WHERE {c} IN (SELECT i FROM c) ORDER BY id",
            "WITH f AS (SELECT i AS a FROM e), c AS NOT MATERIALIZED (WITH e AS (SELECT a FROM f) SELECT a FROM e) SELECT count(*), sum(a) FILTER (WHERE a > 0) IS NULL FROM c",
            "SELECT id, (WITH c AS (SELECT {c} AS x) SELECT x FROM c) FROM e ORDER BY id",
            "WITH c AS (SELECT {c} AS x, id FROM e) SELECT x, row_number() OVER (ORDER BY x, id) AS n FROM c ORDER BY n LIMIT 5",
        ],
    ),
    (
        "compound selects",
        &[
            "SELECT {c} FROM e UNION SELECT {c} FROM e ORDER BY 1",
            "SELECT i, r FROM e UNION SELECT j, s FROM e ORDER BY 1, 2",
            "SELECT r FROM e UNION ALL SELECT {n} FROM e ORDER BY 1",
            "SELECT i FROM e INTERSECT SELECT j FROM e UNION SELECT id FROM e EXCEPT SELECT {k} ORDER BY 1",
            "SELECT s FROM e UNION SELECT r FROM e INTERSECT SELECT r * s FROM e ORDER BY 1 DESC",
            "SELECT t FROM e EXCEPT SELECT t FROM f ORDER BY t NULLS LAST LIMIT 4",
            "SELECT i AS x, count(*) AS n FROM e GROUP BY i UNION ALL SELECT NULL, count(*) FROM e ORDER BY x, n",
            "SELECT count(*), max(x) FROM (SELECT {c} AS x FROM e UNION SELECT {c} FROM e WHERE id {o} 7)",
            "WITH c AS (SELECT {c} AS x FROM e) SELECT x FROM c UNION SELECT {k} ORDER BY 1",
            "SELECT id, {c} FROM e WHERE id {o} {k} UNION SELECT id, {c} FROM e ORDER BY 1, 2",
        ],
    ),
    (
        "sum and avg of a column of a subquery",
        &[
            "SELECT sum(x), avg(x), count(*) FROM (SELECT {n} AS x FROM e) q",
            "SELECT sum(r), avg(r) FROM (SELECT {n} AS r FROM e) q",
            "SELECT i, sum(x) FROM (SELECT i, {n} AS x FROM e) q GROUP BY i ORDER BY i",
            "SELECT sum(x) FROM (SELECT max({c}) AS x FROM e GROUP BY t) q",
            "SELECT avg(x) FROM (SELECT {n} AS x FROM e WHERE id {o} 7) q",
        ],
    ),
    (
        "a type known per table, not by name",
        &[
            "SELECT id, i || 'x' FROM f ORDER BY id",
            "SELECT id FROM f WHERE i {o} '05' ORDER BY id",
            "SELECT id FROM f WHERE s {o} {k} ORDER BY id",
            "SELECT e.id, f.id FROM e JOIN f ON e.i = f.r ORDER BY 1, 2",
            "SELECT e.id, f.id FROM e JOIN f ON e.t {o} f.i ORDER BY 1, 2",
            "SELECT count(*), max(f.b), min(f.i) FROM f",
            "SELECT id, b + 1, r || '' FROM f ORDER BY id",
            "SELECT * FROM f WHERE r {o} {k} ORDER BY id",
        ],
    ),
    (
        "an aggregate or a subquery in a comparison",
        &[
            "SELECT id FROM e WHERE {c} {o} (SELECT {g}({c}) FROM e) ORDER BY id",
            "SELECT id FROM e WHERE {c} {o} (SELECT {c} FROM f ORDER BY {c}, id LIMIT 1) ORDER BY id",
            "SELECT id FROM e WHERE {c} IN (SELECT {g}({c}) FROM e GROUP BY t) ORDER BY id",
            "SELECT id FROM e WHERE {c} NOT IN (SELECT {c} FROM f) ORDER BY id",
            "SELECT t, count(*) FROM e GROUP BY t HAVING {g}({c}) {o} {k} ORDER BY t",
            "SELECT sum(j) FROM e HAVING max(r) {o} 1000000.0",
            "SELECT i, sum(j) FROM e GROUP BY i HAVING min(r) {o} 2.5 ORDER BY i",
        ],
    ),
    (
        "a column of a subquery in a comparison",
        &[
            "SELECT id FROM (SELECT id, {n} AS c FROM e) q WHERE c {o} {k} ORDER BY id",
            "SELECT c FROM (SELECT {c} AS c FROM e) q WHERE c {o} {k} ORDER BY c",
            "SELECT m FROM (SELECT avg(i) AS m FROM e GROUP BY t) q WHERE m {o} 1.5 ORDER BY m",
            "SELECT c FROM (SELECT count(*) AS c, t FROM e GROUP BY t) q WHERE c {o} 1 ORDER BY c",
            "SELECT c FROM (SELECT {n} AS c FROM e) q WHERE c BETWEEN -10 AND 10 ORDER BY c",
        ],
    ),
    (
        "a result name that is also a column",
        &[
            "SELECT e.id AS id, count(*) FROM e GROUP BY e.id ORDER BY id",
            "SELECT f.r AS i, count(*) FROM f GROUP BY f.r ORDER BY i",
            "SELECT count(*) AS i FROM e WHERE j {o} (SELECT min(i) FROM e)",
            "SELECT (SELECT max({c}) AS i FROM e) AS q, i FROM e ORDER BY id",
            "SELECT max(x) AS i FROM (SELECT {n} AS x FROM e) q ORDER BY i",
            "SELECT id, (SELECT count(*) FROM f WHERE f.r = e.i) AS r FROM e ORDER BY id",
        ],
    ),
    (
        "integer division of typed values",
        &[
            "SELECT max(i) / 2, min(i) / -3, max(j) / 0 FROM e",
            "SELECT sum(i) / count(*) FROM e WHERE id {o} 20",
            "SELECT t, sum(j) / count(*) FROM e GROUP BY t ORDER BY t",
            "SELECT x / 3 FROM (SELECT i + j AS x FROM e) q ORDER BY 1",
            "SELECT id, i / (SELECT max(j) FROM e) FROM e ORDER BY id",
            "SELECT id, -i / j / 2, i / -1 FROM e ORDER BY id",
        ],
    ),
    (
        "a number as a condition",
        &[
            "SELECT id FROM e WHERE (SELECT {g}(i) FROM e) ORDER BY id",
            "SELECT id FROM e WHERE (SELECT max(j) FROM e) - {c} ORDER BY id",
            "SELECT t, count(*) FROM e GROUP BY t HAVING max(i) ORDER BY t",
            "SELECT id FROM (SELECT id, {n} AS c FROM e) q WHERE c ORDER BY id",
        ],
    ),
    (
        "written in a way the token rules did not read",
        &[
            "SELECT id FROM e WHERE i == {k} ORDER BY id",
            "SELECT `id`, [i] FROM e ORDER BY [id]",
            "SELECT id /* c ? */ FROM e -- c\n WHERE j {o} 1 ORDER BY id",
        ],
    ),
    (
        "a BLOB or DATE column of another table",
        &[
            "SELECT count(*) FROM (SELECT * FROM f) q",
            "SELECT count(*), max(b) FROM f WHERE b {o} 1",
            "SELECT id, raw FROM bare, f WHERE b {o} 1 ORDER BY id",
            "SELECT count(*) FROM (SELECT * FROM e WHERE i {o} 1) q, f WHERE f.id = 1",
        ],
    ),
    (
        "min and max of typed values",
        &[
            "SELECT max(x), min(x) FROM (SELECT {n} AS x FROM e) q",
            "SELECT max(c), min(c) FROM (SELECT {c} AS c FROM f) q",
            "SELECT count(DISTINCT x), max(DISTINCT x) FROM (SELECT {n} AS x FROM e) q",
        ],
    ),
    (
        "sum and avg of an expression",
        &[
            "SELECT sum(s * (1 - s)), sum(s * (1 - s) * (1 + s)), avg(s * s) FROM e",
            "SELECT sum({n} * (1 - {n})), avg({n} + {n}) FROM e",
            "SELECT t, sum({n}), avg(s - r) FROM e GROUP BY t ORDER BY t",
            "SELECT sum(i * j), sum(i + 1), avg(i * 2) FROM e WHERE id {o} 7",
            "SELECT sum(-{n}), avg(s * 0.1 + 0.2) FROM e",
            "SELECT t, count(*) FROM e GROUP BY t HAVING sum({n}) {o} {k} ORDER BY t",
            "SELECT sum(i / 2), sum(s * r) FROM e",
            "SELECT sum(f.r * e.s), avg(f.r - e.i) FROM e JOIN f ON f.id = e.id",
            "SELECT sum({n}) FROM e WHERE id > 1000000",
            "SELECT sum(x * (1 - x)) FROM (SELECT {n} AS x FROM e) q",
            "SELECT count(*), sum(s) FROM e WHERE r {o} 1 + 1 AND s BETWEEN 5 - 10 AND 1 + 10",
        ],
    ),
    (
        "division with a REAL",
        &[
            "SELECT id, r / s, s / r, r / r, r / 0.0, i / r, s / i, r / j FROM e ORDER BY id",
            "SELECT id, {n} / 7.0, {n} / {k}, 1.0 / {n} FROM e ORDER BY id",
            "SELECT id, (r / s) * 0 + 1, r / s - r / s, (s - s) / 0e5 FROM e ORDER BY id",
            "SELECT sum(s) / count(*), sum(s) / sum(i), avg(s) / 2.0, 100.0 * sum(s) / sum(s * s) FROM e",
            "SELECT t, sum(r) / 7.0, count(*) * 1.0 / count(s) FROM e GROUP BY t ORDER BY t",
            "SELECT id FROM e WHERE s / j {o} 0.5 ORDER BY id",
            "SELECT id, s / -0.0, s / (r - r), 9e999 / r FROM e ORDER BY id",
        ],
    ),
    (
        "round",
        &[
            "SELECT id, round(r), round(r, 1), round(r, 2), round(s * 1.005, 2), round(i), round(-s, 3) FROM e ORDER BY id",
            "SELECT id, round({n}), round({n} / 7.0, 2), round({n} * 1.1, 15), round({n} + 0.5, 40) FROM e ORDER BY id",
            "SELECT round(avg(s), 2), round(sum(s), 1), round(sum(i), 0), round(count(*) * 100.0 / 7, 3) FROM e",
            "SELECT t, round(avg(i), 4) AS a, round(max(r), 1) FROM e GROUP BY t ORDER BY a, t",
            "SELECT id FROM e WHERE round(s, 1) {o} round(r, {k}) ORDER BY id",
        ],
    ),
    (
        "CASE and coalesce",
        &[
            "SELECT id, CASE WHEN i {o} 1 THEN j ELSE i END, CASE i WHEN 1 THEN 'one' WHEN 5 THEN t END, coalesce(t, 'none') FROM e ORDER BY id",
            "SELECT id, coalesce(i, j, 0), ifnull(r, s), coalesce(r, 0.5), CASE WHEN r THEN 1 END FROM e ORDER BY id",
            "SELECT sum(CASE WHEN i {o} 1 THEN 1 ELSE 0 END), sum(CASE WHEN t = 'a' OR t = '5' THEN 1 ELSE 0 END) FROM e",
            "SELECT sum(CASE WHEN i {o} 1 THEN s ELSE 0 END), avg(CASE WHEN j > 0 THEN r ELSE 0 END), count(*) FROM e",
            "SELECT t, sum(CASE WHEN j {o} {k} THEN s * (1 - s) ELSE 0 END), sum(coalesce(r, 0)) FROM e GROUP BY t ORDER BY t",
            "SELECT i, sum(CASE WHEN r {o} 1.0 THEN r ELSE 0 END), sum(ifnull(s, 0)) FROM e GROUP BY i ORDER BY i",
            "SELECT sum(CASE WHEN id > 1000000 THEN s ELSE 0 END), sum(CASE WHEN id > 0 THEN NULL ELSE 0 END), avg(coalesce(s, 0)) FROM e",
            "SELECT 100.0 * sum(CASE t WHEN 'a' THEN s ELSE 0 END) / sum(s) FROM e",
            "SELECT CASE WHEN count(*) {o} 3 THEN 'many' ELSE 'few' END, CASE WHEN {n} THEN t END AS c FROM e GROUP BY c ORDER BY c",
            "SELECT id FROM e WHERE CASE WHEN i > 0 THEN t ELSE '' END {o} 'a' ORDER BY id",
            "SELECT sum(i) * CASE WHEN 1 THEN 2 ELSE 3 END FROM e",
        ],
    ),
    (
        "LIKE and substr",
        &[
            "SELECT id, t LIKE 'a%', t NOT LIKE '%B', t LIKE '_', t LIKE '%é%', t LIKE '0_' FROM e ORDER BY id",
            "SELECT count(*) FROM e WHERE t LIKE '%A%' OR t LIKE ''",
            "SELECT id, substr(t, 1), substr(t, 2, 1), substr(t, 9), substring(t, 1, 0) FROM e ORDER BY id",
            "SELECT substr(t, 1, 2) AS p, count(*) FROM e GROUP BY p ORDER BY p",
            "SELECT sum(CASE WHEN t LIKE '1%' THEN s ELSE 0 END), sum(CASE WHEN substr(t, 1, 1) = 'a' THEN 1 ELSE 0 END) FROM e",
            "SELECT id FROM e WHERE substr(t, 1, 1) IN ('a', '0', ' ') AND t LIKE '%' ORDER BY id",
        ],
    ),
    (
        "FILTER",
        &[
            "SELECT count(*) FILTER (WHERE i {o} 1), count({c}) FILTER (WHERE {n}), count(DISTINCT t) FILTER (WHERE j > 0) FROM e",
            "SELECT sum({n}) FILTER (WHERE i {o} 1), avg({n}) FILTER (WHERE t {o} 'a'), min({c}) FILTER (WHERE r IS NOT NULL), max({c}) FILTER (WHERE r > 0.5 OR s < 0) FROM e",
            "SELECT t, count(*) FILTER (WHERE j {o} {k}), sum(s) FILTER (WHERE id % 2 = 0 AND i > 0), sum(s) FILTER (WHERE id {o} 7) FROM e GROUP BY t ORDER BY t",
            "SELECT i, sum(j) FILTER (WHERE r {o} 1.0), avg(j) FILTER (WHERE s BETWEEN 0 AND 10) FROM e GROUP BY i ORDER BY i",
            "SELECT t FROM e GROUP BY t HAVING count(*) FILTER (WHERE i {o} 1) > 1 ORDER BY count(*) FILTER (WHERE j > 0), t",
            "SELECT sum(CASE WHEN i {o} 1 THEN 1 ELSE 0 END) FILTER (WHERE t LIKE '%a%'), sum(coalesce(r, 0.5)) FILTER (WHERE NOT (i {o} j)) FROM e",
            "SELECT count(*) FILTER (WHERE substr(t, 1, 1) = 'a'), sum(i) FILTER (WHERE 0), max(r) FILTER (WHERE NULL), avg(s) FILTER (WHERE j) FROM e",
            "SELECT sum(s) FILTER (WHERE i {o} 1) / count(*) FILTER (WHERE r IS NULL), round(avg(r) FILTER (WHERE id > {k}), 2) FROM e",
        ],
    ),
    (
        "CAST and strftime",
        &[
            "SELECT id, CAST(r AS INTEGER), CAST(i AS REAL), CAST(i AS TEXT), CAST({n} AS INTEGER) FROM e ORDER BY id",
            "SELECT id, strftime('%Y', d), strftime('%m', d), CAST(strftime('%d', d) AS INTEGER) FROM days ORDER BY id",
            "SELECT CAST(strftime('%Y', d) AS INTEGER) AS y, count(*), sum(v), sum(v * (1 - v)) FROM days GROUP BY y ORDER BY y",
            "SELECT CAST(sum(s) AS INTEGER), CAST(count(*) AS REAL) / 3, CAST(s * 2.5 AS INT) AS c FROM e GROUP BY c ORDER BY c",
            "SELECT id FROM days WHERE CAST(strftime('%m', d) AS INTEGER) {o} 4 ORDER BY id",
            "SELECT id FROM days WHERE strftime('%Y', d) {o} '1996' AND id <> {k} ORDER BY id",
            "SELECT strftime('%Y', t), CAST(t AS INTEGER) FROM e ORDER BY id",
            "SELECT strftime('%Y-%m', d) AS m, count(*), sum(v) FROM days GROUP BY m ORDER BY m",
            "SELECT id, strftime('%Y-%m-%d', d) FROM days WHERE strftime('%Y-%m', d) {o} '1996-04' ORDER BY id",
            "SELECT strftime('%Y-%m', t), strftime('%Y-%m-%d', t) FROM e ORDER BY id",
        ],
    ),
];

/// A statement with one to three window functions, and `FILTER`, over `e`, a join, or the groups of `e`.
/// The `ORDER BY` of a window ties often (`i`, `t`), now and then (`r`, `s`), or never (`id` among the terms).
fn window_shape(g: &mut Lcg) -> String {
    let grouped = g.next(5) == 0;
    let joined = !grouped && g.next(6) == 0;
    let column = |g: &mut Lcg| {
        let c = if grouped {
            *g.pick(&[
                "i", "count(*)", "sum(s)", "avg(r)", "min(t)", "max(j)", "sum(i)",
            ])
        } else {
            *g.pick(&[
                "e.i",
                "e.j",
                "e.r",
                "e.s",
                "e.t",
                "e.id",
                "e.i + e.j",
                "e.r * e.s",
                "e.i / 3",
            ])
        };
        c.to_string()
    };
    let spec = |g: &mut Lcg| {
        let mut spec = String::new();
        if g.next(3) > 0 {
            let p = if grouped {
                "i"
            } else {
                *g.pick(&["e.i", "e.t", "e.j", "e.r", "e.i > 1"])
            };
            spec = format!("PARTITION BY {p}");
        }
        if g.next(6) > 0 {
            let mut order = Vec::new();
            for _ in 0..1 + g.next(2) {
                let way = *g.pick(&["", " ASC", " DESC", " DESC NULLS FIRST", " NULLS LAST"]);
                order.push(format!("{}{way}", column(g)));
            }
            // a key that no two rows share
            if g.next(2) == 0 {
                order.push(
                    if grouped {
                        "i"
                    } else if joined {
                        "e.id, f.id"
                    } else {
                        "e.id"
                    }
                    .to_string(),
                );
            }
            spec = format!("{spec} ORDER BY {}", order.join(", "));
        }
        spec
    };
    let mut items = Vec::new();
    for _ in 0..1 + g.next(3) {
        let spec = spec(g);
        let x = column(g);
        let filter = if g.next(8) == 0 {
            format!(" FILTER (WHERE {} > 1)", if grouped { "i" } else { "e.j" })
        } else {
            String::new()
        };
        let frame = match g.next(9) {
            0 => " ROWS UNBOUNDED PRECEDING",
            1 => " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            2 => " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            3 => " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
            4 => " RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
            _ => "",
        };
        items.push(match g.next(8) {
            0 => format!(
                "{}() OVER ({spec})",
                *g.pick(&["row_number", "rank", "dense_rank"])
            ),
            1 => {
                let f = *g.pick(&["lag", "lead"]);
                let more = *g.pick(&[
                    "",
                    ", 1",
                    ", 2",
                    ", 0",
                    ", 1, NULL",
                    ", 2, 0",
                    ", 1, 0.0",
                    ", 1, 'a'",
                ]);
                format!("{f}({x}{more}) OVER ({spec})")
            }
            2 => format!("count(*){filter} OVER ({spec}{frame})"),
            _ => {
                let f = *g.pick(&["sum", "avg", "min", "max", "count"]);
                let w = format!("{f}({x}){filter} OVER ({spec}{frame})");
                if g.next(6) == 0 {
                    format!("round({w}, 2)")
                } else {
                    w
                }
            }
        });
    }
    let items = items
        .iter()
        .enumerate()
        .map(|(n, x)| format!("{x} AS w{n}"))
        .collect::<Vec<_>>()
        .join(", ");
    let (id, from) = if grouped {
        ("i", " FROM e GROUP BY i")
    } else if joined {
        ("e.id, f.id", " FROM e JOIN f ON f.id <= 3 AND e.id <= 12")
    } else {
        ("e.id", " FROM e")
    };
    let all = format!("SELECT {id}, {items}{from}");
    match g.next(6) {
        0 => format!("SELECT * FROM ({all}) q WHERE w0 IS NOT NULL ORDER BY 1, 2, 3"),
        1 if !grouped && !joined => {
            format!("SELECT * FROM ({all}) q WHERE id % 1 = 0 AND id > 3 ORDER BY 1")
        }
        2 => format!("SELECT * FROM ({all}) q WHERE w0 <= 2 ORDER BY 1, 2"),
        3 => format!("{all} ORDER BY w0, {id} LIMIT 7"),
        _ => format!("{all} ORDER BY {id}"),
    }
}

/// Window functions on edge values: every statement answers as SQLite does, and many reach the copy, also
/// ones whose window has ties to look for.
#[test]
fn window_functions_answer_as_sqlite_does() {
    let statements = env_num("HUMEMDB_DIFF_STATEMENTS", 300);
    for seed in seeds() {
        let dir = scratch(&format!("window{seed}"));
        let db = Database::open(dir.join("w.db")).unwrap();
        db.execute_batch(FUZZ_SCHEMA).unwrap();
        let mut g = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        // small values first, so that sums do not overflow, then the edges
        db.execute_batch(
            "INSERT INTO e (i, j, r, s, t) VALUES (1, 2, 0.5, -0.0, '05'), (NULL, NULL, NULL, NULL, NULL), \
             (1, 3, 0.1, 2.5, ''), (5, 0, 0.2, 1.0, 'a'), (5, 1, 0.3, 5.0, 'A'), (1, 2, 1e16, 1.0, 'a'), \
             (NULL, 2, -1e16, 0.1, 'b'); \
             INSERT INTO f (i, j, r, s, t, b) VALUES ('05', 0.5, 1, 5, 2.5, 1), ('', NULL, -7, 0, -0.0, 2), \
             ('a', 5.0, 5, 3, 1.0, 0);",
        )
        .unwrap();
        let (mut routed, mut ties, mut run) = (0, 0, 0);
        for round in 0..2 {
            for _ in 0..statements / 2 {
                let sql = window_shape(&mut g);
                run += 1;
                match check(&db, &sql, &[]) {
                    Outcome::Routed => {
                        routed += 1;
                        ties += usize::from(
                            sql.contains("row_number")
                                || sql.contains("lag(")
                                || sql.contains("lead("),
                        );
                    }
                    Outcome::Kept | Outcome::Refused => {}
                    Outcome::Mismatch(m) => panic!("{m}"),
                }
            }
            if round == 0 {
                fuzz_data(&db, &mut g, 30);
            }
        }
        eprintln!(
            "WINDOW seed {seed}: statements {run}, routed {routed}, of them with row_number, lag, or lead {ties}"
        );
        assert!(
            routed * 8 >= run && ties > 0,
            "the copy ran {routed} of {run}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Each class that only types allow, on edge values (NULL, infinities, -0.0, integers past 2^53 and at the
/// limits, text that looks like numbers, empty text, BLOBs, the same names in several tables with other
/// types): every statement answers as SQLite does, and each class reaches the copy.
#[test]
fn the_classes_that_types_allow_answer_as_sqlite_does() {
    let statements = env_num("HUMEMDB_DIFF_STATEMENTS", 300);
    for (n, (class, shapes)) in TYPED_CLASSES.iter().enumerate() {
        let (mut t, mut rows, mut run) = (Tally::default(), 0, 0);
        for seed in seeds() {
            let dir = scratch(&format!("typed{n}-{seed}"));
            let db = Database::open(dir.join("f.db")).unwrap();
            db.execute_batch(FUZZ_SCHEMA).unwrap();
            let mut g = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            // without the extremes first, so that sums and products do not overflow and the shapes reach
            // the copy; then with them
            db.execute_batch(
                "INSERT INTO e (i, j, r, s, t) VALUES (1, 2, 0.5, -0.0, '05'), (NULL, NULL, NULL, NULL, NULL), \
                 (-7, 3, 9e999, 2.5, ''), (5, 0, -9e999, 1.0, 'a'), (3, 1, 1.5, 5.0, '5'); \
                 INSERT INTO f (i, j, r, s, t, b) VALUES ('05', 0.5, 1, 5, 2.5, 1), ('', NULL, -7, 0, -0.0, 2), \
                 (NULL, 9e999, NULL, NULL, NULL, NULL), ('a', 5.0, 5, 3, 1.0, 0);",
            )
            .unwrap();
            for round in 0..2 {
                for k in 0..statements / 6 {
                    // every shape once, then at random
                    let shape = shapes
                        .get(k as usize)
                        .copied()
                        .unwrap_or_else(|| g_pick(&mut g, shapes));
                    let sql = fill_shape(&mut g, shape);
                    let got = check(&db, &sql, &[]);
                    run += 1;
                    match got {
                        Outcome::Routed => {
                            t.routed += 1;
                            rows += db.query_on(&sql, &[], Engine::Sqlite).unwrap().rows.len();
                        }
                        Outcome::Kept => t.kept += 1,
                        Outcome::Refused => t.refused += 1,
                        Outcome::Mismatch(m) => panic!("{class}: {m}"),
                    }
                }
                if round == 0 {
                    fuzz_data(&db, &mut g, 30);
                }
            }
            let _ = std::fs::remove_dir_all(dir);
        }
        eprintln!(
            "CLASS {class}: statements {run}, routed {} (rows compared {rows}), kept {}, both refused {}",
            t.routed, t.kept, t.refused
        );
        assert!(
            t.routed * 10 >= run,
            "{class}: the copy ran {} of {run} statements, so the class is not proven",
            t.routed
        );
    }
}

/// A double-quoted name that no source declares is a string in SQLite; DuckDB reads an earlier result name
/// or one of its functions that need no brackets. Neither reaches the copy, in any place of a statement; the
/// words without quotes, which SQLite reads as a column, a value, or an error, answer as SQLite does.
#[test]
fn a_name_that_no_source_declares_stays_on_sqlite() {
    let dir = scratch("words");
    let db = Database::open(dir.join("w.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, s TEXT);
         INSERT INTO t VALUES (1, 3, 'b'), (2, 5, '05');
         CREATE VIEW vw AS SELECT id, \"user\" AS x FROM t;
         CREATE VIEW vz AS SELECT i AS zz, \"zz\" AS x FROM t;",
    )
    .unwrap();
    let mut words: Vec<String> = [
        "zz",
        "n",
        "user",
        "current_user",
        "session_user",
        "current_schema",
        "current_catalog",
        "current_role",
        "current_date",
        "current_time",
        "current_timestamp",
        "localtime",
        "localtimestamp",
        "current_database",
        "today",
        "now",
        "pi",
        "version",
        "true",
        "false",
        "null",
        "rowid",
        "_rid",
    ]
    .iter()
    .map(|w| w.to_string())
    .collect();
    // every word of DuckDB's own list, and every function of it that takes no argument
    for sql in [
        "SELECT keyword_name FROM duckdb_keywords()",
        "SELECT DISTINCT function_name FROM duckdb_functions() WHERE len(parameters) = 0",
    ] {
        for row in db.analytical_internal(sql, &[]).unwrap().to_values() {
            if let Value::Text(w) = &row[0] {
                words.push(w.to_string());
            }
        }
    }
    words.sort();
    words.dedup();
    let mut t = Tally::default();
    for w in &words {
        for name in [format!("\"{w}\""), w.clone()] {
            for sql in [
                format!("SELECT {name} FROM t"),
                format!("SELECT i AS zz, {name} FROM t ORDER BY id"),
                format!("SELECT i AS zz FROM t WHERE {name} IS NOT NULL ORDER BY id"),
            ] {
                // bare, these are the clock: only the last statement gives the same rows a second later
                if ["current_time", "current_timestamp", "current_date"].contains(&name.as_str())
                    && !sql.contains("IS NOT NULL")
                {
                    continue;
                }
                diff(&db, &sql, &[], &mut t);
            }
        }
    }
    let t_kept = t.kept;
    for w in [
        "zz",
        "user",
        "current_user",
        "session_user",
        "current_schema",
        "current_catalog",
        "current_role",
    ] {
        for sql in [
            format!("SELECT i AS zz, \"{w}\" FROM t ORDER BY id"),
            format!("SELECT i AS zz FROM t WHERE \"{w}\" = '{w}' ORDER BY id"),
            format!("SELECT i AS zz, count(*) FROM t GROUP BY i, \"{w}\" ORDER BY i"),
            format!("SELECT i AS zz FROM t ORDER BY \"{w}\", id"),
            format!(
                "SELECT i AS zz, count(*) FROM t GROUP BY i HAVING max(\"{w}\") = '{w}' ORDER BY i"
            ),
            format!("SELECT i AS zz FROM t WHERE \"{w}\" IN ('{w}') ORDER BY id"),
            format!("SELECT i AS zz, (SELECT max(\"{w}\") FROM t) FROM t ORDER BY id"),
            format!("SELECT x FROM (SELECT i AS zz, \"{w}\" AS x FROM t) q"),
            format!(
                "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t b WHERE \"{w}\" = '{w}') ORDER BY id"
            ),
            format!("SELECT count(\"{w}\"), max(\"{w}\") FROM t"),
        ] {
            diff(&db, &sql, &[], &mut t);
            let got = db.query_on(&sql, &[], Engine::DuckDb);
            // `ORDER BY \"zz\"` and `GROUP BY i, \"zz\"` name the result column in both engines
            if !(w == "zz" && (sql.contains("ORDER BY \"zz\"") || sql.contains("BY i, \"zz\""))) {
                assert!(
                    got.is_ok_and(|g| g.engine == Engine::Sqlite),
                    "{sql} must stay on SQLite"
                );
            }
        }
    }
    // nor is a view named like one of DuckDB's system views, which the name would reach there (#902)
    for (view, sql) in [
        ("pg_type", "SELECT count(*) FROM pg_type"),
        ("duckdb_schemas", "SELECT min(x) FROM duckdb_schemas"),
        ("pg_tables", "SELECT x FROM pg_tables ORDER BY 1"),
    ] {
        db.execute(&format!("CREATE VIEW {view} AS SELECT 1 AS x"), &[])
            .unwrap();
        diff(&db, sql, &[], &mut t);
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}");
    }
    // a view is not in the copy
    for sql in ["SELECT x FROM vw", "SELECT x FROM vz", "SELECT * FROM vz"] {
        diff(&db, sql, &[], &mut t);
        let got = db.query_on(sql, &[], Engine::DuckDb).unwrap();
        assert_eq!(got.engine, Engine::Sqlite, "{sql}");
    }
    eprintln!(
        "{} words: routed {} kept {} ({t_kept} of the words alone) both refused {}",
        words.len(),
        t.routed,
        t.kept,
        t.refused
    );
    let _ = std::fs::remove_dir_all(dir);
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
    params.push(match g.next(7) {
        0 => Value::Null,
        1 => Value::Integer(*g.pick(&INT_EDGES)),
        2 => Value::Real(*g.pick(&REAL_EDGES)),
        3 => Value::from(*g.pick(&TEXT_EDGES)),
        4 => Value::Integer(g.next(10) as i64),
        6 => Value::Boolean(g.next(2) == 0),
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
            // `sum` three times as often (#768): an integer sum that overflows is what DuckDB may never evaluate
            let f = *g.pick(&["max", "min", "sum", "sum", "sum", "avg", "count"]);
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

// ---------------------------------------------------------------------------------------------
// the forms of #823: what the generator above never writes (it brackets every nested expression, and its
// conditions are always comparisons). They read the table `w`, whose text columns hold Boolean words only: one
// other value in a column turns the wrong answer into an error that falls back to SQLite.
// ---------------------------------------------------------------------------------------------

const WORDS_SCHEMA: &str = "
    CREATE TABLE w (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s TEXT, active TEXT, flag TEXT, e TEXT, b TEXT, date TEXT);
    INSERT INTO w VALUES (1, 9223372036854775807, 0, 0.5, 'a', 'true', 'y', 'q', 'w', '2020-01-01');
    INSERT INTO w VALUES (2, 0, 9223372036854775807, 1.5, 'b', 'false', 'no', 'w', 'x', '2021-02-02');
    INSERT INTO w VALUES (3, 5, 1, 2.5, 'c', 't', 'f', 'e', 'y', '2022-03-03');
    INSERT INTO w VALUES (4, -3, 7, -0.5, 'd', 'y', '1', 'r', 'z', '2023-04-04');
    INSERT INTO w VALUES (5, 2, 2, 3.0, 'e', 'no', '0', 't', 'u', '2024-05-05');
";

const W_ANY: [&str; 10] = ["i", "j", "id", "r", "s", "active", "flag", "1", "3", "'a'"];
const W_CONDITIONS: [&str; 7] = ["active", "flag", "s", "i", "r", "e", "b"];

/// `+ - * ||` and `IN`, `BETWEEN` and comparisons written without brackets: the two parsers group them differently.
fn unbracketed(g: &mut Lcg, p: &mut Vec<Value>) -> String {
    let leaf = |g: &mut Lcg, p: &mut Vec<Value>| match g.next(8) {
        0 => param(g, p),
        _ => g.pick(&W_ANY).to_string(),
    };
    let ops = ["+", "-", "*", "||"];
    let cmp = *g.pick(&["=", "<>", "<", ">", "<=", ">="]);
    match g.next(5) {
        0 => {
            let (a, b, c) = (leaf(g, p), leaf(g, p), leaf(g, p));
            format!(
                "SELECT {a} {} {b} {} {c}, id FROM w ORDER BY 2",
                g.pick(&ops),
                g.pick(&ops)
            )
        }
        1 => {
            let (a, b, c, d) = (leaf(g, p), leaf(g, p), leaf(g, p), leaf(g, p));
            format!("SELECT id FROM w WHERE {a} {cmp} {b} IN ({c}, {d}) ORDER BY 1")
        }
        2 => {
            let (a, b, c, d) = (leaf(g, p), leaf(g, p), leaf(g, p), leaf(g, p));
            format!("SELECT id FROM w WHERE {a} {cmp} {b} BETWEEN {c} AND {d} ORDER BY 1")
        }
        3 => {
            let (a, b, c, d) = (leaf(g, p), leaf(g, p), leaf(g, p), leaf(g, p));
            format!("SELECT {a} BETWEEN {b} AND {c} {cmp} {d}, id FROM w ORDER BY 2")
        }
        _ => {
            let (a, b, c) = (leaf(g, p), leaf(g, p), leaf(g, p));
            format!(
                "SELECT {a} {cmp} {b} {} {c}, id FROM w ORDER BY 2",
                g.pick(&ops)
            )
        }
    }
}

/// An operand used as a condition, in `WHERE`, `ON`, `HAVING` and the select list.
fn bare_condition(g: &mut Lcg, p: &mut Vec<Value>) -> String {
    let col = *g.pick(&W_CONDITIONS);
    match g.next(10) {
        0 => format!("SELECT count(*) FROM w WHERE {col}"),
        1 => format!("SELECT count(*) FROM w WHERE NOT {col}"),
        2 => format!("SELECT id FROM w WHERE {col} AND i > 0 ORDER BY 1"),
        3 => format!("SELECT id FROM w WHERE i > 0 OR {col} ORDER BY 1"),
        4 => format!("SELECT id FROM w GROUP BY id HAVING max({col}) ORDER BY 1"),
        5 => format!("SELECT a.id, b.id FROM w a LEFT JOIN w b ON b.{col} ORDER BY 1, 2"),
        6 => format!("SELECT {col} AND i > 0, id FROM w ORDER BY 2"),
        7 => {
            let q = param(g, p);
            format!("SELECT id FROM w WHERE {q} ORDER BY 1")
        }
        8 => format!(
            "SELECT id FROM w WHERE '{}' ORDER BY 1",
            g.pick(&TEXT_EDGES)
        ),
        _ => format!(
            "SELECT id FROM w WHERE EXISTS (SELECT 1 FROM w x WHERE x.{col} AND x.id = w.id) ORDER BY 1"
        ),
    }
}

/// Integer products with a constant anywhere in the product, with 0 in one column and the largest integer in another.
fn integer_product(g: &mut Lcg) -> String {
    let (a, b) = (*g.pick(&["i", "j"]), *g.pick(&["i", "j"]));
    let (k, k2) = (*g.pick(&["3", "2", "0", "-1"]), *g.pick(&["2", "3", "0"]));
    match g.next(4) {
        0 => format!("SELECT {a} * {k} * {b} FROM w ORDER BY id"),
        1 => format!("SELECT {k} * {a} * {b} FROM w ORDER BY id"),
        2 => format!("SELECT ({a} * {k}) * {b} FROM w ORDER BY id"),
        _ => format!("SELECT ({k} * {a}) * ({b} * {k2}) FROM w ORDER BY id"),
    }
}

/// A signed number as a sort or group column: SQLite reads it as a column number, DuckDB as a constant.
fn sort_by_a_number(g: &mut Lcg) -> String {
    let sign = *g.pick(&["+", "+", "-"]);
    let n = 1 + g.next(2);
    match g.next(4) {
        0 => format!("SELECT i, j FROM w ORDER BY {sign}{n}"),
        1 => format!("SELECT i, j FROM w ORDER BY {sign}{n} LIMIT 2"),
        2 => format!("SELECT i, count(*) FROM w GROUP BY {sign}1 ORDER BY 1"),
        _ => format!("SELECT i FROM w ORDER BY {sign}1 DESC LIMIT 3"),
    }
}

/// A text right after a word or another text.
fn word_before_a_string(g: &mut Lcg) -> String {
    match g.next(5) {
        0 => format!("SELECT {}'x' FROM w ORDER BY id", g.pick(&["e", "b", "s"])),
        1 => "SELECT date '2020-01-01' FROM w ORDER BY id".to_string(),
        2 => "SELECT 'a'\n'b'".to_string(),
        3 => "SELECT 'a' 'b'".to_string(),
        _ => format!(
            "SELECT id, {} 'z' FROM w ORDER BY id",
            g.pick(&["e", "b", "date"])
        ),
    }
}

/// `sum` and `avg` of a column after the name of its source, over a join. `f` has the names of `e` with other
/// types, so the type must come from the named source.
fn qualified_aggregate(g: &mut Lcg) -> String {
    let other = *g.pick(&["e", "f", "topic"]);
    let join = *g.pick(&["JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]);
    let on = match g.next(4) {
        0 => "b.id = a.id".to_string(),
        1 => "b.id = a.j".to_string(),
        2 => "b.id < a.id".to_string(),
        _ => format!("b.{} = a.{}", g.pick(&INT_COLS), g.pick(&INT_COLS)),
    };
    let (other, on) = match other {
        "topic" => ("(SELECT id, i, j, r, s FROM e WHERE id < 14)", on),
        "f" => ("f", "b.id = a.id".to_string()),
        t => (t, on),
    };
    let agg = |g: &mut Lcg| {
        let f = *g.pick(&["sum", "avg", "avg", "min", "max", "count"]);
        let source = *g.pick(&["a", "b"]);
        let col = *g.pick(&["id", "i", "j", "r", "s"]);
        format!("{f}({source}.{col})")
    };
    let (x, y) = (agg(g), agg(g));
    let key = format!("{}.{}", g.pick(&["a", "b"]), g.pick(&["i", "j", "r", "s"]));
    let w = match g.next(4) {
        0 => " WHERE a.id < 0".to_string(),
        1 => format!(" WHERE a.{} IS NOT NULL", g.pick(&INT_COLS)),
        _ => String::new(),
    };
    match g.next(3) {
        0 => format!("SELECT {x}, {y}, count(*) FROM e a {join} {other} b ON {on}{w}"),
        1 => format!(
            "SELECT {key}, {x}, {y} FROM e a {join} {other} b ON {on}{w} GROUP BY {key} ORDER BY 1, 2, 3"
        ),
        _ => format!(
            "SELECT {key}, count(*), {x} FROM e a {join} {other} b ON {on}{w} GROUP BY {key} ORDER BY 2 DESC, 1 LIMIT 5"
        ),
    }
}

fn statement(g: &mut Lcg) -> (String, Vec<Value>) {
    let mut p = Vec::new();
    // the parameters are numbered in the order the text is written, so the text is built in order
    let sql = match g.next(24) {
        23 => qualified_aggregate(g),
        22 => typed_shape(g),
        21 => table_names_and_blobs(g, &mut p),
        16 => unbracketed(g, &mut p),
        17 => bare_condition(g, &mut p),
        18 => integer_product(g),
        19 => sort_by_a_number(g),
        20 => word_before_a_string(g),
        0 => {
            let (a, b) = (operand(g, 2, &mut p, ""), operand(g, 1, &mut p, ""));
            let w = predicate(g, 1, &mut p, "");
            format!("SELECT {a}, {b} FROM e WHERE {w} ORDER BY 1, 2")
        }
        1 => {
            let agg = |g: &mut Lcg, p: &mut Vec<Value>| {
                let f = *g.pick(&AGGS);
                // sum and avg of the REAL column `r` (magnitudes from 1e-300 to 1e308) stay on SQLite, which
                // adds in an order that DuckDB does not (see `a_sum_of_reals_beyond_2_53...`)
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
            // every `OFFSET` is refused, so it stands in one statement of four: the rest try `LIMIT`
            let l = operand(g, 0, &mut p, "");
            let offset = if g.next(4) == 0 {
                format!(" OFFSET {}", operand(g, 0, &mut p, ""))
            } else {
                String::new()
            };
            format!("SELECT id FROM e ORDER BY id LIMIT {l}{offset}")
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
        10 => {
            // `sum` of an INTEGER column (#627): raises in SQLite when a partial sum passes 2^63, which the
            // edges of the data do often; a filter on small values keeps some sums in range
            let col = *g.pick(&INT_COLS);
            let keep = p.len();
            let small = if g.next(2) == 0 {
                format!("{col} BETWEEN -5 AND {}", 5 + g.next(30))
            } else {
                predicate(g, 1, &mut p, "")
            };
            // the sum of #768 in a place where DuckDB may never add it: under a condition that cannot hold or is
            // constant, in a derived table or CTE that does not use it, in a CASE branch, with `LIMIT 0`, over
            // an empty table
            let sub = format!("(SELECT sum({col}) FROM e)");
            let never = *g.pick(&[
                "r BETWEEN 5.0 AND 2",
                "1 = 0",
                "id < 0",
                "i <> i",
                "id > 5 AND id < 3",
                "t IS NULL AND t IS NOT NULL",
            ]);
            let cmp = *g.pick(&["IS NULL", "IS NOT NULL", "> 0", "= 0", "<> 1"]);
            let item = *g.pick(&[
                "NULL + sum(COL)",
                "sum(COL) IN (NULL)",
                "sum(COL) * 0",
                "coalesce(1, sum(COL))",
                "CASE WHEN 1 = 0 THEN sum(COL) END",
                "sum(COL) = NULL",
                "sum(COL) - sum(COL)",
            ]);
            let item = item.replace("COL", col);
            let stat = *g.pick(&[
                "count(*) < 0",
                "max(r) > 1000000",
                "min(r) > 1000000",
                "max(r) IS NULL",
                "count(*) > 5",
                "count(j) < 0",
            ]);
            let sql = match g.next(18) {
                0 => format!("SELECT sum({col}), count(*) FROM e WHERE {small}"),
                1 => format!("SELECT j, sum({col}) FROM e WHERE {small} GROUP BY j ORDER BY 1, 2"),
                2 => format!("SELECT DISTINCT r FROM e WHERE ({sub} {cmp} AND {never}) ORDER BY 1"),
                3 => format!("SELECT id FROM e WHERE {never} AND {sub} {cmp} ORDER BY 1"),
                4 => format!("SELECT id FROM e WHERE {sub} {cmp} OR {never} ORDER BY 1"),
                5 => format!("SELECT id, {sub} FROM e WHERE {never} ORDER BY 1"),
                6 => format!("SELECT n FROM (SELECT count(*) AS n, sum({col}) AS s FROM e) q"),
                7 => format!(
                    "SELECT e.id FROM e, (SELECT sum({col}) AS s FROM e) q WHERE {never} ORDER BY 1"
                ),
                8 => format!("SELECT sum({col}) FROM e HAVING {never}"),
                9 => format!("SELECT id FROM e ORDER BY {sub}, id LIMIT {}", g.next(2)),
                10 => format!("SELECT {never} AND sum({col}) {cmp} FROM e"),
                11 => format!(
                    "SELECT id FROM e WHERE EXISTS (SELECT 1 FROM e x WHERE {never} AND x.id = e.id AND {sub} {cmp})"
                ),
                12 => format!(
                    "SELECT j FROM e WHERE {small} GROUP BY j HAVING sum({col}) {cmp} AND {never} ORDER BY 1"
                ),
                13 => format!("SELECT {item} FROM e"),
                14 => format!("SELECT j, {item} FROM e GROUP BY j ORDER BY 1"),
                15 => format!("SELECT sum({col}) FROM e HAVING {stat}"),
                16 => format!("SELECT j, sum({col}) FROM e GROUP BY j HAVING {stat} ORDER BY 1"),
                _ => format!(
                    "SELECT j, sum({col}) FROM e WHERE {small} GROUP BY j HAVING sum({col}) > {} ORDER BY 1, 2",
                    g.next(8) as i64 - 3
                ),
            };
            // a binding of `small` that its statement does not use would only fail to bind
            if !sql.contains(&small) {
                p.truncate(keep);
            }
            sql
        }
        11 => {
            // `/` of integers (#627): truncation, a zero divisor, `MIN / -1`, signs, chains, brackets
            let leaf = |g: &mut Lcg, p: &mut Vec<Value>| match g.next(8) {
                0..=2 => g.pick(&INT_COLS).to_string(),
                3 => lit_int(g),
                4 => g.pick(&["0", "1", "-1", "2", "3", "7"]).to_string(),
                5 => {
                    p.push(Value::Integer(*g.pick(&INT_EDGES)));
                    "?".to_string()
                }
                6 => format!(
                    "({} {} {})",
                    g.pick(&INT_COLS),
                    g.pick(&["+", "-", "*"]),
                    g.pick(&INT_COLS)
                ),
                _ => format!("-{}", g.pick(&INT_COLS)),
            };
            let kind = g.next(6);
            let a = leaf(g, &mut p);
            let b = leaf(g, &mut p);
            // a third operand only where the expression holds one, so that no parameter is left unused
            let c = if kind == 0 {
                String::new()
            } else {
                leaf(g, &mut p)
            };
            let expr = match kind {
                0 => format!("{a} / {b}"),
                1 => format!("{a} / {b} / {c}"),
                2 => format!("{a} * {b} / {c}"),
                3 => format!("{a} + {b} / {c}"),
                4 => format!("{a} / ({b} - {c})"),
                _ => format!("{a} / ({b} / {c})"),
            };
            match g.next(4) {
                0 => format!("SELECT {expr}, id FROM e ORDER BY 2"),
                1 => format!(
                    "SELECT id FROM e WHERE {expr} {} {} ORDER BY 1",
                    g.pick(&["=", "<", ">", "<=", ">=", "<>"]),
                    g.next(5) as i64 - 2
                ),
                2 => format!("SELECT max({expr}), count(*) FROM e"),
                _ => format!(
                    "SELECT j, count(*) FROM e GROUP BY j HAVING max({expr}) > 0 ORDER BY 1, 2"
                ),
            }
        }
        12 => {
            // a decimal literal (#627): in a comparison, in arithmetic, and the ones that are not safe
            let dec = |g: &mut Lcg| match g.next(6) {
                0 => lit_real(g),
                1 => format!("{}.{}", g.next(100), g.next(1000)),
                2 => format!("{}e{}", 1 + g.next(9), g.next(40) as i32 - 20),
                3 => format!("{}.{}e-{}", g.next(10), g.next(100000), g.next(12)),
                4 => format!(
                    "0.{}",
                    g.pick(&["1", "2", "3", "5", "7", "000001", "30000000000000001"])
                ),
                _ => format!("{}.0", g.next(2000) as i64 - 5),
            };
            let col = *g.pick(&["id", "i", "j", "r", "s"]);
            let op = *g.pick(&["=", "<", ">", "<=", ">=", "<>"]);
            match g.next(5) {
                0 => format!("SELECT id FROM e WHERE {col} {op} {} ORDER BY 1", dec(g)),
                1 => format!("SELECT id FROM e WHERE {} {op} {} ORDER BY 1", dec(g), col),
                2 => format!(
                    "SELECT {} + {} {op} {}, id FROM e WHERE id < 4 ORDER BY 2",
                    dec(g),
                    dec(g),
                    dec(g)
                ),
                3 => format!("SELECT {col} * {}, {} FROM e ORDER BY id", dec(g), dec(g)),
                _ => format!(
                    "SELECT id FROM e WHERE {col} BETWEEN {} AND {} ORDER BY 1",
                    dec(g),
                    dec(g)
                ),
            }
        }
        13 => {
            // a comparison on the generated alias of a derived table (#627): a plain column, so the alias is read as
            // that column; text against a number and a REAL against an INTEGER must still be seen
            let inner = *g.pick(&[
                "SELECT i AS c0, r AS c1, t AS c2, j AS c3, id FROM e",
                "SELECT e.i AS c0, e.s AS c1, e.t AS c2, e.j AS c3, e.id FROM e",
                "SELECT id, i c0, s c1, t c2, j c3 FROM e",
            ]);
            let al = ["c0", "c1", "c2", "c3"];
            let (x, y) = (*g.pick(&al), *g.pick(&al));
            let op = *g.pick(&["=", "<", ">", "<=", ">=", "<>"]);
            let w = match g.next(7) {
                0 => format!("{x} {op} {y}"),
                1 => format!("{x} {op} {}", lit_int(g)),
                2 => format!("{x} {op} {}", g.pick(&["0.5", "1.5", "'x'", "'5'", "NULL"])),
                3 => format!("{x} BETWEEN {} AND {}", lit_int(g), lit_int(g)),
                4 => format!("{x} IN (1, 2, 5)"),
                5 => format!("q.{x} {op} {}", param(g, &mut p)),
                _ => format!("{x} {op} {y} AND {} {op} 0", g.pick(&al)),
            };
            match g.next(3) {
                0 => format!("SELECT id FROM ({inner}) q WHERE {w} ORDER BY 1"),
                1 => format!(
                    "SELECT count(*), sum({}), avg({}) FROM ({inner}) q WHERE {w}",
                    g.pick(&["c0", "c3"]),
                    g.pick(&["c0", "c1", "c3"])
                ),
                _ => format!(
                    "SELECT c3, count(*) FROM ({inner}) q WHERE {w} GROUP BY c3 ORDER BY 1, 2"
                ),
            }
        }
        14 => {
            // `IN (SELECT ...)` (#715): the select list is compared with the left side as `=` compares, so every
            // pair of types, and every way to write the list, must give SQLite's answer
            let cols = ["id", "i", "j", "r", "s", "t", "d"];
            let left = match g.next(4) {
                0 => operand(g, 1, &mut p, ""),
                _ => g.pick(&cols).to_string(),
            };
            let not = if g.next(4) == 0 { "NOT " } else { "" };
            let col = *g.pick(&cols);
            let inner = match g.next(7) {
                0 => format!("SELECT DISTINCT {col} FROM e"),
                1 => format!(
                    "SELECT {}({col}) FROM e",
                    g.pick(&["min", "max", "count", "sum", "avg"])
                ),
                2 => format!(
                    "SELECT {}({col}) FROM e GROUP BY j",
                    g.pick(&["min", "max", "count"])
                ),
                3 => format!("SELECT q.c0 FROM (SELECT {col} AS c0, id FROM e) q WHERE q.id < 20"),
                4 => format!("SELECT {} FROM e", operand(g, 1, &mut p, "")),
                5 => format!("SELECT {col} AS z FROM e WHERE id > {}", g.next(30)),
                _ => format!("SELECT {col} FROM e WHERE {col} IS NOT NULL"),
            };
            match g.next(3) {
                0 => format!("SELECT id, {left} {not}IN ({inner}) FROM e ORDER BY id"),
                1 => format!("SELECT count(*), min(id) FROM e WHERE {left} {not}IN ({inner})"),
                _ => format!("SELECT id FROM e WHERE {left} {not}IN ({inner}) ORDER BY id"),
            }
        }
        15 => {
            // what a program writes around two tables: `EXISTS`, a correlated subquery, an outer join
            let cols = ["id", "i", "j", "r", "s", "t", "d"];
            // the same column on both sides half of the time, so that the template also reaches the copy
            let x = *g.pick(&cols);
            let y = if g.next(2) == 0 { x } else { *g.pick(&cols) };
            let op = *g.pick(&["=", "=", "<", ">", "<>"]);
            let not = if g.next(2) == 0 { "NOT " } else { "" };
            let f = *g.pick(&["count", "min", "max", "sum", "avg"]);
            match g.next(4) {
                0 => format!(
                    "SELECT a.id FROM e a WHERE {not}EXISTS (SELECT 1 FROM e b WHERE b.{x} {op} a.{y} AND b.id <> a.id) ORDER BY a.id"
                ),
                1 => format!(
                    "SELECT a.id, (SELECT {f}(b.{x}) FROM e b WHERE b.j = a.j) FROM e a ORDER BY a.id"
                ),
                2 => format!(
                    "SELECT a.id, count(b.id), {f}(b.{x}) FROM e a LEFT JOIN e b ON a.{x} {op} b.{y} AND b.id < 9 GROUP BY a.id ORDER BY a.id"
                ),
                _ => format!(
                    "SELECT a.id FROM e a WHERE a.{x} {op} (SELECT {f}(b.{y}) FROM e b WHERE b.id <> a.id) ORDER BY a.id"
                ),
            }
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
        db.execute_batch(WORDS_SCHEMA).unwrap();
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
        total.routed > 0 && total.routed * 25 >= total.routed + total.kept,
        "the generator reached the copy {} times of {}: it tests nothing",
        total.routed,
        total.routed + total.kept
    );
}

#[test]
fn statements_by_grammar_answer_as_sqlite_does() {
    let statements = 3 * env_num("HUMEMDB_DIFF_STATEMENTS", 300);
    assert!(
        statements > 0 && !seeds().is_empty(),
        "no statements or no seeds: the test would prove nothing"
    );
    let mut st = grammar::Stats::default();
    let mut bad = Vec::new();
    for seed in seeds() {
        grammar::batch(seed, statements, false, &mut st, &mut |f| {
            if !f.repeat {
                bad.push(f.report.clone())
            }
        });
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
    // the default seeds hold no statement too slow for SQLite, so one that is would go unchecked for good;
    // a run over other or more seeds (the scheduled soak) only reports what it skipped
    if ["HUMEMDB_DIFF_SEEDS", "HUMEMDB_DIFF_STATEMENTS"]
        .iter()
        .all(|name| std::env::var_os(name).is_none())
    {
        assert_eq!(st.timed_out, 0, "statements skipped as too slow for SQLite");
    }
    println!(
        "grammar: {} statements, {} routed, {} kept ({} after the copy raised), {} refused by both, {} skipped as too slow; routed with WITH {}, compound {}",
        st.cases,
        st.routed,
        st.kept,
        st.copy_errors,
        st.refused,
        st.timed_out,
        st.with,
        st.compound
    );
    // the newer forms are among what reaches the copy
    assert!(
        st.with * 50 >= st.routed && st.compound * 100 >= st.routed,
        "too few WITH ({}) or compound ({}) statements reached the copy",
        st.with,
        st.compound
    );
    // a generator that is mostly refused proves little; it reaches the copy with about a third, give or take a percent by seed
    assert!(
        st.routed > 0 && st.routed * 4 >= st.cases - st.timed_out,
        "the copy ran {} of {} statements",
        st.routed,
        st.cases - st.timed_out
    );
}

/// A bug found by the fuzz (#651): `sum` and `avg` of REAL values of very different magnitude or
/// beyond 2^53. SQLite adds with compensation, DuckDB adds in another order (and in parallel), so the
/// last digits differ and one side can reach `inf` where the other does not. The exact aggregates of
/// #678 answer with SQLite's bits where they can prove them and raise (so SQLite answers) where not;
/// `diff` fails on any difference.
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
    eprintln!("routed {} of 4", t.routed);
    let _ = std::fs::remove_dir_all(dir);
}

/// #678: `sum` and `avg` in every form, over REAL and INTEGER columns: NULLs, all NULL, an empty table,
/// infinities, values beyond 2^53 and 2^63, GROUP BY, HAVING, ORDER BY, aliases, a window, a `DISTINCT`,
/// an expression. The `avg` of one INTEGER column and the `sum` and `avg` of one REAL column are asked of
/// the copy through the exact aggregates, which raise (so SQLite answers) when they cannot prove SQLite's
/// bits; nothing else with `sum` reaches the copy. None may differ in a bit.
#[test]
fn sum_and_avg_in_every_form_answer_as_sqlite_does() {
    let dir = scratch("fsum678");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE y (id INTEGER PRIMARY KEY, g INTEGER, amount REAL, other REAL, big INTEGER, huge INTEGER);
         CREATE TABLE empty_y (id INTEGER PRIMARY KEY, g INTEGER, amount REAL, big INTEGER);
         CREATE TABLE nulls (id INTEGER PRIMARY KEY, g INTEGER, amount REAL, big INTEGER);
         INSERT INTO nulls (g, amount, big) VALUES (1, NULL, NULL), (1, NULL, NULL), (2, NULL, NULL);
         CREATE TABLE prices (id INTEGER PRIMARY KEY, g INTEGER, price REAL);
         WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 3000)
             INSERT INTO prices (g, price) SELECT n % 7, round(n * 0.37, 2) FROM c;
         CREATE TABLE inf (id INTEGER PRIMARY KEY, g INTEGER, amount REAL);
         INSERT INTO inf (g, amount) VALUES (1, 1e999), (1, -1e999), (2, 1e999), (2, 5.5), (3, -1e999), (3, 2.5);",
    )
    .unwrap();
    // `big` passes 2^53 but its partial sums stay in 64 bits; `huge` does not
    let rows = [
        (
            1,
            Some(1e300),
            1.0,
            Some(9_007_199_254_740_993),
            Some(i64::MAX),
        ),
        (
            1,
            Some(1.0),
            2.0,
            Some(9_007_199_254_740_993),
            Some(i64::MAX),
        ),
        (
            1,
            Some(-1e300),
            3.0,
            Some(9_007_199_254_740_993),
            Some(i64::MIN),
        ),
        (2, None, 0.5, None, None),
        (
            2,
            Some(9_007_199_254_740_992.0),
            4.0,
            Some(-9_007_199_254_740_993),
            Some(3),
        ),
        (2, Some(1.0), 5.0, Some(1), Some(-4)),
        (2, Some(1.0), 6.0, Some(2), Some(0)),
        (3, Some(0.1), 7.0, Some(3), Some(7)),
        (3, Some(0.2), 8.0, Some(3), Some(i64::MAX)),
    ];
    for (g, a, o, b, h) in rows {
        db.execute(
            "INSERT INTO y (g, amount, other, big, huge) VALUES (?, ?, ?, ?, ?)",
            &[
                int(g),
                a.map_or(Value::Null, Value::Real),
                Value::Real(o),
                b.map_or(Value::Null, int),
                h.map_or(Value::Null, int),
            ],
        )
        .unwrap();
    }
    let mut t = Tally::default();
    let mut routed = Vec::new();
    for sql in [
        "SELECT sum(price), avg(price) FROM prices",
        "SELECT g, sum(price), avg(price), count(price) FROM prices GROUP BY g ORDER BY g",
        "SELECT g FROM prices GROUP BY g HAVING sum(price) > 100000 ORDER BY g",
        "SELECT sum(other), avg(other) FROM y",
        "SELECT sum(price) FROM prices WHERE price > (SELECT avg(price) FROM prices)",
        "SELECT sum(amount), avg(amount) FROM y",
        "SELECT SUM(amount), AVG( amount ) FROM y",
        "SELECT g, sum(amount), avg(amount), count(amount) FROM y GROUP BY g ORDER BY g",
        "SELECT g FROM y GROUP BY g HAVING sum(amount) > 1 ORDER BY g",
        "SELECT sum(amount), avg(amount) FROM inf",
        "SELECT g, sum(amount), avg(amount) FROM inf GROUP BY g ORDER BY g",
        "SELECT sum(DISTINCT amount), avg(DISTINCT amount) FROM y",
        "SELECT sum(amount * other), avg(amount * other) FROM y",
        "SELECT sum(amount) OVER (), g FROM y ORDER BY g, id",
        "SELECT sum(g), sum(big) FROM y",
        "SELECT count(*) FROM y WHERE amount > (SELECT avg(amount) FROM y)",
        "SELECT avg(big) FROM y",
        "SELECT AVG( big ), count(*) FROM y",
        "SELECT g, avg(big), avg(g), count(*) FROM y GROUP BY g ORDER BY g",
        "SELECT g, avg(big) AS mean FROM y GROUP BY g HAVING avg(big) > 0 ORDER BY mean, g",
        "SELECT g FROM y GROUP BY g ORDER BY avg(big), g",
        "SELECT avg(big), avg(g) FROM empty_y",
        "SELECT g, avg(big) FROM empty_y GROUP BY g",
        "SELECT avg(big), count(*) FROM nulls",
        "SELECT g, avg(big) FROM nulls GROUP BY g ORDER BY g",
        "SELECT avg(huge), avg(g) FROM y",
        "SELECT g, avg(huge) FROM y GROUP BY g ORDER BY g",
        "SELECT avg(DISTINCT big) FROM y",
        "SELECT sum(huge) FROM y",
        "SELECT sum(DISTINCT big) FROM y",
        "SELECT avg(big + 0) FROM y",
        "SELECT avg(y.big) FROM y",
        "SELECT avg(big) FROM y a JOIN empty_y b ON a.id = b.id",
        "SELECT count(*) FROM y WHERE big > (SELECT avg(big) FROM y)",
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
        routed.contains(&"SELECT avg(big) FROM y")
            && routed
                .contains(&"SELECT g, avg(big), avg(g), count(*) FROM y GROUP BY g ORDER BY g"),
        "the avg of an INTEGER column must reach the copy: {routed:?}"
    );
    assert!(
        routed.contains(&"SELECT sum(price), avg(price) FROM prices")
            && routed.contains(
                &"SELECT g, sum(price), avg(price), count(price) FROM prices GROUP BY g ORDER BY g"
            ),
        "the sum and avg of an ordinary REAL column must reach the copy: {routed:?}"
    );
    assert!(
        !routed
            .iter()
            .any(|s| s.contains("huge") || s.contains("DISTINCT") || s.contains("OVER")),
        "a sum that may pass 64 bits, a DISTINCT or a window reached the copy: {routed:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Statements that the soak found different on the first form of #678 (`fsum`, which is not SQLite's sum
/// in every order), each with the rows it shrank to: the `avg` of an INTEGER column with values beyond 2^53
/// (DuckDB adds them as doubles), and a REAL `sum` or `avg` with values of mixed extremes (`inf` on one
/// side only, or the last digit).
const SOAK_FINDINGS: [(&str, &str); 16] = [
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (17, 6, 5, 0.0, -98.5, '5', '2026-05-10'),
  (18, 5, 2, 0.0, 353.75, '5.0', NULL),
  (36, 2, 9007199254740992, 0.0, 379.75, ' 5', '2026-04-18');"####,
        r####"SELECT r, avg(j), count(*) FROM e WHERE (NULL IS NULL OR (SELECT avg(i) FROM e) IS NOT NULL) GROUP BY r ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (5, NULL, 10, 2.875, 37.375, 'a%', '2026-01-17'),
  (13, -5, 4, NULL, 350.875, 'a%', NULL),
  (26, 10, 9007199254740991, 5.875, 121.625, 'a%', NULL);"####,
        r####"SELECT t, avg(j), count(*) FROM e WHERE (SELECT avg(i) FROM e) IS NOT NULL GROUP BY t ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (6, -1, 2, NULL, 0.0, NULL, '2026-02-11'),
  (12, 9007199254740993, 2, 1.0, 408.25, '5.0', '2026-08-17'),
  (16, 5, 2, 1.5, NULL, '1e3', '2026-03-11');"####,
        r####"SELECT j, avg(i), count(*) FROM e WHERE (SELECT min(i) FROM e) IS NOT NULL GROUP BY j ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (7, 2, 1, 5.625, 164.625, 'É', '2026-05-10'),
  (8, 2, -1, NULL, -58.625, 'Abc', '2026-09-11'),
  (33, 2, -9007199254740993, 1e300, NULL, 'a%', '2026-04-12');"####,
        r####"SELECT i, avg(j), count(*) FROM e WHERE (SELECT max(id) FROM e) IS NOT NULL GROUP BY i ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (64, 2, 9223372036854775806, NULL, 267.125, '5.0', '2026-09-11'),
  (90, -9007199254740993, 8, 1e300, 51.625, '5.0', '2026-07-15'),
  (105, -4, 0, 5.25, 86.5, '5.0', NULL);"####,
        r####"SELECT t, avg(i), count(*) FROM e WHERE t != (i || (SELECT count(t) FROM e)) GROUP BY t ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (83, -9007199254740993, 1, 4.0, 0.0, '', '2026-03-16'),
  (90, -9007199254740993, 0, 4.25, 0.0, NULL, '2026-01-15'),
  (97, -9007199254740993, 5, 5.75, -8.5, '5', '2026-04-15');"####,
        r####"SELECT i, avg(i), count(*) FROM e WHERE ('1e3' >= '' OR (SELECT avg(j) FROM e) IS NOT NULL) GROUP BY i ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (56, -9007199254740993, 12, 1e300, NULL, 'é', '2026-09-15'),
  (95, 9007199254740993, 4, 1e300, 26.75, '1e3', '2026-09-15'),
  (102, -9007199254740993, 5, 1e300, 39.375, 'é', '2026-05-15');"####,
        r####"SELECT r, avg(i), count(*) FROM e WHERE (SELECT min(r) FROM e) IS NOT NULL GROUP BY r ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (30, 2, 9007199254740993, 3.875, NULL, '-0', '2026-01-10'),
  (42, 2, 9007199254740993, 1e16, 0.0, 'abc', NULL),
  (59, 9223372036854775807, 9007199254740993, 9007199254740994.0, 6.5, NULL, '2026-03-14');"####,
        r####"SELECT j, avg(j), count(*) FROM e WHERE -(SELECT min(i) FROM e) IS NOT NULL GROUP BY j ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (29, 1, -1, 1e-300, NULL, '', '2026-08-10'),
  (39, 5, -1, 3.0, NULL, '-0', '2026-06-11'),
  (53, NULL, -1, NULL, -30.875, '', '2026-05-13'),
  (55, 9007199254740991, 1, 9007199254740992.0, NULL, '1e3', '2026-05-17');"####,
        r####"SELECT s, avg(i), count(*) FROM e WHERE NOT (i IS NULL) GROUP BY s ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (23, 9007199254740991, NULL, 0.5, 339.125, '', NULL),
  (37, 2, NULL, 0.5, NULL, NULL, '2026-09-11'),
  (45, 2, 7, 0.5, -83.75, 'É', '2026-09-14');"####,
        r####"SELECT r, avg(i), count(*) FROM e WHERE NOT (r >= (SELECT sum(s) FROM e)) GROUP BY r ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (60, 2, NULL, 1.7976931348623157e308, 188.125, ' 5', '2026-02-18'),
  (72, 12, 11, 4.25, 137.625, ' 5', '2026-05-13'),
  (92, 9007199254740993, 7, NULL, 129.5, ' 5', '2026-09-10');"####,
        r####"SELECT t, avg(i), count(*) FROM e WHERE NOT ((s + (SELECT avg(s) FROM e)) <= -s) GROUP BY t ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (15, 2, -9007199254740993, 0.5, 305.125, NULL, '2026-05-18'),
  (39, 9007199254740993, -9007199254740993, 1e300, 331.5, '1e3', '2026-04-13'),
  (45, 9007199254740993, -9007199254740993, 3.5, 0.0, 'Abc', '2026-06-16');"####,
        r####"SELECT j, avg(j), count(*) FROM e WHERE NOT (s < -(SELECT sum(s) FROM e)) GROUP BY j ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (1, -9223372036854775808, 6, 4.75, NULL, 'a%', '2026-05-17'),
  (2, 1, NULL, NULL, 55.5, '1e3', '2026-01-17'),
  (3, 11, 9223372036854775807, 5.25, 211.875, NULL, '2026-08-17'),
  (4, NULL, 7, 1.7976931348623157e308, 294.875, '5', '2026-03-12'),
  (5, 1, 4, NULL, 178.375, 'a%', '2026-01-11'),
  (6, 11, 5, 1.625, 322.625, NULL, '2026-03-15'),
  (7, NULL, 9223372036854775806, 1e300, 0.0, 'é', NULL),
  (8, -9223372036854775808, -2, -1e300, 0.0, 'É', '2026-03-15'),
  (9, NULL, 5, 0.25, 308.0, NULL, NULL),
  (10, NULL, -3, 4.25, NULL, NULL, '2026-02-18'),
  (11, 10, NULL, 5.0, 0.0, '1e3', '2026-07-12'),
  (12, 1, -9223372036854775808, 1.7976931348623157e308, 0.0, '-0', '2026-05-10'),
  (13, 10, NULL, 1.7976931348623157e308, 62.125, 'abc', '2026-05-15'),
  (14, NULL, 2, 0.625, 0.0, '-0', NULL),
  (15, -9223372036854775808, 10, NULL, -58.125, NULL, NULL),
  (16, -1, NULL, 5.125, 411.0, 'a%', '2026-08-11'),
  (17, -9223372036854775808, 0, 5000000000000000.0, -57.375, '5.0', '2026-01-18'),
  (18, 5, -2, 0.5, 0.0, 'abc', '2026-03-12'),
  (19, 1, 9223372036854775806, 0.0, 0.0, '5', '2026-01-12'),
  (20, NULL, 0, 1e16, 0.0, '', '2026-09-15'),
  (21, 9007199254740993, 9, 0.25, NULL, '', '2026-01-12'),
  (22, -9223372036854775808, -1, 6.5, 106.875, '5', '2026-01-10'),
  (23, 2, 3, 5000000000000000.0, 3.25, '', '2026-02-11'),
  (24, NULL, 9007199254740992, 2.25, -57.875, 'é', '2026-03-12'),
  (25, 3, NULL, 0.5, 0.0, '1e3', '2026-01-15'),
  (26, 1, 9007199254740991, 1e300, 20.25, '-0', '2026-03-12'),
  (27, 5, 10, 4.875, 240.75, 'é', '2026-06-12'),
  (28, 5, -1, 5000000000000000.0, 113.625, 'É', NULL),
  (29, -9223372036854775808, 1, 5000000000000000.0, 0.0, '-0', NULL),
  (30, 5, -1, 1e16, 0.0, '05', '2026-01-16'),
  (31, 6, 5, NULL, 0.0, '05', '2026-01-13'),
  (32, 10, 9007199254740993, 0.0, 97.75, 'É', NULL),
  (33, 1, 0, 4.5, 347.625, '-0', '2026-02-11'),
  (34, -4, NULL, 3.875, 339.875, '05', NULL),
  (35, NULL, -1, NULL, 221.375, '5', '2026-07-13'),
  (36, -9223372036854775808, 9223372036854775806, 3.0, 127.5, 'É', '2026-06-11'),
  (37, -2, 9007199254740992, 6.125, 98.75, NULL, '2026-04-13'),
  (38, -9223372036854775808, 3, 0.0, -89.125, '', '2026-07-18'),
  (39, 1, NULL, 4.25, NULL, NULL, '2026-05-11'),
  (40, 1, 5, 7.0, 0.0, ' 5', '2026-05-17'),
  (41, 12, 9007199254740991, 1e-300, 79.0, 'Abc', '2026-01-17'),
  (42, NULL, 5, 0.0, NULL, 'É', '2026-05-14'),
  (43, -9223372036854775808, 1, 1.875, 259.0, 'Abc', '2026-05-13'),
  (44, NULL, 0, 5000000000000000.0, NULL, '5', NULL),
  (45, 11, NULL, 5000000000000000.0, -2.625, '-0', '2026-07-18'),
  (46, NULL, 9007199254740992, 6.0, 345.5, 'a%', '2026-02-11');"####,
        r####"SELECT s, avg(r), count(*) FROM e WHERE NULL IS NULL GROUP BY s ORDER BY 1, 2, 3"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (1, 11, 6, 0.5, 0.0, NULL, NULL),
  (2, 0, -5, 1e-300, 0.0, 'Abc', '2026-09-17'),
  (3, -3, NULL, NULL, 72.5, '', '2026-07-15'),
  (4, 10, 8, 9007199254740992.0, 95.0, '', '2026-01-10'),
  (5, 9007199254740991, 2, 0.0, NULL, NULL, '2026-06-14'),
  (6, -9007199254740993, -3, 5.0, -81.625, 'Abc', '2026-07-11'),
  (7, 9007199254740993, 2, 1e-300, 0.0, '5', '2026-02-12'),
  (8, 10, 3, NULL, 353.125, '5', '2026-08-14'),
  (9, 1, -5, 0.0, 293.375, 'a%', '2026-01-15'),
  (10, 2, 9223372036854775807, 9007199254740994.0, -54.0, 'é', NULL),
  (11, 10, 9007199254740993, -1e300, 0.0, 'Abc', '2026-07-18'),
  (12, 1, 10, 5.0, 0.0, 'a%', '2026-03-10'),
  (13, 1, 1, 0.375, 336.0, '05', '2026-04-13'),
  (14, 5, NULL, 1.7976931348623157e308, 242.5, NULL, '2026-03-18'),
  (15, 5, 2, NULL, -82.75, 'É', '2026-05-15'),
  (16, 5, -9007199254740993, 0.0, 110.0, ' 5', '2026-04-17'),
  (17, -2, 11, NULL, 103.125, '5', '2026-04-14'),
  (18, 10, 2, NULL, -58.5, NULL, '2026-08-16'),
  (19, 1, 1, 0.0, 387.75, '1e3', '2026-02-17'),
  (20, -9007199254740993, 9223372036854775807, 0.125, -35.0, 'abc', NULL),
  (21, -9007199254740993, 0, 5000000000000000.0, NULL, ' 5', NULL),
  (22, 9007199254740993, 4, 1.7976931348623157e308, 264.875, '', '2026-08-11'),
  (23, NULL, 0, 1.75, 309.375, '5', '2026-03-16'),
  (24, 10, -9007199254740993, 0.0, 410.0, ' 5', NULL),
  (25, 10, 9007199254740991, NULL, 69.125, ' 5', '2026-01-12'),
  (26, 9223372036854775807, 9223372036854775807, 1e300, 298.375, ' 5', '2026-06-13'),
  (27, -9007199254740993, 8, 1e-300, 0.0, 'é', '2026-02-10'),
  (28, 12, 12, NULL, NULL, '1e3', '2026-06-18'),
  (29, 10, 10, 0.0, 85.25, 'É', NULL),
  (30, NULL, 5, 1.7976931348623157e308, 179.0, 'abc', '2026-03-15'),
  (31, 2, 7, 7.625, 260.25, 'é', '2026-05-15'),
  (32, 10, NULL, 4.25, 347.125, '05', '2026-08-17'),
  (33, 9223372036854775806, 9007199254740992, NULL, NULL, NULL, NULL),
  (34, 5, NULL, 5000000000000000.0, 225.375, '-0', NULL),
  (35, 9007199254740993, 4, 0.5, NULL, 'Abc', '2026-04-13'),
  (36, 6, 9007199254740992, 0.0, 189.0, ' 5', '2026-01-16'),
  (37, 1, 9007199254740993, 0.1, 0.0, 'é', NULL),
  (38, 9007199254740991, NULL, 2.5, NULL, '5', '2026-03-11'),
  (39, 10, 9007199254740992, 9007199254740994.0, 140.75, ' 5', '2026-05-11'),
  (40, NULL, 13, 3.5, -21.5, '', '2026-09-12'),
  (41, -9223372036854775808, 9223372036854775806, 9007199254740994.0, 259.25, 'abc', '2026-05-15'),
  (42, 4611686018427387904, -1, -1e300, 267.625, 'a%', '2026-03-11'),
  (43, 2, -2, 1e300, 208.125, 'é', '2026-02-10'),
  (44, NULL, 0, 6.875, 359.375, 'abc', '2026-01-18'),
  (45, NULL, -9223372036854775808, 1.5, 120.0, '', '2026-04-10'),
  (46, 10, 14, 1.25, -98.125, '1e3', '2026-06-15');"####,
        r####"SELECT count(*), avg(id), avg(r) FROM e WHERE id > i"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (1, -9007199254740993, 9223372036854775807, 0.0, 128.0, '5', '2026-07-15'),
  (2, 9007199254740993, NULL, 4.375, 333.375, NULL, '2026-07-14'),
  (3, 2, -9223372036854775808, 9007199254740992.0, -3.25, '05', NULL),
  (4, 1, NULL, 3.125, 0.0, ' 5', '2026-02-18'),
  (5, 8, 0, -1e300, 286.75, NULL, '2026-06-16'),
  (6, 9007199254740992, 0, 5.75, -66.625, '05', '2026-07-10'),
  (7, -4, 14, 9007199254740994.0, 295.375, '1e3', '2026-02-15'),
  (8, -9007199254740993, 0, NULL, -29.375, NULL, '2026-09-12'),
  (9, 9007199254740993, 9223372036854775807, 5.0, -81.375, NULL, '2026-01-14'),
  (10, 2, 11, 0.625, 74.875, '5', '2026-03-13'),
  (11, 1, 9223372036854775806, 7.25, 58.625, 'É', '2026-07-18'),
  (12, NULL, 0, 1.375, -56.875, 'a%', '2026-02-15'),
  (13, 2, 10, 9007199254740994.0, 314.25, 'Abc', '2026-08-16'),
  (14, 11, -1, 1.75, 94.25, ' 5', NULL),
  (15, -9007199254740993, NULL, NULL, 102.25, NULL, '2026-01-11'),
  (16, 9007199254740993, 14, 1e-300, 208.125, 'Abc', '2026-07-16'),
  (17, 2, -1, 0.125, 42.375, NULL, '2026-03-14'),
  (18, 1, NULL, 0.0, NULL, 'a%', '2026-02-18'),
  (19, NULL, 7, 1e-300, 354.75, '1e3', '2026-01-18'),
  (20, 4, 13, 5.0, 76.0, NULL, '2026-01-18'),
  (21, 2, -3, 5.125, 122.375, '5.0', '2026-01-16'),
  (22, -9007199254740993, 6, 3.0, NULL, '5.0', '2026-09-16'),
  (23, 9007199254740993, 1, 0.1, 406.25, NULL, NULL),
  (24, 2, -9007199254740993, NULL, 352.5, 'Abc', '2026-01-15'),
  (25, 1, NULL, 5000000000000000.0, NULL, 'é', '2026-09-10'),
  (26, 1, NULL, 3.0, 135.625, 'É', '2026-01-11'),
  (27, 9007199254740992, 1, 1e300, 327.0, NULL, '2026-06-13'),
  (28, 8, -9007199254740993, NULL, -25.625, 'Abc', '2026-09-15'),
  (29, -9007199254740993, 1, 1e16, -81.875, 'É', '2026-02-17'),
  (30, 9007199254740993, -1, NULL, 245.625, 'abc', '2026-02-16'),
  (31, 2, -5, 9007199254740994.0, 366.125, '', '2026-09-17'),
  (32, 1, 6, 1.0, 153.75, NULL, '2026-08-11'),
  (33, 5, 9223372036854775807, 1e300, 8.875, '05', NULL),
  (34, 9223372036854775806, 5, 3.5, 18.0, ' 5', '2026-07-11'),
  (35, NULL, -3, 0.0, 254.5, NULL, NULL),
  (36, -9007199254740993, 2, NULL, -10.625, 'É', '2026-02-14'),
  (37, 9007199254740993, -2, 3.5, 0.0, '5', '2026-04-10'),
  (38, 2, 5, 1.0, 130.875, '', '2026-04-11'),
  (39, 1, -9223372036854775808, 3.25, 0.0, 'é', '2026-02-13'),
  (40, 10, 9223372036854775806, 5.375, 32.625, '-0', '2026-02-18'),
  (41, 5, 0, 1.25, 115.625, 'é', '2026-06-11'),
  (42, NULL, 9223372036854775806, 0.0, -96.625, '5.0', '2026-01-14'),
  (43, -9007199254740993, -9007199254740993, -1e300, 388.5, '5', '2026-03-13'),
  (44, 9007199254740993, 0, 1e16, NULL, '5.0', '2026-08-11'),
  (45, 2, NULL, 0.0, -56.875, '-0', NULL),
  (46, 1, 6, 1.7976931348623157e308, -52.25, NULL, '2026-02-11'),
  (47, -9223372036854775808, 5, 7.875, 11.5, '-0', '2026-08-12'),
  (48, 10, -1, 1e-300, 319.375, '5', '2026-07-18'),
  (49, 0, 11, 2.875, 411.125, 'É', '2026-08-17'),
  (50, 10, NULL, 1e300, -86.375, 'abc', '2026-03-16'),
  (51, NULL, -2, -1e300, 339.375, 'abc', '2026-02-17'),
  (52, 2, -2, 5.875, -54.625, 'a%', '2026-02-11'),
  (53, 1, -1, NULL, NULL, '-0', '2026-02-18'),
  (54, 1, 0, 0.0, -81.0, '-0', '2026-02-16'),
  (55, 6, -9007199254740993, NULL, 97.5, 'É', '2026-04-12');"####,
        r####"SELECT count(*), max(id), sum(r) FROM e WHERE NOT ('Abc' > t)"####,
    ),
    (
        r####"CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (1, 2, 14, -1e300, 39.75, '5', NULL),
  (2, 9223372036854775806, 9007199254740992, 1.7976931348623157e308, 11.0, '1e3', '2026-08-13'),
  (3, 9007199254740992, -3, 5.0, 0.0, ' 5', '2026-02-12'),
  (4, 9007199254740991, NULL, 0.0, 32.875, '', NULL),
  (5, -9223372036854775808, 5, 0.5, 95.125, '', NULL),
  (6, 10, 9007199254740993, 9007199254740994.0, NULL, '', '2026-09-16'),
  (7, -1, 7, 9007199254740994.0, -58.0, '-0', NULL),
  (8, 2, NULL, 1e16, 410.5, '1e3', NULL),
  (9, 2, 1, 6.375, 96.5, 'É', '2026-03-13'),
  (10, 9007199254740992, 3, NULL, 275.25, '5.0', NULL),
  (11, 9007199254740993, 13, 4.0, 118.875, NULL, '2026-02-14'),
  (12, -9223372036854775808, 1, 1e-300, -79.375, '5', '2026-05-10'),
  (13, 0, 1, 3.5, -77.375, ' 5', '2026-09-16'),
  (14, -1, -1, 5.625, 0.0, NULL, '2026-03-12'),
  (15, 2, 1, NULL, 0.0, NULL, '2026-02-15'),
  (16, 1, 9223372036854775807, 1e300, 0.0, NULL, '2026-07-13'),
  (17, 9007199254740992, -9223372036854775808, 2.75, 197.375, 'É', '2026-02-13'),
  (18, 2, 10, 1e-300, 106.375, '', '2026-01-12'),
  (19, -9223372036854775808, 2, 6.75, 0.0, 'abc', '2026-07-12'),
  (20, 9007199254740992, 0, 1e-300, NULL, NULL, '2026-05-11'),
  (21, -1, 9007199254740992, 3.625, 206.0, '05', NULL),
  (22, 2, -1, 1.375, 314.125, ' 5', NULL),
  (23, 10, -5, 3.0, -78.125, '', '2026-09-14'),
  (24, 9007199254740992, 5, 6.375, 0.0, 'abc', '2026-02-10'),
  (25, NULL, 0, 0.5, 0.0, NULL, '2026-01-16'),
  (26, -9223372036854775808, -5, 0.0, -95.125, '', '2026-08-17'),
  (27, 9223372036854775807, 10, 1.25, -71.25, '-0', NULL),
  (28, -1, 10, NULL, 105.375, 'é', '2026-06-10'),
  (29, 2, 9007199254740992, 4.75, 316.75, '05', '2026-09-14'),
  (30, NULL, 5, NULL, 0.0, 'a%', '2026-02-11'),
  (31, 9007199254740992, 9007199254740993, 5000000000000000.0, 126.5, '05', '2026-01-15'),
  (32, 4611686018427387904, 8, NULL, 33.125, 'Abc', NULL),
  (33, -9223372036854775808, -9007199254740993, 6.125, 188.625, 'a%', '2026-01-16'),
  (34, NULL, 5, 7.5, 161.375, '-0', NULL),
  (35, -1, -4, 4.75, 47.0, 'é', NULL),
  (36, 2, NULL, 1e-300, 392.125, 'É', '2026-01-11'),
  (37, 10, 5, 0.1, 54.375, '-0', '2026-06-15'),
  (38, 9007199254740992, -1, 5000000000000000.0, 238.875, '', '2026-08-15'),
  (39, -2, 14, 0.0, 0.0, '', '2026-01-17'),
  (40, -9223372036854775808, 1, 0.875, 144.75, NULL, NULL),
  (41, 10, 11, 7.25, -3.5, 'É', '2026-08-12'),
  (42, -1, 4611686018427387904, 0.0, 0.0, '1e3', NULL),
  (43, 2, 2, NULL, 58.625, '1e3', '2026-09-18'),
  (44, 2, 4611686018427387904, 2.375, 189.125, 'é', NULL),
  (45, 9007199254740992, 10, 5.0, 352.5, NULL, '2026-08-18'),
  (46, -1, 9007199254740991, 9007199254740994.0, 86.375, NULL, '2026-02-16'),
  (47, 4611686018427387904, 9007199254740993, 0.1, 280.75, '-0', '2026-06-11'),
  (48, 12, 5, 5.0, 102.125, '-0', '2026-09-11'),
  (49, -1, -1, NULL, -34.5, 'a%', '2026-03-10'),
  (50, 2, NULL, 1e-300, 52.125, 'É', '2026-04-17'),
  (51, 9007199254740991, -2, NULL, 203.0, '5', '2026-08-14'),
  (52, 10, NULL, 0.0, NULL, 'abc', '2026-06-12'),
  (53, 7, 2, 5.75, NULL, '05', '2026-03-15'),
  (54, -9223372036854775808, 10, -1e300, 104.375, ' 5', '2026-08-10'),
  (55, 9, 1, 0.0, 354.75, '-0', '2026-05-12'),
  (56, -1, 9007199254740991, 9007199254740992.0, 0.0, '05', '2026-08-10'),
  (57, 0, 4, 7.125, 185.75, '1e3', '2026-01-18'),
  (58, 0, 9223372036854775807, 1.75, 149.5, NULL, '2026-01-10');"####,
        r####"SELECT count(*), min(s), sum(r) FROM e WHERE ' 5' IS NOT NULL"####,
    ),
];

fn run_findings(cases: &[(&str, &str)], tag: &str) -> Tally {
    let mut t = Tally::default();
    for (n, (setup, sql)) in cases.iter().enumerate() {
        let dir = scratch(&format!("{tag}{n}"));
        let db = Database::open(dir.join("f.db")).unwrap();
        db.execute_batch(setup).unwrap();
        diff(&db, sql, &[], &mut t);
        let _ = std::fs::remove_dir_all(dir);
    }
    t
}

#[test]
fn the_findings_of_the_soak_on_sum_and_avg_answer_as_sqlite_does() {
    let t = run_findings(&SOAK_FINDINGS, "soakfind");
    eprintln!("routed {} of {}", t.routed, t.routed + t.kept);
    assert!(
        t.routed > 0,
        "no finding reached the copy: they test nothing"
    );
}

/// DuckDB's `common_subplan` step gave a wrong answer where one join stands twice in a statement, so the copy runs
/// without it (`closed_config`, duckdb/duckdb#30706). The first case is the finding of the soak, seed 206210337.
#[test]
fn a_join_that_stands_twice_answers_as_sqlite_does() {
    let setup = r#"CREATE TABLE b (id INTEGER PRIMARY KEY, x INTEGER, s TEXT);
INSERT INTO b VALUES (4, 5, 'user');
CREATE TABLE v (i TEXT);
INSERT INTO v VALUES (' 5'), ('duckdb');"#;
    let t = run_findings(
        &[
            (
                setup,
                "SELECT a.s FROM b RIGHT JOIN b AS a ON b.id = a.x LEFT JOIN (SELECT i FROM b RIGHT JOIN b AS a ON b.id = a.x, v) ON b.x",
            ),
            (
                setup,
                "SELECT a.id FROM b AS a LEFT JOIN b ON b.id = a.x LEFT JOIN (SELECT i FROM b AS a LEFT JOIN b ON b.id = a.x, v) AS d ON b.x <> 0",
            ),
        ],
        "subplan",
    );
    assert_eq!(t.routed, 2, "a case no longer reaches the copy");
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
        if sql.contains("i = j + r") || sql.contains("j + r = i") || sql.ends_with("FROM t1") {
            assert_eq!(routed.engine, Engine::Sqlite, "{sql} must stay on SQLite");
        }
        // `t2.w` is an INTEGER, whatever `w` is in `t1` (#857)
        if sql.ends_with("FROM t2") {
            assert_eq!(routed.engine, Engine::DuckDb, "{}", routed.reason);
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
    /// Statements counted in `cases` but compared with nothing: SQLite did not finish them.
    timed_out: usize,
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

/// The grammar's part of one batch of the soak: its differences go to `findings` as `soak_batch`'s do.
fn grammar_batch(seed: u64, statements: u64, findings: &std::path::Path, st: &mut Soak) {
    use std::io::Write;
    let mut g = grammar::Stats {
        distinct: std::mem::take(&mut st.distinct),
        ..Default::default()
    };
    grammar::batch(seed, statements, false, &mut g, &mut |f| {
        if f.repeat {
            println!(
                "MISMATCH seed={seed} statement={} repeat-shape grammar",
                f.statement
            );
            return;
        }
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(findings)
            .unwrap();
        writeln!(file, "=== NEW SHAPE ===\n{}", f.report).unwrap();
        println!("SHAPE {}", f.shape);
        println!(
            "MISMATCH seed={seed} statement={} new-shape grammar",
            f.statement
        );
    });
    println!(
        "GRAMMAR seed={seed} routed_with_filter={} routed_with_with={} routed_compound={} skipped_as_too_slow={}",
        g.filtered, g.with, g.compound, g.timed_out
    );
    st.cases += g.cases;
    st.routed += g.routed;
    st.kept += g.kept;
    st.timed_out += g.timed_out;
    st.mismatches += g.mismatches;
    st.distinct = g.distinct;
}

/// The window functions' part of one batch of the soak.
fn window_batch(seed: u64, statements: u64, findings: &std::path::Path, st: &mut Soak) {
    use std::io::Write;
    let dir = scratch(&format!("soakw{seed}"));
    let db = Database::open(dir.join("w.db")).unwrap();
    db.execute_batch(FUZZ_SCHEMA).unwrap();
    let mut g = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let routed = st.routed;
    for n in 0..statements {
        // a few rows of small values, then edges beside them
        if n % 100 == 0 {
            db.execute_batch(
                "DELETE FROM e; DELETE FROM f; \
                 INSERT INTO e (i, j, r, s, t) VALUES (1, 2, 0.5, -0.0, '05'), (1, 3, 0.1, 2.5, ''), \
                 (5, 0, 0.2, 1.0, 'a'), (NULL, 2, 1e16, 0.1, 'b'); \
                 INSERT INTO f (i, j) VALUES ('05', 0.5), ('a', 5.0), (NULL, NULL);",
            )
            .unwrap();
            if n % 200 == 100 {
                fuzz_data(&db, &mut g, 25);
            }
        }
        let sql = window_shape(&mut g);
        st.cases += 1;
        match check(&db, &sql, &[]) {
            Outcome::Routed => st.routed += 1,
            Outcome::Kept => st.kept += 1,
            Outcome::Refused => {}
            Outcome::Mismatch(why) => {
                st.mismatches += 1;
                st.distinct.insert(shape(&sql));
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(findings)
                    .unwrap();
                writeln!(file, "=== seed {seed} statement {n}, window ===\n{why}").unwrap();
                println!("MISMATCH seed={seed} statement={n} window {why}");
                break;
            }
        }
    }
    println!(
        "WINDOWS seed={seed} statements={statements} routed={}",
        st.routed - routed
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Seeds `HUMEMDB_SOAK_FIRST_SEED`, +1, ... for `HUMEMDB_SOAK_SECONDS` (default 60), each a batch of
/// `HUMEMDB_SOAK_STATEMENTS` (default 2000): four fifths by grammar, one fifth from `statement`, and half
/// as many again with window functions. Prints
/// `BATCH seed=N` for every batch and one `FINAL` line. Each part of a batch stops at its first mismatch
/// (shrunk into `HUMEMDB_SOAK_FINDINGS`) and the run goes on with the next seed. Run with `--ignored`.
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
        grammar_batch(seed, statements - statements / 5, &findings, &mut st);
        soak_batch(seed, statements / 5, &findings, &mut st);
        window_batch(seed, statements / 2, &findings, &mut st);
        seed += 1;
    }
    println!(
        "FINAL cases={} skipped_as_too_slow={} routed={} batches={} seeds={first}..{seed} mismatches={} distinct_mismatches={} seconds={}",
        st.cases,
        st.timed_out,
        st.routed,
        st.batches,
        st.mismatches,
        st.distinct.len(),
        start.elapsed().as_secs()
    );
    // a run that never reached the copy proves nothing (the short fuzz has the same guard)
    assert!(
        st.routed > 0 && st.routed * 25 >= st.routed + st.kept,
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
    // the plain DuckDB `sum`, as hand-written SQL, against SQLite's (the router keeps `sum` of a REAL on SQLite, #678)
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
        // a count written as text is text (#857)
        (
            "SELECT id FROM e WHERE (SELECT count(*) || 'a' FROM e) = '6a' ORDER BY 1",
            vec![],
        ),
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

// ---------------------------------------------------------------------------------------------
// the forms of #627: integer sum, integer division, decimal literals, aliases of a derived table
// ---------------------------------------------------------------------------------------------

/// Which form of #627 a statement of the generator holds (each was refused before it), or `None`.
fn form_of(sql: &str) -> Option<&'static str> {
    let b = sql.as_bytes();
    let decimal = (1..b.len().saturating_sub(1)).any(|k| {
        (b[k] == b'.' && b[k - 1].is_ascii_digit() && b[k + 1].is_ascii_digit())
            || ((b[k] == b'e')
                && b[k - 1].is_ascii_digit()
                && (b[k + 1] == b'-' || b[k + 1].is_ascii_digit()))
    });
    if sql.contains(" / ") {
        Some("division")
    } else if decimal {
        Some("decimal")
    } else if sql.contains(" c0") || sql.contains("c0,") || sql.contains("AS c0") {
        Some("alias")
    } else if ["sum(i)", "sum(j)", "sum(id)"]
        .iter()
        .any(|f| sql.contains(f))
    {
        Some("int sum")
    } else {
        None
    }
}

/// `HUMEMDB_DIFF_SEEDS` seeds of `HUMEMDB_DIFF_STATEMENTS` statements of the forms of #627 only (arms 10 to 13
/// of `statement`), each form counted: how many reached the copy and how many both engines refused.
#[test]
fn the_forms_of_627_answer_as_sqlite_does_and_reach_the_copy() {
    let statements = env_num("HUMEMDB_DIFF_STATEMENTS", 300);
    let mut per: std::collections::BTreeMap<&str, (usize, usize, usize)> = Default::default();
    for seed in seeds() {
        let dir = scratch(&format!("f627-{seed}"));
        let db = Database::open(dir.join("f.db")).unwrap();
        db.execute_batch(FUZZ_SCHEMA).unwrap();
        let mut g = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        fuzz_data(&db, &mut g, 40);
        let mut n = 0;
        while n < statements {
            if n % 50 == 49 {
                fuzz_data(&db, &mut g, 3);
            }
            let (sql, params) = statement(&mut g);
            let Some(form) = form_of(&sql) else { continue };
            n += 1;
            let e = per.entry(form).or_default();
            match check(&db, &sql, &params) {
                Outcome::Routed => e.0 += 1,
                Outcome::Kept => e.1 += 1,
                Outcome::Refused => e.2 += 1,
                Outcome::Mismatch(m) => panic!("{m}"),
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }
    for (form, (routed, kept, refused)) in &per {
        eprintln!("FORM {form}: routed {routed} kept {kept} both refused {refused}");
        assert!(
            *routed > 0,
            "no statement of the form `{form}` reached the copy: it tests nothing"
        );
    }
    assert_eq!(per.len(), 4, "a form was never generated: {per:?}");
}

/// The edge values of the forms, each on both engines. `true`: the statement must reach the copy.
#[test]
fn the_edge_values_of_627_answer_as_sqlite_does() {
    let dir = scratch("e627");
    let db = Database::open(dir.join("e.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, k INTEGER);
         INSERT INTO e (i, j, r, k) VALUES
           (7, 2, 0.5, 1), (-7, 2, 1.5, 1), (7, -2, 2.5, 2), (-7, -2, 3.5, 2), (5, 0, 4.5, 3), (0, 0, 5.5, 3),
           (NULL, 3, NULL, 4), (3, NULL, 0.1, 4), (9223372036854775807, 1, 0.2, 5), (-9223372036854775807, 1, 0.3, 5),
           (4611686018427387904, 1, 0.4, 6), (4611686018427387904, 1, 0.6, 6), (-9223372036854775807, -1, 9007199254740992.0, 7);",
    )
    .unwrap();
    let db2 = Database::open(dir.join("o.db")).unwrap();
    db2.execute_batch(
        "CREATE TABLE o (i INTEGER);
         INSERT INTO o VALUES (9223372036854775807), (1), (-1);
         CREATE TABLE m (i INTEGER);
         INSERT INTO m VALUES (-4611686018427387903), (-1), (NULL);
         CREATE TABLE z (i INTEGER);
         CREATE TABLE w (id INTEGER PRIMARY KEY, r REAL, s REAL);
         INSERT INTO w (r, s) VALUES (9007199254740992.0, 1.5), (5.0, 4.0), (-5.0, NULL), (0.5, 0.25);
         CREATE TABLE n (i INTEGER, j INTEGER);
         INSERT INTO n VALUES (-9223372036854775808, -1), (6, 4), (10000000000000001, 1);",
    )
    .unwrap();
    let want_routed = |db: &Database, sql: &str, p: &[Value], routed: bool| match check(db, sql, p)
    {
        Outcome::Routed => assert!(routed, "reached the copy, which was not expected: {sql}"),
        Outcome::Kept => assert!(!routed, "stayed on SQLite, which was not expected: {sql}"),
        Outcome::Refused => assert!(!routed, "both engines refuse it: {sql}"),
        Outcome::Mismatch(m) => panic!("{m}"),
    };
    // sum of an INTEGER column: a partial sum that overflows raises in SQLite whatever the order, even when
    // the whole sum fits (MAX, 1, -1)
    want_routed(&db2, "SELECT sum(i) FROM o", &[], false);
    want_routed(&db2, "SELECT sum(i) FROM m", &[], true);
    want_routed(&db2, "SELECT sum(i) FROM z", &[], true);
    want_routed(
        &db,
        "SELECT k, sum(i) FROM e GROUP BY k ORDER BY 1",
        &[],
        false,
    );
    want_routed(
        &db,
        "SELECT sum(i), sum(j), count(*) FROM e WHERE id < 7",
        &[],
        true,
    );
    want_routed(
        &db,
        "SELECT k, sum(j) FROM e GROUP BY k HAVING sum(j) > 1 ORDER BY 1",
        &[],
        true,
    );
    // 2^62 + 2^62 overflows in SQLite, which raises; MAX + -MAX does not, but the copy cannot tell and raises
    want_routed(&db, "SELECT sum(i) FROM e WHERE k = 6", &[], false);
    want_routed(&db, "SELECT sum(i) FROM e WHERE k = 5", &[], false);
    // division
    for sql in [
        "SELECT i / j, id FROM e ORDER BY 2",
        "SELECT id FROM e WHERE i / j < 0 ORDER BY 1",
        "SELECT i / 2, i / -2, -i / 2, 7 / j FROM e ORDER BY id",
        "SELECT i * 2 / j / 3, i / (j - 1), i + j / 2 FROM e WHERE id < 7 ORDER BY id",
        "SELECT k, max(i / j), min(i / j) FROM e WHERE id < 7 GROUP BY k ORDER BY 1",
        "SELECT count(*) FROM e WHERE i / j = 3",
    ] {
        want_routed(&db, sql, &[], true);
    }
    // MIN / -1 is a REAL in SQLite and raises in DuckDB: it must answer as SQLite
    want_routed(&db, "SELECT (-9223372036854775807 - 1) / -1", &[], false);
    want_routed(&db2, "SELECT i / j FROM n", &[], false);
    want_routed(&db2, "SELECT i / j FROM n WHERE i > 0", &[], true);
    // a literal of 1e16 is no safe decimal: the integer 10^16 + 1 is not 1e16 exactly in SQLite, and is in DuckDB's DOUBLE
    want_routed(&db2, "SELECT i FROM n WHERE i = 1e16", &[], false);
    want_routed(&db2, "SELECT i FROM n WHERE i > 1e15 + 1", &[], false);
    want_routed(&db2, "SELECT i FROM n WHERE i > 0.5", &[], true);
    want_routed(
        &db,
        "SELECT i / ? FROM e WHERE id < 7 ORDER BY id",
        &[int(3)],
        true,
    );
    want_routed(
        &db,
        "SELECT i / ? FROM e WHERE id < 7 ORDER BY id",
        &[Value::Real(2.0)],
        false,
    );
    // a REAL beside `/` divides alike; a text keeps SQLite's division
    want_routed(&db, "SELECT r / 2 FROM e ORDER BY id", &[], true);
    want_routed(&db, "SELECT i / 2.0 FROM e ORDER BY id", &[], true);
    want_routed(&db, "SELECT i / '2' FROM e ORDER BY id", &[], false);
    want_routed(&db, "SELECT i % 2 FROM e ORDER BY id", &[], false);
    // decimal literals
    for sql in [
        "SELECT 0.1 + 0.2 = 0.3, 0.1 + 0.2, 0.1 * 3, 1.0, 5e-1, 1e2, 2.5e-3",
        "SELECT id FROM e WHERE r > 0.25 ORDER BY 1",
        "SELECT id FROM e WHERE r = 0.1 ORDER BY 1",
        "SELECT id FROM e WHERE 0.1 + 0.2 > r ORDER BY 1",
        "SELECT id FROM e WHERE r BETWEEN 0.25 AND 4.5 ORDER BY 1",
        "SELECT id, r * 0.1, r + 1e-3 FROM e ORDER BY 1",
        "SELECT id FROM e WHERE i > 0.5 ORDER BY 1",
        "SELECT id FROM e WHERE i = 4611686018427387904.0 ORDER BY 1",
    ] {
        match check(&db, sql, &[]) {
            Outcome::Mismatch(m) => panic!("{m}"),
            Outcome::Routed => {}
            _ => eprintln!("on SQLite: {sql}"),
        }
    }
    want_routed(&db, "SELECT 0.1 + 0.2 = 0.3, 0.1 * 3", &[], true);
    want_routed(&db, "SELECT id FROM e WHERE r > 0.25 ORDER BY 1", &[], true);
    want_routed(&db, "SELECT id FROM e WHERE i > 0.5 ORDER BY 1", &[], true);
    // not a safe literal: 16 digits, an exponent past 22, a REAL beside a large integer
    want_routed(
        &db,
        "SELECT id FROM e WHERE r = 9007199254740993.0 ORDER BY 1",
        &[],
        false,
    );
    want_routed(
        &db,
        "SELECT id FROM e WHERE r < 123456789012345.6 ORDER BY 1",
        &[],
        false,
    );
    want_routed(
        &db,
        "SELECT id FROM e WHERE r < 1e300 ORDER BY 1",
        &[],
        false,
    );
    want_routed(
        &db,
        "SELECT id FROM e WHERE i = 4611686018427387904.0 ORDER BY 1",
        &[],
        false,
    );
    want_routed(
        &db,
        "SELECT id FROM e WHERE i + 0.5 = r ORDER BY 1",
        &[],
        // the sum is a REAL in both engines, and so is `r`
        true,
    );
    // a REAL beside integer arithmetic on constants and parameters (#709): SQLite compares the integer exactly
    let big = int(9_007_199_254_740_991);
    for (sql, p, routed) in [
        (
            "SELECT id FROM w WHERE r = 9007199254740 * 1000 + 993",
            vec![],
            false,
        ),
        ("SELECT id FROM w WHERE r = ? + 2", vec![big.clone()], false),
        (
            "SELECT id FROM w WHERE (? + 2) = r",
            vec![big.clone()],
            false,
        ),
        (
            "SELECT id FROM w WHERE r = -? + 2",
            vec![big.clone()],
            false,
        ),
        (
            "SELECT id FROM w WHERE r BETWEEN 1 AND ? + 2",
            vec![big.clone()],
            false,
        ),
        (
            "SELECT id FROM w WHERE r IN (5, ? + 2)",
            vec![big.clone()],
            false,
        ),
        ("SELECT id FROM w WHERE r > s + 1", vec![], true),
        ("SELECT id FROM w WHERE r > 5", vec![], true),
        ("SELECT id FROM w WHERE r > -5", vec![], true),
        ("SELECT id FROM w WHERE r > -s", vec![], true),
    ] {
        want_routed(&db2, sql, &p, routed);
    }
    // the alias of a derived table
    for (sql, routed) in [
        (
            "SELECT id FROM (SELECT i AS c0, id FROM e) q WHERE c0 > 3 ORDER BY 1",
            true,
        ),
        (
            "SELECT id FROM (SELECT e.i AS c0, e.id FROM e) q WHERE q.c0 > 3 ORDER BY 1",
            true,
        ),
        (
            "SELECT id FROM (SELECT id, i c0 FROM e) q WHERE 3 < c0 ORDER BY 1",
            true,
        ),
        (
            "SELECT count(*), sum(c0) FROM (SELECT i AS c0 FROM e WHERE id < 7) q WHERE c0 <> 0",
            true,
        ),
        (
            "SELECT id FROM (SELECT r AS c1, id FROM e) q WHERE c1 > 2 ORDER BY 1",
            true,
        ),
        (
            "SELECT id FROM (SELECT i AS c0, r AS c1, id FROM e) q WHERE c0 = c1 ORDER BY 1",
            false,
        ),
        // a subquery that renames an INTEGER column to the name of a REAL one, and the reverse: the sum is asked
        // for by the type the column has where it comes from (#857)
        (
            "SELECT sum(r) FROM (SELECT i AS r FROM e WHERE id < 7) q",
            true,
        ),
        (
            "SELECT sum(i) FROM (SELECT r AS i FROM e WHERE id < 7) q",
            true,
        ),
        (
            "SELECT avg(r) FROM (SELECT i AS r FROM e WHERE id < 7) q",
            true,
        ),
        (
            "SELECT sum(c0), avg(c0) FROM (SELECT i AS c0 FROM e WHERE id < 7) q",
            true,
        ),
        (
            "SELECT sum(c1), avg(c1) FROM (SELECT r AS c1 FROM e) q",
            true,
        ),
        (
            "SELECT sum(c1) FROM (SELECT i AS c1, r AS c0 FROM e WHERE id < 7) q, (SELECT r AS c1 FROM e) p",
            false,
        ),
        (
            "SELECT id FROM (SELECT i AS c0, id FROM e) q WHERE c0 = '5' ORDER BY 1",
            false,
        ),
        (
            "SELECT id FROM (SELECT i + 1 AS c0, id FROM e) q WHERE c0 > 3 ORDER BY 1",
            false,
        ),
        (
            "SELECT id FROM (SELECT max(i) AS c0, k AS id FROM e GROUP BY k) q WHERE c0 > 3 ORDER BY 1",
            true,
        ),
        (
            "SELECT id FROM (SELECT i AS c0, id FROM e) q, (SELECT j AS c0 FROM e) p WHERE q.c0 > 3 ORDER BY 1",
            true,
        ),
    ] {
        want_routed(&db, sql, &[], routed);
    }
}

/// `x IN (SELECT y ...)` compares as `=` does: an INTEGER beside a REAL is compared exactly in
/// SQLite and as DOUBLE in DuckDB (9007199254740993 is not 9007199254740992.0), and text beside a number by
/// affinity. Such a statement stays on SQLite; one type on both sides still reaches the copy.
#[test]
fn a_subquery_after_in_answers_as_sqlite_does() {
    let dir = scratch("in_subquery");
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, x INTEGER, y INTEGER, s TEXT);
         INSERT INTO e (i, x, y, s) VALUES (9007199254740993, 9007199254740993, 1, '1'), (9007199254740992, 9007199254740992, 2, '1.0'),
           (5, 5, 5, '5'), (NULL, NULL, NULL, NULL), (-9007199254740993, -9007199254740993, 3, 'a');
         CREATE TABLE u (id INTEGER PRIMARY KEY, r REAL, x REAL, y INTEGER, n INTEGER, w TEXT);
         INSERT INTO u (r, x, y, n, w) VALUES (9007199254740992.0, 9007199254740992.0, 1, 9007199254740993, '1'), (5.0, 5.0, 5, 5, '5.0'),
           (-9007199254740992.0, -9007199254740992.0, 9, 1, '1.0'), (NULL, NULL, NULL, NULL, NULL);",
    )
    .unwrap();
    for (sql, routed) in [
        (
            "SELECT id FROM e WHERE i IN (SELECT r FROM u) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE i NOT IN (SELECT r FROM u WHERE r IS NOT NULL) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE i IN (SELECT DISTINCT r FROM u) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE i IN (SELECT r AS z FROM u) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE i IN (SELECT q.r FROM (SELECT r FROM u) q) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE i IN (SELECT a FROM (SELECT r AS a FROM u) q) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE i IN (SELECT max(r) FROM u) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE i + 0 IN (SELECT r FROM u) ORDER BY id",
            false,
        ),
        (
            "SELECT id, i IN (SELECT r FROM u) FROM e ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM u WHERE r IN (SELECT i FROM e) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM u WHERE r IN (SELECT i / 1 FROM e) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE s IN (SELECT n FROM u) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE s IN (SELECT r FROM u) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE i IN (SELECT w FROM u) ORDER BY id",
            false,
        ),
        (
            "SELECT id FROM e WHERE (i, 1) IN (SELECT r, 1 FROM u) ORDER BY id",
            false,
        ),
        // (`USING` is on no list, so it stays on SQLite whatever the types are)
        ("SELECT e.id FROM e JOIN u USING (x) ORDER BY 1", false),
        (
            "SELECT e.id FROM e LEFT JOIN u USING (y, x) ORDER BY 1",
            false,
        ),
        (
            "SELECT id FROM e WHERE i IN (SELECT n FROM u) ORDER BY id",
            true,
        ),
        (
            "SELECT id FROM e WHERE i IN (SELECT DISTINCT n AS z FROM u WHERE n > 1) ORDER BY id",
            true,
        ),
        (
            "SELECT id FROM e WHERE s IN (SELECT w FROM u) ORDER BY id",
            true,
        ),
        (
            "SELECT id FROM u WHERE r IN (SELECT r FROM u WHERE r > 1) ORDER BY id",
            true,
        ),
        ("SELECT e.id FROM e JOIN u USING (y) ORDER BY 1", false),
    ] {
        match check(&db, sql, &[]) {
            Outcome::Routed => assert!(routed, "reached the copy, which was not expected: {sql}"),
            Outcome::Kept => assert!(
                !routed,
                "stayed on SQLite, which was not expected: {sql}: {}",
                db.query_on(sql, &[], Engine::DuckDb).unwrap().reason
            ),
            Outcome::Refused => panic!("both engines refuse it: {sql}"),
            Outcome::Mismatch(m) => panic!("{m}"),
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

// ---------------------------------------------------------------------------------------------

/// `diff`, but a mismatch is collected, so that one run shows every statement that differs.
fn tally(db: &Database, sql: &str, params: &[Value], t: &mut Tally, bad: &mut Vec<String>) {
    match check(db, sql, params) {
        Outcome::Routed => t.routed += 1,
        Outcome::Kept => t.kept += 1,
        Outcome::Refused => t.refused += 1,
        Outcome::Mismatch(m) => bad.push(m),
    }
}

// ---------------------------------------------------------------------------------------------
// #737 (a REAL operation that has no value is NULL in SQLite and NaN in DuckDB) and #738 (a sum of
// integers that overflows inside an expression)
// ---------------------------------------------------------------------------------------------

const NAN_SETUP: &str =
    "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (1, 3, 1, 1.7976931348623157e308, 0.0, NULL, '2026-03-11'),
  (2, 4, 2, 9e999, 0.0, 'a', '2026-03-12'),
  (3, 5, 3, -9e999, 2.5, 'b', '2026-03-13'),
  (4, 6, 4, 9e999, 9e999, 'a', '2026-03-14'),
  (5, 7, 5, 1.5, -9e999, NULL, '2026-03-15'),
  (6, 8, 6, 2.5, 0.5, 'b', '2026-03-16'),
  (7, 9, 7, NULL, 1.0, 'c', '2026-03-17'),
  (8, 0, 8, 1.7976931348623157e308, 3.0, 'c', '2026-03-18');";

/// Expressions that have no value on some row (`0 * inf`, `inf - inf`, one operation on stored
/// infinities, and the overflow of a single operation), NULL in SQLite.
const NAN_EXPRS: [&str; 12] = [
    "s * (id * r)",
    "(i * r) * s",
    "r - r",
    "r + (s - s)",
    "r * s",
    "s - r",
    "(r * 2) - (r * 2)",
    "-(s * r)",
    "(r + s) * 0",
    "r * -s + 1",
    "s - -r",
    "0.5 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 1e14 * 0",
];

/// `r * NULL` is NULL in every row, and DuckDB still types it DOUBLE: an INTEGER beside it in one column of a
/// compound SELECT, a `CASE`, or a `coalesce` came back as a REAL (found by the soak).
#[test]
fn a_real_times_null_gives_its_type_to_no_integer_beside_it() {
    let dir = scratch("realnull");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, r REAL, t TEXT);
         INSERT INTO e VALUES (1, 3, 0.5, 'a'), (2, NULL, 1.5, 'b'), (3, 4, NULL, NULL), (4, -7, -2.0, 'a')",
    )
    .unwrap();
    let mut t = Tally::default();
    let mut bad = Vec::new();
    for x in [
        "r * NULL",
        "NULL * r",
        "r + NULL",
        "NULL - r",
        "-(r * NULL)",
        "r * ?",
        "1.5 * NULL",
        "r * NULL * 2",
        "i * NULL",
        "NULL * NULL",
        "-NULL",
        "i + ?",
    ] {
        for sql in [
            format!("SELECT i FROM e UNION SELECT {x} FROM e ORDER BY 1"),
            format!("SELECT {x} FROM e UNION ALL SELECT i FROM e ORDER BY 1"),
            format!("SELECT i FROM e EXCEPT SELECT {x} FROM e ORDER BY 1"),
            format!("SELECT r FROM e UNION SELECT {x} FROM e ORDER BY 1"),
            format!("SELECT id, coalesce({x}, i) FROM e ORDER BY 1"),
            format!("SELECT id, coalesce({x}, r) FROM e ORDER BY 1"),
            format!("SELECT id, ifnull({x}, id) FROM e ORDER BY 1"),
            format!("SELECT id, CASE WHEN i > 0 THEN i ELSE {x} END FROM e ORDER BY 1"),
            format!(
                "SELECT t, max(coalesce({x}, i)), sum(coalesce({x}, i)) FROM e GROUP BY t ORDER BY 1"
            ),
            format!("SELECT id, coalesce(v, id) FROM (SELECT id, {x} AS v FROM e) q ORDER BY 1"),
            format!("SELECT id, coalesce(max({x}) OVER (), id) FROM e ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} ORDER BY 1"),
            format!("SELECT id FROM e WHERE NOT ({x}) ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} = 1.5 OR id = 2 ORDER BY 1"),
            format!("SELECT t, sum({x}), avg({x}), count({x}) FROM e GROUP BY t ORDER BY 1"),
            format!("SELECT id, i / ({x}), ({x}) / 2.0, round({x}, 1) FROM e ORDER BY 1"),
            format!("SELECT id, CAST({x} AS INTEGER), ({x}) || t FROM e ORDER BY 1"),
        ] {
            let params = vec![Value::Null; sql.matches('?').count()];
            tally(&db, &sql, &params, &mut t, &mut bad);
        }
    }
    assert!(
        bad.is_empty(),
        "{} statements differ:\n{}",
        bad.len(),
        bad.join("\n")
    );
    assert!(
        t.routed > 50,
        "routed {} kept {} refused {}",
        t.routed,
        t.kept,
        t.refused
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_real_that_has_no_value_is_null_as_in_sqlite_in_every_place_of_737() {
    let dir = scratch("nan737");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(NAN_SETUP).unwrap();
    let mut t = Tally::default();
    let mut bad = Vec::new();
    for x in NAN_EXPRS {
        for sql in [
            format!("SELECT {x}, t FROM e ORDER BY 1, 2"),
            format!("SELECT id, {x} FROM e ORDER BY 2 DESC, 1"),
            format!("SELECT id FROM e WHERE {x} IS NULL ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} IS NOT NULL ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} = {x} ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} >= 0 ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} < 1 ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} BETWEEN -1 AND 1 ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} IN (0.0, 1.0) ORDER BY 1"),
            format!("SELECT count({x}), count(*), min({x}), max({x}) FROM e"),
            format!("SELECT count(DISTINCT {x}) FROM e"),
            format!("SELECT {x}, count(*) FROM e GROUP BY {x} ORDER BY 1, 2"),
            format!("SELECT t, count({x}), max({x}) FROM e GROUP BY t ORDER BY 1"),
            format!("SELECT DISTINCT {x} FROM e ORDER BY 1"),
            format!("SELECT id FROM e ORDER BY {x}, id"),
            format!("SELECT id FROM e ORDER BY {x} DESC, id"),
            format!("SELECT t, sum({x}) FROM e GROUP BY t ORDER BY 1"),
            format!("SELECT t, min({x}) FROM e GROUP BY t HAVING min({x}) IS NOT NULL ORDER BY 1"),
            format!("SELECT ({x}) + i, ({x}) * 2, -({x}) FROM e ORDER BY 1, 2, 3"),
            format!("SELECT id FROM e WHERE {x} > ? ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} IN (SELECT {x} FROM e) ORDER BY 1"),
            format!("SELECT id FROM e WHERE {x} = (SELECT max({x}) FROM e) ORDER BY 1"),
            format!(
                "SELECT a.id, b.id FROM e a JOIN e b ON a.id < b.id WHERE {x} IS NULL ORDER BY 1, 2"
            ),
        ] {
            tally(&db, &sql, &[], &mut t, &mut bad);
        }
    }
    assert!(
        bad.is_empty(),
        "{} statements differ:\n{}",
        bad.len(),
        bad.join("\n")
    );
    eprintln!("routed {} kept {} refused {}", t.routed, t.kept, t.refused);
    assert!(
        t.routed > 0,
        "no statement reached the copy: the test proves nothing"
    );
    // a plain aggregate of a REAL expression with no NaN in sight still goes to DuckDB
    assert!(matches!(
        check(
            &db,
            "SELECT t, sum(s * 2.0), avg(r) FROM e GROUP BY t ORDER BY 1",
            &[]
        ),
        Outcome::Routed | Outcome::Kept
    ));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_findings_of_737_and_738_answer_as_sqlite_does() {
    let schema = "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);";
    let cases: [(&str, &str, &[Value]); 3] = [
        (
            "INSERT INTO e (id, i, j, r, s, t, d) VALUES (109, 9223372036854775807, 6, 1.7976931348623157e308, 0.0, NULL, '2026-03-11');",
            "SELECT (s * (id * r)), t FROM e WHERE s IS NOT NULL ORDER BY 1, 2",
            &[],
        ),
        (
            "INSERT INTO e (id, i, j, r, s, t, d) VALUES (85, 0, -9007199254740993, 1.7976931348623157e308, 383.25, '1e3', '2026-06-12');",
            "SELECT ((j * r) * i), ? FROM e WHERE i <= 2.5e-3 ORDER BY 1, 2",
            &[Value::Integer(2)],
        ),
        (
            "INSERT INTO e (id, i, j, r, s, t, d) VALUES (77, 10, 0, NULL, NULL, '1e3', '2026-02-11'), (78, 9223372036854775807, 9, 0.1, 26.0, '05', '2026-05-14');",
            "SELECT a.id, b.id FROM e a JOIN e b ON a.j <> b.id WHERE (4 * (SELECT sum(i) FROM e)) = ? ORDER BY 1, 2 LIMIT 40",
            &[Value::Integer(3)],
        ),
    ];
    for (n, (rows, sql, params)) in cases.iter().enumerate() {
        let dir = scratch(&format!("f737-{n}"));
        let db = Database::open(dir.join("f.db")).unwrap();
        db.execute_batch(schema).unwrap();
        db.execute_batch(rows).unwrap();
        let mut t = Tally::default();
        diff(&db, sql, params, &mut t);
        let _ = std::fs::remove_dir_all(dir);
    }
}

// #810: an integer product that overflows is a REAL in SQLite (`(-3 * j) * 0` is `-0.0`); DuckDB folds `x * 0` to the
// integer 0 without computing x
#[test]
fn an_overflowing_integer_product_times_a_constant_answers_as_sqlite_does() {
    let schema = "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);";
    let rows = "INSERT INTO e (id, i, j, r, s, t, d) VALUES (56, 9007199254740993, 4611686018427387904, 0.0, 87.0, ' 5', NULL);";
    for (n, sql) in [
        "SELECT ((-3 * j) * 0), NULL FROM e WHERE (SELECT min(t) FROM e) IS NOT NULL ORDER BY 1, 2",
        "SELECT ((-3 * j) * 0) FROM e ORDER BY 1",
        "SELECT -3 * j * 0 FROM e ORDER BY 1",
        "SELECT 0 * (j + j + j) FROM e ORDER BY 1",
        "SELECT id FROM e WHERE (j * 4) * 4 = 3 ORDER BY 1",
    ]
    .iter()
    .enumerate()
    {
        let dir = scratch(&format!("f810-{n}"));
        let db = Database::open(dir.join("f.db")).unwrap();
        db.execute_batch(schema).unwrap();
        db.execute_batch(rows).unwrap();
        let mut t = Tally::default();
        diff(&db, sql, &[], &mut t);
        let _ = std::fs::remove_dir_all(dir);
    }
}

const SUM_SETUP: &str =
    "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e (id, i, j, r, s, t, d) VALUES
  (77, 10, 0, NULL, NULL, '1e3', '2026-02-11'),
  (78, 9223372036854775807, 9, 0.1, 26.0, '05', '2026-05-14'),
  (79, 3, 1, 2.5, 1.0, 'a', '2026-05-15');
CREATE TABLE small (id INTEGER PRIMARY KEY, i INTEGER);
INSERT INTO small VALUES (1, 5), (2, 6), (3, 4611686018427387904);";

#[test]
fn a_sum_of_integers_that_overflows_inside_an_expression_raises_as_sqlite_does() {
    let dir = scratch("sum738");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(SUM_SETUP).unwrap();
    let mut t = Tally::default();
    let mut bad = Vec::new();
    for sql in [
        "SELECT a.id, b.id FROM e a JOIN e b ON a.j <> b.id WHERE (4 * (SELECT sum(i) FROM e)) = 3 ORDER BY 1, 2 LIMIT 40",
        "SELECT id FROM e WHERE (SELECT sum(i) FROM e) > 0 ORDER BY 1",
        "SELECT id FROM e WHERE 0 * id * (SELECT sum(i) FROM e) = 0 ORDER BY 1",
        "SELECT id FROM e WHERE id * 0 * (SELECT sum(i) FROM e) = 0 ORDER BY 1",
        "SELECT id FROM e WHERE (SELECT sum(i) FROM e) * id * 0 = 0 ORDER BY 1",
        "SELECT id FROM e WHERE 4 * id * (SELECT sum(i) FROM e) = 3 ORDER BY 1",
        "SELECT id FROM e WHERE 0 * (id + 1) * ((SELECT sum(i) FROM e) + 1) = 0 ORDER BY 1",
        "SELECT s FROM (SELECT sum(i) AS s FROM e) q WHERE 4 * s = 3",
        "SELECT s FROM (SELECT sum(i) AS s FROM e) q WHERE 0 * s = 1",
        "WITH w AS (SELECT sum(i) AS s FROM e) SELECT s FROM w WHERE 4 * s = 3",
        "WITH w AS (SELECT sum(i) AS s FROM e) SELECT e.id FROM e, w WHERE 4 * w.s = 3 ORDER BY 1",
        "SELECT id, (SELECT sum(i) FROM e) FROM e ORDER BY 1",
        "SELECT id FROM e ORDER BY (SELECT sum(i) FROM e) + id",
        "SELECT t, sum(i) FROM e GROUP BY t HAVING sum(i) > 5 ORDER BY 1",
        "SELECT sum(i) + 1 FROM e",
        "SELECT 4 * sum(i) FROM e",
        "SELECT sum(i) * 2 > 5 FROM e",
        "SELECT sum(i) FROM e",
        "SELECT sum(i) - sum(i) FROM e",
        "SELECT count(*) FROM e WHERE i < (SELECT sum(i) FROM e)",
        "SELECT avg(i), total(i) FROM e",
        "SELECT sum(i) / 2 FROM e",
        // only the product is too large, the sum fits (SQLite turns the overflowing `*` into a REAL)
        "SELECT 4 * sum(i) FROM small",
        "SELECT sum(i) * sum(i) FROM small",
        "SELECT id FROM small WHERE 4 * (SELECT sum(i) FROM small) > 0 ORDER BY 1",
        "SELECT sum(i) + 9223372036854775807 FROM small",
        "SELECT sum(i) * 2 FROM small",
        "SELECT (SELECT sum(i) FROM small) * id FROM small ORDER BY 1",
        "SELECT -sum(i) - 9223372036854775807 FROM small",
        "SELECT abs(sum(i)) FROM small",
        "SELECT sum(i) FROM small",
        "SELECT sum(i * 2) FROM small",
        "SELECT sum(i + i) FROM small",
        "SELECT sum(i) OVER () FROM small",
        // DuckDB decides `c * x = d` and `0 * x` without the value of `x`
        "SELECT id FROM e WHERE 0 * (SELECT sum(i) FROM e) = 0 ORDER BY 1",
        "SELECT id FROM e WHERE (SELECT sum(i) FROM e) * 3 <> 5 ORDER BY 1",
        "SELECT id FROM e WHERE 2 * 2 * (SELECT sum(i) FROM e) = 5 ORDER BY 1",
        "SELECT id FROM e WHERE (1 + 3) * (SELECT sum(i) FROM e) = 5 ORDER BY 1",
        "SELECT id FROM e WHERE 4 * (SELECT sum(i) FROM e) IN (3, 5) ORDER BY 1",
        "SELECT t FROM e GROUP BY t HAVING 4 * sum(i) = 3 ORDER BY 1",
        "SELECT t FROM e GROUP BY t HAVING sum(i) * 2 = 3 ORDER BY 1",
        "SELECT count(*) FROM e WHERE 4 * (SELECT sum(j) FROM e) = 3",
        "SELECT 4 * sum(i) = 3 FROM e",
        "SELECT id FROM small WHERE 4 * (SELECT sum(i) FROM small) = 3 ORDER BY 1",
        "SELECT id FROM small WHERE 2 * (SELECT sum(i) FROM small WHERE id < 3) = 3 ORDER BY 1",
        "SELECT id FROM e WHERE 4 * (SELECT sum(i) FROM e WHERE id = 79) = 3 ORDER BY 1",
        "SELECT id FROM e WHERE 4 * (SELECT sum(i) FROM e WHERE id = 79) = 12 ORDER BY 1",
        "SELECT id FROM e WHERE (SELECT sum(i) FROM e) * 4.0 = 3 ORDER BY 1",
        "SELECT id FROM e WHERE (SELECT sum(j) FROM e) * id = 3 ORDER BY 1",
    ] {
        tally(&db, sql, &[], &mut t, &mut bad);
    }
    eprintln!("routed {} kept {} refused {}", t.routed, t.kept, t.refused);
    let _ = std::fs::remove_dir_all(dir);
    assert!(
        bad.is_empty(),
        "{} statements differ:\n{}",
        bad.len(),
        bad.join("\n")
    );
}

#[test]
fn a_plain_real_read_with_arithmetic_still_reaches_the_copy() {
    let dir = scratch("reach737");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE p (id INTEGER PRIMARY KEY, g INTEGER, price REAL, qty INTEGER, w REAL);
         INSERT INTO p VALUES (1, 1, 2.5, 3, 0.5), (2, 1, 4.25, 2, 1.5), (3, 2, 1e300, 4, 2.0), (4, 2, 9.75, 5, NULL);",
    )
    .unwrap();
    for sql in [
        "SELECT g, sum(price), avg(w), max(price * qty), min(price - w), count(price + w) FROM p GROUP BY g ORDER BY 1",
        "SELECT id, price * qty + w FROM p WHERE price * 2 > 5 ORDER BY 2, 1",
        "SELECT g, sum(w), avg(price) FROM p GROUP BY g HAVING count(*) > 1 ORDER BY 1",
        "SELECT id FROM p WHERE qty * 2 + g > 6 ORDER BY 1",
    ] {
        match check(&db, sql, &[]) {
            Outcome::Routed => {}
            Outcome::Kept => panic!(
                "stayed on SQLite: {sql}: {}",
                db.query_on(sql, &[], Engine::DuckDb).unwrap().reason
            ),
            Outcome::Refused => panic!("both engines refuse it: {sql}"),
            Outcome::Mismatch(m) => panic!("{m}"),
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

// ---------------------------------------------------------------------------------------------
// #768: an integer sum that DuckDB never evaluates (an impossible condition, a constant, an unused
// column, an empty outer table, `LIMIT 0`) raises in SQLite and not in DuckDB
// ---------------------------------------------------------------------------------------------

const SKIP_SETUP: &str =
    "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
INSERT INTO e VALUES
  (51, -9007199254740993, 4611686018427387904, 0.0, 0.0, 'a', '2026-06-17'),
  (57, -9223372036854775808, 4611686018427387904, NULL, 166.375, NULL, NULL);
CREATE TABLE z (id INTEGER PRIMARY KEY, i INTEGER, j INTEGER, r REAL, s REAL, t TEXT, d DATE);
CREATE TABLE big (id INTEGER PRIMARY KEY, g INTEGER, j INTEGER, r REAL);
WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 3000)
  INSERT INTO big SELECT n, n % 7, CASE WHEN n IN (7, 14, 2989, 2996) THEN 4611686018427387904 ELSE 1 END, (n % 100) * 1.0 FROM c;
CREATE TABLE ok (id INTEGER PRIMARY KEY, g INTEGER, i INTEGER);
INSERT INTO ok VALUES (1, 1, 5), (2, 1, 6), (3, 2, 7);";

/// Every place an integer sum can sit where DuckDB may not evaluate it. `e.j` and `e.i` overflow when added.
const SKIPPED_SUMS: [&str; 39] = [
    "SELECT 1 = 0 AND sum(j) > 0 FROM e",
    "SELECT sum(j) > 0 OR 1 = 1 FROM e",
    "SELECT sum(j) FROM e ORDER BY 1 = 1 OR sum(j) > 0",
    "SELECT sum(j) FROM e GROUP BY id HAVING id > 5 AND id < 3",
    "SELECT sum(j) FROM e GROUP BY id HAVING id > 5 AND id < 3 ORDER BY 1",
    "SELECT sum(j) FROM e HAVING (SELECT count(*) FROM z ORDER BY 1) > 0 AND 1 = 0",
    "SELECT sum(j) FROM e HAVING (count(*) + NULL) IS NOT NULL",
    "SELECT sum(j) FROM e WHERE id > 5 AND id < 3 HAVING 1 = 0",
    "SELECT id FROM e WHERE id IN (SELECT 1 FROM e WHERE 1 = 0 AND (SELECT sum(j) FROM e) > 0)",
    "SELECT DISTINCT r FROM e WHERE ((SELECT sum(j) FROM e) IS NULL AND r BETWEEN 5.0 AND 2) ORDER BY 1",
    "SELECT id FROM e WHERE r BETWEEN 5.0 AND 2 AND (SELECT sum(j) FROM e) > 0",
    "SELECT id FROM e WHERE (SELECT sum(j) FROM e) IS NULL OR id = 51 ORDER BY 1",
    "SELECT id FROM e WHERE id IN (SELECT sum(j) FROM e) ORDER BY 1",
    "SELECT id FROM e WHERE EXISTS (SELECT sum(j) FROM e HAVING sum(j) > 0) ORDER BY 1",
    "SELECT id FROM e WHERE EXISTS (SELECT 1 FROM e WHERE (SELECT sum(j) FROM e) > 0) ORDER BY 1",
    "SELECT id, CASE WHEN id = 0 THEN (SELECT sum(j) FROM e) ELSE 1 END FROM e ORDER BY 1",
    "SELECT id, (SELECT sum(j) FROM e) FROM z",
    "SELECT id FROM z WHERE (SELECT sum(j) FROM e) > 0",
    "SELECT id FROM e ORDER BY (SELECT sum(j) FROM e), id LIMIT 0",
    "SELECT id, (SELECT sum(j) FROM e) FROM e LIMIT 0",
    "SELECT id FROM e GROUP BY id HAVING (SELECT sum(j) FROM e) IS NULL AND id < 0 ORDER BY 1",
    "SELECT id FROM e GROUP BY id HAVING 1 = 0 AND (SELECT sum(j) FROM e) > 0 ORDER BY 1",
    "SELECT id FROM (SELECT id, sum(j) AS s FROM e GROUP BY id) q ORDER BY 1",
    "SELECT n FROM (SELECT count(*) AS n, sum(j) AS s FROM e) q",
    "SELECT n FROM (SELECT count(*) AS n, sum(j) AS s FROM e GROUP BY id HAVING 1 = 0) q",
    "WITH w AS (SELECT count(*) AS n, sum(j) AS s FROM e) SELECT n FROM w",
    "SELECT id FROM e, (SELECT sum(j) AS s FROM e) q WHERE r BETWEEN 5.0 AND 2",
    "SELECT sum(j) FROM e HAVING 1 = 0",
    "SELECT sum(j) FROM e LIMIT 0",
    "SELECT count(*) FROM e GROUP BY id HAVING sum(j) IS NULL AND 1 = 0",
    "SELECT id FROM e WHERE 1 = 0 AND (SELECT sum(j) FROM e) > 0",
    "SELECT id FROM e WHERE id < 0 OR (SELECT sum(j) FROM e) IS NULL AND 1 = 0",
    "SELECT id FROM e WHERE (SELECT sum(j) FROM e) IS NULL OR 1 = 1 ORDER BY 1",
    "SELECT id FROM e WHERE NOT ((SELECT sum(j) FROM e) IS NOT NULL OR 1 = 1)",
    "SELECT a.id FROM e a JOIN e b ON b.id = a.id WHERE (SELECT sum(j) FROM e) IS NULL AND a.r < -1e999",
    "SELECT id FROM e WHERE j > 0 AND (SELECT sum(j) FROM e WHERE id = -1) IS NULL AND (SELECT sum(i) FROM e) <> (SELECT sum(i) FROM e) ORDER BY 1",
    "SELECT id FROM e WHERE (SELECT max(x) FROM (SELECT sum(j) AS x FROM e) q) IS NULL AND 1 = 0",
    "SELECT id, sum(j) FROM e GROUP BY id HAVING id > 1000 ORDER BY 1",
    "SELECT sum(j) FROM e WHERE id = -1",
];

const EXTRA_SUMS: [&str; 64] = [
    "SELECT CASE WHEN 1 = 0 THEN sum(j) END FROM e",
    "SELECT g, CASE WHEN 1 = 0 THEN sum(j) END FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY CASE WHEN 1 = 0 THEN sum(j) END",
    "SELECT coalesce(1, sum(j)) FROM e",
    "SELECT g, coalesce(1, sum(j)) FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY coalesce(1, sum(j))",
    "SELECT ifnull(1, sum(j)) FROM e",
    "SELECT g, ifnull(1, sum(j)) FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY ifnull(1, sum(j))",
    "SELECT iif(0, sum(j), 1) FROM e",
    "SELECT g, iif(0, sum(j), 1) FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY iif(0, sum(j), 1)",
    "SELECT sum(j) * 0 FROM e",
    "SELECT g, sum(j) * 0 FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY sum(j) * 0",
    "SELECT NULL + sum(j) FROM e",
    "SELECT g, NULL + sum(j) FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY NULL + sum(j)",
    "SELECT sum(j) IN (NULL) FROM e",
    "SELECT g, sum(j) IN (NULL) FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY sum(j) IN (NULL)",
    "SELECT sum(j) - sum(j) FROM e",
    "SELECT g, sum(j) - sum(j) FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY sum(j) - sum(j)",
    "SELECT sum(j) = sum(j) + 1 FROM e",
    "SELECT g, sum(j) = sum(j) + 1 FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY sum(j) = sum(j) + 1",
    "SELECT sum(j) FILTER (WHERE 1 = 0) FROM e",
    "SELECT g, sum(j) FILTER (WHERE 1 = 0) FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY sum(j) FILTER (WHERE 1 = 0)",
    "SELECT sum(j) OVER () FROM e",
    "SELECT g, sum(j) OVER () FROM big GROUP BY g",
    "SELECT id FROM e ORDER BY sum(j) OVER ()",
    "SELECT sum(j) FROM e HAVING count(*) < 0",
    "SELECT sum(j) FROM big HAVING count(*) < 0",
    "SELECT g, sum(j) FROM big GROUP BY g HAVING count(*) < 0",
    "SELECT sum(j) FROM e HAVING max(r) > 1000000",
    "SELECT sum(j) FROM big HAVING max(r) > 1000000",
    "SELECT g, sum(j) FROM big GROUP BY g HAVING max(r) > 1000000",
    "SELECT sum(j) FROM e HAVING min(r) > 1000000",
    "SELECT sum(j) FROM big HAVING min(r) > 1000000",
    "SELECT g, sum(j) FROM big GROUP BY g HAVING min(r) > 1000000",
    "SELECT sum(j) FROM e HAVING max(r) IS NULL",
    "SELECT sum(j) FROM big HAVING max(r) IS NULL",
    "SELECT g, sum(j) FROM big GROUP BY g HAVING max(r) IS NULL",
    "SELECT sum(j) FROM e HAVING count(*) > 5",
    "SELECT sum(j) FROM big HAVING count(*) > 5",
    "SELECT g, sum(j) FROM big GROUP BY g HAVING count(*) > 5",
    "SELECT sum(j) FROM e HAVING sum(j) > 5",
    "SELECT sum(j) FROM big HAVING sum(j) > 5",
    "SELECT g, sum(j) FROM big GROUP BY g HAVING sum(j) > 5",
    "SELECT sum(j) FROM e HAVING count(j) < 0",
    "SELECT sum(j) FROM big HAVING count(j) < 0",
    "SELECT g, sum(j) FROM big GROUP BY g HAVING count(j) < 0",
    "SELECT sum(j) FROM e HAVING min(j) > 4611686018427387904",
    "SELECT sum(j) FROM big HAVING min(j) > 4611686018427387904",
    "SELECT g, sum(j) FROM big GROUP BY g HAVING min(j) > 4611686018427387904",
    "SELECT count(*) FROM e ORDER BY sum(j)",
    "SELECT DISTINCT 1 FROM e GROUP BY r ORDER BY sum(j)",
    "SELECT r, sum(j) FROM big GROUP BY r LIMIT 0",
    "SELECT g, sum(j) FROM big GROUP BY g ORDER BY g LIMIT 1",
    "SELECT g, sum(j) FROM big GROUP BY g ORDER BY g LIMIT 1 OFFSET 2",
    "SELECT count(*) FROM big ORDER BY sum(j)",
    "SELECT g FROM big GROUP BY g ORDER BY sum(j) LIMIT 1",
];

/// The sums that DuckDB always evaluates, or that cannot overflow: they still go to the copy (when the router
/// can write them at all) and answer as SQLite does.
const ROUTED_SUMS: [&str; 7] = [
    "SELECT g, sum(i), count(*) FROM ok GROUP BY g HAVING count(*) > 1 ORDER BY 1",
    "SELECT g, sum(i) FROM ok GROUP BY g ORDER BY 1",
    "SELECT g, count(*) FROM ok GROUP BY g HAVING sum(i) > 5 ORDER BY 1",
    "SELECT g, sum(i) FROM ok GROUP BY g ORDER BY sum(i) DESC, 1",
    "SELECT sum(i), count(*) FROM ok",
    "SELECT g, sum(i), avg(i) FROM ok WHERE i > 5 GROUP BY g ORDER BY 1",
    "SELECT count(*), g FROM ok GROUP BY g ORDER BY 2",
];

#[test]
fn an_integer_sum_that_duckdb_may_skip_raises_as_sqlite_does_in_every_place_of_768() {
    let dir = scratch("skip768");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(SKIP_SETUP).unwrap();
    let mut t = Tally::default();
    let mut bad = Vec::new();
    for sql in SKIPPED_SUMS.iter().chain(EXTRA_SUMS.iter()) {
        let sq = db.query_on(sql, &[], Engine::Sqlite);
        eprintln!(
            "PROBE sqlite={} | {sql}",
            match &sq {
                Ok(r) => format!("{} rows", r.rows.to_values().len()),
                Err(e) => format!("error `{e}`"),
            }
        );
        let before = (t.routed, t.kept, t.refused);
        tally(&db, sql, &[], &mut t, &mut bad);
        let how = if t.routed > before.0 {
            "ROUTED"
        } else if t.kept > before.1 {
            "KEPT"
        } else if t.refused > before.2 {
            "REFUSED"
        } else {
            "MISMATCH"
        };
        eprintln!("HOW {how} | {sql}");
    }
    eprintln!("routed {} kept {} refused {}", t.routed, t.kept, t.refused);
    assert!(
        bad.is_empty(),
        "{} statements differ:\n{}",
        bad.len(),
        bad.join("\n")
    );
    // a `?` bound to NULL is the NULL of `NULL + sum(j)`
    for p in [Value::Null, Value::Integer(1)] {
        let mut b = Vec::new();
        tally(&db, "SELECT ? + sum(j) FROM e", &[p], &mut t, &mut b);
        assert!(b.is_empty(), "{b:?}");
    }
    let mut routed = 0;
    for sql in ROUTED_SUMS.iter().filter(|s| s.contains("sum(")) {
        match check(&db, sql, &[]) {
            Outcome::Routed => routed += 1,
            Outcome::Kept => eprintln!("kept on SQLite: {sql}"),
            Outcome::Refused => panic!("both engines refuse it: {sql}"),
            Outcome::Mismatch(m) => panic!("{m}"),
        }
    }
    assert!(
        routed >= 6,
        "only {routed} of the plain sums reached the copy"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Automatic reads (`query_routed`) interleaved with large writes, so that the copy is caught up in the background while
/// reads run (#748): every answer is SQLite's, whichever engine gave it, and the copy is reached.
#[test]
fn automatic_reads_between_large_writes_answer_as_sqlite_does() {
    // at most 200 per seed: each read scans 100,000 rows on both engines, and 2,000 of them (the long run in CI) took
    // more than the job's 60 minutes
    let statements = env_num("HUMEMDB_DIFF_STATEMENTS", 20).min(200);
    let mut routed = 0;
    for seed in seeds() {
        let dir = scratch(&format!("auto{seed}"));
        let db = Database::open(dir.join("f.db")).unwrap();
        db.execute_batch(FUZZ_SCHEMA).unwrap();
        // `j` takes 5,000 values, so that a correlated subquery of the generator (one scan of its group per outer row) stays
        // small
        db.execute(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000) \
             INSERT INTO e (i, j, r, s, t, d) SELECT x % 20 - 5, x % 5000, (x % 64) / 8.0, (x % 4096) / 8.0 - 100.0, \
             'a' || (x % 5), '2026-01-1' || (x % 9) FROM c",
            &[],
        )
        .unwrap();
        db.query_on("SELECT count(*) FROM e", &[], Engine::DuckDb)
            .unwrap();
        let mut g = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for n in 0..statements {
            // a large write every 10 reads: about 14,000 changes (70 ms to catch up), more than one read of 100,000 rows saves
            if n % 10 == 9 {
                db.execute(
                    "UPDATE e SET i = ?1 WHERE id % 7 = ?2",
                    &[int(*g.pick(&INT_EDGES)), int(g.next(7) as i64)],
                )
                .unwrap();
                db.execute(
                    "INSERT INTO e (i, j, r, s, t, d) VALUES (?1, 1, 1.5, 2.5, 'z', '2026-02-02')",
                    &[int(n as i64)],
                )
                .unwrap();
            }
            let (sql, params) = statement(&mut g);
            // a correlated subquery scans the table once per outer row: on 100,000 rows it runs for minutes on SQLite
            if sql.contains("FROM e b") || sql.contains("JOIN e b") {
                continue;
            }
            let want = db.query_on(&sql, &params, Engine::Sqlite);
            let got = db.query_routed(&sql, &params);
            match (want, got) {
                (Err(_), Err(_)) => {}
                (Ok(w), Ok(r)) => {
                    if let Some(why) = disagreement(&sql, &w.rows, &r.rows) {
                        panic!(
                            "DIFFERENT ANSWER on {:?}: {sql} {params:?}: {why}",
                            r.engine
                        );
                    }
                    if r.engine == Engine::DuckDb {
                        routed += 1;
                    }
                }
                (w, r) => panic!(
                    "{sql} {params:?}: SQLite {:?}, routed {:?}",
                    w.is_ok(),
                    r.is_ok()
                ),
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let _ = std::fs::remove_dir_all(dir);
    }
    assert!(routed > 0, "no automatic read reached the copy");
}

// ---------------------------------------------------------------------------------------------
// #823: reads that answer differently on DuckDB. One test for each case; each runs all its statements and
// lists every one that differs, so that one run shows the whole case.
// ---------------------------------------------------------------------------------------------

/// Run each statement through `check` on a fresh copy of `w`; panic with the list of those that differ.
fn all_agree(name: &str, cases: &[(&str, Vec<Value>)]) {
    let dir = scratch(name);
    let db = Database::open(dir.join("w.db")).unwrap();
    db.execute_batch(WORDS_SCHEMA).unwrap();
    let mut bad = Vec::new();
    let mut routed = 0;
    for (sql, params) in cases {
        match check(&db, sql, params) {
            Outcome::Mismatch(m) => bad.push(m),
            Outcome::Routed => routed += 1,
            _ => {}
        }
    }
    eprintln!("{name}: {routed} of {} reached the copy", cases.len());
    let _ = std::fs::remove_dir_all(dir);
    assert!(
        bad.is_empty(),
        "{} of {} differ:\n{}",
        bad.len(),
        cases.len(),
        bad.join("\n")
    );
}

fn plain(sqls: &[&'static str]) -> Vec<(&'static str, Vec<Value>)> {
    sqls.iter().map(|s| (*s, Vec::new())).collect()
}

#[test]
fn a_text_used_as_a_condition_answers_as_sqlite_does() {
    let mut cases = plain(&[
        "SELECT count(*) FROM w WHERE active",
        "SELECT count(*) FROM w WHERE NOT active",
        "SELECT count(*) FROM w WHERE flag",
        "SELECT id FROM w GROUP BY id HAVING max(active)",
        "SELECT id FROM w WHERE active AND i > 0 ORDER BY 1",
        "SELECT id FROM w WHERE i > 0 OR active ORDER BY 1",
        "SELECT a.id, b.id FROM w a LEFT JOIN w b ON b.active ORDER BY 1, 2",
        "SELECT id FROM w WHERE (SELECT 'true') ORDER BY 1",
        "SELECT id FROM w WHERE EXISTS (SELECT 1 FROM w x WHERE x.active AND x.id = w.id) ORDER BY 1",
        "SELECT active AND i > 0, id FROM w ORDER BY 2",
        "SELECT 1 WHERE 'y'",
        "SELECT 1 WHERE 'true'",
        "SELECT id FROM w WHERE 'false' OR i = 5 ORDER BY 1",
    ]);
    cases.push((
        "SELECT id FROM w WHERE ? ORDER BY 1",
        vec![Value::from("true")],
    ));
    cases.push((
        "SELECT id FROM w WHERE ? ORDER BY 1",
        vec![Value::from("y")],
    ));
    all_agree("f823-cond", &cases);
}

#[test]
fn a_boolean_parameter_answers_as_sqlite_does() {
    let mut cases = Vec::new();
    for b in [true, false] {
        for sql in [
            "SELECT id FROM w WHERE ? ORDER BY 1",
            "SELECT id FROM w WHERE i = ? ORDER BY 1",
            "SELECT id FROM w WHERE j > ? ORDER BY 1",
            "SELECT ?, id FROM w ORDER BY 2",
            "SELECT id FROM w WHERE active = ? ORDER BY 1",
            "SELECT id FROM w WHERE ? AND i > 0 ORDER BY 1",
        ] {
            cases.push((sql, vec![Value::Boolean(b)]));
        }
    }
    all_agree("f823-bool", &cases);
}

#[test]
fn a_concatenation_beside_arithmetic_without_brackets_answers_as_sqlite_does() {
    all_agree(
        "f823-concat",
        &plain(&[
            "SELECT i + 1 || 'x' FROM w WHERE id = 3",
            "SELECT s || i + 1 FROM w WHERE id = 3",
            "SELECT 'a' || i * 2 FROM w WHERE id = 3",
            "SELECT i - 1 || j FROM w WHERE id = 3",
            "SELECT i * j || 'x' FROM w WHERE id = 3",
            "SELECT id || 1 + 2 FROM w ORDER BY 1",
        ]),
    );
}

#[test]
fn in_and_between_beside_a_comparison_without_brackets_answer_as_sqlite_does() {
    all_agree(
        "f823-compare",
        &plain(&[
            "SELECT id FROM w WHERE i = 5 IN (0, 1) ORDER BY 1",
            "SELECT id FROM w WHERE i < 5 IN (0, 1) ORDER BY 1",
            "SELECT 2 < 3 BETWEEN 0 AND 1",
            "SELECT i BETWEEN 1 AND 5 > 3 FROM w WHERE id = 3",
            "SELECT id FROM w WHERE i = 5 BETWEEN 0 AND 1 ORDER BY 1",
            "SELECT id FROM w WHERE i BETWEEN 0 AND 1 = j ORDER BY 1",
            "SELECT 1 = 1 + 1 IN (0), id FROM w ORDER BY 2",
        ]),
    );
}

#[test]
fn an_integer_product_with_a_constant_anywhere_answers_as_sqlite_does() {
    all_agree(
        "f823-product",
        &plain(&[
            "SELECT i * 3 * j FROM w ORDER BY id",
            "SELECT 3 * i * j FROM w ORDER BY id",
            "SELECT (i * 3) * j FROM w ORDER BY id",
            "SELECT (2 * j) * (i * 3) FROM w ORDER BY id",
            "SELECT i * j * 0 FROM w ORDER BY id",
            "SELECT i * 0 * j FROM w ORDER BY id",
            "SELECT id FROM w WHERE i * 3 * j = 0 ORDER BY 1",
        ]),
    );
}

#[test]
fn a_signed_number_as_a_sort_or_group_column_answers_as_sqlite_does() {
    all_agree(
        "f823-orderby",
        &plain(&[
            "SELECT i FROM w ORDER BY +1",
            "SELECT i, j FROM w ORDER BY +2 LIMIT 2",
            "SELECT i FROM w ORDER BY +1 DESC LIMIT 3",
            "SELECT i FROM w ORDER BY -1",
            "SELECT i, count(*) FROM w GROUP BY +1 ORDER BY 1",
        ]),
    );
}

#[test]
fn a_text_right_after_a_word_or_a_text_answers_as_sqlite_does() {
    all_agree(
        "f823-string",
        &plain(&[
            "SELECT e'x' FROM w ORDER BY id",
            "SELECT b'x' FROM w ORDER BY id",
            "SELECT id, s 'z' FROM w ORDER BY id",
            "SELECT date '2020-01-01' FROM w ORDER BY id",
            "SELECT 'a'\n'b'",
            "SELECT 'a' 'b'",
        ]),
    );
}

/// Two shapes that answered differently without an error (#857): `x IN name`, which DuckDB reads as a
/// column of that name, and a BLOB in an expression. `true`: the statement must reach the copy.
#[test]
fn a_table_name_after_in_and_a_blob_in_an_expression_stay_on_sqlite() {
    let dir = scratch("in-blob");
    let db = Database::open(dir.join("b.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE names (name TEXT);
         INSERT INTO names VALUES ('bob');
         CREATE TABLE p (id INTEGER PRIMARY KEY, who TEXT, names TEXT);
         INSERT INTO p (who, names) VALUES ('bob', 'alice'), ('ali', 'alice');
         CREATE TABLE v (id INTEGER PRIMARY KEY, i INTEGER, s TEXT, b BLOB);
         INSERT INTO v (i, s, b) VALUES (1, 'a', x'61'), (2, 'b', x'ff'), (NULL, NULL, NULL);
         CREATE TABLE bare (raw BLOB);
         INSERT INTO bare VALUES (x'61');
         CREATE VIEW vb AS SELECT b FROM v;
         CREATE VIEW renamed AS SELECT b AS other FROM v;",
    )
    .unwrap();
    let want = |sql: &str, params: &[Value], routed: bool| match check(&db, sql, params) {
        Outcome::Routed => assert!(routed, "reached the copy, which was not expected: {sql}"),
        Outcome::Kept => assert!(!routed, "stayed on SQLite, which was not expected: {sql}"),
        Outcome::Refused => panic!("both engines refuse it: {sql}"),
        Outcome::Mismatch(m) => panic!("{m}"),
    };
    for sql in [
        "SELECT id, who IN names FROM p ORDER BY id",
        "SELECT id FROM p WHERE who NOT IN names ORDER BY id",
        "SELECT count(*) FROM p GROUP BY who IN names ORDER BY 1",
        "SELECT b || b FROM v ORDER BY id",
        "SELECT b || 'x' FROM v ORDER BY id",
        "SELECT s || b FROM v ORDER BY id",
        "SELECT i || v.b FROM v ORDER BY id",
        "SELECT \"b\" || '' FROM v ORDER BY id",
        "SELECT max(b || b) FROM v",
        "SELECT DISTINCT b || b FROM v ORDER BY 1",
        "SELECT b AS c FROM v WHERE c || 'x' = 'ax'",
        "SELECT c || c FROM (SELECT b AS c, id FROM v) q ORDER BY id",
        "SELECT (SELECT * FROM bare) || 'x' FROM v ORDER BY id",
        "SELECT v.'b' || '' FROM v ORDER BY id",
        "SELECT b || b FROM vb ORDER BY 1",
        // the copy has no views of the user's, so a view that renames a BLOB column is not in it
        "SELECT other || other FROM renamed ORDER BY 1",
        "SELECT max(other) FROM renamed",
    ] {
        want(sql, &[], false);
    }
    for sql in [
        "SELECT ? || s FROM v ORDER BY id",
        "SELECT ? || ? FROM v ORDER BY id",
        "SELECT i || ? FROM v ORDER BY id",
    ] {
        let blobs = vec![Value::Blob(vec![0xff]); sql.matches('?').count()];
        want(sql, &blobs, false);
    }
    for sql in [
        "SELECT b FROM v ORDER BY id",
        "SELECT id, v.b FROM v ORDER BY id",
        "SELECT DISTINCT b FROM v",
        "SELECT * FROM v ORDER BY id",
        "SELECT who FROM p WHERE who IN ('bob', 'eve') ORDER BY id",
        "SELECT who FROM p WHERE EXISTS (SELECT * FROM names WHERE name = p.who) ORDER BY id",
    ] {
        want(sql, &[], true);
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// Arithmetic on a TEXT column runs on SQLite, whether the column holds numbers, words, or no rows: the
/// verdict comes from the declared types (#857).
#[test]
fn arithmetic_on_a_text_column_stays_on_sqlite_whatever_it_holds() {
    let dir = scratch("text-arith");
    let db = Database::open(dir.join("t.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE numbers (s TEXT, i INTEGER);
         INSERT INTO numbers VALUES ('1', 1), ('2.5', 2);
         CREATE TABLE words (s TEXT, i INTEGER);
         INSERT INTO words VALUES ('abc', 1), ('', 2), ('0x10', 3);
         CREATE TABLE no_rows (s TEXT, i INTEGER);",
    )
    .unwrap();
    for e in [
        "s + 1",
        "s - i",
        "i * s",
        "s + s",
        "-s",
        "+s",
        "s + 1.5",
        "s + NULL",
        "s * NULL",
        "s + (i = 1)",
        "max(s) + 1",
    ] {
        for table in ["numbers", "words", "no_rows"] {
            let sql = format!("SELECT {e} FROM {table}");
            let got = db.query_on(&sql, &[], Engine::DuckDb).unwrap();
            assert_eq!(got.engine, Engine::Sqlite, "{sql} ran on the copy");
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A TABLE of the user's named like something DuckDB has itself is mirrored in the copy under that name, and
/// the name must reach the copy's table there, with and without `main.` (#902).
#[test]
fn a_table_named_like_something_of_duckdbs_answers_as_sqlite_does() {
    let dir = scratch("duck-names");
    let db = Database::open(dir.join("n.db")).unwrap();
    let names = [
        "pg_type",
        "pg_class",
        "pg_tables",
        "pg_views",
        "pg_namespace",
        "pg_settings",
        "duckdb_tables",
        "duckdb_columns",
        "duckdb_views",
        "duckdb_settings",
        "duckdb_schemas",
        "duckdb_types",
        "information_schema",
        "range",
        "generate_series",
        "repeat",
        "glob",
        "read_csv",
        "unnest",
        "summary",
        "meta",
        "hdb",
        "main",
        "memory",
        "system",
        "temp_table",
    ];
    for name in names {
        db.execute_batch(&format!(
            "CREATE TABLE \"{name}\" (g INTEGER, x TEXT);
             INSERT INTO \"{name}\" VALUES (1, 'a'), (1, 'b'), (2, 'c');"
        ))
        .unwrap();
    }
    let mut t = Tally::default();
    let mut routed = Vec::new();
    for name in names {
        for from in [
            name.to_string(),
            format!("\"{name}\""),
            format!("main.{name}"),
            format!("main.\"{name}\""),
        ] {
            for sql in [
                format!("SELECT count(*) FROM {from}"),
                format!("SELECT g, count(*), max(x) FROM {from} GROUP BY g ORDER BY g"),
                format!("SELECT * FROM {from} ORDER BY 1, 2"),
            ] {
                diff(&db, &sql, &[], &mut t);
                if let Ok(got) = db.query_on(&sql, &[], Engine::DuckDb)
                    && got.engine == Engine::DuckDb
                {
                    routed.push(from.clone());
                }
            }
        }
    }
    routed.dedup();
    eprintln!(
        "duck names: routed {} kept {} refused {} | {routed:?}",
        t.routed, t.kept, t.refused
    );
    assert!(t.routed > 0);
    let _ = std::fs::remove_dir_all(dir);
}

/// What a review of the typed verdict found (#857): each form answered otherwise on the copy, or is the
/// neighbour of one that did.
#[test]
fn the_findings_of_the_review_of_857_answer_as_sqlite_does() {
    let dir = scratch("review857");
    let db = Database::open(dir.join("r.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (name TEXT, a TEXT, g TEXT, b TEXT);
         INSERT INTO t VALUES ('x', 'a', 'p', 'z');
         CREATE TABLE n (a INTEGER, b INTEGER);
         INSERT INTO n VALUES (3, 1), (1, 3), (2, 2);
         CREATE TABLE o (id INTEGER, x INTEGER);
         INSERT INTO o VALUES (1, 1), (2, 2);
         CREATE TABLE aa (id INTEGER);
         INSERT INTO aa VALUES (1);
         CREATE TABLE bb (id INTEGER);
         INSERT INTO bb VALUES (1);
         CREATE TABLE cc (id INTEGER, x INTEGER);
         INSERT INTO cc VALUES (1, 2);
         CREATE TABLE s (g INTEGER, i INTEGER);
         INSERT INTO s VALUES (0, 9223372036854775807), (0, 9223372036854775807), (5, 1);
         CREATE TABLE u (z INTEGER);
         INSERT INTO u VALUES (1), (2);",
    )
    .unwrap();
    let mut t = Tally::default();
    for sql in [
        "SELECT count(*) AS name FROM t HAVING name = '1'",
        "SELECT max(b) AS a, g FROM t GROUP BY g HAVING a > 'm'",
        "SELECT count(*) AS name, g FROM t GROUP BY g HAVING max(name) = '1'",
        "SELECT count(*) AS name, g FROM t GROUP BY g, name HAVING name = '1'",
        "SELECT count(*) AS name FROM t WHERE name = '1'",
        "SELECT count(*) AS name, g FROM t GROUP BY name, g",
        "SELECT count(*) AS name, g FROM t GROUP BY g ORDER BY max(name)",
        "SELECT a, b FROM n ORDER BY (+2)",
        "SELECT a, b FROM n ORDER BY + +2",
        "SELECT a, b FROM n ORDER BY (2)",
        "SELECT a, b FROM n ORDER BY ((-(2)))",
        "SELECT a, count(*) FROM n GROUP BY (+1)",
        "SELECT * FROM o WHERE EXISTS (SELECT 1 FROM aa JOIN bb ON x = 1 JOIN cc ON cc.id = aa.id)",
        "SELECT * FROM o WHERE EXISTS (SELECT 1 FROM aa JOIN bb ON cc.x = 2 JOIN cc ON cc.id = aa.id)",
        "SELECT g, sum(i) FROM s GROUP BY g HAVING g > (SELECT count(*) FROM u)",
        "SELECT g, sum(i) FROM s GROUP BY g HAVING g > (SELECT max(z) FROM u)",
        "SELECT g, sum(i) FROM s GROUP BY g HAVING g IN (SELECT count(*) + 3 FROM u)",
        "SELECT g, sum(i) FROM s GROUP BY g HAVING g = 5",
        "SELECT g, sum(i) FROM s GROUP BY g HAVING g > count(*)",
        "SELECT g, sum(i) FROM s GROUP BY g HAVING EXISTS (SELECT count(*) FROM u WHERE z > g)",
        "SELECT sum(i) / 0 FROM s",
        "SELECT sum(i) / (1 - 1) FROM s",
        "SELECT 0 / sum(i) FROM s",
        "SELECT g, sum(i) / 0 FROM s GROUP BY g",
        "SELECT g FROM s GROUP BY g HAVING sum(i) / 0 > 1",
        "SELECT g, sum(i), 1 / 0 FROM s GROUP BY g",
        "SELECT sum(i) + 1 / (1 - 1) FROM s",
        "SELECT sum(i) / max(g - g) FROM s",
        "SELECT sum(i) / count(*) FROM s WHERE g = 5",
    ] {
        // a statement that SQLite does not take is no read
        if db
            .query_on(sql, &[], Engine::Sqlite)
            .is_err_and(|e| e.to_string().contains("out of range"))
        {
            continue;
        }
        diff(&db, sql, &[], &mut t);
    }
    assert!(t.routed > 0);
    let _ = std::fs::remove_dir_all(dir);
}

/// The findings of the second review of #857: a name that DuckDB resolved by its own rules, and a sign on a text.
#[test]
fn names_that_duckdb_would_resolve_otherwise_answer_as_sqlite_does() {
    let dir = scratch("names857");
    let db = Database::open(dir.join("n.db")).unwrap();
    db.execute_batch(
        r#"CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT);
         INSERT INTO t VALUES (1, 'b'), (2, 'duckdb'), (3, 'main');
         CREATE TABLE p ("user" TEXT, "current_user" TEXT);
         INSERT INTO p VALUES ('b', 'b'), ('zz', 'zz');
         CREATE TABLE o (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER);
         INSERT INTO o VALUES (1, 1, -5), (2, 2, 7);
         CREATE TABLE a (v INTEGER);
         INSERT INTO a VALUES (2);
         CREATE TABLE b (id INTEGER PRIMARY KEY);
         INSERT INTO b VALUES (1), (2);
         CREATE TABLE i (x INTEGER, g INTEGER);
         INSERT INTO i VALUES (3, 1), (-3, 2);"#,
    )
    .unwrap();
    let mut t = Tally::default();
    for sql in [
        "SELECT user FROM p WHERE EXISTS (SELECT 1 FROM t WHERE t.s = user)",
        r#"SELECT "current_user" FROM p WHERE EXISTS (SELECT 1 FROM t WHERE t.s = current_user)"#,
        "SELECT o.id, (SELECT b.id AS k FROM a JOIN b ON b.id = k ORDER BY b.id DESC LIMIT 1) FROM o ORDER BY o.id",
        "SELECT (SELECT o.x AS x FROM i GROUP BY i.g HAVING x > 0 LIMIT 1) FROM o ORDER BY 1",
        "SELECT +'05' FROM t",
        // the router's own name for a subquery without one
        "SELECT _hdb_src1.id FROM (SELECT id FROM t) AS _hdb_src1, (SELECT 1) ORDER BY 1",
        "SELECT id FROM t WHERE s = +'b'",
        // the names the caller sees are SQLite's
        "SELECT * FROM (SELECT id, s FROM t) ORDER BY 1",
        "SELECT q.*, o.* FROM (SELECT ID, S AS Label FROM t) q JOIN o ON o.id = q.id ORDER BY 1",
        "SELECT t.ID, T.s, t.id + 1, -t.id, (t.id), o.K AS \"A B\" FROM t JOIN o ON o.id = t.id ORDER BY 1",
        "SELECT ID, T.s, id + 1, -id, (id), o.K AS \"A B\" FROM t, o ORDER BY 1, 6",
        "SELECT Label, label AS Other FROM (SELECT s AS LABEL FROM t) ORDER BY 1",
        // `main.` reaches no subquery: this `o.x` is the table's, further out
        "SELECT (SELECT main.o.x FROM (SELECT 5 AS x) AS o) AS y FROM o ORDER BY 1",
        // DuckDB would call the second `id` `id_1`, and read that for the third column
        "SELECT d.id_1 FROM (SELECT 1 AS id, 2 AS id, 3 AS id_1) AS d",
    ] {
        diff(&db, sql, &[], &mut t);
    }
    assert!(t.routed >= 6, "only {} were routed", t.routed);
    let _ = std::fs::remove_dir_all(dir);
}

/// Every clause, against every set of places where a name exists: a column of the first source, of a second
/// source, a result name, a column or a result name of the `SELECT` around it. The names are an ordinary one and
/// words that DuckDB reads as values. No statement may answer otherwise than SQLite does.
#[test]
fn a_name_answers_as_sqlite_does_in_every_clause_wherever_it_is_declared() {
    const HERE: u8 = 1;
    const SECOND: u8 = 2;
    const RESULT: u8 = 4;
    const OUTER: u8 = 8;
    const OUTER_RESULT: u8 = 16;
    let mut t = Tally::default();
    let mut bad = Vec::new();
    for word in ["k", "user", "current_user", "current_schema"] {
        let dir = scratch(&format!("matrix-{word}"));
        let db = Database::open(dir.join("m.db")).unwrap();
        db.execute_batch(&format!(
            r#"CREATE TABLE a1 (id INTEGER PRIMARY KEY, "{word}" INTEGER, x INTEGER);
             CREATE TABLE a0 (id INTEGER PRIMARY KEY, x INTEGER);
             CREATE TABLE b1 (id INTEGER PRIMARY KEY, "{word}" INTEGER, y INTEGER);
             CREATE TABLE b0 (id INTEGER PRIMARY KEY, y INTEGER);
             CREATE TABLE o1 (id INTEGER PRIMARY KEY, "{word}" INTEGER, z INTEGER);
             CREATE TABLE o0 (id INTEGER PRIMARY KEY, z INTEGER);
             INSERT INTO a1 VALUES (1, 1, -5), (2, -1, 7), (3, 4, 2);
             INSERT INTO a0 VALUES (1, -5), (2, 7), (3, 2);
             INSERT INTO b1 VALUES (1, -3, 1), (2, 6, 2), (3, 0, 3);
             INSERT INTO b0 VALUES (1, 1), (2, 2), (3, 3);
             INSERT INTO o1 VALUES (1, 9, -2), (2, -9, 3), (3, 0, 8);
             INSERT INTO o0 VALUES (1, -2), (2, 3), (3, 8);"#
        ))
        .unwrap();
        for n in [word.to_string(), format!("\"{word}\"")] {
            for places in 0..32u8 {
                let has = |p| places & p != 0;
                let alias = if has(RESULT) {
                    format!(" AS {n}")
                } else {
                    String::new()
                };
                let from = format!(
                    "FROM a{} AS a JOIN b{} AS b ON a.id = b.id",
                    u8::from(has(HERE)),
                    u8::from(has(SECOND))
                );
                let inner = [
                    format!("SELECT {n} + a.x{alias} {from} ORDER BY a.id LIMIT 2"),
                    format!("SELECT a.x{alias} {from} AND {n} > 0 ORDER BY a.id LIMIT 2"),
                    format!("SELECT a.x{alias} {from} WHERE {n} > 0 ORDER BY a.id LIMIT 2"),
                    format!("SELECT a.id % 2{alias} {from} GROUP BY {n} ORDER BY 1 DESC LIMIT 2"),
                    format!(
                        "SELECT sum(a.x){alias} {from} GROUP BY a.id HAVING {n} > 0 ORDER BY 1 LIMIT 2"
                    ),
                    format!("SELECT a.x{alias} {from} ORDER BY {n}, a.id LIMIT 2"),
                    format!("SELECT a.x{alias} {from} ORDER BY {n} + 0, a.id LIMIT 2"),
                ];
                let outer_table = format!("o{} AS o", u8::from(has(OUTER)));
                let outer_alias = if has(OUTER_RESULT) {
                    format!("o.z AS {n}")
                } else {
                    "o.z".into()
                };
                for q in &inner {
                    let one = q.replace("LIMIT 2", "LIMIT 1");
                    let mut statements = vec![
                        format!("SELECT {outer_alias}, ({one}) FROM {outer_table} ORDER BY o.id"),
                        format!(
                            "SELECT {outer_alias} FROM {outer_table} WHERE EXISTS ({q}) ORDER BY o.id"
                        ),
                    ];
                    // no SELECT around it
                    if places & (OUTER | OUTER_RESULT) == 0 {
                        statements.push(q.clone());
                    }
                    for sql in statements {
                        tally(&db, &sql, &[], &mut t, &mut bad);
                    }
                }
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }
    assert!(
        bad.is_empty(),
        "{} differ, among them:\n{}",
        bad.len(),
        bad[..bad.len().min(15)].join("\n")
    );
    println!(
        "names: {} routed, {} kept, {} refused by both",
        t.routed, t.kept, t.refused
    );
    assert!(t.routed > 1500, "only {} were routed", t.routed);
}

/// Words that SQLite takes as names and DuckDB reads otherwise when bare: the walk writes every name in
/// quotes, so a column, a table, an alias and a result name may be called so. (`collate` is not here: a schema
/// with that word anywhere keeps every read on SQLite.)
#[test]
fn a_column_a_table_and_an_alias_named_like_a_duckdb_word_answer_as_sqlite_does() {
    const WORDS: [&str; 27] = [
        "case",
        "union",
        "except",
        "intersect",
        "like",
        "glob",
        "regexp",
        "match",
        "escape",
        "cast",
        "over",
        "filter",
        "window",
        "true",
        "false",
        "current_date",
        "current_time",
        "current_timestamp",
        "with",
        "natural",
        "indexed",
        "values",
        "returning",
        "user",
        "end",
        "select",
        "order",
    ];
    let dir = scratch("duckwords");
    let db = Database::open(dir.join("d.db")).unwrap();
    for (n, w) in WORDS.iter().enumerate() {
        db.execute_batch(&format!(
            r#"CREATE TABLE "{w}" (id INTEGER PRIMARY KEY, x INTEGER);
             CREATE TABLE c{n} (id INTEGER PRIMARY KEY, "{w}" INTEGER);
             INSERT INTO "{w}" VALUES (1, 4), (2, 6);
             INSERT INTO c{n} VALUES (1, 7), (2, -3);"#
        ))
        .unwrap();
    }
    let mut t = Tally::default();
    let mut bad = Vec::new();
    for (n, w) in WORDS.iter().enumerate() {
        for name in [format!("\"{w}\""), w.to_string()] {
            // bare, these are the clock and not the column: two runs a second apart differ on SQLite alone
            if name.starts_with("current_") {
                continue;
            }
            for sql in [
                format!("SELECT {name} FROM c{n} ORDER BY id"),
                format!("SELECT c{n}.{name} FROM c{n} WHERE {name} > 0 ORDER BY {name}"),
                format!("SELECT x FROM {name} ORDER BY id"),
                format!("SELECT {name}.x FROM {name} ORDER BY {name}.id"),
                format!("SELECT {name}.id FROM c{n} AS {name} ORDER BY 1"),
                format!("SELECT id AS {name} FROM c{n} ORDER BY {name}"),
                format!("SELECT id AS {name}, count(*) FROM c{n} GROUP BY 1 ORDER BY 1"),
                format!("SELECT q.{name} FROM (SELECT {name} FROM c{n}) AS q ORDER BY 1"),
            ] {
                tally(&db, &sql, &[], &mut t, &mut bad);
            }
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
    println!(
        "duckdb words as names: {} routed, {} kept, {} refused by both",
        t.routed, t.kept, t.refused
    );
    assert!(t.routed > 200, "only {} were routed", t.routed);
    let _ = std::fs::remove_dir_all(dir);
}

/// The findings of the third review of #857, which `main` has too: a `RIGHT` or `FULL JOIN` after a comma, a
/// product through a name that stands for arithmetic, and a subquery in `FROM` beside a source that has the name
/// of one around it.
#[test]
fn joins_after_a_comma_names_in_products_and_sources_beside_a_subquery_answer_as_sqlite_does() {
    let dir = scratch("review3");
    let db = Database::open(dir.join("r.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE a (x INTEGER); INSERT INTO a VALUES (1), (2);
         CREATE TABLE b (id INTEGER); INSERT INTO b VALUES (1);
         CREATE TABLE c (id INTEGER); INSERT INTO c VALUES (2);
         CREATE TABLE r (a INTEGER, b INTEGER); INSERT INTO r VALUES (6000000000000000000, 0);
         CREATE TABLE t (id INTEGER, k INTEGER); INSERT INTO t VALUES (1, 10), (2, 20);
         CREATE TABLE u (id INTEGER, k INTEGER); INSERT INTO u VALUES (1, 30), (2, 20);
         CREATE TABLE v (id INTEGER, k INTEGER); INSERT INTO v VALUES (1, 10), (2, 20), (3, 30), (4, 30);",
    )
    .unwrap();
    // answered on SQLite
    for sql in [
        "SELECT count(*) FROM a, b RIGHT JOIN c ON b.id = c.id",
        "SELECT count(*) FROM a, b FULL JOIN c ON b.id = c.id",
        "SELECT count(*) FROM a JOIN b ON a.x = b.id, b AS d RIGHT JOIN c ON d.id = c.id",
        // DuckDB would not see `a` in this `ON`
        "SELECT a.x, b.id, c.id FROM a, b LEFT JOIN c ON a.x = c.id ORDER BY 1, 2",
        "SELECT a * 2 AS x FROM r WHERE x * b = 0",
        "SELECT a * 2 AS x FROM r ORDER BY x * b",
        "SELECT d.a FROM (SELECT a, a * 2 AS x, b FROM r) d WHERE d.x * d.b = 0",
        "SELECT d.x * d.b FROM (SELECT a * 2 AS x, b FROM r) d",
        "SELECT d.x * 0 FROM (SELECT a * b AS x FROM r) d",
        "SELECT e.y * e.b FROM (SELECT d.x AS y, d.b FROM (SELECT a * 2 AS x, b FROM r) d) e",
        "SELECT d.x * d.b FROM (SELECT * FROM (SELECT a * 2 AS x, b FROM r)) d",
        "SELECT o.id, (SELECT count(*) FROM u AS o, (SELECT v.id FROM v WHERE v.k = o.k) d) FROM t AS o ORDER BY o.id",
        "SELECT o.id, (SELECT count(*) FROM u AS o, (SELECT e.id FROM (SELECT v.id FROM v WHERE v.k = o.k) e) d) FROM t AS o ORDER BY o.id",
    ] {
        let mut t = Tally::default();
        diff(&db, sql, &[], &mut t);
        assert_eq!((t.kept, t.routed), (1, 0), "{sql}");
    }
    // and their neighbours on the copy
    for sql in [
        "SELECT a.x, b.id, c.id FROM a, b LEFT JOIN c ON b.id = c.id ORDER BY 1, 2",
        "SELECT count(*) FROM a JOIN b ON a.x = b.id RIGHT JOIN c ON b.id = c.id",
        "SELECT d.a FROM (SELECT a, b FROM r) d WHERE d.a * d.b = 0",
        "SELECT o.id, (SELECT count(*) FROM u, (SELECT v.id FROM v WHERE v.k = o.k) d) FROM t AS o ORDER BY o.id",
    ] {
        let mut t = Tally::default();
        diff(&db, sql, &[], &mut t);
        assert_eq!(t.routed, 1, "{sql}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// The classes that the grammar found (#651): each is refused as a whole, with both engines forced.
fn stays_on_sqlite(tag: &str, schema: &str, statements: &[&str]) {
    let dir = scratch(tag);
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch(schema).unwrap();
    for sql in statements {
        let mut t = Tally::default();
        diff(&db, sql, &[], &mut t);
        assert_eq!((t.kept, t.routed), (1, 0), "{sql}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

const CLASS_SCHEMA: &str = "
    CREATE TABLE o (id INTEGER PRIMARY KEY, s TEXT, n INTEGER);
    INSERT INTO o VALUES (1, 'z', 1), (2, 'b', 9);
    CREATE TABLE e (i INTEGER);
    INSERT INTO e VALUES (0), (7);
    CREATE TABLE none (x INTEGER);
    CREATE TABLE a (x INTEGER);
    INSERT INTO a VALUES (1), (2);
    CREATE TABLE b (y INTEGER, z INTEGER);
    INSERT INTO b VALUES (1, 7);";

#[test]
fn a_result_name_that_the_star_gives_too_sorts_as_in_sqlite() {
    stays_on_sqlite(
        "class-star",
        CLASS_SCHEMA,
        &[
            "SELECT o.*, n AS s FROM o ORDER BY s",
            "SELECT *, id AS n FROM o ORDER BY n DESC",
        ],
    );
}

#[test]
fn an_aggregate_of_an_outer_column_is_computed_where_sqlite_computes_it() {
    stays_on_sqlite(
        "class-outer-aggregate",
        CLASS_SCHEMA,
        &[
            "SELECT (SELECT max(n) FROM none) FROM o",
            // the column of the SELECT around is also a `GROUP BY` term
            "SELECT (SELECT x FROM a GROUP BY x, o.id HAVING max(o.id) ORDER BY 1 LIMIT 1) FROM o",
            "SELECT (SELECT n FROM a GROUP BY n HAVING max(n) = 5 ORDER BY 1 LIMIT 1) FROM o",
            // the outer column is named through a result name
            "SELECT (SELECT o.n AS q FROM e GROUP BY i HAVING max(q) > 5 LIMIT 1) FROM o",
            "SELECT (SELECT o.n AS q FROM e GROUP BY i ORDER BY max(q) LIMIT 1) FROM o",
            "SELECT (SELECT o.n + 1 AS q FROM e GROUP BY i HAVING sum(q) > 5 LIMIT 1) FROM o",
            "SELECT (SELECT max(o.n) FROM none) FROM o",
        ],
    );
}

#[test]
fn a_column_neither_grouped_nor_aggregated_is_read_as_sqlite_reads_it() {
    stays_on_sqlite(
        "class-loose",
        CLASS_SCHEMA,
        &[
            "SELECT (SELECT count(*) FROM e HAVING i) FROM e",
            "SELECT (SELECT min(id) FROM o HAVING n >= id) FROM o",
            "SELECT id FROM o ORDER BY (SELECT max(id) FROM o HAVING n), 1",
            "SELECT (SELECT count(*) + i FROM e) FROM e",
        ],
    );
}

#[test]
fn an_aggregate_in_order_by_alone_does_not_make_one_row_of_a_subquery() {
    stays_on_sqlite(
        "class-order-aggregate",
        CLASS_SCHEMA,
        &["SELECT 2 FROM o WHERE NOT EXISTS (SELECT 1 FROM o WHERE id = -1 ORDER BY min(n), 1)"],
    );
}

/// DuckDB 2.0.1 gives no row for the first of these, with no outer column at all.
#[test]
fn an_outer_join_in_a_subquery_of_an_expression_stays_on_sqlite() {
    stays_on_sqlite(
        "class-outer-join",
        CLASS_SCHEMA,
        &[
            "SELECT * FROM o WHERE EXISTS (SELECT 1 FROM a LEFT JOIN b ON x = y AND x = z)",
            "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM e LEFT JOIN a ON i <> i)",
        ],
    );
}

/// SQLite 3.53 answers `EXISTS` of the first statement as if it had no `OFFSET`. DuckDB 2.0.1 gives the row of
/// id 4 for the last one when id 6 was written after the copy was built.
#[test]
fn an_offset_stays_on_sqlite() {
    stays_on_sqlite(
        "class-offset",
        CLASS_SCHEMA,
        &[
            "SELECT id FROM o WHERE NOT EXISTS (SELECT DISTINCT 1 FROM a ORDER BY 1 LIMIT 1 OFFSET 2)",
            "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM a LIMIT 1 OFFSET 5)",
            "SELECT s, id FROM o ORDER BY 1, 2 LIMIT 2 OFFSET 1",
        ],
    );
}

#[test]
fn a_sum_of_integers_only_in_order_by_is_added_as_in_sqlite() {
    let big = "CREATE TABLE t (g INTEGER, n INTEGER);
        INSERT INTO t VALUES (9223372036854775807, 1), (9223372036854775807, 1);";
    let dir = scratch("class-order-sum");
    let db = Database::open(dir.join("c.db")).unwrap();
    db.execute_batch(big).unwrap();
    let mut t = Tally::default();
    diff(
        &db,
        "SELECT n FROM t GROUP BY n ORDER BY 1, sum(g)",
        &[],
        &mut t,
    );
    assert_eq!(t.routed, 0);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_star_beside_an_aggregate_stays_on_sqlite() {
    stays_on_sqlite(
        "star",
        "CREATE TABLE e (i INTEGER, j INTEGER); INSERT INTO e VALUES (1, 2), (3, 4);",
        &[
            "SELECT *, count(*) FROM e",
            "SELECT e.*, max(j) FROM e",
            "SELECT 1 FROM e WHERE EXISTS (SELECT *, count(*) FROM e HAVING count(*) > 0)",
            "SELECT (SELECT max(i) FROM (SELECT *, count(*) FROM e) AS d) FROM e",
        ],
    );
}

#[test]
fn a_grouped_expression_used_again_is_answered_by_the_copy_as_by_sqlite() {
    let dir = scratch("grouped");
    let db = Database::open(dir.join("g.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE t (a INTEGER, b INTEGER); INSERT INTO t VALUES (1, 2), (1, 3), (5, 2), (NULL, 4);",
    )
    .unwrap();
    for (sql, params) in [
        "SELECT a + 1, count(*) FROM t GROUP BY a + 1 ORDER BY a + 1",
        "SELECT a + 1, count(*) FROM t GROUP BY a + 1 HAVING a + 1 > 2 ORDER BY 1",
        "SELECT a / 2, count(*) FROM t GROUP BY a / 2 ORDER BY a / 2 DESC",
        "SELECT *, count(*) FROM t GROUP BY 1, 2 ORDER BY 1, 2",
        // the term in brackets is a column number in both engines; nothing here needs it resolved
        "SELECT 7, count(*) FROM t GROUP BY (1)",
        // brackets around a term or a result column
        "SELECT a, count(*) FROM t GROUP BY (a) ORDER BY a",
        "SELECT a + 1, count(*) FROM t GROUP BY (a + 1) ORDER BY (a + 1)",
        "SELECT (a + 1), count(*) FROM t GROUP BY a + 1 HAVING (a + 1) > 2 ORDER BY 1",
        // grouped by number or by name, with a `?` in a string
        "SELECT a || '?', count(*) FROM t GROUP BY 1 ORDER BY 1",
        "SELECT a || '?' AS k, count(*) FROM t GROUP BY k ORDER BY k",
        // a result name used again where it is grouped
        "SELECT a AS k, count(*) FROM t GROUP BY a HAVING k > 0 ORDER BY k",
        "SELECT a + b AS k, count(*) FROM t GROUP BY k HAVING k > 3 ORDER BY k",
        "SELECT a + b AS k, count(*) FROM t GROUP BY a, b HAVING k > 3 ORDER BY 1",
        "SELECT count(*) AS c, a FROM t GROUP BY a HAVING c > 1 ORDER BY c, a",
        // the aggregate's subquery refers to the aggregate's own SELECT
        "SELECT count((SELECT max(u.b) FROM t AS u WHERE u.a = t.a)) FROM t",
    ]
    .map(|sql| (sql, Vec::new()))
    .into_iter()
    .chain([(
        "SELECT a + ?, count(*) FROM t GROUP BY 1 ORDER BY 1",
        vec![Value::Integer(10)],
    )]) {
        let sqlite = db.query_on(sql, &params, Engine::Sqlite).unwrap();
        let copy = db.query_on(sql, &params, Engine::DuckDb).unwrap();
        assert_eq!(copy.engine, Engine::DuckDb, "{sql}: {}", copy.reason);
        assert_eq!(sqlite.rows.to_values(), copy.rows.to_values(), "{sql}");
    }
}

/// The edge values of the rules that widened the router: `LIKE` (ASCII case, `_` of one character, a NUL), `substr`
/// (characters, a NUL), a `CASE` or `coalesce` in a sum that meets no REAL (the INTEGER 0), a division of REALs,
/// `round` at its halves and limits, and sums of expressions that overflow or have no value.
#[test]
fn the_edge_values_of_the_widened_rules_answer_as_sqlite_does() {
    let dir = scratch("widened");
    let db = Database::open(dir.join("w.db")).unwrap();
    db.execute_batch("CREATE TABLE w (id INTEGER PRIMARY KEY, s TEXT, r REAL, i INTEGER)")
        .unwrap();
    let texts = [
        "",
        "a",
        "A",
        "abc",
        "aBc",
        "é",
        "É",
        "e\u{301}",
        "👍a",
        "ß",
        "İ",
        "K",
        "a%c",
        "a_c",
        "a\\c",
        "a\nc",
        "a\0b",
        "\0",
        "special 1 requests",
        "PROMO BRASS",
    ];
    let reals = [
        0.0,
        -0.0,
        0.5,
        -0.5,
        1.5,
        2.5,
        -2.5,
        1.005,
        2.675,
        4503599627370495.5,
        4503599627370497.0,
        1e300,
        -1e300,
        f64::INFINITY,
        f64::NEG_INFINITY,
        5e-324,
        0.1,
        123456.789012345,
    ];
    for (n, t) in texts.iter().enumerate() {
        let r = Value::Real(reals[n % reals.len()]);
        db.execute(
            "INSERT INTO w (s, r, i) VALUES (?1, ?2, ?3)",
            &[Value::from(*t), r, int(n as i64 - 3)],
        )
        .unwrap();
    }
    db.execute("INSERT INTO w (s, r, i) VALUES (NULL, NULL, NULL)", &[])
        .unwrap();
    let mut t = Tally::default();
    let patterns = [
        "%",
        "_",
        "__",
        "a%",
        "%C",
        "%b%",
        "a_c",
        "é",
        "É",
        "e_",
        "a\\%c",
        "a\\c",
        "a\n%",
        "k",
        "%s",
        "%special%requests%",
        "PROMO%",
        "%brass",
        "👍_",
        "i",
    ];
    // one row at a time too, so that a row that gives up (a NUL) does not hide the others
    for id in 1..=texts.len() as i64 + 1 {
        for p in patterns {
            let sql = format!("SELECT s LIKE '{p}', s NOT LIKE '{p}' FROM w WHERE id = {id}");
            diff(&db, &sql, &[], &mut t);
        }
        for args in ["1", "2", "1, 0", "1, 1", "2, 2", "3, 100", "100"] {
            diff(
                &db,
                &format!("SELECT substr(s, {args}) FROM w WHERE id = {id}"),
                &[],
                &mut t,
            );
        }
        for sql in [
            "round(r), round(r, 0), round(r, 1), round(r, 2), round(r, 15), round(r, 30), round(r, 99), round(i, 2)",
            "r / r, r / 0.0, r / -0.0, 1.0 / r, i / r, r / i, (r - r) / 2.0",
            "coalesce(r, 0.5), CASE WHEN r THEN 'y' ELSE 'n' END, CASE r WHEN 0.5 THEN i END",
        ] {
            diff(
                &db,
                &format!("SELECT {sql} FROM w WHERE id = {id}"),
                &[],
                &mut t,
            );
        }
        for sql in [
            "sum(CASE WHEN i > 100 THEN r ELSE 0 END)",
            "sum(CASE WHEN i > 0 THEN r ELSE 0 END)",
            "sum(coalesce(r, 0)), avg(coalesce(r, 0))",
            "sum(coalesce(0, r)), sum(coalesce(r, 0, i * 1.5)), avg(coalesce(0, r))",
            "sum(r / r / 2.0), sum(r / 2.0 * r / r), min(1.0 / r / r)",
            "sum(r * r), sum(r - r), sum(r * 0), avg(r * (1 - r)), sum(i * i), sum(r / i)",
        ] {
            diff(
                &db,
                &format!("SELECT {sql} FROM w WHERE id = {id}"),
                &[],
                &mut t,
            );
            diff(
                &db,
                &format!("SELECT {sql} FROM w WHERE id <= {id}"),
                &[],
                &mut t,
            );
        }
    }
    for sql in [
        "SELECT sum(CASE WHEN s = 'a' THEN r ELSE 0 END) FROM w WHERE s = 'b'",
        "SELECT i / 2 AS g, sum(CASE WHEN i > 100 THEN r ELSE 0 END) FROM w GROUP BY g ORDER BY g",
        "SELECT sum(i) * coalesce(2, i) FROM w",
        "SELECT i * i * coalesce(NULL, 1000000) FROM w",
        "SELECT sum(i) * CAST(0.0 AS INTEGER) FROM w",
        "SELECT i * CAST(1000000.0 AS INTEGER) * id FROM w",
        "SELECT sum(i) + max(i / 0) FROM w",
        "SELECT sum(CASE WHEN id = 1 THEN r * r ELSE 0 END) + sum(CASE WHEN id = 2 THEN r * r ELSE 0 END) + sum(CASE WHEN id = 3 THEN r * r ELSE 0 END) FROM w",
        "SELECT i * i * CASE WHEN 1 THEN 1000000 ELSE id END FROM w",
        "SELECT c * i * id FROM (SELECT coalesce(NULL, 1000000000000) AS c, i, id FROM w) q",
        "SELECT r / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 / 2.0 FROM w ORDER BY id",
        "SELECT round(round(round(round(round(round(round(round(round(round(r * 1) * 1) * 1) * 1) * 1) * 1) * 1) * 1) * 1) * 1) * 1 FROM w ORDER BY id",
        "SELECT count(*) FROM w WHERE substr(s, 1, 1) = 'a'",
    ] {
        diff(&db, sql, &[], &mut t);
    }
    assert!(t.routed > t.kept, "routed {} kept {}", t.routed, t.kept);
    // the dates that SQLite reads as written, and those it reads otherwise or not at all
    db.execute_batch("CREATE TABLE days (id INTEGER PRIMARY KEY, d TEXT)")
        .unwrap();
    let dates = [
        "2024-02-29",
        "2023-02-28",
        "2023-02-29",
        "1900-02-29",
        "2000-02-29",
        "2023-04-31",
        "2023-12-31",
        "0000-01-01",
        "9999-12-31",
        "2023-01-01 23:59",
        "2023-01-01T00:00:00",
        "2023-12-31 24:00:00",
        "2023-12-31 23:59:59.9999",
        "2023-01-01Z",
        " 2023-01-01",
        "2023-1-1",
        "now",
        "2460000",
        "",
    ];
    for d in dates {
        db.execute("INSERT INTO days (d) VALUES (?1)", &[Value::from(d)])
            .unwrap();
    }
    for id in 1..=dates.len() {
        for f in ["%Y", "%m", "%d", "%Y-%m", "%Y-%m-%d"] {
            diff(
                &db,
                &format!(
                    "SELECT strftime('{f}', d), CAST(strftime('{f}', d) AS INTEGER) FROM days WHERE id = {id}"
                ),
                &[],
                &mut t,
            );
        }
    }
    // grouped by the expression itself
    let sql = "SELECT strftime('%Y', d), count(*) FROM days GROUP BY strftime('%Y', d) ORDER BY strftime('%Y', d)";
    db.execute_batch(
        "DELETE FROM days; INSERT INTO days (d) VALUES ('2023-01-01'), ('2024-02-29')",
    )
    .unwrap();
    assert!(matches!(check(&db, sql, &[]), Outcome::Routed), "{sql}");
    for x in [
        "2.9", "-2.9", "-0.0", "9.3e18", "-9.3e18", "9e999", "r", "i",
    ] {
        diff(
            &db,
            &format!("SELECT CAST({x} AS INTEGER), CAST({x} AS REAL) FROM w ORDER BY id"),
            &[],
            &mut t,
        );
    }
    // the copy does not follow the pragma, so the handle's reads stay on SQLite from then on
    db.execute("PRAGMA case_sensitive_like = ON", &[]).unwrap();
    let got = db
        .query_on(
            "SELECT count(*) FROM w WHERE s LIKE 'A%'",
            &[],
            Engine::DuckDb,
        )
        .unwrap();
    assert_eq!(got.engine, Engine::Sqlite, "{}", got.reason);
    let _ = std::fs::remove_dir_all(dir);
}

/// Many rows, so that the copy splits a window over its threads and adds through its trees of states; and keys
/// that are -0.0 in one row and 0.0 in another, which are one value to SQLite.
#[test]
fn window_functions_over_many_rows_and_signed_zeros_answer_as_sqlite_does() {
    let dir = scratch("window_many");
    let db = Database::open(dir.join("m.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE m (id INTEGER PRIMARY KEY, g INTEGER, n INTEGER, v REAL);
         WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 60000)
         INSERT INTO m SELECT i, (i * 7) % 13, i % 1000 - 500, ((i * 37) % 1000) / 8.0 FROM s;
         CREATE TABLE z (id INTEGER PRIMARY KEY, x REAL, y REAL);
         INSERT INTO z (x, y) VALUES (-1.0, 0.0), (1.0, 0.0), (0.0, 1.0), (2.0, 1.0), (-2.0, 0.0);",
    )
    .unwrap();
    let mut t = Tally::default();
    for sql in [
        "SELECT id, sum(v) OVER (PARTITION BY g ORDER BY id ROWS UNBOUNDED PRECEDING), avg(n) OVER (PARTITION BY g ORDER BY n), sum(n) OVER (ORDER BY g) FROM m ORDER BY id",
        "SELECT id, sum(v) OVER (), avg(v) OVER (PARTITION BY g), max(v) OVER (ORDER BY v DESC), count(*) OVER (ORDER BY g, n) FROM m ORDER BY id",
        "SELECT id, row_number() OVER (PARTITION BY g ORDER BY v DESC, id), rank() OVER (ORDER BY n), lag(v) OVER (ORDER BY id) FROM m ORDER BY id",
    ] {
        diff(&db, sql, &[], &mut t);
    }
    assert_eq!(t.routed, 3, "kept {}", t.kept);
    for key in ["x * y", "-x * 0.0", "-y"] {
        // no tie decides this one, so the copy answers it
        let before = t.routed;
        let sql = format!(
            "SELECT id, count(*) OVER (PARTITION BY {key}), rank() OVER (ORDER BY {key}), sum(x) OVER (ORDER BY {key}) FROM z ORDER BY id"
        );
        diff(&db, &sql, &[], &mut t);
        assert_eq!(t.routed, before + 1, "stayed on SQLite: {sql}");
        for sql in [
            format!("SELECT id, row_number() OVER (ORDER BY {key}) FROM z ORDER BY id"),
            format!(
                "SELECT id, lag(id) OVER (PARTITION BY {key} ORDER BY id), row_number() OVER (PARTITION BY {key} ORDER BY id) FROM z ORDER BY id"
            ),
            format!(
                "SELECT id, row_number() OVER (ORDER BY {key}, id), count(*) OVER (ORDER BY {key} ROWS UNBOUNDED PRECEDING) FROM z ORDER BY id"
            ),
        ] {
            diff(&db, &sql, &[], &mut t);
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}
