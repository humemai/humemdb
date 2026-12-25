//! Conformance cases for `humemdb-cypher`, and a runner that a compiler plugs into.
//!
//! A case is a Cypher statement, its parameters, a fixture (a small SQLite schema, its rows, and the
//! mapping that makes them a graph), and the answer Neo4j gave on the same graph, recorded once by
//! `tools/record.sh`. Neo4j is not needed to run the cases.
//!
//! A [`Subject`] compiles and runs a case on a fresh SQLite connection that holds the fixture. The
//! runner compares its [`Response`] with the recorded answer and gives each case exactly one
//! [`Outcome`]: same answer, same error, refused with a named fix, or wrong. See `README.md`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};

use rusqlite::Connection;
use serde_json::Value;

pub mod cypher;
pub mod stub;
pub mod tck;
pub mod writes;

/// The suites under `fixtures/`, in report order.
pub const SUITES: [&str; 5] = ["agent-corpus", "graph-ab", "schema", "search", "paths"];

/// The suite whose fixtures a suite uses: `schema` runs on the fixtures of `agent-corpus`.
fn fixtures_of(suite: &str) -> &str {
    match suite {
        "schema" => "agent-corpus",
        other => other,
    }
}

/// The folder that holds the suites.
pub fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures")
}

/// A small SQLite database and the mapping that makes it a graph.
#[derive(Debug, Clone)]
pub struct Fixture {
    pub name: String,
    /// `CREATE TABLE` and `CREATE INDEX` statements.
    pub schema: String,
    /// `INSERT` statements.
    pub data: String,
    /// The mapping in the harness's own JSON form (README, "Mapping"). An adapter turns it into
    /// the compiler's mapping.
    pub mapping: Value,
}

impl Fixture {
    /// A fresh in-memory database with the fixture's tables and rows, foreign keys enforced,
    /// and the index that a comparison of each mapped temporal column asks for.
    pub fn open(&self) -> rusqlite::Result<Connection> {
        let db = Connection::open_in_memory()?;
        register_functions(&db)?;
        db.execute_batch("PRAGMA foreign_keys = ON;")?;
        let needs = self.mapping["needs"].as_array();
        if needs.is_some_and(|n| n.iter().any(|x| x == "vec1")) {
            load_vec1(&db)?;
        } else if vec1_path().exists() {
            // a user who sends CREATE VECTOR INDEX has vec1 loaded; without it that is refused
            load_vec1(&db)?;
        }
        db.execute_batch(&self.schema)?;
        db.execute_batch(&self.data)?;
        db.execute_batch(&cypher::temporal_indexes(&self.mapping))?;
        Ok(db)
    }
}

/// Register the functions that the SQL of a program calls (`humemdb_cypher::functions`), as
/// HumemDB does on each connection it opens.
pub fn register_functions(conn: &Connection) -> rusqlite::Result<()> {
    use humemdb_cypher::functions::{Arg, FUNCTIONS, Out};
    use rusqlite::functions::FunctionFlags;
    use rusqlite::types::{Value as S, ValueRef};

    let flags = FunctionFlags::SQLITE_UTF8
        | FunctionFlags::SQLITE_DETERMINISTIC
        | FunctionFlags::SQLITE_INNOCUOUS;
    for f in FUNCTIONS {
        let call = f.call;
        conn.create_scalar_function(f.name, i32::from(f.arity), flags, move |ctx| {
            let args: Vec<Arg<'_>> = (0..ctx.len())
                .map(|i| match ctx.get_raw(i) {
                    ValueRef::Null => Arg::Null,
                    ValueRef::Integer(i) => Arg::Integer(i),
                    ValueRef::Real(r) => Arg::Real(r),
                    ValueRef::Text(t) => std::str::from_utf8(t).map_or(Arg::Blob(t), Arg::Text),
                    ValueRef::Blob(b) => Arg::Blob(b),
                })
                .collect();
            match call(&args) {
                Ok(Out::Null) => Ok(S::Null),
                Ok(Out::Integer(i)) => Ok(S::Integer(i)),
                Ok(Out::Real(r)) => Ok(S::Real(r)),
                Ok(Out::Text(t)) => Ok(S::Text(t)),
                Ok(Out::Blob(b)) => Ok(S::Blob(b)),
                Err(e) => Err(rusqlite::Error::UserFunctionError(e.to_string().into())),
            }
        })?;
    }
    conn.create_collation(humemdb_cypher::functions::ANY_DEPTH, |_, _| {
        std::cmp::Ordering::Equal
    })?;
    Ok(())
}

/// Where `tools/vec1.sh` builds SQLite's `vec1` extension: `HUMEMDB_VEC1`, or
/// `target/vec1/vec1.so` of the workspace.
pub fn vec1_path() -> PathBuf {
    std::env::var_os("HUMEMDB_VEC1").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/vec1/vec1.so"),
        PathBuf::from,
    )
}

/// Load `vec1` on a connection, as a user of a vector index does on theirs. `rusqlite` keeps
/// `load_extension` behind a feature, so this calls SQLite's own functions on the handle.
pub fn load_vec1(db: &Connection) -> rusqlite::Result<()> {
    use rusqlite::ffi;
    let path = vec1_path();
    let fail =
        |msg: String| rusqlite::Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_ERROR), Some(msg));
    if !path.exists() {
        return Err(fail(format!(
            "{} does not exist: build vec1 with crates/humemdb-conformance/tools/vec1.sh",
            path.display()
        )));
    }
    let c = std::ffi::CString::new(path.to_string_lossy().as_bytes())
        .map_err(|e| fail(e.to_string()))?;
    let mut err: *mut std::os::raw::c_char = std::ptr::null_mut();
    // SAFETY: the handle is open for the life of `db`; the error text is SQLite's and is freed
    // with sqlite3_free.
    let rc = unsafe {
        let h = db.handle();
        ffi::sqlite3_enable_load_extension(h, 1);
        let rc = ffi::sqlite3_load_extension(h, c.as_ptr(), std::ptr::null(), &mut err);
        ffi::sqlite3_enable_load_extension(h, 0);
        rc
    };
    if rc != ffi::SQLITE_OK {
        let msg = if err.is_null() {
            format!("loading {} failed with code {rc}", path.display())
        } else {
            // SAFETY: SQLite wrote a NUL-terminated message
            let m = unsafe { std::ffi::CStr::from_ptr(err) }
                .to_string_lossy()
                .into_owned();
            unsafe { ffi::sqlite3_free(err.cast()) };
            m
        };
        return Err(fail(msg));
    }
    Ok(())
}

/// What Neo4j answered.
#[derive(Debug, Clone, PartialEq)]
pub enum Expected {
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
    },
    /// `class` is the last part of the Neo4j code, for example `ParameterMissing`.
    Error {
        code: String,
        class: String,
        message: String,
    },
}

#[derive(Debug, Clone)]
pub struct Case {
    pub id: String,
    pub suite: String,
    pub group: String,
    pub fixture: String,
    pub statement: String,
    /// Statements run before `statement`, on the same database, without parameters (schema
    /// commands that must exist already). Neo4j answered each of them without an error.
    pub setup: Vec<String>,
    /// A JSON object, values in the tagged form of the README.
    pub params: Value,
    /// The statement ends with `ORDER BY`, so rows are compared in order.
    pub ordered: bool,
    /// Columns that hold a search score: their values are not compared, only the order of the
    /// rows they sort (README, "Search procedures").
    pub scores: Vec<String>,
    pub expected: Expected,
}

/// What a subject returns for one case.
#[derive(Debug, Clone, PartialEq)]
pub enum Response {
    /// Result columns and rows, values in the tagged form of the README.
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
    },
    /// The statement raised. `class` uses Neo4j's names (`SyntaxError`, `ParameterMissing`, ...).
    Error { class: String, message: String },
    /// The statement is not supported. `feature` is an id of the support matrix and `fix` names
    /// the table, mapping entry, or option that would make it work.
    Refused { feature: String, fix: String },
}

/// The one outcome of a case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Outcome {
    SameAnswer,
    SameError,
    Refused,
    Wrong,
}

impl Outcome {
    pub const ALL: [Outcome; 4] = [
        Outcome::SameAnswer,
        Outcome::SameError,
        Outcome::Refused,
        Outcome::Wrong,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Outcome::SameAnswer => "same answer",
            Outcome::SameError => "same error",
            Outcome::Refused => "refused with a named fix",
            Outcome::Wrong => "wrong",
        }
    }
}

/// A compiler under test, or anything else that answers Cypher over the fixture's tables.
pub trait Subject {
    fn name(&self) -> &str;
    /// Compile `case.statement` against `fixture.mapping`, run it on `db` (fresh for this case,
    /// holding the fixture), and return the rows as tagged JSON values.
    fn run(&mut self, case: &Case, fixture: &Fixture, db: &Connection) -> Response;
}

/// The cases of one folder under `fixtures/`.
#[derive(Debug, Clone)]
pub struct Suite {
    pub name: String,
    pub fixtures: BTreeMap<String, Fixture>,
    pub cases: Vec<Case>,
}

fn read(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))
}

fn text(v: &Value, key: &str) -> Result<String, String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("missing text field `{key}`"))
}

fn strings(v: &Value) -> Result<Vec<String>, String> {
    v.as_array()
        .ok_or("expected a list")?
        .iter()
        .map(|x| {
            x.as_str()
                .map(str::to_owned)
                .ok_or("expected text".to_owned())
        })
        .collect()
}

fn rows(v: &Value) -> Result<Vec<Vec<Value>>, String> {
    v.as_array()
        .ok_or("rows: expected a list")?
        .iter()
        .map(|r| {
            r.as_array()
                .cloned()
                .ok_or("a row is not a list".to_owned())
        })
        .collect()
}

pub(crate) fn parse_case(line: &str) -> Result<Case, String> {
    let v: Value = serde_json::from_str(line).map_err(|e| e.to_string())?;
    let e = v.get("expected").ok_or("missing `expected`")?;
    let expected = if e.get("ok").and_then(Value::as_bool) == Some(true) {
        Expected::Rows {
            columns: strings(e.get("columns").ok_or("missing columns")?)?,
            rows: rows(e.get("rows").ok_or("missing rows")?)?,
        }
    } else {
        Expected::Error {
            code: text(e, "code")?,
            class: text(e, "class")?,
            message: text(e, "message")?,
        }
    };
    Ok(Case {
        id: text(&v, "id")?,
        suite: text(&v, "suite")?,
        group: text(&v, "group")?,
        fixture: text(&v, "fixture")?,
        statement: text(&v, "statement")?,
        setup: match v.get("setup") {
            Some(s) => strings(s)?,
            None => Vec::new(),
        },
        params: v
            .get("params")
            .cloned()
            .unwrap_or(Value::Object(Default::default())),
        ordered: v.get("ordered").and_then(Value::as_bool).unwrap_or(false),
        scores: match v.get("scores") {
            Some(s) => strings(s)?,
            None => Vec::new(),
        },
        expected,
    })
}

impl Suite {
    /// Load `fixtures/<name>`: `cases.jsonl` and one folder per fixture.
    pub fn load(name: &str) -> Result<Suite, String> {
        let dir = fixtures_dir().join(name);
        let mut cases = Vec::new();
        for (n, line) in read(&dir.join("cases.jsonl"))?.lines().enumerate() {
            cases.push(
                parse_case(line).map_err(|e| format!("{name} cases.jsonl line {}: {e}", n + 1))?,
            );
        }
        let mut fixtures = BTreeMap::new();
        for case in &cases {
            if fixtures.contains_key(&case.fixture) {
                continue;
            }
            let f = fixtures_dir().join(fixtures_of(name)).join(&case.fixture);
            let mapping = serde_json::from_str(&read(&f.join("mapping.json"))?)
                .map_err(|e| format!("{}: {e}", f.display()))?;
            fixtures.insert(
                case.fixture.clone(),
                Fixture {
                    name: case.fixture.clone(),
                    schema: read(&f.join("schema.sql"))?,
                    data: read(&f.join("data.sql"))?,
                    mapping,
                },
            );
        }
        Ok(Suite {
            name: name.to_owned(),
            fixtures,
            cases,
        })
    }

    /// Every suite of [`SUITES`].
    pub fn all() -> Result<Vec<Suite>, String> {
        SUITES.iter().map(|s| Suite::load(s)).collect()
    }
}

/// A canonical text for a value: maps by key, floats to 12 significant digits with `-0.0` as
/// `0.0`, and an integer never equal to a float (`1` is not `1.0`, as in Cypher).
pub fn canonical(v: &Value) -> String {
    let mut out = String::new();
    canon(v, &mut out);
    out
}

fn canon(v: &Value, out: &mut String) {
    match v {
        Value::Number(n) if n.is_f64() => {
            let f = n.as_f64().unwrap_or(f64::NAN);
            // -0.0 = 0.0 in Cypher, so both have one text (Literals5.feature [9], [10])
            let f = if f == 0.0 { 0.0 } else { f };
            let _ = write!(out, "f{f:.11e}");
        }
        Value::Number(n) => {
            let _ = write!(out, "i{n}");
        }
        Value::Array(items) => {
            out.push('[');
            for (i, x) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canon(x, out);
            }
            out.push(']');
        }
        // a datetime in one spelling: Neo4j writes nine fraction digits, a column six or none
        Value::Object(map)
            if map.len() == 1
                && map
                    .keys()
                    .all(|k| k == "$datetime" || k == "$localdatetime")
                && map.values().all(|x| spelled(x).is_some()) =>
        {
            for (k, x) in map {
                let _ = write!(out, "{{{k}:{}}}", spelled(x).unwrap_or_default());
            }
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(k.clone()).to_string());
                out.push(':');
                canon(&map[k], out);
            }
            out.push('}');
        }
        other => out.push_str(&other.to_string()),
    }
}

/// A datetime text as HumemDB writes it, with its own offset; `None` for any other value.
fn spelled(v: &Value) -> Option<String> {
    use humemdb_cypher::temporal::{parameter_text, restore};
    let bound = parameter_text(v.as_str()?)?;
    Some(restore(&bound).unwrap_or(bound))
}

fn row_texts(rows: &[Vec<Value>], ordered: bool) -> Vec<String> {
    let mut texts: Vec<String> = rows
        .iter()
        .map(|r| canonical(&Value::Array(r.clone())))
        .collect();
    if !ordered {
        texts.sort();
    }
    texts
}

/// The outcome of one response, with a short reason.
pub fn judge(expected: &Expected, response: &Response, ordered: bool) -> (Outcome, String) {
    match (expected, response) {
        (_, Response::Refused { feature, fix }) => {
            if feature.trim().is_empty() || fix.trim().is_empty() {
                (
                    Outcome::Wrong,
                    "a refusal that names no feature or no fix".into(),
                )
            } else {
                (Outcome::Refused, format!("{feature}: {fix}"))
            }
        }
        (
            Expected::Rows { columns, rows },
            Response::Rows {
                columns: c,
                rows: r,
            },
        ) => {
            if columns != c {
                return (Outcome::Wrong, format!("columns {c:?}, Neo4j {columns:?}"));
            }
            let (want, got) = (row_texts(rows, ordered), row_texts(r, ordered));
            if want == got {
                return (Outcome::SameAnswer, format!("{} rows", r.len()));
            }
            let first = want
                .iter()
                .zip(&got)
                .position(|(a, b)| a != b)
                .unwrap_or(want.len().min(got.len()));
            let show = |t: &[String]| t.get(first).cloned().unwrap_or_else(|| "(none)".into());
            (
                Outcome::Wrong,
                format!(
                    "{} rows, Neo4j {}; first difference at {first}: {} against Neo4j {}",
                    got.len(),
                    want.len(),
                    show(&got),
                    show(&want)
                ),
            )
        }
        (Expected::Rows { .. }, Response::Error { class, message }) => (
            Outcome::Wrong,
            format!("raised {class} ({message}) where Neo4j answered"),
        ),
        (Expected::Error { class, .. }, Response::Error { class: c, .. }) if class == c => {
            (Outcome::SameError, class.clone())
        }
        (Expected::Error { code, .. }, Response::Error { class, message }) => (
            Outcome::Wrong,
            format!("raised {class} ({message}), Neo4j {code}"),
        ),
        (Expected::Error { code, .. }, Response::Rows { rows, .. }) => (
            Outcome::Wrong,
            format!("answered {} rows where Neo4j raised {code}", rows.len()),
        ),
    }
}

/// Put null in the score columns, so that rows compare without them.
fn mask(columns: &[String], rows: &mut [Vec<Value>], scores: &[String]) {
    for (i, c) in columns.iter().enumerate() {
        if scores.contains(c) {
            for r in rows.iter_mut() {
                if let Some(v) = r.get_mut(i) {
                    *v = Value::Null;
                }
            }
        }
    }
}

/// The result of one case.
#[derive(Debug, Clone)]
pub struct CaseResult {
    pub suite: String,
    pub group: String,
    pub id: String,
    pub outcome: Outcome,
    pub detail: String,
}

/// Run every case of a suite on the subject, each on a fresh copy of its fixture. A fixture that
/// does not load is a fault of the harness and is returned as an error; a subject that panics is
/// wrong for that case.
pub fn run(suite: &Suite, subject: &mut dyn Subject) -> Result<Vec<CaseResult>, String> {
    let mut out = Vec::with_capacity(suite.cases.len());
    for case in &suite.cases {
        let fixture = &suite.fixtures[&case.fixture];
        let db = fixture.open().map_err(|e| {
            format!(
                "{}/{}: fixture does not load: {e}",
                suite.name, fixture.name
            )
        })?;
        let response = catch_unwind(AssertUnwindSafe(|| {
            for s in &case.setup {
                let step = Case {
                    statement: s.clone(),
                    setup: Vec::new(),
                    params: Value::Object(Default::default()),
                    ..case.clone()
                };
                match subject.run(&step, fixture, &db) {
                    Response::Rows { .. } => {}
                    // the setup did not run here as it did on Neo4j: that is the answer
                    other => return other,
                }
            }
            subject.run(case, fixture, &db)
        }));
        let (outcome, detail) = match response {
            Ok(mut r) => {
                if let Response::Rows { rows, .. } = &mut r {
                    let sets = label_sets(&fixture.mapping);
                    rows.iter_mut()
                        .flatten()
                        .for_each(|v| sort_label_lists(v, &sets));
                }
                let mut expected = case.expected.clone();
                if let (
                    Expected::Rows {
                        columns,
                        rows: want,
                    },
                    Response::Rows {
                        columns: c,
                        rows: got,
                    },
                ) = (&mut expected, &mut r)
                {
                    mask(columns, want, &case.scores);
                    mask(c, got, &case.scores);
                }
                judge(&expected, &r, case.ordered)
            }
            Err(_) => (Outcome::Wrong, "the subject panicked".into()),
        };
        out.push(CaseResult {
            suite: suite.name.clone(),
            group: case.group.clone(),
            id: case.id.clone(),
            outcome,
            detail,
        });
    }
    Ok(out)
}

/// The label sets of the mapping's node tables.
pub(crate) fn label_sets(mapping: &Value) -> Vec<BTreeSet<String>> {
    let nodes = mapping
        .get("nodes")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    nodes
        .iter()
        .filter_map(|n| n.get("labels").and_then(Value::as_array))
        .map(|l| {
            l.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .collect()
}

/// `labels()` has no defined order, so a list of strings that is the label set of a node table
/// is sorted, as the recorded answers are (tools/record_neo4j.py).
pub(crate) fn sort_label_lists(v: &mut Value, sets: &[BTreeSet<String>]) {
    match v {
        Value::Array(items) => {
            let names: Option<BTreeSet<String>> = items
                .iter()
                .map(|x| x.as_str().map(str::to_owned))
                .collect();
            match names {
                Some(set) if !items.is_empty() && sets.contains(&set) => {
                    items.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
                }
                _ => items.iter_mut().for_each(|x| sort_label_lists(x, sets)),
            }
        }
        Value::Object(map) => map.values_mut().for_each(|x| sort_label_lists(x, sets)),
        _ => {}
    }
}

/// Counts per suite and group, in the order of [`Outcome::ALL`].
pub fn tally(results: &[CaseResult]) -> BTreeMap<(String, String), [usize; 4]> {
    let mut t: BTreeMap<(String, String), [usize; 4]> = BTreeMap::new();
    for r in results {
        let i = Outcome::ALL
            .iter()
            .position(|o| *o == r.outcome)
            .unwrap_or(3);
        t.entry((r.suite.clone(), r.group.clone())).or_default()[i] += 1;
    }
    t
}

/// A Markdown table with one row per suite and group, and a total per suite.
pub fn markdown(subject: &str, results: &[CaseResult]) -> String {
    let mut s = format!(
        "Subject: `{subject}`. Cases: {}.\n\n| suite | group | cases |",
        results.len()
    );
    for o in Outcome::ALL {
        let _ = write!(s, " {} |", o.name());
    }
    s.push_str("\n|---|---|---:|---:|---:|---:|---:|\n");
    let t = tally(results);
    let mut totals: BTreeMap<String, [usize; 4]> = BTreeMap::new();
    for ((suite, group), c) in &t {
        let _ = writeln!(
            s,
            "| {suite} | {group} | {} | {} | {} | {} | {} |",
            c.iter().sum::<usize>(),
            c[0],
            c[1],
            c[2],
            c[3]
        );
        let tot = totals.entry(suite.clone()).or_default();
        for (t, x) in tot.iter_mut().zip(c) {
            *t += x;
        }
    }
    for (suite, c) in &totals {
        let _ = writeln!(
            s,
            "| **{suite}** | all | {} | {} | {} | {} | {} |",
            c.iter().sum::<usize>(),
            c[0],
            c[1],
            c[2],
            c[3]
        );
    }
    s
}
