//! Step 1 of #857: the verdict of the typed tree beside today's (`meaning_kept`), over the same texts.
//! Nothing here runs in the library.
//!
//! `cargo test -p humemdb --features analytics --lib routing::compare` compares over the traps of
//! `docs/research/experiments/typed-routing/harness` and fails when a difference is not the one written
//! down in `differences.txt`. `HUMEMDB_WRITE_DIFFERENCES=1` writes that file again.
//! `HUMEMDB_TYPED_WORK=<dir>`, a directory that `types/statements.py` wrote, adds the statements of
//! `sql-extras` and of the two test files, and prints the counts.
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::path::PathBuf;

use rusqlite::Connection;

use super::parse::typed;
use super::scope::Catalog;
use super::{
    FUNCTIONS, Facts, REFUSED, SYNTAX, Tok, decimals_ok, grouping_ok, int_overflow_times_constant,
    int_sum_always_evaluated, integer_count, limit_comma, meaning_kept, sort_terms_ok,
    string_directly_after_ok, tokens,
};
use crate::{Database, Value};

/// One schema, seen by both sides.
struct Schema {
    conn: Connection,
    catalog: Catalog,
    facts: std::sync::Arc<Facts>,
    dir: PathBuf,
}

impl Drop for Schema {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Schema {
    fn new(sql: &str) -> Schema {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("humemdb-typed-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");
        let conn = Connection::open(&path).unwrap();
        // the dumps list a table before the one it refers to, and the bundled SQLite checks that
        conn.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
        conn.execute_batch(sql).unwrap();
        let facts = Database::open(&path).unwrap().facts().unwrap().1;
        let catalog = Catalog::read(&conn).unwrap();
        Schema {
            conn,
            catalog,
            facts,
            dir,
        }
    }

    fn reads(&self, sql: &str) -> bool {
        self.conn.prepare(sql).is_ok_and(|s| s.readonly())
    }

    fn today(&self, sql: &str, params: &[Value]) -> Result<(), String> {
        if self.facts.collation {
            return Err("the schema declares a collation, which DuckDB does not share".into());
        }
        meaning_kept(sql, params, &self.facts)
    }

    /// The typed tree's refusals, and the rules of `meaning_kept` that need no column type and that no
    /// rule of the tree replaces yet.
    fn typed(&self, sql: &str, params: &[Value]) -> Result<(), String> {
        if self.catalog.collation {
            return Err("the schema declares a collation, which DuckDB does not share".into());
        }
        let typed = typed(sql, params, &self.catalog)?;
        token_rules(sql, params, &|name| typed.int_sums.contains(name))?;
        match typed.refusals.into_iter().next() {
            Some(r) => Err(r),
            None => Ok(()),
        }
    }
}

/// The word loop of `meaning_kept` without its column types. It goes away rule by rule as the tree
/// takes over.
fn token_rules(sql: &str, params: &[Value], int_col: &dyn Fn(&str) -> bool) -> Result<(), String> {
    let toks = tokens(sql)?;
    if toks
        .windows(2)
        .any(|w| matches!((&w[0], &w[1]), (Tok::Word(a), Tok::Text) if a == "as"))
    {
        return Err("an alias written as a string literal is not read".into());
    }
    decimals_ok(params)?;
    if params.iter().any(|p| matches!(p, Value::Blob(_))) {
        return Err("a parameter is a blob".into());
    }
    if !matches!(toks.first(), Some(Tok::Word(w)) if w == "select") {
        return Err("the statement does not begin with SELECT".into());
    }
    if let Some(i) = toks.iter().position(|t| *t == Tok::Punct(";"))
        && i + 1 != toks.len()
    {
        return Err("more than one statement".into());
    }
    for (i, t) in toks.iter().enumerate() {
        let next_is_paren = toks.get(i + 1) == Some(&Tok::Punct("("));
        match t {
            Tok::Word(w) => {
                if w.starts_with("sqlite_") {
                    return Err(format!("`{w}` is a SQLite system table"));
                }
                if REFUSED.contains(&w.as_str()) {
                    return Err(format!("`{w}` does not mean the same in DuckDB"));
                }
                if next_is_paren
                    && !SYNTAX.contains(&w.as_str())
                    && !FUNCTIONS.contains(&w.as_str())
                {
                    return Err(format!(
                        "function `{w}` is not on the list that keep SQLite's meaning"
                    ));
                }
                if w == "distinct"
                    && matches!(i.checked_sub(1).map(|j| &toks[j]), Some(Tok::Word(p)) if p == "is" || p == "not")
                    && matches!(toks.get(i + 1), Some(Tok::Word(f)) if f == "from")
                {
                    return Err("`IS DISTINCT FROM`".into());
                }
                if w == "limit" && limit_comma(&toks, i) {
                    return Err("`LIMIT a, b` has its offset first in SQLite".into());
                }
                if (w == "limit" || w == "offset") && !integer_count(&toks, params, i) {
                    return Err(format!("`{w}` is not an integer literal or parameter"));
                }
            }
            Tok::Quoted(name) if name.to_lowercase().starts_with("sqlite_") => {
                return Err(format!("`{name}` is a SQLite system table"));
            }
            Tok::Quoted(name) if next_is_paren => {
                return Err(format!("`\"{name}\"(` is a quoted function name"));
            }
            _ => {}
        }
    }
    int_overflow_times_constant(&toks, int_col)?;
    int_sum_always_evaluated(&toks, params, int_col)?;
    grouping_ok(&toks)?;
    sort_terms_ok(&toks)?;
    string_directly_after_ok(&toks)
}

/// `[compared, typed only, today only]`, and a line for each difference.
#[derive(Default)]
struct Report {
    counts: BTreeMap<String, [usize; 3]>,
    lines: String,
}

impl Report {
    fn add(&mut self, source: &str, schema: &Schema, sql: &str) {
        let (old, new) = (schema.today(sql, &[]), schema.typed(sql, &[]));
        let n = self.counts.entry(source.into()).or_default();
        n[0] += 1;
        let (side, why) = match (old, new) {
            (Err(why), Ok(())) => {
                n[1] += 1;
                ("typed only", why)
            }
            (Ok(()), Err(why)) => {
                n[2] += 1;
                ("today only", why)
            }
            _ => return,
        };
        let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        writeln!(self.lines, "{source}\t{side}\t{why}\t{sql}").unwrap();
    }
}

fn harness() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/research/experiments/typed-routing/harness")
}

#[test]
fn the_differences_over_the_traps_are_the_ones_written_down() {
    let read = |name: &str| std::fs::read_to_string(harness().join(name)).unwrap();
    let schema = Schema::new(&read("traps-schema.sql"));
    let mut report = Report::default();
    for sql in read("traps.sql")
        .lines()
        .filter(|l| l.starts_with("SELECT") || l.starts_with("WITH"))
    {
        if schema.reads(sql) {
            report.add("traps", &schema, sql);
        }
    }
    assert!(report.counts["traps"][0] > 50, "{:?}", report.counts);
    let written = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/routing/differences.txt");
    if std::env::var_os("HUMEMDB_WRITE_DIFFERENCES").is_some() {
        std::fs::write(&written, &report.lines).unwrap();
    }
    assert_eq!(report.lines, std::fs::read_to_string(&written).unwrap());
}

#[test]
fn the_differences_over_the_measured_statements() {
    let Ok(work) = std::env::var("HUMEMDB_TYPED_WORK") else {
        return;
    };
    let lines = |name: &str| -> Vec<serde_json::Value> {
        std::fs::read_to_string(format!("{work}/{name}"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    };
    let sources: BTreeMap<String, String> =
        serde_json::from_str(&std::fs::read_to_string(format!("{work}/schemas.json")).unwrap())
            .unwrap();
    let schemas: HashMap<&String, Schema> = sources
        .iter()
        .map(|(name, sql)| (name, Schema::new(sql)))
        .collect();
    let mut report = Report::default();
    for s in lines("typed.jsonl") {
        let schema = &schemas[&s["db"].as_str().unwrap().to_string()];
        let sql = s["sql"].as_str().unwrap();
        if schema.reads(sql) {
            report.add("sql-extras", schema, sql);
        }
    }
    for s in lines("inputs.jsonl") {
        let source = s["src"].as_str().unwrap();
        let sql = s["sql"].as_str().unwrap();
        let schema = s["dbs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| &schemas[&d.as_str().unwrap().to_string()])
            .find(|schema| schema.reads(sql));
        if let (false, Some(schema)) = (source == "sql-extras", schema) {
            report.add(source, schema, sql);
        }
    }
    println!("compared, typed only, today only: {:?}", report.counts);
    std::fs::write(format!("{work}/differences.txt"), report.lines).unwrap();
}

#[test]
fn what_the_typed_verdict_keeps_on_sqlite() {
    let schema = Schema::new(
        "CREATE TABLE e (id INTEGER PRIMARY KEY, i INTEGER, r REAL, s TEXT, age INTEGER, b BLOB);
         CREATE TABLE f (name TEXT);",
    );
    for sql in [
        "SELECT sum(\"r\") FROM e",
        "SELECT EXISTS(SELECT sum(\"i\") FROM e)",
        "SELECT sum(c) FROM (SELECT i = 1 AS c FROM e) q",
        "SELECT -age AS age FROM e GROUP BY age",
        // #887, #888
        "SELECT s IN f FROM e",
        "SELECT b || b FROM e",
        "SELECT x || 'a' FROM (SELECT b AS x FROM e) q",
        // found by the review of step 1
        "SELECT \"max(r)\" || 'x' FROM (SELECT max(r) FROM e) q",
        "SELECT count(*) FROM e a JOIN e b USING (i)",
        "SELECT id FROM e WHERE b IS 'x'",
        "SELECT max(b) FROM e",
    ] {
        assert!(schema.typed(sql, &[]).is_err(), "{sql}");
    }
    let mixed = [Value::Text("5".into()), Value::Integer(1)];
    assert!(
        schema
            .typed("SELECT ? + 1 FROM e JOIN f ON f.name = ?", &mixed)
            .is_err()
    );
    assert!(
        schema
            .typed("SELECT ? FROM e", &[Value::Blob(vec![0x61])])
            .is_err()
    );
    assert_eq!(schema.typed("SELECT sum(r) FROM e", &[]), Ok(()));
}

#[test]
fn an_unknown_type_has_a_cause() {
    let schema = Schema::new("CREATE TABLE e (i INTEGER, s TEXT)");
    for sql in [
        "SELECT s + 1 FROM e",
        "SELECT -s FROM e",
        "SELECT s ->> 'a' FROM e",
    ] {
        let typed = typed(sql, &[], &schema.catalog).unwrap();
        assert!(!typed.unknowns.is_empty(), "{sql}");
        assert!(typed.expressions > 0 && typed.columns.len() == 1, "{sql}");
    }
}

#[test]
fn nested_compound_ctes_are_walked_once_and_depth_is_bounded() {
    let schema = Schema::new("CREATE TABLE e (i INTEGER)");
    let mut sql = "SELECT 1".to_string();
    for _ in 0..45 {
        sql = format!("WITH c AS (SELECT * FROM ({sql}) UNION SELECT 1) SELECT * FROM c");
    }
    typed(&sql, &[], &schema.catalog).unwrap();
    let recursive = "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 5) SELECT n FROM c";
    assert!(
        typed(recursive, &[], &schema.catalog)
            .unwrap()
            .unknowns
            .is_empty()
    );
    let deep = format!("SELECT {}1 FROM e", "1 + ".repeat(5000));
    let got = typed(&deep, &[], &schema.catalog);
    assert!(got.is_err(), "deeper than the limit and typed: {got:?}");
    let deepest = typed("SELECT 1 + 1 + 1", &[], &schema.catalog)
        .unwrap()
        .deepest;
    assert!(deepest > 1);
}

/// Where today's rules refuse more than they must (#889): they match a BLOB column by its name in any
/// table, and refuse a `*` in a subquery while any table, a search index's shadow table among them, has
/// a BLOB column. The tree resolves each name to its table, so it has to allow all three.
#[test]
fn the_over_refusals_by_name_are_gone_with_types() {
    for (schema, sql) in [
        (
            "CREATE TABLE blobs (id BLOB PRIMARY KEY);
             CREATE TABLE events (id INTEGER PRIMARY KEY, kind TEXT, v INTEGER);",
            "SELECT kind, count(*) FROM events WHERE id > 100 GROUP BY kind",
        ),
        (
            "CREATE TABLE blobs (data BLOB);
             CREATE TABLE e (i INTEGER);",
            "SELECT count(*) FROM (SELECT * FROM e) q",
        ),
        (
            "CREATE VIRTUAL TABLE notes USING fts5(body);
             CREATE TABLE e (i INTEGER);",
            "SELECT count(*) FROM (SELECT * FROM e) q",
        ),
    ] {
        let schema = Schema::new(schema);
        assert!(schema.today(sql, &[]).is_err(), "today allows it: {sql}");
        assert_eq!(schema.typed(sql, &[]), Ok(()), "{sql}");
    }
}
