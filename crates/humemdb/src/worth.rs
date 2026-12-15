//! Whether a read is worth sending to the analytical copy (#616, the W2 break-even rule of
//! `docs/README.md`), once routing has shown that DuckDB would give SQLite's answer.
//!
//! The estimate comes from SQLite's own plan: `EXPLAIN QUERY PLAN` says which tables the statement
//! scans and which it searches by an index, and `sqlite_stat1` (else `max(rowid)`) says how big the
//! tables are and how many rows an index lookup returns. From that:
//!
//! * SQLite's time is the rows its plan touches times a per-row cost;
//! * DuckDB's time is a fixed cost plus a scan of every table the statement reads (it has no
//!   indexes, so a point lookup in a big table costs a full scan there);
//! * the copy must first catch up with the changes pending since its watermark.
//!
//! DuckDB runs the statement only when `sqlite - duckdb > catch-up`. There is no learning: the
//! constants below are the whole model.

use std::collections::{BTreeMap, HashMap, HashSet};

use rusqlite::params_from_iter;

use crate::{Connection, Result, Value};

/// The cost constants. They come from the calibration study (`bench/route-calibration/`, #616). Until
/// its timed run is committed they are the numbers of the 2026-12-01 laptop run of #22 (TPC-H SF1 and
/// one million agent-memory rows, DuckDB on 2 threads), reduced as the comments say.
pub(crate) mod cost {
    /// SQLite, one row scanned or fetched through an index and its table, with an aggregate or sort
    /// on top: `mem-agent-kind` 410 to 521 ms over 1,000,000 rows, `tpch-q1` 3283 ms over 6,001,215.
    pub const SQLITE_NS_PER_ROW: f64 = 450.0;
    /// SQLite, one row of a scan that stays inside a covering index (`count(*)`): `mem-count`,
    /// 4.1 ms over 1,000,000 rows.
    pub const SQLITE_NS_PER_COVERED_ROW: f64 = 4.0;
    /// DuckDB, one row of a table it reads (a full scan: the copy has no index): `mem-agent-kind`
    /// 7.4 ms over 1,000,000 rows, `tpch-q1` 52 ms over 6,001,215.
    pub const DUCK_NS_PER_ROW: f64 = 8.0;
    /// SQLite, what a statement costs on an empty table (prepare, step, rows out): the fastest
    /// lookups, 0.03 ms.
    pub const SQLITE_FIXED_NS: f64 = 30_000.0;
    /// DuckDB, what a statement costs on an empty table: prepare, the connection, the null-order
    /// setting, and turning the result back into SQLite's types. `mem-count` 0.509 ms, the fastest
    /// lookups on the copy 0.7 ms.
    pub const DUCK_FIXED_NS: f64 = 500_000.0;
    /// The wait to catch up when anything is pending, and per pending change (a log entry): a line
    /// through the two end points of the freshness arms, 7.5 ms at about 5 changes between queries
    /// and 22.3 ms at about 500.
    pub const CATCHUP_FIXED_NS: f64 = 7_350_000.0;
    pub const CATCHUP_NS_PER_CHANGE: f64 = 29_900.0;
    /// Rows SQLite finds by an equality on an index with no statistics (its own default guess), and
    /// the share of a table a range on an index returns (its own default, one in four).
    pub const DEFAULT_EQ_ROWS: f64 = 10.0;
    pub const RANGE_SHARE: f64 = 0.25;
}

/// What the plan of one statement says.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Estimate {
    /// SQLite's predicted time, ns.
    pub sqlite_ns: f64,
    /// The rows of every table the statement reads, once each: what DuckDB scans.
    pub duck_rows: f64,
    /// The rows SQLite's plan touches, for the reason text.
    pub touched: f64,
}

/// The two sides of the rule.
#[derive(Debug, PartialEq)]
pub(crate) struct Verdict {
    pub duckdb: bool,
    pub reason: String,
}

/// W2: DuckDB when the predicted saving is larger than the predicted catch-up wait. The catch-up is
/// charged wholly to this statement, although later statements then find the copy fresh: that is
/// conservative on purpose.
pub(crate) fn decide(e: &Estimate, pending: i64) -> Verdict {
    let duck_ns = cost::DUCK_FIXED_NS + e.duck_rows * cost::DUCK_NS_PER_ROW;
    let saving = cost::SQLITE_FIXED_NS + e.sqlite_ns - duck_ns;
    let wait = if pending > 0 {
        cost::CATCHUP_FIXED_NS + pending as f64 * cost::CATCHUP_NS_PER_CHANGE
    } else {
        0.0
    };
    let duckdb = saving > wait;
    let ms = |ns: f64| ns / 1e6;
    let reason = format!(
        "{}: SQLite's plan touches about {:.0} rows (predicted {:.2} ms plus its fixed cost), DuckDB scans {:.0} rows (predicted {:.2} ms), \
         the copy has {pending} changes to catch up (predicted wait {:.2} ms); predicted saving {:.2} ms {} the wait",
        if duckdb {
            "DuckDB pays"
        } else {
            "SQLite is enough"
        },
        e.touched,
        ms(e.sqlite_ns),
        e.duck_rows,
        ms(duck_ns),
        ms(wait),
        ms(saving),
        if duckdb { "exceeds" } else { "does not exceed" },
    );
    Verdict { duckdb, reason }
}

/// One step of the plan that reads a table.
#[derive(Debug, PartialEq)]
struct Step {
    /// The name in the plan: a table or its alias.
    name: String,
    search: bool,
    covering: bool,
    /// `None` for a scan, the rowid (an `INTEGER PRIMARY KEY`), or an automatic index.
    index: Option<String>,
    rowid: bool,
    /// Equality columns, and whether a range follows them.
    eq: usize,
    range: bool,
}

fn parse(detail: &str) -> Option<Step> {
    let (search, rest) = if let Some(r) = detail.strip_prefix("SEARCH ") {
        (true, r)
    } else {
        (false, detail.strip_prefix("SCAN ")?)
    };
    let (head, constraint) = match rest.rfind(" (") {
        Some(at) if search && rest.ends_with(')') => (&rest[..at], &rest[at + 2..rest.len() - 1]),
        _ => (rest, ""),
    };
    let (name, using) = head.split_once(" USING ").unwrap_or((head, ""));
    let name = name
        .split(" AS ")
        .next()
        .unwrap_or(name)
        .trim()
        .to_lowercase();
    let covering = using.contains("COVERING");
    let rowid = using.starts_with("INTEGER PRIMARY KEY");
    let index = using
        .split_once("INDEX ")
        .map(|(_, i)| i.trim().to_lowercase())
        .filter(|i| !using.contains("AUTOMATIC") && !i.is_empty());
    let (mut eq, mut range) = (0, false);
    for c in constraint.split(" AND ").filter(|c| !c.is_empty()) {
        if c.contains(">") || c.contains("<") {
            range = true;
        } else {
            eq += 1;
        }
    }
    Some(Step {
        name,
        search,
        covering,
        index,
        rowid,
        eq,
        range,
    })
}

/// Words of the statement, lowercase, to resolve an alias in the plan to its table.
fn words(sql: &str) -> Vec<String> {
    sql.split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect()
}

fn resolve(name: &str, tables: &HashSet<String>, words: &[String]) -> Option<String> {
    if tables.contains(name) {
        return Some(name.to_string());
    }
    // `<table> alias` or `<table> AS alias`
    words.windows(3).enumerate().find_map(|(i, w)| {
        let hit = |t: &str, a: &str| tables.contains(t) && a == name;
        if hit(&w[0], &w[1]) || (w[1] == "as" && hit(&w[0], &w[2])) {
            Some(w[0].clone())
        } else if i + 2 == words.len() - 1 && hit(&w[1], &w[2]) {
            Some(w[1].clone())
        } else {
            None
        }
    })
}

/// A name of SQLite's hidden key that no column of `table` takes (`rowid`, `_rowid_` and `oid` all
/// name the column when there is one), or `None` when every one is taken.
fn rowid_alias(c: &Connection, table: &str) -> Result<Option<&'static str>> {
    let mut st = c
        .conn
        .prepare("SELECT lower(name) FROM pragma_table_xinfo(?1, 'main')")?;
    let mut names = HashSet::new();
    let mut rows = st.query([table])?;
    while let Some(r) = rows.next()? {
        names.insert(r.get::<_, String>(0)?);
    }
    Ok(["rowid", "_rowid_", "oid"]
        .into_iter()
        .find(|a| !names.contains(*a)))
}

/// The plan of `sql` read as a cost estimate, or why it cannot be (the statement then stays on
/// SQLite).
pub(crate) fn estimate(c: &Connection, sql: &str, params: &[Value]) -> Result<Option<Estimate>> {
    let mut tables = HashSet::new();
    let mut st = c.conn.prepare(
        "SELECT lower(name) FROM main.sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
    )?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        tables.insert(r.get::<_, String>(0)?);
    }
    drop(rows);
    drop(st);

    // statistics: table rows, and rows per prefix of each index
    let mut stats: HashMap<(String, String), Vec<f64>> = HashMap::new();
    let mut table_rows: HashMap<String, f64> = HashMap::new();
    let has_stat1: bool = c.conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE name = 'sqlite_stat1')",
        [],
        |r| r.get(0),
    )?;
    if has_stat1 {
        let mut st = c
            .conn
            .prepare("SELECT lower(tbl), lower(coalesce(idx, '')), stat FROM main.sqlite_stat1")?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            let (t, i, s): (String, String, String) = (r.get(0)?, r.get(1)?, r.get(2)?);
            let nums: Vec<f64> = s
                .split_whitespace()
                .filter_map(|n| n.parse().ok())
                .collect();
            if let Some(first) = nums.first() {
                let e = table_rows.entry(t.clone()).or_insert(0.0);
                *e = e.max(*first);
                stats.insert((t, i), nums);
            }
        }
    }

    let mut plan = c.conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
    let mut rows = plan.query(params_from_iter(params.iter()))?;
    // the steps by parent: the steps of one parent are one nested loop
    let mut groups: BTreeMap<i64, Vec<Step>> = BTreeMap::new();
    while let Some(r) = rows.next()? {
        let (parent, detail): (i64, String) = (r.get(1)?, r.get(3)?);
        if let Some(step) = parse(&detail) {
            groups.entry(parent).or_default().push(step);
        }
    }
    drop(rows);
    drop(plan);

    let words = words(sql);
    let mut est = Estimate::default();
    let mut read: HashSet<String> = HashSet::new();
    if groups.is_empty() {
        return Ok(None);
    }
    for steps in groups.values() {
        let mut loops = 1.0_f64;
        for s in steps {
            let Some(table) = resolve(&s.name, &tables, &words) else {
                return Ok(None);
            };
            let n = match table_rows.get(&table) {
                Some(n) => *n,
                None => match rowid_alias(c, &table)? {
                    // every alias shadowed by a column: no cheap count
                    None => return Ok(None),
                    Some(alias) => match c.conn.query_row(
                        &format!(
                            "SELECT coalesce(max({alias}), 0) FROM main.\"{}\"",
                            table.replace('"', "\"\"")
                        ),
                        [],
                        |r| r.get::<_, i64>(0),
                    ) {
                        Ok(n) => n as f64,
                        // a WITHOUT ROWID table has no cheap count
                        Err(_) => return Ok(None),
                    },
                },
            };
            let per_loop = if !s.search {
                n
            } else if s.rowid {
                if s.range { n * cost::RANGE_SHARE } else { 1.0 }
            } else {
                let by_index = s
                    .index
                    .as_ref()
                    .and_then(|i| stats.get(&(table.clone(), i.clone())));
                let base = match by_index {
                    Some(v) if s.eq > 0 => v.get(s.eq).copied().unwrap_or(1.0),
                    None if s.eq > 0 => cost::DEFAULT_EQ_ROWS,
                    _ => n,
                };
                if s.range {
                    base * cost::RANGE_SHARE
                } else {
                    base
                }
            };
            let per_loop = per_loop.min(n).max(0.0);
            let row_ns = if s.covering && !s.search {
                cost::SQLITE_NS_PER_COVERED_ROW
            } else {
                cost::SQLITE_NS_PER_ROW
            };
            est.touched += loops * per_loop;
            est.sqlite_ns += loops * per_loop * row_ns;
            loops *= per_loop.max(1.0);
            if read.insert(table) {
                est.duck_rows += n;
            }
        }
    }
    Ok(Some(est))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_lines() {
        let s = parse("SEARCH memories USING COVERING INDEX ia (agent=? AND hits>?)").unwrap();
        assert_eq!(
            (s.name.as_str(), s.search, s.covering, s.eq, s.range),
            ("memories", true, true, 1, true)
        );
        assert_eq!(s.index.as_deref(), Some("ia"));
        let s = parse("SEARCH m USING INTEGER PRIMARY KEY (rowid=?)").unwrap();
        assert!(s.rowid && s.eq == 1 && !s.range);
        let s = parse("SCAN t USING COVERING INDEX i").unwrap();
        assert!(!s.search && s.covering);
        assert!(parse("USE TEMP B-TREE FOR ORDER BY").is_none());
        assert!(parse("SCAN CONSTANT ROW").is_some());
    }

    #[test]
    fn the_rule() {
        let big = Estimate {
            sqlite_ns: 450e6,
            duck_rows: 1e6,
            touched: 1e6,
        };
        assert!(decide(&big, 0).duckdb);
        // 450 ms saved, 20 000 changes pending: 0.6 s of catch-up
        assert!(!decide(&big, 20_000).duckdb);
        let lookup = Estimate {
            sqlite_ns: 450.0,
            duck_rows: 1e6,
            touched: 1.0,
        };
        assert!(!decide(&lookup, 0).duckdb);
    }
}
