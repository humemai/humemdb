//! Routing a read to the analytical copy (#22, #11, #616). `Database::query` chooses the engine
//! itself (the caller never names one): safety first (the closed list below), then whether the
//! statement is worth it (`worth.rs`, the W2 break-even rule). `Database::query_on` forces an engine
//! for tests and benchmarks. HumemDB runs a statement on DuckDB only when it can show that the answer
//! is the one SQLite gives, and otherwise runs it on SQLite and says why.
//!
//! No SQL is translated in this slice, with two exceptions (#627): a decimal literal is written as a
//! `DOUBLE` and an integer `sum` as a cast that raises where SQLite might (see [`meaning_kept`]). A
//! statement goes to the copy as it is written (SQLite's dialect) when every token of it means the
//! same in DuckDB, and the database holds nothing that changes the meaning of a name. The list of what keeps its meaning is short and closed: anything
//! not on it stays on SQLite. The translation of #49 widens the list later; each widening is checked
//! by running the statement on both engines in `tests/routing.rs`.
//!
//! The hard rules, each one a reason in [`Routed::reason`]:
//!
//! * the database is in memory, or the thread holds a transaction block (the copy holds committed data);
//! * the connection has temp objects or attached databases (the copy does not see them);
//! * SQLite does not accept the statement as one read (the error then comes from SQLite);
//! * the statement uses a token outside the closed list (see [`meaning_kept`]);
//! * the schema declares a collation, or the statement names a column whose values the copy does not
//!   hold as SQLite does (no declared type, NUMERIC affinity);
//! * the copy cannot be brought up to date, or DuckDB fails on the statement;
//! * (automatic choice only) the copy is missing or due for a rebuild, which a read never waits for: it
//!   runs on SQLite, and when DuckDB would pay if the copy were ready, one background build starts,
//!   or the predicted saving does not exceed the predicted catch-up wait.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use rusqlite::OptionalExtension;

use crate::analytics::{CopyState, Gate, Gated, Started, Ty};
use crate::worth::{self, Estimate};
use crate::{Connection, Database, Result, Rows, Value, lock};

/// An engine that can run a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    /// SQLite, the file itself: the engine of everything that writes, and the fallback of every read.
    Sqlite,
    /// DuckDB over the maintained copy (feature `analytics`): faster for aggregates and scans,
    /// slower for lookups, as measured in `docs/research/duckdb-integration.md`.
    DuckDb,
}

/// The result of [`Database::query_routed`] and [`Database::query_on`]: the rows, which engine
/// produced them, and why.
#[derive(Debug)]
pub struct Routed {
    pub rows: Rows,
    /// The engine that ran the statement.
    pub engine: Engine,
    /// Why this engine ran it: the predicted times when the rule chose, the reason the statement
    /// stayed on SQLite when it did, or that the engine was forced.
    pub reason: Cow<'static, str>,
}

/// What the schema says about the meaning of names, read once per schema version.
#[derive(Debug, Default)]
pub(crate) struct Facts {
    /// Some table or index declares a collation: an ordering or equality that DuckDB does not share.
    collation: bool,
    /// Lowercase names of columns whose values the copy does not hold as SQLite does.
    unfaithful: HashSet<String>,
    /// Lowercase names of columns that are INTEGER or REAL in every table that has one by that name.
    numeric: HashSet<String>,
    /// Lowercase names of columns that are REAL in every table that has one by that name: their `sum`
    /// cannot overflow as an integer (SQLite raises `integer overflow`, DuckDB widens).
    real: HashSet<String>,
    /// Lowercase names of columns that are INTEGER in every table that has one by that name: their
    /// `sum` is routed in a form that raises wherever SQLite might (see [`int_sum`]).
    int: HashSet<String>,
    /// Lowercase names of columns that are INTEGER in at least one table.
    int_any: HashSet<String>,
    /// Some index is partial, or the database has `sqlite_stat4`: SQLite's plan can then depend on
    /// the bound values, so an estimate is kept per binding.
    by_binding: bool,
    /// The size estimate of a statement, by its text, a size signal (the last log entry in units of
    /// 1024 while the copy is ready, the size of the file in pages on a log scale while it is
    /// missing or due for a rebuild, so that a table that grew without DDL is sized again) and, when
    /// the plan can depend on the bindings, the bindings. The plan and statistics are read once, not
    /// on every call. Facts live for one schema version, so a new plan or `ANALYZE` empties it.
    plans: std::sync::Mutex<std::collections::HashMap<(String, i64, String), Option<Estimate>>>,
}

impl Database {
    /// Run one read on the engine named, for tests and benchmarks: the caller of the library uses
    /// [`Database::query`], which chooses.
    ///
    /// With [`Engine::Sqlite`] this is SQLite. With [`Engine::DuckDb`] the statement runs on the
    /// maintained copy (built when missing, and brought up to date with every committed transaction
    /// first) when [`routing`](crate::routing) can show that DuckDB gives SQLite's answer, however
    /// little it is worth; otherwise it runs on SQLite, and [`Routed::reason`] says why. The columns
    /// carry SQLite's names, booleans are `0` and `1`, and dates are text, as SQLite returns them.
    /// Without `ORDER BY`, the order of the rows is unspecified on both engines, and a
    /// floating-point sum may differ in its last digits (DuckDB adds in parallel).
    pub fn query_on(&self, sql: &str, params: &[Value], engine: Engine) -> Result<Routed> {
        if engine == Engine::Sqlite {
            return Ok(Routed {
                rows: self.query_sqlite(sql, params)?,
                engine,
                reason: "SQLite was asked for".into(),
            });
        }
        self.route(sql, params, false)
    }

    /// What [`Database::query`] does, with the engine that ran the statement and why: the rows from
    /// the copy when the answer is certain to be SQLite's (the closed list), the copy is there and
    /// needs no rebuild, and the predicted time saved is larger than the predicted wait to catch up
    /// (`worth.rs`, W2); otherwise from SQLite.
    pub fn query_routed(&self, sql: &str, params: &[Value]) -> Result<Routed> {
        self.route(sql, params, true)
    }

    fn route(&self, sql: &str, params: &[Value], automatic: bool) -> Result<Routed> {
        // the choice is made on SQLite's form of a pgvector operator (#611), as the read runs
        let sql = &*crate::pgvector(sql)?;
        match self.try_copy(sql, params, automatic) {
            Ok((rows, reason)) => Ok(Routed {
                rows,
                engine: Engine::DuckDb,
                reason,
            }),
            Err(reason) => Ok(Routed {
                rows: self.query_sqlite(sql, params)?,
                engine: Engine::Sqlite,
                reason,
            }),
        }
    }

    /// The rows from the copy and why, or the reason they come from SQLite.
    fn try_copy(
        &self,
        sql: &str,
        params: &[Value],
        automatic: bool,
    ) -> std::result::Result<(Rows, Cow<'static, str>), Cow<'static, str>> {
        // the common case of a write must cost nothing here
        if automatic && crate::sql_kind(sql) != crate::Kind::Read {
            return Err("not a read".into());
        }
        // DuckDB's scan cannot call the check, so the caller could not stop the read
        if automatic && self.shared.writer.progress.is_some() {
            return Err(
                "Options.progress is set, and a read on DuckDB cannot call its check".into(),
            );
        }
        if self.path().is_none() {
            return Err("a database in memory has no copy".into());
        }
        if lock(&self.shared.holder).is_some_and(|h| h.thread == std::thread::current().id()) {
            return Err(
                "the thread holds a transaction block, and the copy holds committed data".into(),
            );
        }
        if self.writer_has_local() {
            return Err(
                "the connection has temp objects or attached databases that the copy does not see"
                    .into(),
            );
        }
        // the first call sets up the copy's log and triggers, which is a schema change of its own:
        // a change seen between the facts and the answer is tried once more
        let mut attempt = 0;
        let (rows, names, reason) = loop {
            attempt += 1;
            let (version, facts) = self
                .facts()
                .map_err(|e| format!("the schema could not be read: {e}"))?;
            if facts.collation {
                return Err("the schema declares a collation, which DuckDB does not share".into());
            }
            let duck_sql = meaning_kept(sql, params, &facts)?;
            // SQLite names the columns and says whether it takes the statement as one read
            let names = self
                .sqlite_columns(sql)
                .map_err(|e| format!("SQLite does not take the statement: {e}"))?
                .ok_or("SQLite does not take the statement as a read")?;
            // the break-even rule is checked once here, from the state the router read, and again
            // inside the snapshot that the catch-up uses (the gate), where the pending count is
            // the one the catch-up will pay
            let (first, est) = if automatic {
                let (r, e) = self.worth(sql, params, &facts)?;
                (Cow::Owned(r), Some(e))
            } else {
                (
                    Cow::Borrowed("DuckDB was asked for and its answer is certain to be SQLite's"),
                    None,
                )
            };
            let verdict = std::cell::RefCell::new(None::<String>);
            let gate = |pending: i64| {
                let v = worth::decide(est.as_ref()?, pending);
                if v.duckdb {
                    *verdict.borrow_mut() = Some(v.reason);
                    None
                } else {
                    Some(v.reason)
                }
            };
            let gated = self
                .analytical_gated(&duck_sql, params, est.as_ref().map(|_| &gate as Gate<'_>))
                .map_err(|e| format!("the copy could not answer: {e}"))?;
            let (rows, answered_at) = match gated {
                Gated::Rows(rows, v) => (rows, v),
                Gated::Refused(why) => return Err(why.into()),
            };
            let reason = verdict.into_inner().map_or(first, Cow::Owned);
            // the schema facts, the column names and the copy must come from one schema (the version
            // only grows, so equal at both ends means no change between)
            if answered_at == version {
                break (rows, names, reason);
            }
            if attempt == 2 {
                return Err("the schema changed while the statement was checked".into());
            }
        };
        Ok((same_shape(rows, names)?, reason))
    }

    /// W2 for one statement: `Ok(reason)` when DuckDB pays and the copy is ready, `Err(reason)` when
    /// SQLite runs it. When DuckDB would pay if the copy were fresh and the copy is missing or due for
    /// a rebuild, SQLite runs the read and one background build of the copy starts (#616).
    fn worth(
        &self,
        sql: &str,
        params: &[Value],
        facts: &Facts,
    ) -> std::result::Result<(String, Estimate), String> {
        if self.copy_building() {
            return Err(
                "SQLite: copy building (a build of the copy runs in the background)".into(),
            );
        }
        let (pending, signal, rebuild) = match self
            .copy_pending()
            .map_err(|e| format!("the copy cannot be read: {e}"))?
        {
            CopyState::Ready { pending, high } => (pending, high >> 10, None),
            CopyState::Rebuild { version, pages } => (
                0,
                // negative: never equal to a signal of the ready state
                -1 - ((pages.max(0) as f64 + 1.0).log2() * 8.0) as i64,
                Some(version),
            ),
            CopyState::Busy => {
                return Err("SQLite: copy building or catching up on another thread".into());
            }
        };
        let key = (
            sql.to_string(),
            signal,
            if facts.by_binding {
                format!("{params:?}")
            } else {
                String::new()
            },
        );
        let cached = crate::lock(&facts.plans).get(&key).cloned();
        let est = match cached {
            Some(e) => e,
            None => {
                let e = self
                    .snapshot(|c| worth::estimate(c, sql, params))
                    .map_err(|e| format!("SQLite: the plan could not be read: {e}"))?;
                let mut plans = crate::lock(&facts.plans);
                if plans.len() >= 1024 {
                    plans.clear();
                }
                plans.insert(key, e.clone());
                e
            }
        };
        let est = est.ok_or("SQLite: the plan names something the estimate cannot size")?;
        let verdict = worth::decide(&est, pending);
        if !verdict.duckdb {
            return Err(verdict.reason);
        }
        match rebuild {
            None => Ok((verdict.reason, est)),
            Some(version) => Err(match self.start_build(version) {
                Started::Building => format!(
                    "SQLite: copy building (the copy is missing or due for a rebuild; a build runs in the background). If it were ready: {}",
                    verdict.reason
                ),
                Started::NoReader => "SQLite: the pool has no reader connection (`Options.readers` is 0), so no background build of the copy starts; a forced read builds it".to_string(),
                Started::Failed(why) => format!(
                    "SQLite: the last build of the copy failed ({why}); none is tried again until the schema changes or a forced read runs"
                ),
            }),
        }
    }

    /// The names SQLite gives the columns of a read, `None` when the statement is not read only.
    fn sqlite_columns(&self, sql: &str) -> Result<Option<Vec<String>>> {
        let names = |c: &Connection| -> Result<Option<Vec<String>>> {
            let st = c.conn.prepare(sql)?;
            Ok(st
                .readonly()
                .then(|| st.column_names().map(String::from).collect()))
        };
        match self.reader()? {
            Some(lease) => names(&lease),
            None => self.on_writer(names),
        }
    }

    fn facts(&self) -> Result<(i64, Arc<Facts>)> {
        self.snapshot(|c| {
            let version: i64 = c.conn.query_row("PRAGMA schema_version", [], |r| r.get(0))?;
            let mut slot = lock(&self.shared.analytics.1);
            if let Some((v, facts)) = slot.as_ref()
                && *v == version
            {
                return Ok((version, facts.clone()));
            }
            let collation = c
                .conn
                .query_row(
                    "SELECT 1 FROM main.sqlite_schema WHERE instr(lower(sql), 'collate') > 0 LIMIT 1",
                    [],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            let by_binding = c
                .conn
                .query_row(
                    "SELECT 1 FROM main.sqlite_schema WHERE name = 'sqlite_stat4' \
                     UNION ALL SELECT 1 FROM main.sqlite_schema s, pragma_index_list(s.name, 'main') l \
                     WHERE s.type = 'table' AND l.partial = 1 LIMIT 1",
                    [],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            let mut unfaithful = HashSet::new();
            let (mut numeric, mut other) = (HashSet::new(), HashSet::new());
            let (mut real, mut not_real) = (HashSet::new(), HashSet::new());
            let (mut int, mut not_int) = (HashSet::new(), HashSet::new());
            let mut int_any = HashSet::new();
            let mut st = c.conn.prepare(
                "SELECT p.name, coalesce(p.type, '') FROM main.sqlite_schema s \
                 JOIN pragma_table_xinfo(s.name) p WHERE s.type = 'table' AND s.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
            )?;
            let mut rows = st.query([])?;
            while let Some(r) = rows.next()? {
                let (name, declared): (String, String) = (r.get(0)?, r.get(1)?);
                let name = name.to_lowercase();
                if !Ty::faithful(&declared) {
                    unfaithful.insert(name.clone());
                }
                if Ty::faithful(&declared) && Ty::of(&declared) == Ty::Real {
                    real.insert(name.clone());
                } else {
                    not_real.insert(name.clone());
                }
                if Ty::of(&declared) == Ty::Int {
                    int_any.insert(name.clone());
                }
                if Ty::faithful(&declared) && Ty::of(&declared) == Ty::Int {
                    int.insert(name.clone());
                } else {
                    not_int.insert(name.clone());
                }
                if Ty::faithful(&declared) && matches!(Ty::of(&declared), Ty::Int | Ty::Real) {
                    numeric.insert(name);
                } else {
                    other.insert(name);
                }
            }
            numeric.retain(|n| !other.contains(n));
            real.retain(|n| !not_real.contains(n));
            int.retain(|n| !not_int.contains(n));
            let facts = Arc::new(Facts {
                collation,
                by_binding,
                unfaithful,
                numeric,
                real,
                int,
                int_any,
                plans: Default::default(),
            });
            *slot = Some((version, facts.clone()));
            Ok((version, facts))
        })
    }
}

/// The copy's rows under SQLite's column names, with values as SQLite returns them.
fn same_shape(rows: Rows, names: Vec<String>) -> std::result::Result<Rows, String> {
    let width = rows.columns.len();
    if names.len() != width {
        return Err(format!(
            "SQLite has {} columns and the copy {width}",
            names.len()
        ));
    }
    let mut out = Rows::with_columns(names.into());
    for row in rows.iter() {
        for cell in row.iter() {
            let v = match cell.to_value() {
                Value::Boolean(b) => Value::Integer(i64::from(b)),
                Value::Date(s) | Value::DateTime(s) => Value::Text(s),
                other => other,
            };
            out.push_value(v).map_err(|e| e.to_string())?;
        }
        out.end_row().map_err(|e| e.to_string())?;
    }
    Ok(out)
}

#[derive(Debug, PartialEq)]
enum Tok {
    Word(String),
    Quoted(String),
    Text,
    /// A number; `true` when written with a point or an exponent (a REAL in SQLite, a DECIMAL in DuckDB).
    Num(bool),
    Param,
    Punct(&'static str),
}

/// Words that may stand before `(` without being a function.
const SYNTAX: [&str; 22] = [
    "select",
    "from",
    "where",
    "and",
    "or",
    "not",
    "in",
    "exists",
    "join",
    "on",
    "by",
    "having",
    "as",
    "union",
    "all",
    "except",
    "intersect",
    "case",
    "when",
    "then",
    "else",
    "between",
];

/// The only functions: aggregates that mean the same in both engines (`min` and `max` with one
/// argument; with two, SQLite's are scalar functions and DuckDB's are not).
const FUNCTIONS: [&str; 5] = ["count", "sum", "avg", "min", "max"];

/// Words whose meaning differs, or that name something the copy does not have.
const REFUSED: [&str; 28] = [
    // DuckDB gives the branches one common type (`CASE WHEN 1 THEN '05' ELSE 5 END` is the integer 5
    // there, the text '05' in SQLite)
    "case",
    "union",
    "except",
    "intersect",
    "collate",
    "like",
    "glob",
    "regexp",
    "match",
    "escape",
    "cast",
    "rowid",
    "_rowid_",
    "oid",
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
    "not_indexed",
    "values",
    "returning",
];

/// Whether the statement means the same on DuckDB as on SQLite, by the closed list. `Ok` carries the
/// text DuckDB runs: the statement, with each decimal literal and integer `sum` rewritten. `Err` carries the
/// reason that it runs on SQLite. `unfaithful` holds the lowercase names of columns that the copy does
/// not hold as SQLite does (no declared type, NUMERIC affinity); a statement that names one, or
/// selects `*` while one exists, stays on SQLite.
///
/// The list, with the reason for each exclusion:
///
/// * one `SELECT`, no comments, no named parameter (`?` only), no hex, blob or backtick or bracket quoting;
/// * no `/` or `%` (integer division and remainder differ), no bit operators, no `==`, no `->`;
/// * no `LIKE`, `GLOB`, `COLLATE`, `CAST`, window functions, `WITH`, `VALUES`, `NATURAL`, `true` or
///   `false`, `rowid`, current date words (names, case, types, or hidden columns that differ);
/// * functions only `count`, `sum` (of one INTEGER or REAL column), `avg`, `min`, `max` (one argument for the last two);
/// * `LIMIT a, b` is refused (SQLite's first number is the offset).
pub(crate) fn meaning_kept(
    sql: &str,
    params: &[Value],
    facts: &Facts,
) -> std::result::Result<String, String> {
    let unfaithful = &facts.unfaithful;
    if params
        .iter()
        .any(|p| matches!(p, Value::Real(f) if !f.is_finite()))
    {
        return Err(
            "a parameter is NaN or infinite, which SQLite binds as NULL or differently".into(),
        );
    }
    let (toks, spans) = tokens(sql)?;
    let chars: Vec<char> = sql.chars().collect();
    let text =
        |from: usize, to: usize| -> String { chars[spans[from].0..spans[to].1].iter().collect() };
    // what DuckDB runs instead of what was written: (first char, end char, replacement)
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    decimals_ok(&toks, &spans, &chars, params, &mut edits)?;
    match toks.first() {
        Some(Tok::Word(w)) if w == "select" => {}
        _ => return Err("the statement does not begin with SELECT".into()),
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
                if REFUSED.contains(&w.as_str()) {
                    return Err(format!("`{w}` does not mean the same in DuckDB"));
                }
                if unfaithful.contains(w) {
                    return Err(format!(
                        "column `{w}` is held in the copy with another type than SQLite's"
                    ));
                }
                if next_is_paren && !SYNTAX.contains(&w.as_str()) {
                    if !FUNCTIONS.contains(&w.as_str()) {
                        return Err(format!(
                            "function `{w}` is not on the list that keep SQLite's meaning"
                        ));
                    }
                    if w == "sum" {
                        // `sum(c)` or `sum(t.c)`
                        let (col, close) = match (toks.get(i + 2), toks.get(i + 3), toks.get(i + 4))
                        {
                            (Some(Tok::Word(_)), Some(Tok::Punct(".")), Some(Tok::Word(c))) => {
                                (Some(c), i + 5)
                            }
                            _ => (
                                match toks.get(i + 2) {
                                    Some(Tok::Word(c)) => Some(c),
                                    _ => None,
                                },
                                i + 3,
                            ),
                        };
                        match col {
                            Some(c) if toks.get(close) == Some(&Tok::Punct(")")) => {
                                if facts.real.contains(c) {
                                    // a REAL sum cannot overflow as an integer
                                } else if facts.int.contains(c) {
                                    int_sum_scope(&toks, facts)?;
                                    edits.push((spans[i].0, spans[close].1, int_sum(&text(i + 2, close - 1))));
                                } else {
                                    return Err("`sum` of a column that is not INTEGER or REAL may overflow as an integer in SQLite, which raises where DuckDB widens".into());
                                }
                            }
                            _ => return Err("`sum` of anything but one INTEGER or REAL column may overflow as an integer in SQLite, which raises where DuckDB widens".into()),
                        }
                    }
                    if (w == "min" || w == "max") && top_level_comma(&toks, i + 1) {
                        return Err(format!(
                            "`{w}` with several arguments is a scalar function in SQLite"
                        ));
                    }
                }
                if w == "limit" && limit_comma(&toks, i) {
                    return Err("`LIMIT a, b` has its offset first in SQLite".into());
                }
            }
            Tok::Quoted(name) if next_is_paren => {
                return Err(format!(
                    "`\"{name}\"(` is a quoted function name, which is not checked against the list"
                ));
            }
            Tok::Quoted(name) if unfaithful.contains(&name.to_lowercase()) => {
                return Err(format!(
                    "column `{name}` is held in the copy with another type than SQLite's"
                ));
            }
            Tok::Punct("*") if !unfaithful.is_empty() => {
                let star = matches!(i.checked_sub(1).map(|j| &toks[j]),
                    Some(Tok::Word(w)) if w == "select" || w == "distinct" || w == "all")
                    || matches!(
                        i.checked_sub(1).map(|j| &toks[j]),
                        Some(Tok::Punct("," | "."))
                    );
                if star {
                    return Err(
                        "`*` would include a column that the copy holds with another type".into(),
                    );
                }
            }
            _ => {}
        }
    }
    concat_ok(&toks, params)?;
    real_expressions_ok(&toks, params, facts)?;
    compare_ok(&toks, params, &facts.numeric, &facts.real)?;
    edits.sort();
    let mut out = String::new();
    let mut at = 0;
    for (from, to, with) in edits {
        if from < at {
            return Err("two rewrites of the statement overlap".into());
        }
        out.extend(&chars[at..from]);
        out.push_str(&with);
        at = to;
    }
    out.extend(&chars[at..]);
    Ok(out)
}

/// An integer `sum` is rewritten only where the name is surely a base-table column and the value is
/// surely computed: one `SELECT` (a subquery could rename a column of another type to the name, and
/// DuckDB does not compute an aggregate that nothing reads, so the overflow check would not run), and
/// no alias that takes the name of an INTEGER column.
fn int_sum_scope(toks: &[Tok], facts: &Facts) -> std::result::Result<(), String> {
    if toks
        .iter()
        .filter(|t| matches!(t, Tok::Word(w) if w == "select"))
        .count()
        != 1
    {
        return Err("an integer `sum` is routed only in a statement of one SELECT: in a subquery its overflow check may not run, and its column may be an alias of another type".into());
    }
    for (i, t) in toks.iter().enumerate() {
        if matches!(t, Tok::Word(w) if w == "as")
            && match toks.get(i + 1) {
                Some(Tok::Word(a)) => facts.int.contains(a),
                Some(Tok::Quoted(a)) => facts.int.contains(&a.to_lowercase()),
                _ => false,
            }
        {
            return Err("an alias has the name of an INTEGER column that `sum` reads".into());
        }
    }
    Ok(())
}

/// DuckDB writes a REAL as text differently (`'' || 1e-5` is `'1.0e-05'` in SQLite, `'1e-05'` in
/// DuckDB), and compares an INTEGER with a REAL as doubles where SQLite compares exactly: a REAL
/// computed from a decimal literal or REAL parameter (`hits = 1e8 * 1e8`) can pass 2^53 though each
/// operand is below it. So a decimal literal or REAL parameter beside `||` keeps the statement on
/// SQLite, and so does one beside arithmetic when the statement also compares and holds an INTEGER
/// value (an INTEGER column, an integer parameter, an integer literal).
fn real_expressions_ok(
    toks: &[Tok],
    params: &[Value],
    facts: &Facts,
) -> std::result::Result<(), String> {
    let real = toks.contains(&Tok::Num(true)) || params.iter().any(|p| matches!(p, Value::Real(_)));
    if !real {
        return Ok(());
    }
    if toks.contains(&Tok::Punct("||")) {
        return Err("a decimal literal or REAL parameter beside `||` is written differently as text by SQLite and DuckDB".into());
    }
    let operand_end = |t: &Tok| match t {
        Tok::Num(_) | Tok::Text | Tok::Param | Tok::Quoted(_) | Tok::Punct(")") => true,
        Tok::Word(w) => {
            !SYNTAX.contains(&w.as_str())
                && !matches!(
                    w.as_str(),
                    "distinct" | "limit" | "offset" | "order" | "group" | "desc" | "asc"
                )
        }
        _ => false,
    };
    let arithmetic = toks.iter().enumerate().any(|(i, t)| {
        matches!(t, Tok::Punct("+" | "-" | "*")) && i > 0 && operand_end(&toks[i - 1])
    });
    let compares = toks.iter().any(|t| {
        matches!(t, Tok::Punct("=" | "<>" | "!=" | "<" | ">" | "<=" | ">="))
            || matches!(t, Tok::Word(w) if w == "in" || w == "between")
    });
    let integer = toks.iter().any(|t| match t {
        Tok::Word(w) => facts.int_any.contains(w),
        Tok::Quoted(q) => facts.int_any.contains(&q.to_lowercase()),
        _ => false,
    }) || params
        .iter()
        .any(|p| matches!(p, Value::Integer(_) | Value::Boolean(_)))
        || toks.contains(&Tok::Num(false));
    if arithmetic && compares && integer {
        return Err("arithmetic on a decimal literal or REAL parameter may pass 2^53, and an INTEGER compared with it is exact in SQLite and a DOUBLE in DuckDB".into());
    }
    Ok(())
}

/// What DuckDB runs for `sum(col)` over an INTEGER column `col`: SQLite adds in 64 bits and raises
/// `integer overflow` as soon as a running total leaves them, while DuckDB widens to 128 bits. The
/// result is cast to `BIGINT`, which raises when the total is out of range. The total of the positive
/// values and the total of the negative values are cast too: when both fit, no running total in any
/// order can leave 64 bits, so SQLite does not raise and its answer is the cast total. When either
/// does not fit, the cast raises, the copy does not answer, and the read runs on SQLite, which gives
/// its own answer or its own error (`integer overflow`) for the order it adds in.
fn int_sum(col: &str) -> String {
    format!(
        "CASE WHEN coalesce(CAST(sum(CASE WHEN {col} > 0 THEN {col} END) AS BIGINT), 0) >= 0 \
         AND coalesce(CAST(sum(CASE WHEN {col} < 0 THEN {col} END) AS BIGINT), 0) <= 0 \
         THEN CAST(sum({col}) AS BIGINT) END"
    )
}

/// SQLite has no Boolean type: `(hits > 2) || ''` is the text `'0'` or `'1'`, where DuckDB's
/// concatenation turns a Boolean into `'false'` or `'true'`. So an operand of `||` that is a
/// Boolean (a parenthesized comparison or `IN`, `BETWEEN`, `IS`, `EXISTS`, `AND`, `OR`, `NOT`, or a
/// Boolean parameter) keeps the statement on SQLite; concatenation of text stays eligible.
fn concat_ok(toks: &[Tok], params: &[Value]) -> std::result::Result<(), String> {
    let boolean_group = |inner: &[Tok]| {
        inner.iter().any(|t| {
            matches!(t, Tok::Punct("=" | "<>" | "!=" | "<" | ">" | "<=" | ">="))
                || matches!(t, Tok::Word(w) if matches!(
                    w.as_str(),
                    "and" | "or" | "not" | "in" | "between" | "is" | "isnull" | "notnull" | "exists"
                ))
        })
    };
    let boolean_param = |i: usize| {
        matches!(
            params.get(toks[..i].iter().filter(|t| **t == Tok::Param).count()),
            Some(Value::Boolean(_))
        )
    };
    let refuse = || {
        Err("a Boolean beside `||` is the text 'false' or 'true' in DuckDB and '0' or '1' in SQLite"
            .to_string())
    };
    for (i, t) in toks.iter().enumerate() {
        if *t != Tok::Punct("||") {
            continue;
        }
        // the operand before: a group that ends at `i - 1`, or a parameter
        match i.checked_sub(1).map(|j| &toks[j]) {
            Some(Tok::Punct(")")) => {
                let mut depth = 0;
                for j in (0..i).rev() {
                    match &toks[j] {
                        Tok::Punct(")") => depth += 1,
                        Tok::Punct("(") => {
                            depth -= 1;
                            if depth == 0 {
                                let exists =
                                    j > 0 && matches!(&toks[j - 1], Tok::Word(w) if w == "exists");
                                if exists || boolean_group(&toks[j + 1..i - 1]) {
                                    return refuse();
                                }
                                break;
                            }
                        }
                        _ => {}
                    }
                }
            }
            Some(Tok::Param) if boolean_param(i - 1) => return refuse(),
            _ => {}
        }
        // the operand after: a group that starts at `i + 1`, a parameter, or `NOT`
        match toks.get(i + 1) {
            Some(Tok::Punct("(")) => {
                let mut depth = 0;
                for j in i + 1..toks.len() {
                    match &toks[j] {
                        Tok::Punct("(") => depth += 1,
                        Tok::Punct(")") => {
                            depth -= 1;
                            if depth == 0 {
                                if boolean_group(&toks[i + 2..j]) {
                                    return refuse();
                                }
                                break;
                            }
                        }
                        _ => {}
                    }
                }
            }
            Some(Tok::Param) if boolean_param(i + 1) => return refuse(),
            Some(Tok::Word(w)) if w == "not" || w == "exists" => return refuse(),
            _ => {}
        }
    }
    Ok(())
}

/// Where SQLite compares a text column with a number, it turns the number into text; DuckDB turns the
/// text into a number (`'05' = 5` is true there, false in SQLite) or fails on the first row that
/// is not one. So a comparison with a number (a literal or a numeric parameter) is routed only when the
/// other side is a number, a column that is INTEGER or REAL wherever it is declared, or `count`, `sum`,
/// or `avg` of something. The same for `IN` and `BETWEEN`.
fn compare_ok(
    toks: &[Tok],
    params: &[Value],
    numeric: &HashSet<String>,
    real: &HashSet<String>,
) -> std::result::Result<(), String> {
    let mut k = 0;
    let num_param: Vec<bool> = toks
        .iter()
        .map(|t| {
            if *t != Tok::Param {
                return false;
            }
            k += 1;
            matches!(
                params.get(k - 1),
                Some(Value::Integer(_) | Value::Real(_) | Value::Boolean(_))
            )
        })
        .collect();
    // a number, with an optional sign, starting at `i`
    let is_num = |i: usize| match toks.get(i) {
        Some(Tok::Num(_)) => true,
        Some(Tok::Param) => num_param[i],
        Some(Tok::Punct("-" | "+")) => {
            matches!(toks.get(i + 1), Some(Tok::Num(_))) || num_param.get(i + 1) == Some(&true)
        }
        _ => false,
    };
    // the operand that ends at `i` is a number, a numeric column, or a numeric aggregate
    let ends_numeric = |i: usize| match toks.get(i) {
        Some(Tok::Num(_)) => true,
        Some(Tok::Param) => num_param[i],
        Some(Tok::Word(w)) => numeric.contains(w),
        Some(Tok::Quoted(q)) => numeric.contains(&q.to_lowercase()),
        Some(Tok::Punct(")")) => {
            let mut depth = 0;
            for j in (0..=i).rev() {
                match &toks[j] {
                    Tok::Punct(")") => depth += 1,
                    Tok::Punct("(") => {
                        depth -= 1;
                        if depth == 0 {
                            return j > 0
                                && matches!(&toks[j - 1], Tok::Word(w) if w == "count" || w == "sum" || w == "avg");
                        }
                    }
                    _ => {}
                }
            }
            false
        }
        _ => false,
    };
    // the operand that starts at `i` (after an operator), by the same test: a number or a name
    let starts_numeric = |i: usize| match toks.get(i) {
        Some(Tok::Punct("(")) => {
            matches!(toks.get(i + 1), Some(Tok::Word(s)) if s == "select")
                && matches!(toks.get(i + 2), Some(Tok::Word(f)) if f == "count" || f == "sum" || f == "avg")
        }
        // a qualified name: the column is what follows the dot
        Some(Tok::Word(_)) if toks.get(i + 1) == Some(&Tok::Punct(".")) => {
            matches!(toks.get(i + 2), Some(Tok::Word(c)) if numeric.contains(c))
        }
        Some(Tok::Word(w)) => numeric.contains(w) && toks.get(i + 1) != Some(&Tok::Punct("(")),
        _ => is_num(i),
    };
    // a text literal or a text parameter
    let is_text = |i: usize| match toks.get(i) {
        Some(Tok::Text) => true,
        Some(Tok::Param) => matches!(
            params.get(toks[..i].iter().filter(|t| **t == Tok::Param).count()),
            Some(Value::Text(_) | Value::Date(_) | Value::DateTime(_))
        ),
        _ => false,
    };
    let fail = |what: &str| {
        Err(format!(
            "{what} compares a number with something that may be text, which SQLite and DuckDB do differently"
        ))
    };
    for (i, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct("=" | "<>" | "!=" | "<" | ">" | "<=" | ">=") if i > 0 => {
                // a comparison with no right operand is not a statement: SQLite reports the error
                if i + 1 >= toks.len() {
                    return Err("a comparison has no right operand".into());
                }
                // text against a number: SQLite compares by affinity, DuckDB casts the text (`'5.5'`
                // becomes 6 beside an integer column)
                if (is_text(i + 1) && ends_numeric(i - 1))
                    || (is_text(i - 1) && starts_numeric(i + 1))
                {
                    return Err(
                        "a comparison of text with a number differs between SQLite's affinity and DuckDB's cast".into(),
                    );
                }
                // an INTEGER column against a REAL column: DuckDB compares as DOUBLE and loses an
                // integer beyond 2^53, which SQLite compares exactly
                let column = |j: usize| match toks.get(j) {
                    Some(Tok::Word(w)) => Some(w.clone()),
                    Some(Tok::Quoted(q)) => Some(q.to_lowercase()),
                    _ => None,
                };
                if let (Some(a), Some(b)) = (column(i - 1), column(i + 1))
                    && ((real.contains(&a) && numeric.contains(&b) && !real.contains(&b))
                        || (real.contains(&b) && numeric.contains(&a) && !real.contains(&a)))
                {
                    return Err(
                        "an INTEGER column against a REAL column is compared exactly in SQLite and as DOUBLE in DuckDB".into(),
                    );
                }
                // the whole operand decides the affinity, not the token beside the operator: a
                // parenthesized value, or a number against something that may be text
                if (toks.get(i + 1) == Some(&Tok::Punct("("))
                    && !starts_numeric(i + 1)
                    && !matches!(toks.get(i + 2), Some(Tok::Word(s)) if s == "select"))
                    // (a parameter is typed by its value, which the rules above and below read)
                    || (toks[i - 1] != Tok::Param
                        && toks[i + 1] != Tok::Param
                        && ends_numeric(i - 1) != starts_numeric(i + 1))
                {
                    return fail("a comparison");
                }
                let left_num = matches!(toks.get(i - 1), Some(Tok::Num(_))) || num_param[i - 1];
                let right_num = is_num(i + 1);
                if (right_num && !ends_numeric(i - 1))
                    || (left_num && !right_num && !starts_numeric(i + 1))
                {
                    return fail("a comparison");
                }
            }
            Tok::Word(w)
                if w == "in"
                    && toks.get(i + 1) == Some(&Tok::Punct("("))
                    && !matches!(toks.get(i + 2), Some(Tok::Word(s)) if s == "select") =>
            {
                let mut depth = 0;
                let mut numbers = false;
                let mut texts = false;
                for (j, u) in toks.iter().enumerate().skip(i + 1) {
                    match u {
                        Tok::Punct("(") => depth += 1,
                        Tok::Punct(")") => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        Tok::Num(_) => numbers = true,
                        Tok::Text => texts = true,
                        Tok::Param if is_text(j) => texts = true,
                        Tok::Param if num_param[j] => numbers = true,
                        _ => {}
                    }
                }
                if texts && i > 0 && ends_numeric(i - 1) {
                    return fail("an IN list of text");
                }
                if numbers && !(i > 0 && ends_numeric(i - 1)) {
                    return fail("an IN list");
                }
            }
            Tok::Word(w)
                if w == "between"
                    && (is_text(i + 1) || is_text(i + 3))
                    && i > 0
                    && ends_numeric(i - 1) =>
            {
                return fail("BETWEEN with text");
            }
            Tok::Word(w)
                if w == "between"
                    && (is_num(i + 1) || is_num(i + 3))
                    && !(i > 0 && ends_numeric(i - 1)) =>
            {
                return fail("BETWEEN");
            }
            _ => {}
        }
    }
    Ok(())
}

/// A literal with a point or an exponent is a REAL (a double) in SQLite and an exact DECIMAL in DuckDB:
/// `0.1 + 0.2 = 0.3` is false in SQLite and true in DuckDB. Each such literal is written to DuckDB as a
/// `DOUBLE` (`1e-1`, an integer and a power of ten) when both engines surely read it as the same
/// double: at most 15 significant digits, a power of ten within 10^22 (so the double is one correctly
/// rounded division or product of two exact doubles) and a magnitude under 2^53 (so that comparing an
/// INTEGER column with it is exact on both: DuckDB turns the integer into a double, which loses
/// nothing for a column value that is compared with a number below 2^53). Any other decimal literal
/// keeps the statement on SQLite. A REAL parameter is bound as a double on both sides; it is held to
/// the same magnitude, since DuckDB compares an INTEGER column with it as doubles and loses an integer
/// beyond 2^53 where SQLite compares exactly.
fn decimals_ok(
    toks: &[Tok],
    spans: &[(usize, usize)],
    chars: &[char],
    params: &[Value],
    edits: &mut Vec<(usize, usize, String)>,
) -> std::result::Result<(), String> {
    if params
        .iter()
        .any(|p| matches!(p, Value::Real(f) if f.abs() >= TWO_53))
    {
        return Err("a REAL parameter of 2^53 or more against an INTEGER column is compared exactly in SQLite and as DOUBLE in DuckDB".into());
    }
    for (t, &(from, to)) in toks.iter().zip(spans) {
        if *t != Tok::Num(true) {
            continue;
        }
        let lit: String = chars[from..to].iter().collect();
        match as_double(&lit) {
            Some(d) => edits.push((from, to, d)),
            None => {
                return Err(format!(
                    "the decimal literal `{lit}` is a REAL in SQLite and an exact DECIMAL in DuckDB, and is not one that both read as the same double (up to 15 digits, a power of ten within 22, under 2^53)"
                ));
            }
        }
    }
    Ok(())
}

const TWO_53: f64 = 9007199254740992.0;

/// A decimal literal as an integer and a power of ten (`0.25` as `25e-2`), which DuckDB reads as a
/// `DOUBLE`; `None` when the two engines might not read the same double (see [`decimals_ok`]).
fn as_double(lit: &str) -> Option<String> {
    // SQLite caps a written exponent at 10000 and counts every digit: a long literal is not one both read alike
    if lit.len() > 100 {
        return None;
    }
    let (mantissa, exp) = match lit.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (lit, 0),
    };
    let (whole, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if !whole
        .chars()
        .chain(frac.chars())
        .all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{frac}");
    let digits = digits.trim_start_matches('0');
    // trailing zeros are a power of ten, not significant digits
    let kept = digits.trim_end_matches('0');
    if kept.len() > 15 {
        return None;
    }
    let zeros = i32::try_from(digits.len() - kept.len()).ok()?;
    let digits = kept;
    let power = exp
        .checked_sub(i32::try_from(frac.len()).ok()?)?
        .checked_add(zeros)?;
    if power.unsigned_abs() > 22 {
        return None;
    }
    let digits = if digits.is_empty() { "0" } else { digits };
    let out = format!("{digits}e{power}");
    let v: f64 = out.parse().ok()?;
    (v.is_finite() && v.abs() < TWO_53).then_some(out)
}

/// Whether the parenthesis opened at `open` has a comma at its own depth.
fn top_level_comma(toks: &[Tok], open: usize) -> bool {
    let mut depth = 0;
    for t in &toks[open..] {
        match t {
            Tok::Punct("(") => depth += 1,
            Tok::Punct(")") => {
                depth -= 1;
                if depth == 0 {
                    return false;
                }
            }
            Tok::Punct(",") if depth == 1 => return true,
            _ => {}
        }
    }
    false
}

/// Whether a comma follows `LIMIT` at its own depth before the statement or the subquery ends.
fn limit_comma(toks: &[Tok], at: usize) -> bool {
    let mut depth = 0;
    for t in &toks[at + 1..] {
        match t {
            Tok::Punct("(") => depth += 1,
            Tok::Punct(")") if depth == 0 => return false,
            Tok::Punct(")") => depth -= 1,
            Tok::Punct(",") if depth == 0 => return true,
            _ => {}
        }
    }
    false
}

/// The tokens of a statement, and the span of each in characters (`start..end`).
type Spanned = (Vec<Tok>, Vec<(usize, usize)>);

/// The tokens of the statement, and the span of each in characters.
fn tokens(sql: &str) -> std::result::Result<Spanned, String> {
    let b: Vec<char> = sql.chars().collect();
    let mut out = Vec::new();
    let mut spans: Vec<(usize, usize)> = Vec::new();
    let mut from = 0;
    let mut i = 0;
    while i < b.len() {
        // every pass pushes at most one token: it ended where this pass starts
        if out.len() > spans.len() {
            spans.push((from, i));
        }
        from = i;
        let c = b[i];
        let at = |j: usize| b.get(j).copied();
        if c.is_whitespace() {
            i += 1;
        } else if c == '-' && at(i + 1) == Some('-') || c == '/' && at(i + 1) == Some('*') {
            return Err("a comment".into());
        } else if c == '\'' || c == '"' {
            let mut text = String::new();
            i += 1;
            loop {
                match b.get(i) {
                    None => return Err("an unterminated quote".into()),
                    Some(&q) if q == c && b.get(i + 1) == Some(&c) => {
                        text.push(c);
                        i += 2;
                    }
                    Some(&q) if q == c => {
                        i += 1;
                        break;
                    }
                    Some(&x) => {
                        text.push(x);
                        i += 1;
                    }
                }
            }
            out.push(if c == '\'' {
                Tok::Text
            } else {
                Tok::Quoted(text)
            });
        } else if c == '`' || c == '[' {
            return Err("an identifier quoted with backticks or brackets".into());
        } else if c.is_ascii_digit() || c == '.' && at(i + 1).is_some_and(|d| d.is_ascii_digit()) {
            let start = i;
            while i < b.len() {
                let d = b[i];
                if d.is_ascii_alphanumeric() || d == '.' || d == '_' {
                    // an exponent sign belongs to the number
                    let exp = (d == 'e' || d == 'E') && matches!(at(i + 1), Some('+' | '-'));
                    i += if exp { 2 } else { 1 };
                } else {
                    break;
                }
            }
            let lit: String = b[start..i].iter().collect();
            if lit.contains(['x', 'X', '_']) {
                return Err("a hex or underscored number".into());
            }
            if lit.chars().all(|d| d.is_ascii_digit()) && lit.len() >= 19 {
                return Err("an integer literal that may not fit 64 bits".into());
            }
            out.push(Tok::Num(lit.contains(['.', 'e', 'E'])));
        } else if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < b.len() && (b[i].is_alphanumeric() || b[i] == '_' || b[i] == '$') {
                i += 1;
            }
            let w: String = b[start..i].iter().collect::<String>().to_lowercase();
            if w == "x" && b.get(i) == Some(&'\'') {
                return Err("a blob literal".into());
            }
            out.push(Tok::Word(w));
        } else if c == '?' {
            if at(i + 1).is_some_and(|d| d.is_ascii_digit()) {
                return Err("a numbered parameter".into());
            }
            out.push(Tok::Param);
            i += 1;
        } else {
            let two: String = b[i..(i + 2).min(b.len())].iter().collect();
            let three: String = b[i..(i + 3).min(b.len())].iter().collect();
            if three == "->>" || matches!(two.as_str(), "==" | "<<" | ">>" | "->") {
                return Err(format!("the operator `{two}`"));
            }
            let punct = match two.as_str() {
                "||" => Some(("||", 2)),
                "<=" => Some(("<=", 2)),
                ">=" => Some((">=", 2)),
                "<>" => Some(("<>", 2)),
                "!=" => Some(("!=", 2)),
                _ => None,
            };
            if let Some((p, n)) = punct {
                out.push(Tok::Punct(p));
                i += n;
                continue;
            }
            let p = match c {
                '(' => "(",
                ')' => ")",
                ',' => ",",
                '.' => ".",
                '*' => "*",
                '+' => "+",
                '-' => "-",
                '=' => "=",
                '<' => "<",
                '>' => ">",
                ';' => ";",
                other => return Err(format!("the character `{other}`")),
            };
            out.push(Tok::Punct(p));
            i += 1;
        }
    }
    if out.len() > spans.len() {
        spans.push((from, i));
    }
    Ok((out, spans))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(unfaithful: &[&str], numeric: &[&str]) -> Facts {
        Facts {
            collation: false,
            by_binding: false,
            unfaithful: unfaithful.iter().map(|s| s.to_string()).collect(),
            numeric: numeric.iter().map(|s| s.to_string()).collect(),
            real: ["importance"].iter().map(|s| s.to_string()).collect(),
            int: ["hits"].iter().map(|s| s.to_string()).collect(),
            int_any: ["hits", "a", "b"].iter().map(|s| s.to_string()).collect(),
            plans: Default::default(),
        }
    }

    fn kept(sql: &str) -> bool {
        let numeric = ["a", "b", "c", "x", "id", "hits"];
        meaning_kept(sql, &[], &facts(&[], &numeric)).is_ok()
    }

    #[test]
    fn closed_list() {
        for ok in [
            "SELECT count(*), max(a) FROM t WHERE b > 5 GROUP BY c HAVING count(*) > 1 ORDER BY 2 DESC, 1;",
            "select max(a) from t where s = 'it''s a ; -- not a comment'",
            "SELECT t.a, count(DISTINCT t.b) FROM t JOIN u ON u.id = t.a WHERE t.c IN (1, 2) LIMIT 5 OFFSET 2",
            "SELECT a FROM t WHERE a > ? AND b IS NOT NULL",
            "SELECT \"a b\" FROM t WHERE x BETWEEN 1 AND 2",
            "SELECT 0.1 + 0.2 = 0.3",
            "SELECT a FROM t WHERE x BETWEEN 1 AND 2e-3",
            "SELECT a FROM t WHERE 0.5 < a AND a > 0.25",
            "SELECT sum(hits) FROM t",
            "SELECT t.a, sum(t.hits) FROM t GROUP BY t.a",
        ] {
            assert!(kept(ok), "{ok}");
        }
        for no in [
            "SELECT 5 / 2",
            "SELECT a % 2 FROM t",
            "SELECT max(1, 2)",
            "SELECT min(a, b) FROM t",
            "SELECT a FROM t WHERE tag LIKE 'w%'",
            "SELECT a FROM t ORDER BY a COLLATE NOCASE",
            "SELECT a FROM t -- note",
            "SELECT 1; SELECT 2",
            "SELECT lower(a) FROM t",
            "SELECT total(a) FROM t",
            "SELECT a FROM t LIMIT 2, 3",
            "SELECT a FROM t WHERE a = :x",
            "SELECT a FROM t WHERE a = ?1",
            "SELECT rowid FROM t",
            "SELECT true",
            "SELECT 9223372036854775808",
            "SELECT a FROM t UNION SELECT b FROM u",
            "SELECT \"max\"(1, 2)",
            "SELECT a FROM t WHERE a = '5.5'",
            "SELECT sum(a) FROM t",
            "SELECT sum(hits + 1) FROM t",
            "SELECT sum(DISTINCT hits) FROM t",
            "SELECT a FROM t WHERE a = 0.1 * 3",
            "SELECT 0.1234567890123456",
            "SELECT 9007199254740993.0",
            "SELECT 1e23",
            "SELECT 0x10",
            "SELECT x'00'",
            "SELECT a FROM t WHERE a == 1",
            "SELECT a & 1 FROM t",
            "SELECT CAST(a AS TEXT) FROM t",
            "WITH c AS (SELECT 1) SELECT * FROM c",
            "DELETE FROM t",
            "",
        ] {
            assert!(!kept(no), "{no}");
        }
    }

    #[test]
    fn what_duckdb_runs() {
        let f = facts(&[], &["hits", "importance"]);
        let run = |sql: &str| meaning_kept(sql, &[], &f).unwrap();
        assert_eq!(
            run("SELECT 0.1, .5e1, 5., 0.25E-2 FROM t"),
            "SELECT 1e-1, 5e0, 5e0, 25e-4 FROM t"
        );
        assert_eq!(
            run("SELECT importance + 1.5 FROM t"),
            "SELECT importance + 15e-1 FROM t"
        );
        let sum = run("SELECT agent, sum(hits) FROM t GROUP BY agent");
        assert!(sum.starts_with("SELECT agent, CASE WHEN coalesce(CAST(sum(CASE WHEN hits > 0 THEN hits END) AS BIGINT), 0)"), "{sum}");
        assert!(
            sum.ends_with("THEN CAST(sum(hits) AS BIGINT) END FROM t GROUP BY agent"),
            "{sum}"
        );
        // a REAL sum is as it was written
        assert_eq!(
            run("SELECT sum(importance) FROM t"),
            "SELECT sum(importance) FROM t"
        );
    }

    #[test]
    fn a_number_against_text() {
        let f = facts(&[], &["hits", "importance"]);
        let run = |sql: &str, p: &[Value]| meaning_kept(sql, p, &f).is_ok();
        // numeric columns, aggregates, and numbers on both sides
        assert!(run(
            "SELECT a FROM t WHERE hits > 2 AND importance <= 5 AND -3 < hits AND 1 = 1",
            &[]
        ));
        assert!(run(
            "SELECT a FROM t GROUP BY a HAVING count(*) > 1 AND sum(importance) >= 10",
            &[]
        ));
        assert!(run(
            "SELECT a FROM t WHERE hits IN (1, 2) AND importance BETWEEN 0 AND 1",
            &[]
        ));
        assert!(run("SELECT a FROM t WHERE hits > ?", &[Value::Integer(1)]));
        // a text parameter is no number
        assert!(run("SELECT a FROM t WHERE code = ?", &[Value::from("5")]));
        // a column that may be text, an alias, an expression, a bounded function
        assert!(!run("SELECT a FROM t WHERE code = 5", &[]));
        assert!(!run("SELECT a FROM t WHERE 5 = code", &[]));
        assert!(!run("SELECT a FROM t WHERE code > -5", &[]));
        assert!(!run("SELECT a FROM t WHERE code = ?", &[Value::Integer(5)]));
        assert!(!run("SELECT a FROM t WHERE code IN (1, 2)", &[]));
        assert!(!run("SELECT a FROM t WHERE code BETWEEN 1 AND 2", &[]));
        assert!(!run("SELECT a FROM t WHERE max(code) = 5", &[]));
        assert!(!run("SELECT a FROM t WHERE (code) = 5", &[]));
    }

    #[test]
    fn unfaithful_columns() {
        let u = facts(&["body"], &[]);
        assert!(meaning_kept("SELECT count(body) FROM t", &[], &u).is_err());
        assert!(meaning_kept("SELECT \"Body\" FROM t", &[], &u).is_err());
        assert!(meaning_kept("SELECT * FROM t", &[], &u).is_err());
        assert!(meaning_kept("SELECT t.* FROM t", &[], &u).is_err());
        assert!(meaning_kept("SELECT count(*), a * 2 FROM t", &[], &u).is_ok());
    }

    #[test]
    fn a_schema_change_after_the_facts_is_seen() {
        let dir = std::env::temp_dir().join(format!("humemdb-routing-unit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("v.db")).unwrap();
        db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1)")
            .unwrap();
        // the first call sets up the log and triggers, a schema change of its own
        db.analytical_at("SELECT count(*) FROM t", &[]).unwrap();
        let (version, _) = db.facts().unwrap();
        let (_, at) = db.analytical_at("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(version, at);
        // a DDL between the facts and the copy's answer: the two versions differ
        db.execute_batch("CREATE TABLE u (b TEXT COLLATE NOCASE)")
            .unwrap();
        let (_, at) = db.analytical_at("SELECT count(*) FROM t", &[]).unwrap();
        assert_ne!(version, at);
        let _ = std::fs::remove_dir_all(dir);
    }
}
