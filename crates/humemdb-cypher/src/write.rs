//! Writes: `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, and `DETACH DELETE` (#48).
//!
//! A statement is read in full before it writes. Its [`Program`] holds the rows of the reading
//! part, with the keys and values that the writes need, in the temporary table [`HELD`]; checks
//! the values against the types the mapping declares; runs each writing clause over the held rows,
//! one row at a time ([`create`], [`merge`], [`set`]); reads what was written back; and runs the
//! `RETURN`
//! over the held rows joined to the tables again. A write
//! leaves the graph Neo4j would, or fails and changes nothing: what a table cannot do that way is
//! refused with the fix, when the statement compiles where that is known there, else by a check
//! while it runs. The runner gives the whole program one transaction (`BEGIN IMMEDIATE` outside
//! a block) and a savepoint that a failure rolls back.
//!
//! This module does no I/O. [`create`] is the loop of a [`Step::Create`], [`merge`] that of a
//! [`Step::Merge`], and [`set`] that of a [`Step::Set`], run through the [`Host`] that a runner implements over its connection. The
//! `DELETE` clauses end the writes of a statement and are compiled apart (see [`Delete`]), as are
//! the relationships of a `CREATE` (see [`Link`]).

use std::collections::{BTreeMap, BTreeSet};

mod chain;
mod direct;
mod linking;
mod merging;
mod relate;
mod removal;
mod upsert;

pub use chain::CARRIED;
pub(crate) use chain::column as carried_column;
pub use direct::{
    Affinity, Batch as DirectBatch, Column as DirectColumn, Direct, NewRow as DirectRow,
    Source as DirectSource, Want,
};
pub use linking::{Fill, Link};
use merging::Last;
pub use merging::{Made, Merge, merge};
pub use relate::Relate;
pub use removal::{Delete, GONE, Removal, delete};
pub use upsert::{Creation, Update as DirectUpdate, Upsert};

use crate::mapping::{
    Mapping, NodeSource, Packed, Property, RelationshipOrigin, TableFacts, ValueType,
};
use crate::plan::{self, Bind, Compute, Keep};
use crate::render::{self, quote};
use crate::resolve::{
    self, Agg, Apoc, BinaryOp, Bound, CREATE_NODE, CREATE_REL, Change, Clause, DELETE,
    DETACH_DELETE, Expr, Func, MERGE_NODE, MERGE_REL, NewNode, NewRel, Notice, REMOVE_PROPERTY,
    SET_PROPERTY, SET_REPLACE, SetOp, Type, UnaryOp, VarId, VarKind, drop_empty_lists,
};
use crate::syntax::{self, Span};
use crate::temporal::{self, Form};
use crate::{
    Access, Dialect, Error, Parameter, ParameterCheck, Program, REFUSAL_PREFIX, Step, VectorType,
};

/// The temporary table that holds the rows of the reading part while a write runs. The program
/// has it made by [`hold`] and empties it at its end, so a connection keeps the table between
/// calls; a runner keeps it from counting as a table of the caller's own.
pub const HELD: &str = "humemdb_held";

/// [`HELD`], named so that no table of another schema can stand in for it.
const HELD_SQL: &str = "temp.\"humemdb_held\"";

/// How many held rows [`insert_rows`] reads the flags of at a time, so that the flags in memory
/// are one page and not every held row (#593).
const BATCH: i64 = 1_000;

/// What a statement changed, as Neo4j counts it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counters {
    pub nodes_created: u64,
    pub nodes_deleted: u64,
    pub relationships_created: u64,
    pub relationships_deleted: u64,
    pub properties_set: u64,
}

/// One `CREATE` clause: for each held row, in order, each of its nodes, then each of its
/// relationships.
#[derive(Debug, Clone, PartialEq)]
pub struct Create {
    pub nodes: Vec<Insert>,
    pub relationships: Vec<Link>,
}

/// The insert of one row: a node, or a relationship of an edge table.
#[derive(Debug, Clone, PartialEq)]
pub struct Insert {
    /// The support matrix id of the write.
    pub feature: &'static str,
    pub table: String,
    /// The columns the statement writes. A column whose held value is null is left out of the
    /// insert, as Neo4j sets no property that is null.
    pub columns: Vec<Written>,
    /// The key columns, each with the held column that keeps the new row's key.
    pub key: Vec<(String, String)>,
    /// The node or relationship as written, for messages, and where it is in the statement.
    pub node: String,
    pub line: usize,
    pub column: usize,
    /// What runs, and what must hold, before the insert of the held row `?1`.
    pub before: Vec<Before>,
    /// For a relationship, the columns of its ends.
    pub ends: Option<Ends>,
    /// For a node, the columns of the foreign key relationships that the insert fills, one
    /// [`Written`] for each, and how many relationships they are.
    pub fills: Vec<Written>,
    pub relationships: u64,
    /// On a table with `DYNAMIC LABEL`: the label column and the label that the row gets.
    pub kind: Option<(String, String)>,
    /// On a table with `DYNAMIC PROPERTIES`: the JSON column and the properties that go in it.
    pub open: Option<Open>,
    /// The statements of [`insert_rows`], written once for the node and not on every call.
    sql: std::sync::OnceLock<InsertSql>,
}

/// The statements that [`insert_rows`] runs for one [`Insert`].
#[derive(Debug, Clone, PartialEq)]
struct InsertSql {
    /// The flags of a page of held rows ([`Insert::present_page`]).
    present: String,
    /// The insert where every column has a value, and whether it names the rows.
    whole: (String, bool),
    /// [`Insert::keep_written`] where every column has a value.
    whole_keep: Option<String>,
}

/// The properties of a new row that the mapping does not list: one JSON object, one key each.
#[derive(Debug, Clone, PartialEq)]
pub struct Open {
    pub column: String,
    pub entries: Vec<OpenEntry>,
    /// The held column with the JSON object of the keys that the statement does not name, from
    /// a map of `apoc.merge.relationship`; `entries` are set on it.
    pub base: Option<String>,
}

/// One key of the JSON column of a new row.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenEntry {
    pub key: String,
    /// The held column with the value, which is null where the property is not set.
    pub held: String,
    /// The JSON value, an expression over the held row `h`.
    pub value: String,
    /// What the column reads back as for this value, an expression over `h`.
    pub read: String,
    /// The JSON type of the value (`json_type`), an expression over `h`.
    pub json_type: String,
}

impl Open {
    /// The JSON object of the held row `h`: a key whose value is null is left out, as Neo4j
    /// sets no property that is null (`json_patch` removes the nulls of its second argument).
    /// Whether the row `w` holds, under each key, the value of the held row `h` with the type
    /// it was written with, where there is one: a trigger that rewrites the JSON is found.
    pub(super) fn kept(&self) -> Vec<String> {
        let base = self
            .base
            .iter()
            .map(|held| format!("NOT {}", patch_differs(&self.column, held)));
        self.entries
            .iter()
            .map(|e| {
                let c = format!(
                    "json_extract(w.{}, {})",
                    quote(&self.column),
                    text(&format!("$.\"{}\"", e.key))
                );
                let (t, jt) = (
                    format!(
                        "json_type(w.{}, {})",
                        quote(&self.column),
                        text(&format!("$.\"{}\"", e.key))
                    ),
                    &e.json_type,
                );
                // the same JSON type too: a true that a trigger made 1 reads as 1 either way
                format!(
                    "(h.{h} IS NULL OR (typeof({c}) = typeof({r}) AND {c} IS {r} COLLATE BINARY \
                     AND ({t} = {jt} OR ({t} IN ('integer', 'real') AND {jt} IN ('integer', 'real')))))",
                    h = quote(&e.held),
                    r = e.read
                )
            })
            .chain(base)
            .collect()
    }

    fn object(&self) -> String {
        let pairs: Vec<String> = self
            .entries
            .iter()
            .map(|e| format!("{}, {}", text(&e.key), e.value))
            .collect();
        let base = self.base.as_ref().map_or_else(
            || "'{}'".to_owned(),
            |held| format!("json_patch('{{}}', coalesce(h.{}, '{{}}'))", quote(held)),
        );
        if pairs.is_empty() {
            return base;
        }
        format!("json_patch({base}, json_object({}))", pairs.join(", "))
    }
}

/// A step of one held row, `?1`, before a write.
#[derive(Debug, Clone, PartialEq)]
pub enum Before {
    /// A statement that computes held values.
    Run(String),
    /// A query that returns a row when the statement must stop.
    Check(RowCheck),
}

/// The columns of a new relationship's row that its ends give.
#[derive(Debug, Clone, PartialEq)]
pub struct Ends {
    /// Each column with its value, an expression over the tables `tables`.
    pub columns: Vec<(String, String)>,
    /// The tables of the end nodes, after the held row in a `FROM`, and the condition that
    /// picks the two rows.
    pub tables: String,
    pub on: String,
}

/// One written column.
#[derive(Debug, Clone, PartialEq)]
pub struct Written {
    pub column: String,
    /// The held column with the value.
    pub held: String,
    /// The column's default, which applies where the value is null.
    pub default: Option<String>,
}

impl Insert {
    /// Which of the columns have a value on the held row `?1`: one row of 0s and 1s, after a
    /// column that is always 1.
    fn present(&self) -> String {
        format!("{} FROM {HELD_SQL} WHERE rowid = ?1", self.flags())
    }

    /// The select list of [`Insert::present`].
    fn flags(&self) -> String {
        let mut s = String::from("SELECT 1");
        for c in &self.columns {
            s.push_str(&format!(", {} IS NOT NULL", quote(&c.held)));
        }
        for e in self.open.iter().flat_map(|o| &o.entries) {
            s.push_str(&format!(", {} IS NOT NULL", quote(&e.held)));
        }
        s
    }

    /// The flags of [`Insert::present`] for the held rows `?1` to `?2`, in order: one result row each.
    fn present_page(&self) -> String {
        format!(
            "{} FROM {HELD_SQL} WHERE rowid BETWEEN ?1 AND ?2 ORDER BY rowid",
            self.flags()
        )
    }

    /// The insert for the held row `?1`, or for the held rows `?1` to `?2` in order where
    /// `rows`, with the columns that have a value, and whether it names the rows. It returns the
    /// key of each new row. `OR ABORT` overrides a table's own `ON CONFLICT` clause.
    fn insert(&self, present: &[bool], rows: bool) -> (String, bool) {
        let written = self
            .columns
            .iter()
            .zip(present)
            .filter(|(_, p)| **p)
            .map(|(c, _)| c);
        let key: Vec<String> = self.key.iter().map(|(c, _)| quote(c)).collect();
        let table = format!("main.{}", quote(&self.table));
        let mut columns: Vec<String> = Vec::new();
        let mut values: Vec<String> = Vec::new();
        for (column, value) in self.ends.iter().flat_map(|e| &e.columns) {
            columns.push(quote(column));
            values.push(value.clone());
        }
        for c in self.fills.iter().chain(written) {
            columns.push(quote(&c.column));
            values.push(format!("h.{}", quote(&c.held)));
        }
        if let Some((column, label)) = &self.kind {
            columns.push(quote(column));
            values.push(text(label));
        }
        if let Some(open) = self
            .open
            .as_ref()
            .filter(|o| !o.entries.is_empty() || o.base.is_some())
        {
            columns.push(quote(&open.column));
            values.push(open.object());
        }
        // the row number is read whatever is written, so that one text serves every row
        if columns.is_empty() {
            let sql = format!(
                "INSERT OR ABORT INTO {table} DEFAULT VALUES RETURNING {}",
                key.join(", ")
            );
            return (sql, false);
        }
        let (tables, on) = match &self.ends {
            Some(e) => (e.tables.as_str(), format!(" AND {}", e.on)),
            None => ("", String::new()),
        };
        let (which, order) = if rows {
            ("h.rowid BETWEEN ?1 AND ?2", " ORDER BY h.rowid")
        } else {
            ("h.rowid = ?1", "")
        };
        let sql = format!(
            "INSERT OR ABORT INTO {table} ({}) SELECT {} FROM {HELD_SQL} AS h{tables} \
             WHERE {which}{on}{order} RETURNING {}",
            columns.join(", "),
            values.join(", "),
            key.join(", ")
        );
        (sql, true)
    }

    /// Keeps the new row's key, `?2` and on, on the held row `?1`.
    fn keep(&self) -> String {
        let set: Vec<String> = self
            .key
            .iter()
            .enumerate()
            .map(|(i, (_, held))| format!("{} = ?{}", quote(held), i + 2))
            .collect();
        format!("UPDATE {HELD_SQL} SET {} WHERE rowid = ?1", set.join(", "))
    }
}

/// Have [`HELD`] with the columns `columns` and no rows, as a [`Step::Hold`] asks. A table that is
/// there with the same columns is emptied and kept: creating one changes the schema of the
/// connection, and then every prepared statement is prepared again, about 14 percent of a
/// vector insert (#490). Any other table of the name, or one that a caller gave a trigger or an
/// index, is dropped and made again (a trigger could skip the delete). The table
/// lives in the transaction like any other write, so a rollback that undoes its creation leaves
/// the next call to make it, because the lookup reads the schema as it is.
pub fn hold<H: Host>(host: &mut H, columns: &str) -> Result<(), H::Error> {
    keep(host, HELD, columns, "")
}

/// Have [`GONE`] with the definition `columns` and no rows, as a [`Step::Gone`] asks: kept
/// between calls like [`HELD`], because creating and dropping it changed the schema of the
/// connection on every `DELETE`, and every prepared statement was prepared again (#575).
pub fn hold_gone<H: Host>(host: &mut H, columns: &str) -> Result<(), H::Error> {
    keep(host, GONE, columns, " WITHOUT ROWID")
}

/// Have [`CARRIED`] with the columns `columns` and no rows, as a [`Step::Carry`] asks, kept
/// between calls like [`HELD`].
pub fn hold_carried<H: Host>(host: &mut H, columns: &str) -> Result<(), H::Error> {
    keep(host, CARRIED, columns, "")
}

/// The body of [`hold`], [`hold_carried`], and [`hold_gone`]: the temporary table `table`, made as `CREATE TEMP
/// TABLE table (columns)tail` unless it is there as that, and empty.
fn keep<H: Host>(host: &mut H, table: &str, columns: &str, tail: &str) -> Result<(), H::Error> {
    let sql = format!("DELETE FROM temp.{}", quote(table));
    // SQLite stores the text of a `CREATE TEMP TABLE` as `CREATE TABLE`, the rest as written
    let same = host.rows(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM temp.sqlite_schema WHERE type = 'table' AND name = {0} AND sql = {1}) \
             AND NOT EXISTS (SELECT 1 FROM temp.sqlite_schema WHERE tbl_name = {0} COLLATE NOCASE AND type <> 'table')",
            text(table),
            text(&format!("CREATE TABLE {} ({columns}){tail}", quote(table)))
        ),
        &[],
    )?;
    if same.first().and_then(|r| r.first()).and_then(H::as_integer) == Some(1) {
        host.rows(&sql, &[])?;
    } else {
        host.rows(&format!("DROP TABLE IF EXISTS temp.{}", quote(table)), &[])?;
        host.rows(
            &format!("CREATE TEMP TABLE {} ({columns}){tail}", quote(table)),
            &[],
        )?;
    }
    Ok(())
}

/// What [`create`] asks of a runner's connection.
pub trait Host {
    /// A value as SQLite stores one.
    type Value: Clone;
    type Error;
    /// Run one statement with one value per placeholder, to its end; its rows.
    fn rows(
        &mut self,
        sql: &str,
        binds: &[Self::Value],
    ) -> Result<Vec<Vec<Self::Value>>, Self::Error>;
    /// The rows that the last `INSERT` or `UPDATE` changed itself (`sqlite3_changes`).
    fn changes(&mut self) -> u64;
    fn integer(value: i64) -> Self::Value;
    fn as_integer(value: &Self::Value) -> Option<i64>;
    fn is_null(value: &Self::Value) -> bool;
}

/// Why a [`Step::Create`], a [`Step::Merge`], or a [`Step::Set`] stopped. The runner rolls the statement back.
#[derive(Debug)]
pub enum Stopped<E> {
    /// SQLite raised it at this write: a constraint of the table, for example, or an error of
    /// the value it computes.
    Write {
        error: E,
        clause: String,
        line: usize,
        column: usize,
    },
    /// A [`RowCheck`] found a row: its code, as in a [`Step::Check`] row, and message.
    Check { code: String, message: String },
    /// SQLite raised it elsewhere.
    Failed(E),
    /// The table did not take the write as written: the support matrix id and the fix.
    Refused { feature: &'static str, fix: String },
}

/// What a [`Step::Create`] or a [`Step::Merge`] did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Created {
    pub counters: Counters,
    /// Columns that took their default on some row, since the value written was null.
    pub notices: Vec<String>,
}

impl Written {
    /// Whether the column of the row `w` holds the held value, where there is one.
    fn kept(&self) -> String {
        let (c, h) = (quote(&self.column), quote(&self.held));
        format!(
            "(h.{h} IS NULL OR (typeof(w.{c}) = typeof(h.{h}) AND w.{c} IS h.{h} COLLATE BINARY))"
        )
    }
}

/// Run one `CREATE`: for each held row, in order, insert each node and then write each
/// relationship, check that exactly one row came to be or changed, and keep the key of a new
/// row on the held row. The program's checks after it read everything written back.
pub fn create<H: Host>(host: &mut H, create: &Create) -> Result<Created, Stopped<H::Error>> {
    let count = held_rows(host)?;
    let mut done = Created::default();
    if let ([node], []) = (create.nodes.as_slice(), create.relationships.as_slice())
        && node.before.is_empty()
        && node.ends.is_none()
    {
        insert_rows(host, node, count, &mut done)?;
        return Ok(done);
    }
    for row in 1..=count {
        let row = [H::integer(row)];
        for node in &create.nodes {
            insert_row(host, node, &row, &mut done)?;
        }
        for link in &create.relationships {
            match link {
                Link::Row(insert) => insert_row(host, insert, &row, &mut done)?,
                Link::Column(fill) => fill_row(host, fill, &row, &mut done)?,
            }
        }
    }
    Ok(done)
}

/// The update that fills the columns of one foreign key relationship, for the held row `row`.
fn fill_row<H: Host>(
    host: &mut H,
    fill: &Fill,
    row: &[H::Value],
    done: &mut Created,
) -> Result<(), Stopped<H::Error>> {
    let at = format!(
        "{}:{}: {} {}",
        fill.line,
        fill.column,
        verb(fill.feature),
        fill.relationship
    );
    let failed = |error: H::Error| Stopped::Write {
        error,
        clause: format!("{} {}", verb(fill.feature), fill.relationship),
        line: fill.line,
        column: fill.column,
    };
    run_before(host, &fill.before, row, failed)?;
    host.rows(&fill.update, row).map_err(failed)?;
    let changed = host.changes();
    if changed != 1 {
        return Err(Stopped::Refused {
            feature: fill.feature,
            fix: format!(
                "{at}: the update changed {changed} rows of the table {} where it must change one: a trigger may have skipped it; check the table's triggers",
                fill.table
            ),
        });
    }
    done.counters.relationships_created += 1;
    Ok(())
}

/// What a write is called in a message: `MERGE` or `CREATE`.
fn verb(feature: &str) -> &'static str {
    if feature.starts_with("write.merge") {
        "MERGE"
    } else {
        "CREATE"
    }
}

fn run_before<H: Host>(
    host: &mut H,
    before: &[Before],
    row: &[H::Value],
    failed: impl Fn(H::Error) -> Stopped<H::Error>,
) -> Result<(), Stopped<H::Error>> {
    for step in before {
        match step {
            Before::Run(sql) => {
                host.rows(sql, row).map_err(&failed)?;
            }
            Before::Check(check) => {
                if !host
                    .rows(&check.sql, row)
                    .map_err(Stopped::Failed)?
                    .is_empty()
                {
                    return Err(Stopped::Check {
                        code: check.code.clone(),
                        message: check.message.clone(),
                    });
                }
            }
        }
    }
    Ok(())
}

/// The insert of one node or relationship for one held row.
fn insert_row<H: Host>(
    host: &mut H,
    node: &Insert,
    row: &[H::Value],
    done: &mut Created,
) -> Result<(), Stopped<H::Error>> {
    let verb = verb(node.feature);
    let refused = |why: &str| Stopped::Refused {
        feature: node.feature,
        fix: format!("{}:{}: {verb} {}: {why}", node.line, node.column, node.node),
    };
    let failed = |error: H::Error| Stopped::Write {
        error,
        clause: format!("{verb} {}", node.node),
        line: node.line,
        column: node.column,
    };
    run_before(host, &node.before, row, failed)?;
    let flags = host.rows(&node.present(), row).map_err(Stopped::Failed)?;
    let present: Vec<bool> = flags
        .first()
        .map(|r| r.iter().skip(1).map(|v| H::as_integer(v) == Some(1)))
        .map(Iterator::collect)
        .unwrap_or_default();
    let opens = node.open.as_ref().map_or(0, |o| o.entries.len());
    if present.len() != node.columns.len() + opens {
        return Err(refused("a held row of the statement is gone"));
    }
    // `DEFAULT VALUES` has no placeholder
    let (sql, named) = node.insert(&present, false);
    let binds: &[H::Value] = if named { row } else { &[] };
    let inserted = host.rows(&sql, binds).map_err(failed)?;
    let changed = host.changes();
    let key = node.inserted::<H>(&inserted, changed, 1)?.flatten();
    let mut binds = row.to_vec();
    binds.extend(key.cloned());
    host.rows(&node.keep(), &binds).map_err(Stopped::Failed)?;
    node.count(&present, done);
    Ok(())
}

/// The insert of a node for every held row, `count` of them, in order: the rows that have the
/// same columns set, one run after another, are one statement each, which inserts them in the
/// order of the held rows, instead of three statements for every row. What stops it is what
/// stopped the row-by-row insert: a table that did not take a row, or a key that is null.
fn insert_rows<H: Host>(
    host: &mut H,
    node: &Insert,
    count: i64,
    done: &mut Created,
) -> Result<(), Stopped<H::Error>> {
    let verb = verb(node.feature);
    let refused = |why: &str| Stopped::Refused {
        feature: node.feature,
        fix: format!("{}:{}: {verb} {}: {why}", node.line, node.column, node.node),
    };
    let failed = |error: H::Error| Stopped::Write {
        error,
        clause: format!("{verb} {}", node.node),
        line: node.line,
        column: node.column,
    };
    let opens = node.open.as_ref().map_or(0, |o| o.entries.len());
    let sql = node.sql();
    // Row by row where no run can be batched: the key is generated (`whole_keep` is `None` where
    // a key column is not a written column), or the table has a trigger, whose view of the
    // statement boundaries (`changes()`, `total_changes()`) a batch would change (#593). The
    // flags are not read then.
    let row_by_row = sql.whole_keep.is_none()
        || {
            let triggers = host
            .rows(
                &format!(
                    "SELECT 1 FROM (SELECT type, name, tbl_name FROM main.sqlite_schema UNION ALL SELECT type, name, tbl_name FROM temp.sqlite_schema) WHERE type = 'trigger' AND tbl_name = {} COLLATE NOCASE AND name NOT LIKE 'humemdb\\_%' ESCAPE '\\' LIMIT 1",
                    text(&node.table)
                ),
                &[],
            )
            .map_err(Stopped::Failed)?;
            !triggers.is_empty()
        };
    if row_by_row {
        for row in 1..=count {
            insert_row(host, node, &[H::integer(row)], done)?;
        }
        return Ok(());
    }
    let wide = node.columns.len() + opens;
    // the flags of one page of held rows at a time; a run does not go over a page
    let mut page = 1;
    while page <= count {
        let last = (page + BATCH - 1).min(count);
        let flags = host
            .rows(&sql.present, &[H::integer(page), H::integer(last)])
            .map_err(Stopped::Failed)?;
        let flags: Vec<Vec<bool>> = flags
            .iter()
            .map(|r| {
                r.iter()
                    .skip(1)
                    .map(|v| H::as_integer(v) == Some(1))
                    .collect()
            })
            .collect();
        if flags.len() as i64 != last - page + 1 || flags.iter().any(|f| f.len() != wide) {
            return Err(refused("a held row of the statement is gone"));
        }
        let mut first = 0;
        while first < flags.len() {
            let mut end = first + 1;
            while end < flags.len() && flags[end] == flags[first] {
                end += 1;
            }
            let present = &flags[first];
            let rows = (end - first) as u64;
            let (lo, hi) = (page + first as i64, page + end as i64 - 1);
            let all = present.iter().all(|p| *p);
            let own;
            let (insert, named) = if all {
                (&sql.whole.0, sql.whole.1)
            } else {
                own = node.insert(present, true);
                (&own.0, own.1)
            };
            let own_keep;
            let keep = if all {
                sql.whole_keep.as_ref()
            } else {
                own_keep = node.keep_written(present);
                own_keep.as_ref()
            };
            let Some(keep) = keep.filter(|_| named) else {
                // Row by row where a key column has no value on these rows: the key belongs to
                // the held row only by the order of the insert, and `RETURNING` does not promise
                // an order. `DEFAULT VALUES` inserts one row at a time.
                for row in lo..=hi {
                    insert_row(host, node, &[H::integer(row)], done)?;
                }
                first = end;
                continue;
            };
            let inserted = host
                .rows(insert, &[H::integer(lo), H::integer(hi)])
                .map_err(failed)?;
            let changed = host.changes();
            let _ = node.inserted::<H>(&inserted, changed, rows)?;
            // every key column was written from the held row, so the new row's key is that value
            // (the read-back check refuses a row that holds anything else): no association by order
            host.rows(keep, &[H::integer(lo), H::integer(hi)])
                .map_err(Stopped::Failed)?;
            for _ in 0..rows {
                node.count(present, done);
            }
            first = end;
        }
        page = last + 1;
    }
    Ok(())
}

impl Insert {
    fn sql(&self) -> &InsertSql {
        self.sql.get_or_init(|| InsertSql {
            present: self.present_page(),
            whole: self.insert(&vec![true; self.columns.len()], true),
            whole_keep: self.keep_written(&vec![true; self.columns.len()]),
        })
    }

    /// For the held rows `?1` to `?2`: keeps the key of the new rows as the values that were
    /// written for the key columns; `None` where some key column is not written from the held
    /// row (it is generated), when the key is not known before the insert.
    fn keep_written(&self, present: &[bool]) -> Option<String> {
        let set: Option<Vec<String>> = self
            .key
            .iter()
            .map(|(column, held)| {
                self.columns
                    .iter()
                    .zip(present)
                    .find(|(w, p)| **p && w.column == *column)
                    .map(|(w, _)| format!("{} = {}", quote(held), quote(&w.held)))
            })
            .collect();
        set.map(|set| {
            format!(
                "UPDATE {HELD_SQL} SET {} WHERE rowid BETWEEN ?1 AND ?2",
                set.join(", ")
            )
        })
    }

    /// The keys that the insert of `rows` rows returned, or why the table did not take them.
    fn inserted<'r, H: Host>(
        &self,
        inserted: &'r [Vec<H::Value>],
        changed: u64,
        rows: u64,
    ) -> Result<impl Iterator<Item = &'r Vec<H::Value>>, Stopped<H::Error>> {
        let refused = |why: &str| Stopped::Refused {
            feature: self.feature,
            fix: format!(
                "{}:{}: {} {}: {why}",
                self.line,
                self.column,
                verb(self.feature),
                self.node
            ),
        };
        if inserted.len() as u64 != rows {
            let why = if self.ends.is_some() {
                "an end node is not found once by the columns that the relationship refers to, or a trigger skipped the row"
            } else {
                "a trigger skipped it"
            };
            return Err(refused(&format!(
                "the table {} did not keep the row: {why}; change the trigger, or insert the row in SQL",
                self.table
            )));
        }
        if changed != rows {
            let must = if rows == 1 {
                "one".to_owned()
            } else {
                rows.to_string()
            };
            return Err(refused(&format!(
                "the insert changed {changed} rows of the table {} where it must change {must}; check the table's triggers",
                self.table
            )));
        }
        if inserted.iter().flatten().any(|v| H::is_null(v)) {
            return Err(refused(&format!(
                "the new row of the table {} has no key: give the key in the pattern, or give its column a default",
                self.table
            )));
        }
        Ok(inserted.iter())
    }

    /// What one inserted row adds to the counters and the notices, where `present` says which
    /// columns it wrote.
    fn count(&self, present: &[bool], done: &mut Created) {
        if self.ends.is_some() {
            done.counters.relationships_created += 1;
        } else {
            done.counters.nodes_created += 1;
            done.counters.relationships_created += self.relationships;
        }
        for (c, present) in self.columns.iter().zip(present) {
            if *present {
                done.counters.properties_set += 1;
            } else if let Some(default) = &c.default {
                let notice = default_notice(&self.table, &c.column, default);
                if !done.notices.contains(&notice) {
                    done.notices.push(notice);
                }
            }
        }
        done.counters.properties_set +=
            present[self.columns.len()..].iter().filter(|p| **p).count() as u64;
    }
}

/// One `SET` or `REMOVE` clause: for each held row, in order, each of its items.
#[derive(Debug, Clone, PartialEq)]
pub struct Set {
    pub items: Vec<Update>,
}

/// One item of a `SET` or `REMOVE`: the properties it writes of one node or relationship.
#[derive(Debug, Clone, PartialEq)]
pub struct Update {
    /// The support matrix id of the item.
    pub feature: &'static str,
    pub table: String,
    /// The key column of the table, and the held column with the target's key, which is null
    /// where the target is null.
    pub key: (String, String),
    /// The statements that compute the values that read the tables, as they are then, into the
    /// held row, each with its parameters; the row's number is the placeholder after them.
    pub compute: Vec<(String, Vec<Bind>)>,
    /// What must hold of the held row `?1` and of the target before it is written.
    pub checks: Vec<RowCheck>,
    /// For an item of `ON MATCH SET`: what must hold of the held row `?1` alone, checked once
    /// the row is matched and before any item of the clause writes.
    pub before: Vec<RowCheck>,
    pub columns: Vec<Assigned>,
    /// For an item of `ON MATCH SET`, the held column that is set on the rows it applies to.
    pub when: Option<String>,
    /// An expression over the held row `h`: how many keys of the item's map name no property
    /// (each holds null). Neo4j counts them as properties set.
    pub unnamed: String,
    /// The item as written, for messages, and where it is in the statement.
    pub item: String,
    /// The keys of a map of `apoc.merge.relationship` that go into the JSON column.
    pub patch: Option<Patch>,
    pub line: usize,
    pub column: usize,
}

/// One column that an item of a `SET` may write.
#[derive(Debug, Clone, PartialEq)]
pub struct Assigned {
    pub column: String,
    /// The held column with the new value.
    pub held: String,
    /// The held column whose value is not null where the item sets the column (a map that
    /// `+=` adds holds some keys only); `None` where it always does.
    pub present: Option<String>,
    /// A key, a column of a relationship, or a generated column: never written, so the value
    /// has to be the one the column holds.
    pub fixed: bool,
    /// An expression over the held row `h` that is 1 where the item's map names the property.
    /// Neo4j counts each such property as set, a null for an absent one too.
    pub named: String,
    /// For a property that the mapping does not list: the key of the JSON column that the
    /// item sets, where `column` is that column.
    pub open: Option<OpenSet>,
}

/// A key of a JSON column that a `SET` or a `REMOVE` writes.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenSet {
    /// The JSON path of the key, as the reads write it.
    pub path: String,
    /// The JSON value, an expression over the held row `h`.
    pub value: String,
    /// What the column reads back as for this value, an expression over `h`.
    pub read: String,
}

/// The keys of a JSON column that a map sets, as `+=` does: a null takes its key away.
#[derive(Debug, Clone, PartialEq)]
pub struct Patch {
    pub column: String,
    /// The held column with the JSON object of the keys.
    pub held: String,
}

/// Whether the column of the row `w` differs from the held object under one of its keys.
fn patch_differs(column: &str, held: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM json_each(h.{held}) AS e WHERE json_extract(w.{c}, '$.\"' || e.key || '\"') IS NOT e.value \
         OR (e.type <> 'null' AND json_type(w.{c}, '$.\"' || e.key || '\"') IS NOT e.type))",
        held = quote(held),
        c = quote(column)
    )
}

/// A query of the held row `?1` that returns a row when the statement must stop: with this
/// code, as in a [`Step::Check`] row, and this message.
#[derive(Debug, Clone, PartialEq)]
pub struct RowCheck {
    pub sql: String,
    pub code: String,
    pub message: String,
}

impl Assigned {
    /// Whether the item sets the column, on the held row `alias`.
    fn present(&self, alias: &str) -> String {
        match &self.present {
            None => "1".to_owned(),
            Some(held) => format!("{alias}.{} IS NOT NULL", quote(held)),
        }
    }

    /// What the row `alias` holds for the property: the column, or the key of the JSON column.
    fn stored(&self, alias: &str) -> String {
        let c = format!("{alias}.{}", quote(&self.column));
        match &self.open {
            None => c,
            Some(o) => format!("json_extract({c}, {})", text(&o.path)),
        }
    }

    /// Whether the column of the row `w` holds the held value, with its type.
    fn holds(&self) -> String {
        let (s, h) = (self.stored("w"), quote(&self.held));
        let r = self
            .open
            .as_ref()
            .map_or_else(|| format!("h.{h}"), |o| o.read.clone());
        format!(
            "((h.{h} IS NULL AND {s} IS NULL) OR (typeof({s}) = typeof({r}) AND {s} IS {r} COLLATE BINARY))"
        )
    }

    /// The new value of the column, where the item sets it, for the row `w` and the held row `h`.
    fn assignment(&self) -> String {
        self.assignment_over(None)
    }

    /// [`Assigned::assignment`] for a key of a JSON column, set on `base`, the JSON that an
    /// earlier key of the same item produced (a `+=` map sets several keys of one column).
    fn assignment_over(&self, base: Option<&str>) -> String {
        let (c, h) = (quote(&self.column), quote(&self.held));
        match &self.open {
            None => format!("h.{h}"),
            Some(o) => {
                let b = base.map_or_else(|| format!("coalesce(w.{c}, '{{}}')"), str::to_owned);
                // the base is named once (`j`), so a chain of keys grows linearly
                format!(
                    "(SELECT CASE WHEN h.{h} IS NULL THEN json_remove(j, {p}) ELSE json_set(j, {p}, {v}) END FROM (SELECT {b} AS j))",
                    p = text(&o.path),
                    v = o.value
                )
            }
        }
    }
}

impl Update {
    fn table_sql(&self) -> String {
        format!("main.{}", quote(&self.table))
    }

    fn same(&self) -> String {
        same_key("w", std::slice::from_ref(&self.key))
    }

    /// Of the held row `?1`: whether the target is not null, the rows of the table with its
    /// key, and [`Update::unnamed`].
    fn target(&self) -> String {
        format!(
            "SELECT h.{} IS NOT NULL, (SELECT count(*) FROM {} AS w WHERE {}), {} FROM {HELD_SQL} AS h WHERE h.rowid = ?1",
            quote(&self.key.1),
            self.table_sql(),
            self.same(),
            self.unnamed
        )
    }

    /// Of the held row `?1`, for each column: whether the item sets it, whether the new value
    /// is not null, whether the value of the column now is not null, and
    /// [`Assigned::named`].
    fn state(&self) -> String {
        let columns: Vec<String> = self
            .columns
            .iter()
            .map(|c| {
                format!(
                    "{}, h.{} IS NOT NULL, {} IS NOT NULL, {}",
                    c.present("h"),
                    quote(&c.held),
                    c.stored("w"),
                    c.named
                )
            })
            .collect();
        format!(
            "SELECT {} FROM {HELD_SQL} AS h JOIN {} AS w ON {} WHERE h.rowid = ?1",
            columns.join(", "),
            self.table_sql(),
            self.same()
        )
    }

    /// The update of the target of the held row `?1`. `OR ABORT` overrides a table's own
    /// `ON CONFLICT` clause.
    fn update(&self, written: &[&Assigned]) -> String {
        // the keys of one JSON column are set one on the result of the other
        let mut sets: Vec<(String, String, bool)> = Vec::new();
        for c in written {
            if c.open.is_some()
                && let Some(slot) = sets
                    .iter_mut()
                    .find(|(col, _, open)| *open && *col == c.column)
            {
                slot.1 = c.assignment_over(Some(&format!("({})", slot.1)));
                continue;
            }
            sets.push((c.column.clone(), c.assignment(), c.open.is_some()));
        }
        let set: Vec<String> = sets
            .iter()
            .map(|(column, value, _)| format!("{} = {value}", quote(column)))
            .collect();
        format!(
            "UPDATE OR ABORT {} AS w SET {} FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND {}",
            self.table_sql(),
            set.join(", "),
            self.same()
        )
    }

    /// A row when the target of the held row `?1` does not hold what was written.
    fn read_back(&self, written: &[&Assigned]) -> String {
        let mut same = vec![self.same()];
        same.extend(written.iter().map(|c| c.holds()));
        format!(
            "SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND (SELECT count(*) FROM {} AS w WHERE {}) <> 1",
            self.table_sql(),
            same.join(" AND ")
        )
    }
}

/// Run one `SET` or `REMOVE`: for each held row, in order, each item. An item computes its
/// values from the tables as they are then, checks them, updates its target where it is not
/// null, checks that exactly one row changed, and reads the written columns back. `binds` gives
/// the values of an item's parameters.
pub fn set<H: Host>(
    host: &mut H,
    set: &Set,
    mut binds: impl FnMut(&[Bind]) -> Vec<H::Value>,
) -> Result<Counters, Stopped<H::Error>> {
    let count = held_rows(host)?;
    let mut counters = Counters::default();
    for row in 1..=count {
        let row = [H::integer(row)];
        for item in &set.items {
            update_row(host, item, &row, &mut binds, &mut counters)?;
        }
    }
    Ok(counters)
}

/// One item of a `SET`, a `REMOVE`, or an `ON MATCH SET` for one held row.
fn update_row<H: Host>(
    host: &mut H,
    item: &Update,
    row: &[H::Value],
    binds: &mut impl FnMut(&[Bind]) -> Vec<H::Value>,
    counters: &mut Counters,
) -> Result<(), Stopped<H::Error>> {
    let at = format!("{}:{}: {}", item.line, item.column, item.item);
    let refused = |why: &str| Stopped::Refused {
        feature: item.feature,
        fix: format!("{at}: {why}"),
    };
    let failed = |error: H::Error| Stopped::Write {
        error,
        clause: item.item.clone(),
        line: item.line,
        column: item.column,
    };
    let found = host.rows(&item.target(), row).map_err(Stopped::Failed)?;
    let found: Vec<Option<i64>> = found
        .first()
        .map(|r| r.iter().map(H::as_integer).collect())
        .unwrap_or_default();
    let unnamed = match found.as_slice() {
        [Some(0), ..] => return Ok(()),
        [Some(1), Some(1), Some(unnamed)] => u64::try_from(*unnamed).unwrap_or(0),
        _ => {
            return Err(refused(&format!(
                "the row of the table {} that the statement matched is gone: check the table's triggers",
                item.table
            )));
        }
    };
    for (sql, parameters) in &item.compute {
        let mut values = binds(parameters);
        values.extend(row.iter().cloned());
        host.rows(sql, &values).map_err(failed)?;
    }
    for check in &item.checks {
        if !host
            .rows(&check.sql, row)
            .map_err(Stopped::Failed)?
            .is_empty()
        {
            return Err(Stopped::Check {
                code: check.code.clone(),
                message: check.message.clone(),
            });
        }
    }
    counters.properties_set += unnamed;
    if let Some(patch) = &item.patch {
        let (table, column) = (item.table_sql(), quote(&patch.column));
        let held = quote(&patch.held);
        let broken = format!(
            "SELECT 1 FROM {HELD_SQL} AS h JOIN {table} AS w ON {} WHERE h.rowid = ?1 AND w.{column} IS NOT NULL AND (NOT json_valid(w.{column}) OR json_type(w.{column}) <> 'object')",
            item.same()
        );
        if !host.rows(&broken, row).map_err(Stopped::Failed)?.is_empty() {
            return Err(refused(&format!(
                "the JSON column {} of {} holds text that is not a JSON object: correct it first",
                patch.column, item.table
            )));
        }
        let update = format!(
            "UPDATE OR ABORT {table} AS w SET {column} = json_patch(coalesce(w.{column}, '{{}}'), h.{held}) FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND {} AND h.{held} IS NOT NULL",
            item.same()
        );
        host.rows(&update, row).map_err(failed)?;
        let differs = format!(
            "SELECT 1 FROM {HELD_SQL} AS h JOIN {table} AS w ON {} WHERE h.rowid = ?1 AND {}",
            item.same(),
            patch_differs(&patch.column, &patch.held)
        );
        if !host
            .rows(&differs, row)
            .map_err(Stopped::Failed)?
            .is_empty()
        {
            return Err(refused(&format!(
                "a row of the table {} does not hold what was written: check the table's triggers and declared types",
                item.table
            )));
        }
    }
    if item.columns.is_empty() {
        return Ok(());
    }
    let state = host.rows(&item.state(), row).map_err(Stopped::Failed)?;
    let state: Vec<bool> = state
        .first()
        .map(|r| r.iter().map(|v| H::as_integer(v) == Some(1)).collect())
        .unwrap_or_default();
    if state.len() != 4 * item.columns.len() {
        return Err(refused("a held row of the statement is gone"));
    }
    let mut written = Vec::new();
    for (c, s) in item.columns.iter().zip(state.chunks(4)) {
        let (present, new, old, named) = (s[0], s[1], s[2], s[3]);
        // Neo4j counts each value set, each property removed, and each key of a map
        if present && (new || old || named) {
            counters.properties_set += 1;
        }
        if present && (new || old) && !c.fixed {
            written.push(c);
        }
    }
    if written.is_empty() {
        return Ok(());
    }
    host.rows(&item.update(&written), row).map_err(failed)?;
    let changed = host.changes();
    if changed != 1 {
        return Err(refused(&format!(
            "the update changed {changed} rows of the table {} where it must change one: a trigger may have skipped it; check the table's triggers",
            item.table
        )));
    }
    if !host
        .rows(&item.read_back(&written), row)
        .map_err(Stopped::Failed)?
        .is_empty()
    {
        return Err(refused(&format!(
            "a row of the table {} does not hold what was written: a trigger, a column's type, or another part of the schema changed it; check the table's triggers and declared types",
            item.table
        )));
    }
    Ok(())
}

fn held_rows<H: Host>(host: &mut H) -> Result<i64, Stopped<H::Error>> {
    let count = host
        .rows(&format!("SELECT count(*) FROM {HELD_SQL}"), &[])
        .map_err(Stopped::Failed)?;
    Ok(count
        .first()
        .and_then(|r| r.first())
        .and_then(H::as_integer)
        .unwrap_or(0))
}

/// The notice of a column that takes its default.
pub fn default_notice(table: &str, column: &str, default: &str) -> String {
    format!(
        "the column {column} of the table {table} takes its default {default}, a property that Neo4j would not set"
    )
}

fn text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// A check that refuses the statement with `fix` when `rest` returns a row.
fn refusal(feature: &str, fix: &str, rest: &str) -> String {
    format!(
        "SELECT {}, {} {rest} LIMIT 1",
        text(&format!("{REFUSAL_PREFIX}{feature}")),
        text(fix)
    )
}

/// The most checks that [`fold_checks`] puts in one statement (SQLite allows 500 terms in a
/// compound select).
const FOLDED: usize = 100;

/// The fewest checks in a row that [`fold_checks`] folds.
const FOLD_FROM: usize = 2;

/// Run each row of checks that take no values as one statement (a few, past [`FOLDED`]) instead of one
/// each: a table with a foreign key from a thousand tables has a check per foreign key, and each is
/// a statement to look up and run (#577), and a `CREATE` has one per property and two after the
/// insert (#575). The checks are `UNION ALL`ed in order and a check stops
/// at the first row, so the refusal that comes is the one the first failing check gave. A check
/// that can fail to prepare is not folded: see the arm below.
fn fold_checks(steps: Vec<Step>) -> Vec<Step> {
    let mut out = Vec::with_capacity(steps.len());
    let mut run: Vec<String> = Vec::new();
    let flush = |run: &mut Vec<String>, out: &mut Vec<Step>| {
        if run.len() < FOLD_FROM {
            out.extend(run.drain(..).map(check_step));
        } else {
            for chunk in run.chunks(FOLDED) {
                out.push(check_step(
                    chunk
                        .iter()
                        .map(|sql| format!("SELECT * FROM ({sql})"))
                        .collect::<Vec<_>>()
                        .join(" UNION ALL "),
                ));
            }
            run.clear();
        }
    };
    for step in steps {
        match step {
            // a check that names an index (`INDEXED BY`) fails to prepare while the index is
            // missing, which a check before it refuses with its fix: SQLite prepares every term
            // of a compound select before the first row, so such a check runs alone, after
            Step::Check { sql, binds } if binds.is_empty() && !sql.contains(" INDEXED BY ") => {
                run.push(sql);
            }
            other => {
                flush(&mut run, &mut out);
                out.push(other);
            }
        }
    }
    flush(&mut run, &mut out);
    out
}

fn check_step(sql: String) -> Step {
    Step::Check {
        sql,
        binds: Vec::new(),
    }
}

fn execute_step(sql: String) -> Step {
    Step::Execute {
        sql,
        binds: Vec::new(),
    }
}

/// `w.key = h.held`, exactly and also by the column's own collation, which its index has.
fn same_key(alias: &str, key: &[(String, String)]) -> String {
    key.iter()
        .map(|(column, held)| {
            let (c, h) = (quote(column), quote(held));
            format!("{alias}.{c} = h.{h} AND {alias}.{c} = h.{h} COLLATE BINARY")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

fn has(columns: &[String], name: &str) -> bool {
    columns.iter().any(|c| c.eq_ignore_ascii_case(name))
}

/// The columns of the node table of `node` that hold a relationship, each with its type: the
/// columns of the relationships that the table holds, but not the key by which a foreign key
/// names its own row.
fn relationship_columns(m: &Mapping, node: &NodeSource) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for r in &m.relationships {
        let (holder, foreign_key) = match &r.origin {
            RelationshipOrigin::Table { table, .. } => (table, false),
            RelationshipOrigin::ForeignKey { table } => (table, true),
        };
        if !holder.eq_ignore_ascii_case(&node.table) {
            continue;
        }
        let ends = [&r.from, &r.to];
        let own = |e: &crate::mapping::End| foreign_key && own_end(e, node);
        // two ends that both name the row itself: every column of them holds the relationship
        let all = ends.iter().all(|e| own(e));
        for e in ends {
            if all || !own(e) {
                for c in &e.columns {
                    if !out.iter().any(|(have, _)| have.eq_ignore_ascii_case(c)) {
                        out.push((c.clone(), r.rel_type.clone()));
                    }
                }
            }
        }
    }
    out
}

/// Whether the end of a foreign key relationship is the row that holds it, named by its key.
fn own_end(e: &crate::mapping::End, node: &NodeSource) -> bool {
    e.table.eq_ignore_ascii_case(&node.table)
        && e.columns.len() == node.key.len()
        && e.columns.iter().all(|c| has(&node.key, c))
        && e.referenced.iter().all(|c| has(&node.key, c))
}

/// The condition under which the row `row` of the source `source` names, at its end `e`, the node
/// whose key columns `node` gives; `None` when no row of the source can. In the open graph an end that is a table
/// of the user's holds the id of a registry row and not the table's key, and a table with no
/// triggers of [`crate::open_graph::proxy_ddl`] has no relationship that is read.
fn names_node(
    m: &Mapping,
    source: usize,
    e: &crate::mapping::End,
    node: impl Fn(&str) -> String,
    row: &str,
) -> Option<String> {
    let proxy = m.open_kind(source).is_some() && m.is_proxy_end(e);
    if proxy
        && !m
            .open
            .as_ref()
            .is_some_and(|o| o.proxied.iter().any(|t| t.eq_ignore_ascii_case(&e.table)))
    {
        return None;
    }
    let on: Vec<String> = e
        .referenced
        .iter()
        .zip(&e.columns)
        .map(|(referenced, column)| {
            let node = node(referenced);
            if proxy {
                let registry = crate::open_graph::proxy_of(&e.table, &node);
                format!("{row}.{} = {registry}", quote(column))
            } else {
                let (RelationshipOrigin::Table { table, .. }
                | RelationshipOrigin::ForeignKey { table }) = &m.relationships[source].origin;
                let reference = reference_sql(m, (table, column), (&e.table, referenced), row);
                format!("{node} = {reference}")
            }
        })
        .collect();
    Some(on.join(" AND "))
}

fn reference_sql(m: &Mapping, child: (&str, &str), parent: (&str, &str), row: &str) -> String {
    let prefix = if m.bare_reference(child, parent) {
        "+"
    } else {
        ""
    };
    format!("{prefix}{row}.{}", quote(child.1))
}

/// For each table that refers to the node table `node` by a foreign key or a relationship table,
/// a query that returns a row when a row of it already names the node whose key is `?1`, `?2`,
/// and so on (the same rows as [`dangling`], for one new node and not for the held rows).
fn dangling_tables(m: &Mapping, node: &NodeSource, key: &[String]) -> Vec<String> {
    let at: Vec<String> = key
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let c = quote(c);
            format!("n.{c} = ?{} AND n.{c} = ?{} COLLATE BINARY", i + 1, i + 1)
        })
        .collect();
    let mut out = Vec::new();
    for (j, r) in m.relationships.iter().enumerate() {
        let (holder, foreign_key) = match &r.origin {
            RelationshipOrigin::Table { table, .. } => (table, false),
            RelationshipOrigin::ForeignKey { table } => (table, true),
        };
        for e in [&r.from, &r.to] {
            if !e.table.eq_ignore_ascii_case(&node.table)
                || (foreign_key && holder.eq_ignore_ascii_case(&node.table) && own_end(e, node))
            {
                continue;
            }
            let Some(on) = names_node(m, j, e, |c| format!("n.{}", quote(c)), "r") else {
                continue;
            };
            let check = format!(
                "SELECT 1 FROM main.{} AS n JOIN main.{} AS r ON {on} WHERE {} LIMIT 1",
                quote(&node.table),
                quote(holder),
                at.join(" AND ")
            );
            // the open graph has a source for each type, all over its one edge table
            if !out.contains(&check) {
                out.push(check);
            }
        }
    }
    out
}

/// Whether the row `r` is none of those that the statement keeps the keys of, each key column of
/// `r` with its held column. `NOT IN` of a list that is read once: the held table has no index,
/// and `NOT EXISTS` read all of it for every row (#1005). A row with a null in its key is none of
/// them, as no `=` finds it.
fn not_among_held(rows: &[(String, String)]) -> String {
    let of_row: Vec<String> = rows
        .iter()
        .map(|(column, _)| format!("r.{}", quote(column)))
        .collect();
    let held: Vec<String> = rows
        .iter()
        .map(|(_, held)| format!("c.{}", quote(held)))
        .collect();
    let null: Vec<String> = of_row.iter().map(|c| format!("{c} IS NULL")).collect();
    let known: Vec<String> = held.iter().map(|c| format!("{c} IS NOT NULL")).collect();
    format!(
        "({} OR ({}) NOT IN (SELECT {} FROM {HELD_SQL} AS c WHERE {}))",
        null.join(" OR "),
        of_row.join(", "),
        held.join(", "),
        known.join(" AND ")
    )
}

/// The checks that no row already names a node that the statement created, which would give the
/// node a relationship that Neo4j would not: a dangling reference left by a deferred or switched
/// off foreign key, or by a relationship that no foreign key enforces. Each is a fix with the
/// `FROM` and the conditions that find such a row, for the held rows that `only` picks.
fn dangling(
    m: &Mapping,
    node: &NodeSource,
    key: &[(String, String)],
    created: &[(usize, Vec<(String, String)>)],
    only: Option<&str>,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (j, r) in m.relationships.iter().enumerate() {
        let (holder, foreign_key) = match &r.origin {
            RelationshipOrigin::Table { table, .. } => (table, false),
            RelationshipOrigin::ForeignKey { table } => (table, true),
        };
        for e in [&r.from, &r.to] {
            if !e.table.eq_ignore_ascii_case(&node.table)
                || (foreign_key && holder.eq_ignore_ascii_case(&node.table) && own_end(e, node))
            {
                continue;
            }
            let Some(on) = names_node(m, j, e, |c| format!("n.{}", quote(c)), "r") else {
                continue;
            };
            // a row of the open graph's edge table can have any type, not only the source's
            let kind = match m.open_kind(j) {
                Some(_) => String::new(),
                None => format!("{} ", r.rel_type),
            };
            let fix = format!(
                "a row of the table {holder} already refers to the new node's key, so the node would start with a {kind}relationship: delete or correct that row first"
            );
            // but for the relationships that the statement creates, by their rows
            let own: Vec<String> = created
                .iter()
                .filter(|(source, _)| m.rel_identity(*source) == m.rel_identity(j))
                .map(|(_, rows)| not_among_held(rows))
                .collect();
            let conditions: Vec<&str> = only
                .into_iter()
                .chain(own.iter().map(String::as_str))
                .collect();
            let but = if conditions.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", conditions.join(" AND "))
            };
            let check = (
                fix,
                format!(
                    "FROM {HELD_SQL} AS h JOIN main.{} AS n ON {} JOIN main.{} AS r ON {on}{but}",
                    quote(&node.table),
                    same_key("n", key),
                    quote(holder)
                ),
            );
            if !out.contains(&check) {
                out.push(check);
            }
        }
    }
    out
}

/// What is certain of a value before the statement runs.
#[derive(Debug, Clone, PartialEq)]
enum Certain {
    /// A value of this Cypher type, or null.
    Is(Type),
    /// An integer, a float, a string, or bytes, as a column stores it, or null.
    Stored,
}

/// Where a value variable gets its value.
#[derive(Clone, Copy)]
enum Source<'a> {
    Value(&'a Expr),
    Element(&'a Expr),
    /// A column that a procedure yields, of the type the resolver gave the variable.
    Schema,
}

/// A value that is read under a key of a map which a parameter holds: `row.id` after
/// `UNWIND $rows AS row`, or `$map.id`.
struct Entry<'a> {
    base: &'a Expr,
    key: &'a str,
    parameter: &'a str,
    /// The parameter is a list of the maps.
    list: bool,
}

/// The types of the values to write. The planner's types are what a value is where it is one
/// type; this says whether it is one type on every row, since SQLite stores a boolean as an
/// integer and a list or a date as text, and a write must not turn one into the other.
struct Typer<'a> {
    b: &'a Bound,
    m: &'a Mapping,
    sources: BTreeMap<VarId, Source<'a>>,
}

fn scalar(t: &Type) -> bool {
    matches!(
        t,
        Type::Boolean | Type::Integer | Type::Float | Type::String | Type::Bytes
    )
}

fn number(c: &Certain) -> bool {
    matches!(c, Certain::Is(Type::Integer | Type::Float))
}

/// A number, or nothing but null: the element of an empty list.
fn number_or_null(c: &Certain) -> bool {
    number(c) || *c == Certain::Is(Type::Null)
}

/// The one thing certain of a value that is any one of `values`.
fn unify(values: impl IntoIterator<Item = Option<Certain>>) -> Option<Certain> {
    let mut values = values.into_iter().collect::<Option<Vec<_>>>()?;
    drop_empty_lists(&mut values, |v| match v {
        Certain::Is(t) => Some(t),
        _ => None,
    });
    let mut out = Certain::Is(Type::Null);
    for v in values {
        let storable = |c: &Certain| {
            matches!(
                c,
                Certain::Stored
                    | Certain::Is(Type::Integer | Type::Float | Type::String | Type::Bytes)
            )
        };
        if v == Certain::Is(Type::Null) || v == out {
            continue;
        }
        if out == Certain::Is(Type::Null) {
            out = v;
        } else if (out == Certain::Stored || v == Certain::Stored) && storable(&out) && storable(&v)
        {
            out = Certain::Stored;
        } else {
            return None;
        }
    }
    Some(out)
}

impl<'a> Typer<'a> {
    fn new(b: &'a Bound, m: &'a Mapping) -> Self {
        let mut sources = BTreeMap::new();
        for c in &b.clauses {
            match c {
                Clause::Unwind { list, var } => {
                    sources.insert(*var, Source::Element(list));
                }
                Clause::MetaData(d) => {
                    sources.extend(d.yields.iter().map(|(v, _)| (*v, Source::Schema)));
                }
                Clause::Project(p) => {
                    for it in &p.items {
                        sources.insert(it.var, Source::Value(&it.expr));
                    }
                }
                _ => {}
            }
        }
        Typer { b, m, sources }
    }

    /// The value as a key of a parameter's map, where it is one. The types the statement is
    /// compiled for say that the parameter is a map, or a list of maps; its
    /// [`ParameterCheck::MapEntries`] holds the value to that before anything runs.
    fn entry(&self, e: &'a Expr) -> Option<Entry<'a>> {
        let (base, key) = match e {
            Expr::Field(base, key) => (&**base, key.as_str()),
            Expr::Index(base, index) => match &**index {
                Expr::Str(key) => (&**base, key.as_str()),
                _ => return None,
            },
            _ => return None,
        };
        let (parameter, list) = self.map_of(base)?;
        Some(Entry {
            base,
            key,
            parameter,
            list,
        })
    }

    /// The parameter whose map `e` is, and whether it is an element of the parameter's list.
    fn map_of(&self, e: &'a Expr) -> Option<(&'a str, bool)> {
        match e {
            Expr::Param(name, Type::Map | Type::Null) => Some((name, false)),
            Expr::Var(v) => match self.sources.get(v)? {
                Source::Value(e) => self.map_of(e),
                Source::Element(list) => match self.parameter_of(list)? {
                    (name, Type::Null) => Some((name, true)),
                    // `Null` is the element of an empty list
                    (name, Type::List(t)) if matches!(**t, Type::Map | Type::Any | Type::Null) => {
                        Some((name, true))
                    }
                    _ => None,
                },
                Source::Schema => None,
            },
            _ => None,
        }
    }

    /// The parameter that `e` is, through any `WITH`, with its type.
    fn parameter_of(&self, e: &'a Expr) -> Option<(&'a str, &'a Type)> {
        match e {
            Expr::Param(name, t) => Some((name, t)),
            Expr::Var(v) => match self.sources.get(v)? {
                Source::Value(e) => self.parameter_of(e),
                Source::Element(_) | Source::Schema => None,
            },
            _ => None,
        }
    }

    /// [`rule`] for the value `e`. A literal, or a parameter whose type the program was compiled
    /// for, holds the very type it is declared as on every row, so nothing is left to check
    /// (#575); any other expression can differ on a row, as an integer sum that overflows into
    /// a float does.
    fn rule(
        &self,
        declared: ValueType,
        e: &'a Expr,
        certain: &Certain,
        held: &str,
        name: &str,
    ) -> Result<Rule, String> {
        let exact = match e {
            Expr::Int(_) | Expr::Float(_) | Expr::Str(_) => true,
            _ => self.parameter_of(e).is_some_and(|(_, t)| {
                matches!(t, Type::Integer | Type::Float | Type::String | Type::Bytes)
            }),
        };
        let same = matches!(
            declared,
            ValueType::Integer | ValueType::Float | ValueType::String | ValueType::Bytes
        ) && *certain == Certain::Is(Type::of(declared));
        if exact && same {
            return Ok(Rule::None);
        }
        rule(declared, certain, held, name)
    }

    fn element(&self, list: &Expr) -> Option<Certain> {
        match self.certain(list)? {
            Certain::Is(Type::Null) => Some(Certain::Is(Type::Null)),
            // the elements of an empty list parameter are of the type `Null`
            Certain::Is(Type::List(t)) if scalar(&t) || t.is_temporal() || *t == Type::Null => {
                Some(Certain::Is(*t))
            }
            // a list parameter whose numbers and strings differ in type: it holds no boolean,
            // list, or date, which its type would name
            Certain::Is(Type::List(t)) if *t == Type::Any => Some(Certain::Stored),
            _ => None,
        }
    }

    fn property(&self, v: VarId, name: &str) -> Option<Certain> {
        let types: Vec<ValueType> = match &self.b.vars[v].kind {
            VarKind::Node { labels } => labels
                .iter()
                .flat_map(|&i| &self.m.nodes[i].properties)
                .filter(|p| p.name == name)
                .map(|p| p.value_type)
                .collect(),
            VarKind::Relationship { sources, .. } => sources
                .iter()
                .flat_map(|&i| &self.m.relationships[i].properties)
                .filter(|p| p.name == name)
                .map(|p| p.value_type)
                .collect(),
            VarKind::Value(_) => return None,
        };
        let Some(&first) = types.first() else {
            // a key of the JSON column of a `DYNAMIC PROPERTIES` table is read as its JSON
            // type, which a held value does not carry (true would be written as 1): no type
            if let VarKind::Node { labels } = &self.b.vars[v].kind
                && labels
                    .iter()
                    .any(|&i| self.m.dynamic_of(i).is_some_and(|d| d.properties.is_some()))
            {
                return None;
            }
            if let VarKind::Relationship { sources, .. } = &self.b.vars[v].kind
                && sources.iter().any(|&i| {
                    let r = &self.m.relationships[i];
                    let (RelationshipOrigin::Table { table, .. }
                    | RelationshipOrigin::ForeignKey { table }) = &r.origin;
                    self.m
                        .dynamic
                        .get(table)
                        .is_some_and(|d| d.properties.is_some())
                })
            {
                return None;
            }
            return Some(Certain::Is(Type::Null));
        };
        if types.iter().all(|&t| t == first) {
            return match first {
                ValueType::Any => Some(Certain::Stored),
                ValueType::Point => None,
                t => Some(Certain::Is(Type::of(t))),
            };
        }
        types
            .iter()
            .all(|t| {
                matches!(
                    t,
                    ValueType::Integer
                        | ValueType::Float
                        | ValueType::String
                        | ValueType::Bytes
                        | ValueType::Any
                )
            })
            .then_some(Certain::Stored)
    }

    /// A function's value is certain only where its argument is of a type that SQL treats as
    /// Cypher does: `CAST` reads a string that is no number as 0, and `upper()` takes a
    /// boolean as 1, where Neo4j gives null or raises.
    fn call(&self, f: Func, args: &[Expr]) -> Option<Certain> {
        let is = |t: Type| Some(Certain::Is(t));
        // the certain type of the first argument, where it is one of `types` or null
        let takes = |types: &[Type]| match args.first().and_then(|x| self.certain(x)) {
            Some(Certain::Is(t)) => t == Type::Null || types.contains(&t),
            _ => false,
        };
        let string = [Type::String];
        let numbers = [Type::Integer, Type::Float];
        match f {
            Func::Coalesce => unify(args.iter().map(|x| self.certain(x))),
            Func::ToLower
            | Func::ToUpper
            | Func::Trim
            | Func::LTrim
            | Func::RTrim
            | Func::Substring
            | Func::Replace => takes(&string).then_some(Certain::Is(Type::String)),
            Func::ToString => takes(&[Type::String, Type::Integer, Type::Float, Type::Boolean])
                .then_some(Certain::Is(Type::String)),
            Func::ToInteger => {
                takes(&[Type::Integer, Type::Boolean]).then_some(Certain::Is(Type::Integer))
            }
            Func::ToFloat => takes(&numbers).then_some(Certain::Is(Type::Float)),
            Func::Floor | Func::Round => takes(&numbers).then_some(Certain::Is(Type::Float)),
            Func::Vector => is(Type::Bytes),
            Func::VectorCosine | Func::VectorEuclidean => None,
            Func::To(Form::Date) => is(Type::Date),
            Func::To(Form::DateTime) => is(Type::DateTime),
            Func::To(Form::LocalDateTime) => is(Type::LocalDateTime),
            // a date or datetime moved by a duration stays what it was
            Func::Shift => self.certain(args.first()?),
            Func::DurationPart | Func::DatePart => is(Type::Integer),
            Func::FromEpoch => is(Type::DateTime),
            Func::Abs => self.certain(args.first()?).filter(number_or_null),
            Func::Size => match self.certain(args.first()?)? {
                Certain::Is(Type::String | Type::List(_) | Type::Null) => is(Type::Integer),
                _ => None,
            },
            Func::Head | Func::Last => self.element(args.first()?),
            Func::Split => takes(&string).then(|| Certain::Is(Type::List(Box::new(Type::String)))),
            Func::Keys | Func::Labels => is(Type::List(Box::new(Type::String))),
            Func::Type => is(Type::String),
            Func::Properties => is(Type::Map),
            Func::CountMatches => is(Type::Integer),
            Func::PathList => self.certain(&args[1]),
            Func::Id | Func::HasLabel => None,
            Func::Apoc(Apoc::RemoveKeys | Apoc::Clean) => is(Type::Map),
            Func::Apoc(Apoc::ToSet) => self
                .certain(args.first()?)
                .filter(|c| matches!(c, Certain::Is(Type::List(_) | Type::Null))),
            Func::Apoc(Apoc::Flatten) => None,
        }
    }

    fn certain(&self, e: &Expr) -> Option<Certain> {
        use BinaryOp as B;
        let is = |t: Type| Some(Certain::Is(t));
        let list = |t: Type| is(Type::List(Box::new(t)));
        match e {
            Expr::Null => is(Type::Null),
            Expr::Bool(_) | Expr::IsNull(..) | Expr::Exists(..) => is(Type::Boolean),
            Expr::Quant(..) => None,
            // only filtered: as sure as the list itself, whose JSON holds each element's type
            Expr::Comprehension(v, from, _, item) if **item == Expr::Var(*v) => self
                .certain(from)
                .filter(|c| matches!(c, Certain::Is(Type::List(_) | Type::Json | Type::Null))),
            Expr::Comprehension(v, from, _, item) => {
                let mut sources = self.sources.clone();
                sources.insert(*v, Source::Element(from));
                let inner = Typer {
                    b: self.b,
                    m: self.m,
                    sources,
                };
                match inner.certain(item)? {
                    Certain::Is(t) if scalar(&t) || t.is_temporal() || t == Type::Null => list(t),
                    _ => None,
                }
            }
            Expr::Int(_) => is(Type::Integer),
            Expr::Float(_) => is(Type::Float),
            Expr::Str(_) => is(Type::String),
            Expr::Map(_) | Expr::MapProjection(..) => is(Type::Map),
            Expr::Param(_, t) => match t {
                Type::Any | Type::Json => None,
                t => is(t.clone()),
            },
            Expr::List(xs) => match unify(xs.iter().map(|x| self.certain(x)))? {
                Certain::Is(t) if scalar(&t) || t == Type::Null => list(t),
                _ => None,
            },
            Expr::Var(v) => match self.sources.get(v) {
                Some(Source::Value(e)) => self.certain(e),
                Some(Source::Element(l)) => self.element(l),
                Some(Source::Schema) => match &self.b.vars[*v].kind {
                    VarKind::Value(t) => is(t.clone()),
                    _ => None,
                },
                // the score of a search
                None => match &self.b.vars[*v].kind {
                    VarKind::Value(Type::Float) => is(Type::Float),
                    _ => None,
                },
            },
            Expr::Prop(v, name) => self.property(*v, name),
            Expr::Field(..) => None,
            Expr::Index(base, _) => self.element(base),
            Expr::Unary(UnaryOp::Not, _) => is(Type::Boolean),
            Expr::Unary(_, x) => self
                .certain(x)
                .filter(|c| number(c) || *c == Certain::Is(Type::Null)),
            Expr::Binary(op, a, b) => match op {
                B::Add | B::Subtract | B::Multiply | B::Divide | B::Modulo | B::Power => {
                    let (a, b) = (self.certain(a)?, self.certain(b)?);
                    let null = Certain::Is(Type::Null);
                    let text = Certain::Is(Type::String);
                    if a == null || b == null {
                        Some(null)
                    } else if number(&a) && number(&b) {
                        let float = Certain::Is(Type::Float);
                        if *op == B::Power || a == float || b == float {
                            Some(float)
                        } else {
                            is(Type::Integer)
                        }
                    } else if *op == B::Add
                        && (a == text || b == text)
                        && (a == text || number(&a))
                        && (b == text || number(&b))
                    {
                        Some(text)
                    } else {
                        None
                    }
                }
                _ => is(Type::Boolean),
            },
            Expr::Call(f, args) => self.call(*f, args),
            Expr::Agg(a, _, arg) => match (a, arg) {
                (Agg::Count, _) | (_, None) => is(Type::Integer),
                (Agg::Avg, _) => is(Type::Float),
                (Agg::Sum, Some(x)) => match self.certain(x).filter(number_or_null)? {
                    // the sum of no values is 0
                    Certain::Is(Type::Null) => is(Type::Integer),
                    number => Some(number),
                },
                (Agg::Min | Agg::Max, Some(x)) => self.certain(x),
                (Agg::Collect, Some(x)) => match self.certain(x)? {
                    Certain::Is(t) if scalar(&t) || t.is_temporal() || t == Type::Null => list(t),
                    _ => None,
                },
            },
            Expr::Case(_, branches, otherwise) => unify(
                branches
                    .iter()
                    .map(|(_, then)| then)
                    .chain(otherwise.as_deref())
                    .map(|x| self.certain(x)),
            ),
        }
    }
}

/// What the held values of one written property must be.
enum Rule {
    /// Whatever the value is, it can be written.
    None,
    /// Rows where this condition on the held column holds cannot be written: the fix.
    Refuse(String, String),
    /// A map: Neo4j's `TypeError` on a row where this condition holds.
    MapValue(String),
}

/// How a value of what is `certain` is written to a property of type `declared`, whose value is
/// in the held column `held`; the fix where it never can be.
fn rule(declared: ValueType, certain: &Certain, held: &str, name: &str) -> Result<Rule, String> {
    let c = format!("h.{}", quote(held));
    let not = |types: &str| format!("typeof({c}) NOT IN ({types}, 'null')");
    let kind = match declared {
        ValueType::Integer => "integer",
        ValueType::Float => "float",
        ValueType::String => "string",
        ValueType::Boolean => "boolean",
        ValueType::Bytes => "bytes",
        ValueType::Any => "any",
        ValueType::Json => "json",
        ValueType::Date => "date",
        ValueType::DateTime => "datetime",
        ValueType::LocalDateTime => "localdatetime",
        ValueType::Point => "point",
        ValueType::Vector => "vector",
    };
    if *certain == Certain::Is(Type::Null) {
        return Ok(Rule::None);
    }
    if *certain == Certain::Is(Type::Map) && declared != ValueType::Point {
        return Ok(Rule::MapValue(format!("{c} IS NOT NULL")));
    }
    let mismatch = || -> Result<Rule, String> {
        Err(match (declared, certain) {
            (ValueType::Float, Certain::Is(Type::Integer)) => format!(
                "the property {name} is a float, and Neo4j would keep an integer here: write toFloat() of the value"
            ),
            (ValueType::Point, _) => {
                format!("the property {name} is a point, which is not written yet")
            }
            (
                ValueType::Date | ValueType::DateTime | ValueType::LocalDateTime,
                Certain::Is(Type::String),
            ) => {
                let example = match declared {
                    ValueType::Date => "date('2026-01-31')",
                    ValueType::DateTime => "datetime('2026-01-31T09:30:00Z')",
                    _ => "localdatetime('2026-01-31T09:30:00')",
                };
                format!(
                    "the property {name} is declared {kind}, and the value is text: write the value in the statement, as {example}, or pass a {kind} value as the parameter (a JSON reply cannot carry one, so write it in the statement)"
                )
            }
            (_, Certain::Is(t)) if t.is_temporal() => format!(
                "the property {name} is declared {kind}, and the value is a date or a datetime, which only a column declared date, datetime, or localdatetime holds as one: declare the column in the mapping, or write a value of the column's type"
            ),
            _ => format!(
                "the property {name} is declared {kind}, and the value is of another type: write a value of that type, or convert it with toString() or toFloat()"
            ),
        })
    };
    let typed = |condition: String| -> Result<Rule, String> {
        Ok(Rule::Refuse(
            condition,
            format!(
                "a value of the property {name} is not {kind}, its declared type: write a value of that type"
            ),
        ))
    };
    let stored = *certain == Certain::Stored;
    let is = |t: Type| *certain == Certain::Is(t);
    match declared {
        ValueType::Integer if stored || is(Type::Integer) => typed(not("'integer'")),
        ValueType::Float if stored || is(Type::Float) => typed(not("'real'")),
        ValueType::String if stored || is(Type::String) => typed(not("'text'")),
        ValueType::Bytes if stored || is(Type::Bytes) => typed(not("'blob'")),
        ValueType::Boolean if is(Type::Boolean) => typed(format!(
            "{c} IS NOT NULL AND NOT (typeof({c}) = 'integer' AND {c} IN (0, 1))"
        )),
        ValueType::Any
            if stored
                || is(Type::Integer)
                || is(Type::Float)
                || is(Type::String)
                || is(Type::Bytes) =>
        {
            Ok(Rule::None)
        }
        ValueType::Any => Err(format!(
            "the property {name} has no declared type, so a boolean, a list, or a date would read back as another type: declare the column's type in the mapping, or convert the value with toString()"
        )),
        ValueType::Date | ValueType::DateTime | ValueType::LocalDateTime
            if matches!(certain, Certain::Is(t) if *t == Type::of(declared)) =>
        {
            let form = match declared {
                ValueType::Date => Form::Date,
                ValueType::DateTime => Form::DateTime,
                _ => Form::LocalDateTime,
            };
            Ok(Rule::Refuse(
                format!(
                    "{c} IS NOT NULL AND NOT coalesce(({}), 0)",
                    temporal::standard(form, &c)
                ),
                format!(
                    "a value of the property {name} is not in the stored form of a {kind} (docs/dates.md): pass a {kind} parameter, a datetime in UTC"
                ),
            ))
        }
        ValueType::Vector => match certain {
            // the list is packed, and checked, when it is held; bytes (a float32 array from
            // Python, #487) are checked for length and finiteness in the same place
            Certain::Is(Type::Json | Type::List(_) | Type::Bytes) => Ok(Rule::None),
            _ => Err(format!(
                "the property {name} is a vector and takes a list of numbers: pass the list itself (in a JSON reply, \"{name}\": [0.5, 0.5]), not the text of one"
            )),
        },
        ValueType::Json => match certain {
            Certain::Is(Type::Json) => Ok(()),
            Certain::Is(Type::List(t)) if scalar(t) && **t != Type::Bytes => Ok(()),
            // an empty list, or a list that the check below reads item by item
            Certain::Is(Type::List(t)) if matches!(**t, Type::Null | Type::Any) => Ok(()),
            _ => Err(format!(
                "the property {name} takes a list of booleans, integers, floats, or strings, all of one type and with no null: pass the list itself (in a JSON reply, \"{name}\": [0.5, 0.5]), not the text of one"
            )),
        }
        .map(|()| {
            Rule::Refuse(
                format!(
                    "{c} IS NOT NULL AND NOT (CASE WHEN typeof({c}) <> 'text' OR NOT json_valid({c}) \
                     THEN 0 WHEN json_type({c}) <> 'array' THEN 0 ELSE \
                     NOT EXISTS (SELECT 1 FROM json_each({c}) WHERE type IN ('null', 'array', 'object')) \
                     AND (SELECT count(DISTINCT CASE type WHEN 'false' THEN 'true' ELSE type END) \
                     FROM json_each({c})) <= 1 END)"
                ),
                format!(
                    "a value of the property {name} is not a list of one simple type without null, which is what Neo4j stores"
                ),
            )
        }),
        _ => mismatch(),
    }
}

/// How a value read under a key of a map is written to a property of type `declared`: the
/// value is in the held column `held` and its JSON type in `json`. SQLite reads a JSON boolean
/// as an integer and a list as text, so each row's JSON type is checked before the first write.
/// A missing key and a JSON null are null.
fn entry_rules(
    declared: ValueType,
    held: &str,
    json: &str,
    name: &str,
    key: &str,
    constructed: bool,
) -> Result<Vec<Rule>, String> {
    let c = format!("h.{}", quote(held));
    let t = format!("h.{}", quote(json));
    let is = |json: &str, stored: &str| format!("({t} = '{json}' AND typeof({c}) = '{stored}')");
    let (kind, takes, pass) = match declared {
        ValueType::Integer => (
            "an integer",
            is("integer", "integer"),
            "an integer of 64 bits",
        ),
        ValueType::Float => (
            "a float",
            is("real", "real"),
            "a float, as 2.0 and not 2, since Neo4j would keep an integer here",
        ),
        ValueType::String => ("a string", is("text", "text"), "a string"),
        ValueType::Boolean => (
            "a boolean",
            format!("({t} IN ('true', 'false') AND typeof({c}) = 'integer')"),
            "a boolean",
        ),
        ValueType::Json => ("a list", is("array", "text"), "a list"),
        // the held value is packed to a blob (`Keep::Vector`), which checks length and finiteness
        // `vector()` also reads the JSON text of a list (#977), which the packing checks
        ValueType::Vector if constructed => {
            ("a list", format!("({t} IN ('array', 'text'))"), "a list")
        }
        ValueType::Vector => ("a list", format!("({t} = 'array')"), "a list"),
        ValueType::Any => (
            "an integer, a float, or a string (the property has no declared type, so a boolean or a list would read back as another type)",
            [
                is("integer", "integer"),
                is("real", "real"),
                is("text", "text"),
            ]
            .join(" OR "),
            "an integer, a float, or a string, or declare the column's type in the mapping",
        ),
        ValueType::Date | ValueType::DateTime | ValueType::LocalDateTime => {
            return Err(format!(
                "the property {name} is a date or a datetime, and a key of a map cannot say that its value is one: pass it as a parameter of its own"
            ));
        }
        // the parameter's check holds the value under the key to bytes or null, which the JSON
        // text carries as the list of the bytes, packed back as it is held (`Keep::Bytes`)
        ValueType::Bytes => ("bytes", format!("({t} = 'array')"), "bytes"),
        ValueType::Point => {
            return Err(format!(
                "the property {name} is a point, which is not written yet"
            ));
        }
    };
    let mut rules = vec![
        Rule::MapValue(format!("{t} = 'object'")),
        Rule::Refuse(
            format!("{t} NOT IN ('null', 'object') AND NOT ({takes})"),
            format!(
                "a value of the property {name}, read under the key `{key}`, is not {kind}: pass {pass}"
            ),
        ),
    ];
    if declared == ValueType::Json {
        // the items of the list, as for a list from anywhere else
        rules.push(rule(declared, &Certain::Is(Type::Json), held, name)?);
    }
    Ok(rules)
}

/// The write of one node, compiled.
struct Compiled {
    insert: Insert,
    /// Checks of the held values, before the first write.
    values: Vec<Step>,
    /// The read-back of its rows, after the writes.
    read_back: String,
    /// What the row `w` of the table holds when it is the inserted row of the held row `h`.
    same: Vec<String>,
    source: usize,
}

struct Writer<'a> {
    text: &'a str,
    m: &'a Mapping,
    typer: Typer<'a>,
    notices: Vec<Notice>,
    /// The parameters whose maps the writes read: whether each is a list, the keys read with
    /// what each is written to ([`BYTES_KEY`] and the others, or'ed), and the support matrix id
    /// of the first write that reads one.
    entries: BTreeMap<String, (bool, BTreeMap<String, u8>, &'static str)>,
    /// The support matrix id of the write being compiled.
    feature: &'static str,
    /// The nodes and relationships whose keys the writes need.
    keys: BTreeSet<VarId>,
    /// The held columns of values written to a vector column, with the vectors of its index,
    /// and the target whose absence leaves the value unpacked (none for a created row).
    packs: BTreeMap<String, (Packed, Option<VarId>)>,
    /// The held columns of a key of a map inside `vector(.., n, FLOAT32)` in a `SET`, with `n`:
    /// packed to it first, as the constructor does in a `CREATE`.
    constructed: BTreeMap<String, i64>,
    /// The held columns of values that a key of a map gives to a bytes property: the JSON list
    /// of the bytes is packed back to a blob.
    bytes: BTreeSet<String>,
    /// While an item of `apoc.merge.relationship` is compiled: the keys of its `identProps`.
    call_keys: Option<BTreeSet<String>>,
}

/// A key of a parameter's map that is written to a bytes property.
const BYTES_KEY: u8 = 1;
/// A key that is written to a vector property.
const VECTOR_KEY: u8 = 2;
/// A key that is written anywhere else.
const OTHER_KEY: u8 = 4;

fn key_use(declared: ValueType) -> u8 {
    match declared {
        ValueType::Bytes => BYTES_KEY,
        ValueType::Vector => VECTOR_KEY,
        _ => OTHER_KEY,
    }
}

impl<'a> Writer<'a> {
    fn refuse(&self, span: Span, fix: String) -> Error {
        syntax::refuse_with(self.text, self.feature, span, fix).into()
    }

    /// The rules of a write to `p` of `table`, with every refusal of a column that is a number
    /// only by SQLite's rules (`DATETIME`, `JSONB`) naming what it is declared (#1026).
    fn name_declared(
        &self,
        table: &str,
        p: &Property,
        rules: Result<Vec<Rule>, String>,
    ) -> Result<Vec<Rule>, String> {
        let declared = self
            .m
            .numeric_names
            .get(&(table.to_owned(), p.column.clone()))
            .filter(|_| p.value_type == ValueType::Float);
        let Some(declared) = declared else {
            return rules;
        };
        let instead = if declared.contains("JSON") {
            format!(
                "declare the column JSON to write lists to it ({declared} has the same affinity)"
            )
        } else if declared.contains("DATE") || declared.contains("TIMESTAMP") {
            let c = quote(&p.column);
            format!(
                "write the value in SQL, or say the property's type in CREATE PROPERTY GRAPH, as CAST({c} AS DATE), CAST({c} AS TIMESTAMP), or CAST({c} AS TIMESTAMP WITH TIME ZONE)"
            )
        } else {
            "write the value in SQL".to_owned()
        };
        let fix = format!(
            "the property {} is the column {} of {table}, declared {declared}, which HumemDB reads as a float (SQLite gives it NUMERIC affinity), so this value is not written (for a number, write a float, as toFloat() gives): {instead}",
            p.name, p.column
        );
        match rules {
            Err(_) => Err(fix),
            Ok(rules) => Ok(rules
                .into_iter()
                .map(|rule| match rule {
                    Rule::Refuse(condition, _) => Rule::Refuse(condition, fix.clone()),
                    other => other,
                })
                .collect()),
        }
    }

    fn facts(&self, table: &str, key: &[String], span: Span) -> Result<&'a TableFacts, Error> {
        let m: &'a Mapping = self.m;
        let Some(facts) = m.tables.get(table) else {
            return Err(self.refuse(
                span,
                format!("the table {table} is not described to the compiler, so it cannot be written (Mapping::describe)"),
            ));
        };
        if m.open.as_ref().is_some_and(|o| !o.writable) && m.is_open_table(table) {
            return Err(self.refuse(
                span,
                format!(
                    "the names that nobody declared are kept in {table}, and this connection may not write them: {}",
                    crate::open_graph::SWITCH_ON
                ),
            ));
        }
        if facts.view
            || [HELD, GONE, chain::CARRIED]
                .iter()
                .any(|own| table.eq_ignore_ascii_case(own))
        {
            return Err(self.refuse(
                span,
                format!("{table} is not an ordinary table: write to the tables behind it in SQL"),
            ));
        }
        if !facts
            .unique
            .iter()
            .any(|u| !u.is_empty() && u.iter().all(|c| has(key, c)))
        {
            return Err(self.refuse(
                span,
                format!(
                    "nothing keeps the key of {table} unique, so a new row could not be told from another: run CREATE UNIQUE INDEX {} ON {}({})",
                    quote(&format!("{table}_key")),
                    quote(table),
                    key.iter().map(|k| quote(k)).collect::<Vec<_>>().join(", ")
                ),
            ));
        }
        Ok(facts)
    }

    /// The columns that a statement writes of a new row of `table`, from the values written
    /// of the properties `mapped`, with the checks of those values. `taken` says why a column
    /// is not written as a property.
    #[allow(clippy::too_many_arguments)] // the parts of one write
    fn written(
        &mut self,
        var: VarId,
        table: &str,
        facts: &'a TableFacts,
        mapped: &'a [Property],
        properties: &'a [(usize, Expr)],
        span: Span,
        taken: &dyn Fn(&str) -> Option<String>,
    ) -> Result<(Vec<Written>, Vec<Step>), Error> {
        let column = |name: &str| {
            facts
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(name))
        };
        let mut columns: Vec<Written> = Vec::new();
        let mut values = Vec::new();
        for (i, (property, value)) in properties.iter().enumerate() {
            let p = &mapped[*property];
            let Some(c) = column(&p.column) else {
                return Err(self.refuse(
                    span,
                    format!(
                        "the table {table} has no column {}: add it, or correct the mapping",
                        p.column
                    ),
                ));
            };
            if c.generated {
                return Err(self.refuse(
                    span,
                    format!(
                        "the column {} of {table} is generated: leave the property {} out",
                        c.name, p.name
                    ),
                ));
            }
            if let Some(why) = taken(&p.column) {
                return Err(self.refuse(span, why));
            }
            if mapped
                .iter()
                .any(|o| o.name != p.name && o.column.eq_ignore_ascii_case(&p.column))
                || columns
                    .iter()
                    .any(|w| w.column.eq_ignore_ascii_case(&p.column))
            {
                return Err(self.refuse(
                    span,
                    format!("the column {} of {table} backs more than one property: insert the row in SQL", c.name),
                ));
            }
            let held = held_value(var, i);
            if p.value_type == ValueType::Vector {
                if let Some(fix) = self.m.broken_vector_index(table, &p.column) {
                    return Err(self.refuse(span, fix.to_owned()));
                }
                self.packs.insert(
                    held.clone(),
                    (self.m.packed(table, &p.column).unwrap_or_default(), None),
                );
            }
            let rules = match self.typer.entry(value) {
                Some(entry) => {
                    // SQLite does not find every such key in a JSON path
                    if entry
                        .key
                        .contains(|c: char| c == '"' || c == '\\' || c.is_control())
                    {
                        return Err(self.refuse(
                            span,
                            format!("the value of {} is read under a key with a quote, a backslash, or a control character: rename the key", p.name),
                        ));
                    }
                    self.map_parameter(
                        entry.parameter,
                        entry.list,
                        vec![(entry.key.to_owned(), key_use(p.value_type))],
                    );
                    let json = held_type(var, i);
                    if p.value_type == ValueType::Bytes {
                        self.bytes.insert(held.clone());
                    }
                    entry_rules(p.value_type, &held, &json, &p.name, entry.key, false)
                }
                None => {
                    self.vector_of_entry(value);
                    let Some(certain) = self.typer.certain(value) else {
                        return Err(self.refuse(
                            span,
                            format!("the statement does not fix one type for the value of {} on every row, so a boolean, a list, or a date could be written as another type: pass the value as a parameter of its own, read it from a mapped property, or read it under one key of a parameter's map, as row.id after UNWIND $rows AS row", p.name),
                        ));
                    };
                    self.typer
                        .rule(p.value_type, value, &certain, &held, &p.name)
                        .map(|r| vec![r])
                }
            };
            let rules = self
                .name_declared(table, p, rules)
                .map_err(|fix| self.refuse(span, fix))?;
            for r in rules {
                match r {
                    Rule::None => {}
                    Rule::Refuse(bad, fix) => values.push(check_step(refusal(
                        self.feature,
                        &fix,
                        &format!("FROM {HELD_SQL} AS h WHERE {bad}"),
                    ))),
                    Rule::MapValue(bad) => values.push(check_step(format!(
                        "SELECT 'Neo.ClientError.Statement.TypeError', {} FROM {HELD_SQL} AS h \
                         WHERE {bad} LIMIT 1",
                        text(&format!(
                            "property {}: a property value is a simple value or a list of them, not a map",
                            p.name
                        ))
                    ))),
                }
            }
            columns.push(Written {
                column: c.name.clone(),
                held,
                default: c.default.clone(),
            });
        }
        Ok((columns, values))
    }

    /// The properties of a new row that the mapping does not list: each as one key of the JSON
    /// column, with the checks of the values. `base` is the number of the listed properties
    /// written, which the held columns of these follow.
    fn open_entries(
        &mut self,
        var: VarId,
        base: usize,
        open: &'a [(String, Expr)],
        span: Span,
    ) -> Result<(Vec<OpenEntry>, Vec<Step>), Error> {
        let mut entries = Vec::new();
        let mut checks = Vec::new();
        for (j, (name, value)) in open.iter().enumerate() {
            let i = base + j;
            let held = held_value(var, i);
            if odd_key(name) {
                return Err(self.refuse(
                    span,
                    format!("the property {name} has a quote, a backslash, or a control character in its name, which a JSON path does not find in every case: rename it"),
                ));
            }
            let json_type: String;
            let (value_sql, read, rules) = match self.typer.entry(value) {
                Some(entry) => {
                    if odd_key(entry.key) {
                        return Err(self.refuse(
                            span,
                            format!("the value of {name} is read under a key with a quote, a backslash, or a control character: rename the key"),
                        ));
                    }
                    self.map_parameter(
                        entry.parameter,
                        entry.list,
                        vec![(entry.key.to_owned(), OTHER_KEY)],
                    );
                    json_type = format!("h.{}", quote(&held_type(var, i)));
                    open_entry(&held, &held_type(var, i), name)
                }
                None => {
                    let Some(certain) = self.typer.certain(value) else {
                        return Err(self.refuse(
                            span,
                            format!("the statement does not fix one type for the value of {name} on every row, so a boolean, a list, or a date could be written as another type: pass the value as a parameter of its own, read it from a mapped property, or read it under one key of a parameter's map, as row.id after UNWIND $rows AS row"),
                        ));
                    };
                    let c = format!("h.{}", quote(&held));
                    json_type = match &certain {
                        Certain::Is(Type::Boolean) => {
                            format!("CASE {c} WHEN 1 THEN 'true' WHEN 0 THEN 'false' END")
                        }
                        Certain::Is(Type::List(_) | Type::Json) => "'array'".to_owned(),
                        _ => format!(
                            "CASE typeof({c}) WHEN 'integer' THEN 'integer' WHEN 'real' THEN 'real' WHEN 'text' THEN 'text' END"
                        ),
                    };
                    open_certain(&certain, &held, name).map_err(|fix| self.refuse(span, fix))?
                }
            };
            for r in rules {
                let (bad, code, message) = self.rule_parts(r, name);
                let Some(bad) = bad else { continue };
                checks.push(check_step(format!(
                    "SELECT {}, {} FROM {HELD_SQL} AS h WHERE {bad} LIMIT 1",
                    text(&code),
                    text(&message)
                )));
            }
            entries.push(OpenEntry {
                key: name.clone(),
                held,
                value: value_sql,
                read,
                json_type,
            });
        }
        Ok((entries, checks))
    }

    /// The insert of one node of a `CREATE` or a `MERGE` (`feature`), with the foreign key
    /// relationships `fills` that it writes; `later` holds the columns that an update fills
    /// afterwards.
    fn node(
        &mut self,
        feature: &'static str,
        node: &'a NewNode,
        fills: &[(&'a NewRel, removal::Edge<'a>)],
        later: Vec<String>,
        created: &BTreeSet<VarId>,
    ) -> Result<(Compiled, Vec<linking::Linked<'a>>), Error> {
        let mut before = Vec::new();
        let mut filling: Vec<Written> = Vec::new();
        let mut linked = Vec::new();
        for (rel, edge) in fills {
            let (steps, columns) = self.references(CREATE_REL, rel, edge, created)?;
            before.extend(steps);
            linked.push(self.folded(CREATE_REL, rel, edge, &columns, created)?);
            filling.extend(columns);
        }
        self.feature = feature;
        let m = self.m;
        let source = &m.nodes[node.source];
        let table = &source.table;
        let facts = self.facts(&source.table, &source.key, node.span)?;
        let column = |name: &str| {
            facts
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(name))
        };
        let related = relationship_columns(m, source);
        let relationship = |name: &str| {
            related
                .iter()
                .find(|(c, _)| c.eq_ignore_ascii_case(name))
                .map(|(_, t)| t.as_str())
        };
        let labels = source.labels.iter().fold(String::new(), |s, l| s + ":" + l);
        let node_text = format!("({labels})");
        let (columns, mut values) = self.written(
            node.var,
            table,
            facts,
            &source.properties,
            &node.properties,
            node.span,
            &|c| {
                relationship(c).map(|rel_type| {
                    format!("the column {c} of {table} holds the relationship {rel_type}, so it is not written as a property: leave it out, and create the relationship in the pattern, as in CREATE (a)-[:{rel_type}]->(b)")
                })
            },
        )?;
        let dynamic = m.dynamic_of(node.source);
        let mut kind = None;
        if let Some(label) = &node.kind {
            let Some(name) = dynamic.and_then(|d| d.label.as_ref()) else {
                return Err(self.refuse(
                    node.span,
                    format!(
                        "the table {table} has no label column: write the labels of the mapping"
                    ),
                ));
            };
            match column(name) {
                Some(c) if !c.generated => kind = Some((c.name.clone(), label.clone())),
                _ => {
                    return Err(self.refuse(
                        node.span,
                        format!("the label column {name} of {table} is missing or generated: correct the mapping, or insert the row in SQL"),
                    ));
                }
            }
        }
        let mut open = None;
        if !node.open.is_empty() {
            let Some(name) = dynamic.and_then(|d| d.properties.as_ref()) else {
                return Err(self.refuse(node.span, format!("the table {table} has no JSON column for properties: list them in the mapping")));
            };
            let Some(c) = column(name).filter(|c| !c.generated) else {
                return Err(self.refuse(
                    node.span,
                    format!("the JSON column {name} of {table} is missing or generated: correct the mapping, or insert the row in SQL"),
                ));
            };
            let (entries, checks) =
                self.open_entries(node.var, node.properties.len(), &node.open, node.span)?;
            values.extend(checks);
            open = Some(Open {
                column: c.name.clone(),
                entries,
                base: None,
            });
        }
        for c in &facts.columns {
            if columns.iter().any(|w| w.column == c.name)
                || filling
                    .iter()
                    .any(|w| w.column.eq_ignore_ascii_case(&c.name))
            {
                continue;
            }
            let rowid = facts.rowid.as_deref() == Some(c.name.as_str());
            if let Some(rel_type) = relationship(&c.name)
                && (c.default.is_some() || rowid || (c.not_null && !c.generated))
            {
                let why = if c.default.is_some() || rowid {
                    "the database would fill it, and so create a relationship that the statement does not"
                } else {
                    "it is NOT NULL, so the node cannot exist without the relationship"
                };
                if feature == MERGE_NODE {
                    return Err(self.refuse(
                        node.span,
                        format!("the column {} of {table} holds the relationship {rel_type}, and {why}: MERGE does not create a node with a relationship, so insert the row in SQL", c.name),
                    ));
                }
                return Err(self.refuse(
                    node.span,
                    format!("the column {} of {table} holds the relationship {rel_type}, and {why}: create the relationship with the node, as in CREATE (n{labels})-[:{rel_type}]->(m) where the row of {table} is the start, or insert the row in SQL", c.name),
                ));
            }
            if has(&source.key, &c.name) && !rowid && c.default.is_none() {
                let property = source
                    .properties
                    .iter()
                    .find(|p| p.column.eq_ignore_ascii_case(&c.name))
                    .map_or(c.name.as_str(), |p| p.name.as_str());
                return Err(self.refuse(
                    node.span,
                    if feature == MERGE_NODE {
                        format!("the key column {} of {table} is not generated: give {property} in the pattern, or in ON CREATE SET n.{property} = $value", c.name)
                    } else {
                        format!("the key column {} of {table} is not generated: give it in the pattern, as in {{{property}: $value}}", c.name)
                    },
                ));
            }
            // a property that the statement does not write, and that the node has anyway
            let default = match &c.default {
                _ if c.generated => Some("(it is a generated column)"),
                Some(default) if !rowid => Some(default.as_str()),
                _ => None,
            };
            let mapped = source
                .properties
                .iter()
                .any(|p| p.column.eq_ignore_ascii_case(&c.name));
            if let Some(default) = default
                && mapped
            {
                self.notices.push(Notice::ColumnDefault {
                    table: table.clone(),
                    column: c.name.clone(),
                    default: default.to_owned(),
                });
            }
        }
        if let Some(missing) = source.key.iter().find(|k| column(k).is_none()) {
            return Err(self.refuse(
                node.span,
                format!(
                    "the table {table} has no column {missing}: correct the key in the mapping"
                ),
            ));
        }
        let key: Vec<(String, String)> = source
            .key
            .iter()
            .enumerate()
            .map(|(i, k)| (k.clone(), held_key(node.var, i)))
            .collect();
        // every written value is in the one row with the key, and no column that holds a
        // relationship is filled
        let mut same = vec![same_key("w", &key)];
        for w in &columns {
            let (c, h) = (quote(&w.column), quote(&w.held));
            same.push(format!(
                "(h.{h} IS NULL OR (typeof(w.{c}) = typeof(h.{h}) AND w.{c} IS h.{h} COLLATE BINARY))"
            ));
        }
        if let Some((c, label)) = &kind {
            same.push(format!("w.{} IS {}", quote(c), text(label)));
        }
        if let Some(o) = &open {
            for e in &o.entries {
                let c = format!(
                    "json_extract(w.{}, {})",
                    quote(&o.column),
                    text(&format!("$.\"{}\"", e.key))
                );
                same.push(format!(
                    "(h.{h} IS NULL OR (typeof({c}) = typeof({r}) AND {c} IS {r} COLLATE BINARY))",
                    h = quote(&e.held),
                    r = e.read
                ));
            }
        }
        let mut filled = later;
        filled.extend(filling.iter().map(|w| w.column.clone()));
        for (c, _) in &related {
            if !has(&filled, c) {
                same.push(format!("w.{} IS NULL", quote(c)));
            }
        }
        let read_back = refusal(
            feature,
            &format!(
                "a row that the statement inserted into {table} does not hold what was written: a trigger, a column's type, or another part of the schema changed or removed it; check the table's triggers and declared types"
            ),
            &format!(
                "FROM {HELD_SQL} AS h WHERE (SELECT count(*) FROM main.{} AS w WHERE {}) <> 1",
                quote(table),
                same.join(" AND ")
            ),
        );
        let (line, column) = node.span.line_column(self.text);
        let compiled = Compiled {
            insert: Insert {
                feature,
                table: table.clone(),
                columns,
                key,
                node: node_text,
                line,
                column,
                before,
                ends: None,
                fills: filling,
                relationships: fills.len() as u64,
                kind,
                open,
                sql: Default::default(),
            },
            values,
            read_back,
            same,
            source: node.source,
        };
        Ok((compiled, linked))
    }
}

/// How a value that a map holds under a key (its held column and JSON type) goes into the
/// JSON column of a table with `DYNAMIC PROPERTIES`: the JSON value, what it reads back as,
/// and the rules of the value. SQLite reads a JSON boolean as an integer and a list as text,
/// so the JSON type says which a value is.
fn open_entry(held: &str, json: &str, name: &str) -> (String, String, Vec<Rule>) {
    let (c, t) = (format!("h.{}", quote(held)), format!("h.{}", quote(json)));
    let value = format!(
        "CASE {t} WHEN 'array' THEN json({c}) WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') ELSE {c} END"
    );
    let read = format!("CASE {t} WHEN 'array' THEN json({c}) ELSE {c} END");
    let mut rules = vec![Rule::MapValue(format!("{t} = 'object'"))];
    if let Ok(Rule::Refuse(bad, fix)) = rule(ValueType::Json, &Certain::Is(Type::Json), held, name)
    {
        rules.push(Rule::Refuse(format!("{t} = 'array' AND ({bad})"), fix));
    }
    (value, read, rules)
}

/// How a value of one type, in the held column `held`, goes into the JSON column of a table with
/// `DYNAMIC PROPERTIES`: the JSON value, what it reads back as, and the rules of the value.
fn open_certain(
    certain: &Certain,
    held: &str,
    name: &str,
) -> Result<(String, String, Vec<Rule>), String> {
    let c = format!("h.{}", quote(held));
    let plain = |rules: Vec<Rule>| (c.clone(), c.clone(), rules);
    match certain {
        Certain::Is(Type::Null) => Ok(plain(Vec::new())),
        Certain::Is(Type::Map) => Ok(plain(vec![Rule::MapValue(format!("{c} IS NOT NULL"))])),
        Certain::Is(Type::Boolean) => Ok((
            format!("CASE {c} WHEN 1 THEN json('true') WHEN 0 THEN json('false') END"),
            c.clone(),
            vec![Rule::Refuse(
                format!("{c} IS NOT NULL AND NOT (typeof({c}) = 'integer' AND {c} IN (0, 1))"),
                format!(
                    "a value of the property {name} is not a boolean: write a value of one type"
                ),
            )],
        )),
        Certain::Is(Type::List(_) | Type::Json) => {
            let rules = vec![rule(ValueType::Json, certain, held, name)?];
            Ok((format!("json({c})"), format!("json({c})"), rules))
        }
        Certain::Is(Type::Bytes) => Err(format!(
            "the property {name} is bytes, which the JSON column of the table does not hold: write text, a number, a boolean, or a list"
        )),
        other => {
            let mut rules = vec![rule(ValueType::Any, other, held, name)?];
            if *other == Certain::Stored {
                rules.push(Rule::Refuse(
                    format!("typeof({c}) = 'blob'"),
                    format!("a value of the property {name} is bytes, which the JSON column of the table does not hold: write text, a number, a boolean, or a list"),
                ));
            }
            Ok(plain(rules))
        }
    }
}

/// The held column with the JSON type of [`held_type_of`], where the type is a key of a map.
fn held_json_type_of(v: VarId) -> String {
    format!("tyj{v}")
}

/// The held column with the type of a row of `apoc.merge.relationship`.
fn held_type_of(v: VarId) -> String {
    format!("ty{v}")
}

pub(crate) fn held_key(v: VarId, i: usize) -> String {
    format!("k{v}_{i}")
}

fn held_value(v: VarId, i: usize) -> String {
    format!("p{v}_{i}")
}

/// The held column with the JSON type of a value read under a key of a map.
fn held_type(v: VarId, i: usize) -> String {
    format!("t{v}_{i}")
}

/// The variables that the reading part binds.
fn bound_by(clauses: &[Clause]) -> BTreeSet<VarId> {
    let mut out = BTreeSet::new();
    for c in clauses {
        match c {
            Clause::Match { paths, .. } => {
                for p in paths {
                    out.insert(p.start);
                    out.extend(p.var);
                    for s in &p.steps {
                        out.extend([s.rel, s.node]);
                    }
                }
            }
            Clause::Unwind { var, .. } => {
                out.insert(*var);
            }
            Clause::Search(s) => out.extend([s.node, s.score]),
            Clause::Dijkstra(d) => {
                out.insert(d.weight);
            }
            Clause::MetaData(d) => out.extend(d.yields.iter().map(|(v, _)| *v)),
            Clause::Project(p) => out.extend(p.items.iter().map(|i| i.var)),
            Clause::Create { .. }
            | Clause::Merge { .. }
            | Clause::MergeRelationship { .. }
            | Clause::Set(_)
            | Clause::Delete { .. }
            | Clause::Subquery { .. }
            | Clause::Union { .. } => {}
        }
    }
    out
}

/// Whether `e` reads the variable `v` inside `count()` only.
fn only_counted(e: &Expr, v: VarId) -> bool {
    match e {
        Expr::Agg(Agg::Count, _, Some(x)) if **x == Expr::Var(v) => true,
        Expr::Var(x) | Expr::Prop(x, _) => *x != v,
        Expr::MapProjection(..) | Expr::Exists(..) => !resolve::mentions(e, v),
        e => resolve::children(e).into_iter().all(|x| only_counted(x, v)),
    }
}

/// Whether a value of this type comes back from a held column as it went in.
fn holds(t: &Type) -> bool {
    let simple = |t: &Type| scalar(t) || t.is_temporal() || *t == Type::Null;
    simple(t) || matches!(t, Type::List(x) if simple(x))
}

/// What `SET n +=` takes from `apoc.map.clean()` or `apoc.map.removeKeys()`.
struct LeftOf<'a> {
    call: &'a Expr,
    removed: Vec<&'a str>,
    values: Option<&'a Expr>,
}

/// The strings of a list written out.
fn written_keys(e: &Expr) -> Option<Vec<&str>> {
    match e {
        Expr::List(xs) => xs
            .iter()
            .filter(|x| **x != Expr::Null)
            .map(|x| match x {
                Expr::Str(s) => Some(s.as_str()),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

/// Whether `e` is written out whole, and so reads nothing.
fn constant(e: &Expr) -> bool {
    match e {
        Expr::Null | Expr::Bool(_) | Expr::Int(_) | Expr::Float(_) | Expr::Str(_) => true,
        Expr::List(xs) => xs.iter().all(constant),
        Expr::Map(es) => es.iter().all(|(_, x)| constant(x)),
        // a number with a sign
        Expr::Unary(UnaryOp::Negate | UnaryOp::Plus, x) => {
            matches!(**x, Expr::Int(_) | Expr::Float(_))
        }
        _ => false,
    }
}

/// Where the new value of a column comes from.
enum NewValue<'a> {
    /// Null: `REMOVE`, the literal null, and what `=` leaves out of its map.
    Null,
    /// A key of a map, read before the first write: the map, the path of keys from it, the
    /// held column of the JSON type, and the `n` of `vector(row.v, n, FLOAT32)` around the key.
    /// The last is the values of `apoc.map.clean()`: the key is written only where its value
    /// is left.
    Entry(
        &'a Expr,
        Vec<&'a str>,
        String,
        Option<i64>,
        Option<&'a Expr>,
    ),
    /// A value computed while the statement runs, from the tables as they are then.
    Computed(&'a Expr, bool),
}

/// What a value reads that may differ between held rows, or that a write may change.
#[derive(Default)]
struct Reads {
    /// Nodes and relationships, each with its table, the held column of its key, and the
    /// columns read; `None` for all of them.
    entities: Vec<(VarId, String, String, Option<BTreeSet<String>>)>,
    values: Vec<(VarId, String)>,
    /// The element variables of lists, which the value binds itself.
    elements: Vec<VarId>,
}

/// One column of an item, compiled.
struct Target<'a> {
    assigned: Assigned,
    value: NewValue<'a>,
}

/// One item of a `SET` or `REMOVE`, compiled.
struct Item<'a> {
    update: Update,
    columns: Vec<Target<'a>>,
    /// What each computed value reads, by the held column it is kept in.
    reads: Vec<(String, Reads)>,
    /// The values the reading part keeps.
    keeps: Vec<(Keep<'a>, String)>,
    /// Checks of those values, before the first write.
    values: Vec<Step>,
}

/// The table behind a node or a relationship variable that a write can address by one key.
struct Entity<'a> {
    table: String,
    key: String,
    /// The properties, each with its column and its type.
    properties: &'a [Property],
    /// The columns that hold the key or a relationship.
    fixed: Vec<(String, &'static str)>,
    /// The JSON column that holds the properties that the mapping does not list.
    open: Option<String>,
}

impl<'a> Writer<'a> {
    fn entity(&self, v: VarId, span: Span) -> Result<Entity<'a>, Error> {
        let m = self.m;
        match &self.typer.b.vars[v].kind {
            VarKind::Node { labels } => {
                let [label] = labels.as_slice() else {
                    return Err(self.refuse(
                        span,
                        "a write addresses a node of one table: match it with the labels of its table".to_owned(),
                    ));
                };
                let source = &m.nodes[*label];
                let [key] = source.key.as_slice() else {
                    return Err(self.refuse(
                        span,
                        format!("a write after a MATCH addresses a node by a key of one column, which {} does not have: write the row in SQL", source.table),
                    ));
                };
                self.facts(&source.table, &source.key, span)?;
                let mut fixed = vec![(key.clone(), "the key")];
                fixed.extend(
                    relationship_columns(m, source)
                        .into_iter()
                        .map(|(c, _)| (c, "a relationship")),
                );
                // a relationship may refer to another column than the key, and a change of it
                // would move or drop the relationship, with no foreign key to say so
                fixed.extend(
                    m.relationships
                        .iter()
                        .flat_map(|r| [&r.from, &r.to])
                        .filter(|e| e.table.eq_ignore_ascii_case(&source.table))
                        .flat_map(|e| &e.referenced)
                        .map(|c| (c.clone(), "what a relationship refers to")),
                );
                Ok(Entity {
                    table: source.table.clone(),
                    key: key.clone(),
                    properties: &source.properties,
                    fixed,
                    open: m.dynamic_of(*label).and_then(|d| d.properties.clone()),
                })
            }
            VarKind::Relationship { sources, .. } => {
                let [source] = sources.as_slice() else {
                    return Err(self.refuse(
                        span,
                        "a write addresses a relationship of one table: name its type, and the labels at its ends".to_owned(),
                    ));
                };
                let r = &m.relationships[*source];
                let RelationshipOrigin::Table { table, key } = &r.origin else {
                    return Err(self.refuse(
                        span,
                        format!("the relationship {} is a foreign key, which holds no property of its own: use an edge table", r.rel_type),
                    ));
                };
                let [one] = key.as_slice() else {
                    return Err(self.refuse(
                        span,
                        format!("a write addresses a relationship by a key of one column, which {table} does not have: write the row in SQL"),
                    ));
                };
                self.facts(table, key, span)?;
                let mut fixed = vec![(one.clone(), "the key")];
                for c in r.from.columns.iter().chain(&r.to.columns) {
                    fixed.push((c.clone(), "the ends of the relationship"));
                }
                Ok(Entity {
                    table: table.clone(),
                    key: one.clone(),
                    properties: &r.properties,
                    fixed,
                    open: m.dynamic.get(table).and_then(|d| d.properties.clone()),
                })
            }
            VarKind::Value(_) => Err(self.refuse(
                span,
                "SET and REMOVE change a node or a relationship that a MATCH binds".to_owned(),
            )),
        }
    }

    /// What `e` reads of variables, for the checks that no order of the rows changes the
    /// result.
    fn reads(&mut self, e: &Expr, out: &mut Reads, span: Span) -> Result<(), Error> {
        let (v, property) = match e {
            Expr::Var(v) => (*v, None),
            Expr::Prop(v, name) => (*v, Some(name.as_str())),
            Expr::MapProjection(v, _, entries) => {
                for (_, x) in entries {
                    self.reads(x, out, span)?;
                }
                (*v, None)
            }
            e => {
                if let Expr::Quant(_, x, ..) | Expr::Comprehension(x, ..) = e {
                    out.elements.push(*x);
                }
                for x in resolve::children(e) {
                    self.reads(x, out, span)?;
                }
                return Ok(());
            }
        };
        if out.elements.contains(&v) {
            return Ok(());
        }
        match &self.typer.b.vars[v].kind {
            VarKind::Value(t) => {
                if !holds(t) {
                    return Err(self.refuse(
                        span,
                        "a SET computes its values from simple values, lists of them, and the properties of nodes and relationships: pass this value as a parameter, or read it under one key of a map".to_owned(),
                    ));
                }
                if !out.values.iter().any(|(x, _)| *x == v) {
                    out.values.push((v, format!("v{v}")));
                }
            }
            _ => {
                let entity = self.entity(v, span)?;
                let facts = self.facts(&entity.table, std::slice::from_ref(&entity.key), span)?;
                let generated = |column: &str| {
                    facts
                        .columns
                        .iter()
                        .any(|f| f.generated && f.name.eq_ignore_ascii_case(column))
                };
                let columns = property
                    .map(|name| {
                        let mut columns = entity
                            .properties
                            .iter()
                            .filter(|p| p.name == name)
                            .map(|p| p.column.to_ascii_lowercase())
                            .collect::<BTreeSet<_>>();
                        // a key that the mapping does not list is read from the JSON column,
                        // which a write of any key changes
                        if columns.is_empty()
                            && let Some(open) = &entity.open
                        {
                            columns.insert(open.to_ascii_lowercase());
                        }
                        columns
                    })
                    // a generated column changes with the columns it is computed from
                    .filter(|columns| !columns.iter().any(|c| generated(c)));
                self.keys.insert(v);
                match out.entities.iter_mut().find(|(x, ..)| *x == v) {
                    Some((.., have)) => match (have.as_mut(), columns) {
                        (Some(have), Some(more)) => have.extend(more),
                        _ => *have = None,
                    },
                    None => out
                        .entities
                        .push((v, entity.table, held_key(v, 0), columns)),
                }
            }
        }
        Ok(())
    }

    /// One item of a `SET`, a `REMOVE`, or an `ON MATCH SET`: `s` is the number of its
    /// clause, `i` its number there. With `every`, its checks of the held values apply to every
    /// row, since the target is known only while the statement runs.
    fn item(&mut self, op: &'a SetOp, s: usize, i: usize, every: bool) -> Result<Item<'a>, Error> {
        let target = op.target;
        self.feature = match &op.change {
            Change::Property {
                value: Expr::Null, ..
            } => REMOVE_PROPERTY,
            Change::Property { .. } | Change::Map { replace: false, .. } => SET_PROPERTY,
            Change::Map { replace: true, .. } => SET_REPLACE,
        };
        let entity = self.entity(target, op.span)?;
        let table = entity.table.clone();
        if matches!(op.change, Change::Map { replace: true, .. }) && entity.open.is_some() {
            return Err(self.refuse(
                op.span,
                format!("SET n = {{...}} would leave the keys that {table} keeps in its JSON column as they are: write SET n += {{...}} to change keys, and REMOVE n.key to take one away"),
            ));
        }
        self.keys.insert(target);
        let key = (entity.key.clone(), held_key(target, 0));
        let facts = self.facts(&table, std::slice::from_ref(&entity.key), op.span)?;
        let mut item = Item {
            update: Update {
                feature: self.feature,
                table: table.clone(),
                key: key.clone(),
                compute: Vec::new(),
                checks: Vec::new(),
                before: Vec::new(),
                columns: Vec::new(),
                when: None,
                unnamed: "0".to_owned(),
                item: String::new(),
                patch: None,
                line: 0,
                column: 0,
            },
            columns: Vec::new(),
            reads: Vec::new(),
            keeps: Vec::new(),
            values: Vec::new(),
        };
        let (line, column) = op.span.line_column(self.text);
        item.update.line = line;
        item.update.column = column;
        item.update.item = self
            .text
            .get(op.span.start..op.span.end)
            .unwrap_or("SET")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let has_target = if every {
            "1".to_owned()
        } else {
            format!("h.{} IS NOT NULL", quote(&key.1))
        };
        // each written property with its value, and for a map's the held column that says the
        // map holds it
        // with what says that the item's map names the property
        let mut assigned: Vec<(Property, NewValue<'a>, Option<String>, String, bool)> = Vec::new();
        match &op.change {
            Change::Property { name, value } => {
                match entity.properties.iter().find(|p| p.name == *name) {
                    Some(p) => {
                        if let Some((_, what)) = entity
                            .fixed
                            .iter()
                            .find(|(c, _)| c.eq_ignore_ascii_case(&p.column))
                        {
                            return Err(self.refuse(
                                op.span,
                                format!("the column {} of {table} holds {what}, which SET does not change: delete the row and create it again", p.column),
                            ));
                        }
                        let value = self.value(value, p, format!("st{s}_{i}_0"));
                        assigned.push((p.clone(), value, None, "0".to_owned(), false));
                    }
                    // a property that the mapping does not list is a key of the JSON column
                    None if entity.open.is_some() => {
                        let column = entity.open.clone().unwrap_or_default();
                        if odd_key(name) {
                            return Err(self.refuse(
                                op.span,
                                format!("the property {name} has a quote, a backslash, or a control character in its name, which a JSON path does not find in every case: rename it"),
                            ));
                        }
                        let p = Property {
                            name: name.clone(),
                            column,
                            value_type: ValueType::Any,
                        };
                        let value = self.value(value, &p, format!("st{s}_{i}_0"));
                        assigned.push((p, value, None, "0".to_owned(), true));
                    }
                    // `REMOVE` of a property that no node of the table has does nothing
                    None if *value == Expr::Null => {}
                    None => return Err(self.no_property(&table, name, op.span)),
                }
            }
            Change::Map {
                replace,
                value: Expr::Map(entries),
            } => {
                for (n, (name, value)) in entries.iter().enumerate() {
                    if entries[..n].iter().any(|(k, _)| k == name) {
                        return Err(self.refuse(op.span, "write each property once".to_owned()));
                    }
                    let listed = entity.properties.iter().any(|p| p.name == *name);
                    // `+=` puts a key that the mapping does not list into the JSON column
                    let opens = !listed && !*replace && entity.open.is_some();
                    if opens && odd_key(name) {
                        return Err(self.refuse(
                            op.span,
                            format!("the property {name} has a quote, a backslash, or a control character in its name, which a JSON path does not find in every case: rename it"),
                        ));
                    }
                    if *value != Expr::Null && !listed && !opens {
                        return Err(self.no_property(&table, name, op.span));
                    }
                }
                let unnamed = entries
                    .iter()
                    .filter(|(k, _)| {
                        !entity.properties.iter().any(|p| p.name == *k)
                            && (*replace || entity.open.is_none())
                    })
                    .count();
                item.update.unnamed = unnamed.to_string();
                for p in entity.properties {
                    match entries.iter().find(|(k, _)| *k == p.name) {
                        Some((_, value)) => {
                            let json = format!("st{s}_{i}_{}", assigned.len());
                            let value = self.value(value, p, json);
                            assigned.push((p.clone(), value, None, "1".to_owned(), false));
                        }
                        None if *replace => {
                            assigned.push((p.clone(), NewValue::Null, None, "0".to_owned(), false));
                        }
                        None => {}
                    }
                }
                // the keys that the mapping does not list, of a table with a JSON column
                if let (false, Some(column)) = (*replace, entity.open.clone()) {
                    for (name, value) in entries {
                        if entity.properties.iter().any(|p| p.name == *name) {
                            continue;
                        }
                        let p = Property {
                            name: name.clone(),
                            column: column.clone(),
                            value_type: ValueType::Any,
                        };
                        let json = format!("st{s}_{i}_{}", assigned.len());
                        let value = self.value(value, &p, json);
                        assigned.push((p, value, None, "1".to_owned(), true));
                    }
                }
            }
            Change::Map { replace, value } => {
                // `SET n += apoc.map.clean(row, ..)`: the map is the function's first argument,
                // and the function says which of its keys are left, with their values as
                // they are
                let mut left: Option<LeftOf<'a>> = None;
                let value: &'a Expr = match value {
                    Expr::Call(Func::Apoc(f @ (Apoc::Clean | Apoc::RemoveKeys)), args) => {
                        if *replace || (*f == Apoc::RemoveKeys && args[2] == Expr::Bool(true)) {
                            return Err(self.refuse(
                                op.span,
                                "SET takes apoc.map.clean() and apoc.map.removeKeys() after +=, and without {recursive: true}: write SET n += it, or pass the map as a parameter as it is to be written".to_owned(),
                            ));
                        }
                        // the keys are known here, and the values are read before any write
                        let Some(removed) = written_keys(&args[1]) else {
                            return Err(self.refuse(
                                op.span,
                                "SET takes the keys that apoc.map.clean() and apoc.map.removeKeys() remove as a list of strings written out".to_owned(),
                            ));
                        };
                        let values = (*f == Apoc::Clean).then(|| &args[2]);
                        if values.is_some_and(|v| !matches!(v, Expr::Param(..)) && !constant(v)) {
                            return Err(self.refuse(
                                op.span,
                                "SET takes the values that apoc.map.clean() removes as a list written out or as a parameter".to_owned(),
                            ));
                        }
                        left = Some(LeftOf {
                            call: value,
                            removed,
                            values,
                        });
                        &args[0]
                    }
                    value => value,
                };
                // the map: a parameter's, an element of a parameter's list, or a key of one
                let (base, path): (&'a Expr, Vec<&'a str>) = if self.typer.map_of(value).is_some() {
                    (value, Vec::new())
                } else if let Some(entry) = self.typer.entry(value) {
                    (entry.base, vec![entry.key])
                } else {
                    return Err(self.refuse(
                        op.span,
                        "SET takes the properties from a map written out, from a parameter that is a map, from a row of UNWIND $rows AS row, or from one key of either".to_owned(),
                    ));
                };
                let Some((parameter, list)) = self.typer.map_of(base) else {
                    return Err(self.refuse(op.span, "pass the map as a parameter".to_owned()));
                };
                if let Some(p) = entity.properties.iter().find(|p| odd_key(&p.name)) {
                    return Err(self.refuse(
                        op.span,
                        format!("the property {:?} of {table} has a quote, a backslash, or a control character, which a map's key is not read by: set the properties one by one", p.name),
                    ));
                }
                // a map of `apoc.merge.relationship` names keys of the JSON column by itself
                let runtime = match (&self.call_keys, &entity.open) {
                    (Some(_), Some(column)) => Some(column.clone()),
                    _ => None,
                };
                if runtime.is_some() && path.is_empty() {
                    return Err(self.refuse(
                        op.span,
                        format!("{table} has a JSON column, which takes the keys of a map under one key only, as row.properties: nest the map under a key"),
                    ));
                }
                let read: Vec<String> = match path.first() {
                    Some(key) => vec![(*key).to_owned()],
                    None => entity.properties.iter().map(|p| p.name.clone()).collect(),
                };
                if read.iter().any(|k| odd_key(k)) {
                    return Err(self.refuse(
                        op.span,
                        "the map is read under a key with a quote, a backslash, or a control character: rename the key".to_owned(),
                    ));
                }
                let read = read
                    .into_iter()
                    .map(|k| {
                        // a map under one key (`row.properties`) is read as anything else
                        let written_to = entity
                            .properties
                            .iter()
                            .find(|p| path.is_empty() && p.name == k)
                            .map_or(OTHER_KEY, |p| key_use(p.value_type));
                        (k, written_to)
                    })
                    // a key that removeKeys() removes is not read, so it may hold anything
                    .filter(|(k, _): &(String, _)| {
                        !path.is_empty()
                            || !left
                                .as_ref()
                                .is_some_and(|l| l.removed.contains(&k.as_str()))
                    })
                    .collect();
                self.map_parameter(parameter, list, read);
                let map = format!("m{s}_{i}");
                let kind = format!("mt{s}_{i}");
                item.keeps.push(match path.as_slice() {
                    [] => (Keep::Written(value, true), map.clone()),
                    path => (Keep::Entry(base, path.to_vec()), map.clone()),
                });
                // what is no map: Neo4j raises on some of these, and removes nothing on none
                // the column with the keys that are written
                let written = match &left {
                    Some(l) => {
                        let column = format!("f{s}_{i}");
                        item.keeps.push((Keep::Left(l.call, value), column.clone()));
                        column
                    }
                    None => map.clone(),
                };
                let no_map = if path.is_empty() && left.is_some() {
                    // a null parameter is held as the JSON text `null`, and the call that
                    // fails on it is not made (`Keep::Left`)
                    format!("coalesce(h.{}, 'null') = 'null'", quote(&map))
                } else if path.is_empty() {
                    format!("h.{} IS NULL", quote(&map))
                } else {
                    item.keeps
                        .push((Keep::EntryType(base, path.clone()), kind.clone()));
                    format!("coalesce(h.{}, '') <> 'object'", quote(&kind))
                };
                let fix = "SET takes its properties from a map on every row: pass a map, as {} where there is nothing to set";
                if every {
                    // a MERGE's ON MATCH SET: a row that the MERGE creates takes no map
                    item.update.before.push(RowCheck {
                        sql: format!(
                            "SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND {no_map}"
                        ),
                        code: format!("{REFUSAL_PREFIX}{}", self.feature),
                        message: fix.to_owned(),
                    });
                } else {
                    item.values.push(check_step(refusal(
                        self.feature,
                        fix,
                        &format!("FROM {HELD_SQL} AS h WHERE {has_target} AND {no_map}"),
                    )));
                }
                let mut names: Vec<String> =
                    entity.properties.iter().map(|p| text(&p.name)).collect();
                // a key that removeKeys() removes may stay in no column
                if let Some(l) = &left {
                    names.extend(l.removed.iter().map(|k| text(k)));
                }
                if let Some(keys) = self.call_keys.as_ref().filter(|k| !k.is_empty()) {
                    let keys: Vec<String> = keys.iter().map(|k| text(k)).collect();
                    item.values.push(check_step(refusal(
                        self.feature,
                        "a map of apoc.merge.relationship holds a key that identProps names too: leave it out of one of them",
                        &format!(
                            "FROM {HELD_SQL} AS h, json_each(h.{}) AS e WHERE {has_target} AND e.key IN ({})",
                            quote(&written),
                            keys.join(", ")
                        ),
                    )));
                }
                if let Some(column) = &runtime {
                    let held = format!("j{s}_{i}");
                    let from = format!(
                        "FROM {HELD_SQL} AS h, json_each(h.{}) AS e WHERE {has_target} AND e.key NOT IN ({})",
                        quote(&written),
                        names.join(", ")
                    );
                    item.values.push(check_step(refusal(
                        self.feature,
                        "a key of a map has a quote, a backslash, or a control character, which a JSON path does not find in every case: rename it",
                        &format!("{from} AND (instr(e.key, '\"') > 0 OR instr(e.key, '\\') > 0 OR e.key GLOB '*[' || char(1) || '-' || char(31) || ']*')"),
                    )));
                    item.values.push(check_step(format!(
                        "SELECT 'Neo.ClientError.Statement.TypeError', {} {from} AND (e.type = 'object' OR (e.type = 'array' AND \
                         (EXISTS (SELECT 1 FROM json_each(e.value) AS x WHERE x.type IN ('object', 'array', 'null')) \
                         OR (SELECT count(DISTINCT CASE x.type WHEN 'integer' THEN 'number' WHEN 'real' THEN 'number' WHEN 'false' THEN 'true' ELSE x.type END) FROM json_each(e.value) AS x) > 1))) LIMIT 1",
                        text("a property value is a simple value or a list of values of one type, not a map")
                    )));
                    item.values.push(Step::Execute {
                        sql: format!(
                            "UPDATE {HELD_SQL} AS h SET {} = (SELECT json_group_object(e.key, CASE e.type WHEN 'true' THEN json('true') WHEN 'false' THEN json('false') WHEN 'array' THEN json(e.value) ELSE e.value END) \
                             FROM json_each(h.{}) AS e WHERE e.key NOT IN ({}) HAVING count(*) > 0)",
                            quote(&held),
                            quote(&written),
                            names.join(", ")
                        ),
                        binds: Vec::new(),
                    });
                    item.update.patch = Some(Patch {
                        column: column.clone(),
                        held,
                    });
                } else {
                    item.values.push(check_step(refusal(
                    self.feature,
                    &format!("a map holds a key that the table {table} has no property for: add the column, as in ALTER TABLE {} ADD COLUMN (and to the mapping when you declare one), or leave the key out{}", quote(&table), if entity.open.is_some() { "; the JSON column takes a key from a map written out in the statement (SET n += {key: $value}) or from SET n.key = $value" } else { "" }),
                    &format!(
                        "FROM {HELD_SQL} AS h, json_each(h.{}) AS e WHERE {has_target} AND e.type <> 'null' AND e.key NOT IN ({})",
                        quote(&written),
                        names.join(", ")
                    ),
                )));
                }
                item.update.unnamed = format!(
                    "(SELECT count(*) FROM json_each(h.{}) AS e WHERE e.key NOT IN ({}))",
                    quote(&written),
                    names.join(", ")
                );
                for (c, p) in entity.properties.iter().enumerate() {
                    let json = format!("st{s}_{i}_{c}");
                    if self.call_keys.as_ref().is_some_and(|k| k.contains(&p.name)) {
                        continue;
                    }
                    if left
                        .as_ref()
                        .is_some_and(|l| l.removed.contains(&p.name.as_str()))
                    {
                        continue;
                    }
                    let mut keys = path.clone();
                    keys.push(&p.name);
                    let present = (!*replace).then(|| json.clone());
                    let named = format!("h.{} IS NOT NULL", quote(&json));
                    assigned.push((
                        p.clone(),
                        NewValue::Entry(
                            base,
                            keys,
                            json,
                            None,
                            left.as_ref().and_then(|l| l.values),
                        ),
                        present,
                        named,
                        false,
                    ));
                }
            }
        }
        for (c, (mut p, value, present, named, opened)) in assigned.into_iter().enumerate() {
            let dimensions = match value {
                NewValue::Entry(_, _, _, n, _) => n,
                _ => None,
            };
            if dimensions.is_some() {
                p.value_type = ValueType::Vector;
            }
            let p = &p;
            if let Some(n) = dimensions {
                self.constructed.insert(format!("s{s}_{i}_{c}"), n);
            }
            let Some(facts_column) = facts
                .columns
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(&p.column))
            else {
                return Err(self.refuse(
                    op.span,
                    format!(
                        "the table {table} has no column {}: add it, or correct the mapping",
                        p.column
                    ),
                ));
            };
            if !opened
                && entity
                    .properties
                    .iter()
                    .any(|o| o.name != p.name && o.column.eq_ignore_ascii_case(&p.column))
            {
                return Err(self.refuse(
                    op.span,
                    format!("the column {} of {table} backs more than one property: update the row in SQL", facts_column.name),
                ));
            }
            let held = format!("s{s}_{i}_{c}");
            let fixed = facts_column.generated
                || entity
                    .fixed
                    .iter()
                    .any(|(f, _)| f.eq_ignore_ascii_case(&p.column));
            if facts_column.generated && matches!(op.change, Change::Property { .. }) {
                return Err(self.refuse(
                    op.span,
                    format!("the column {} of {table} is generated: SET the columns it is computed from", facts_column.name),
                ));
            }
            let assigned = Assigned {
                column: facts_column.name.clone(),
                held: held.clone(),
                present,
                fixed,
                named,
                open: None,
            };
            let mut assigned = assigned;
            if p.value_type == ValueType::Vector && !opened {
                if let Some(fix) = self.m.broken_vector_index(&table, &p.column) {
                    // a map may leave the key out: refuse only when a row takes the vector. An
                    // explicit `SET n.p = ...` assigns it on every row, even from a map's entry.
                    if every {
                        // a MERGE's ON MATCH SET runs only when the row exists: check it once
                        // the row is matched and before any item writes, never when the
                        // branch does not run
                        let assigns = if matches!(value, NewValue::Entry(..))
                            && !matches!(op.change, Change::Property { .. })
                        {
                            &assigned.named
                        } else {
                            "1"
                        };
                        item.update.before.push(RowCheck {
                            sql: format!(
                                "SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND {assigns}"
                            ),
                            code: format!("{REFUSAL_PREFIX}{}", self.feature),
                            message: fix.to_owned(),
                        });
                    } else if matches!(value, NewValue::Entry(..)) {
                        let assigns = if matches!(op.change, Change::Property { .. }) {
                            "1"
                        } else {
                            &assigned.named
                        };
                        item.values.push(check_step(refusal(
                            self.feature,
                            fix,
                            &format!("FROM {HELD_SQL} AS h WHERE {has_target} AND {assigns}"),
                        )));
                    } else {
                        return Err(self.refuse(op.span, fix.to_owned()));
                    }
                }
                self.packs.insert(
                    held.clone(),
                    (
                        self.m.packed(&table, &p.column).unwrap_or_default(),
                        (!every).then_some(target),
                    ),
                );
            }
            // a null in a column that takes none would fail where Neo4j removes the property
            let required = facts_column.not_null && !fixed && !opened;
            let not_null = format!(
                "the column {} of {table} is NOT NULL, so the property cannot be removed: give it a value",
                assigned.column
            );
            if required && matches!(value, NewValue::Null) {
                return Err(self.refuse(op.span, not_null));
            }
            let applies = format!("{has_target} AND {}", assigned.present("h"));
            let row = format!(
                "FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND {}",
                assigned.present("h")
            );
            let path = format!("$.\"{}\"", p.name);
            if opened {
                // the JSON column must hold an object, for a key to be set in it: checked
                // just before the update, when a MERGE has bound its target
                let (t, c, k) = (quote(&table), quote(&p.column), quote(&key.0));
                item.update.checks.push(RowCheck {
                    sql: format!(
                        "SELECT 1 FROM {HELD_SQL} AS h JOIN main.{t} AS w ON w.{k} IS h.{} WHERE h.rowid = ?1 AND {} AND w.{c} IS NOT NULL AND (NOT json_valid(w.{c}) OR json_type(w.{c}) <> 'object')",
                        quote(&key.1),
                        assigned.present("h")
                    ),
                    code: format!("{REFUSAL_PREFIX}{}", self.feature),
                    message: format!("the JSON column {} of {table} holds text that is not a JSON object in a row that the statement writes: correct it first, as in UPDATE {t} SET {c} = '{{}}' WHERE {c} IS NOT NULL AND (NOT json_valid({c}) OR json_type({c}) <> 'object')", p.column),
                });
                assigned.open = Some(OpenSet {
                    path: path.clone(),
                    value: "NULL".to_owned(),
                    read: format!("h.{}", quote(&held)),
                });
            }
            match &value {
                NewValue::Null => {}
                NewValue::Entry(base, keys, json, constructed, cleaned) => {
                    // both null where the item's map has no such key, or clean() removes it
                    for (keep, column) in [
                        (Keep::Entry(base, keys.clone()), held.clone()),
                        (Keep::EntryType(base, keys.clone()), json.clone()),
                    ] {
                        let keep = match cleaned {
                            Some(values) => {
                                Keep::Cleaned(Box::new(keep), base, keys.clone(), values)
                            }
                            None => keep,
                        };
                        item.keeps.push((keep, column));
                    }
                    let name = keys.last().copied().unwrap_or_default();
                    let entry = if opened {
                        let (v, r, rules) = open_entry(&held, json, &p.name);
                        assigned.open = Some(OpenSet {
                            path: path.clone(),
                            value: v,
                            read: r,
                        });
                        Ok(rules)
                    } else if p.value_type == ValueType::Bytes && keys.len() > 1 {
                        // bytes are told apart by the parameter's check, which looks under one key
                        Err(format!(
                            "the property {} is bytes, which a key of a key of a map does not keep: pass them as a parameter of their own",
                            p.name
                        ))
                    } else {
                        if p.value_type == ValueType::Bytes {
                            self.bytes.insert(held.clone());
                        }
                        let constructed = constructed.is_some();
                        entry_rules(p.value_type, &held, json, &p.name, name, constructed)
                    };
                    let rules = match self.name_declared(&table, p, entry) {
                        Ok(rules) => rules,
                        // a map may leave the key out, or hold null
                        Err(fix) if matches!(op.change, Change::Map { .. }) => {
                            vec![Rule::Refuse(format!("h.{} <> 'null'", quote(json)), fix)]
                        }
                        Err(fix) => return Err(self.refuse(op.span, fix)),
                    };
                    for r in rules {
                        let (bad, code, message) = self.rule_parts(r, &p.name);
                        let Some(bad) = bad else { continue };
                        item.values.push(check_step(format!(
                            "SELECT {}, {} FROM {HELD_SQL} AS h WHERE {applies} AND ({bad}) LIMIT 1",
                            text(&code),
                            text(&message)
                        )));
                    }
                }
                NewValue::Computed(e, _) => {
                    let Some(certain) = self.typer.certain(e) else {
                        return Err(self.refuse(
                            op.span,
                            format!("the statement does not fix one type for the value of {} on every row, so a boolean, a list, or a date could be written as another type: pass the value as a parameter of its own, read it from a mapped property, or read it under one key of a parameter's map, as row.id after UNWIND $rows AS row", p.name),
                        ));
                    };
                    let mut reads = Reads::default();
                    self.reads(e, &mut reads, op.span)?;
                    item.reads.push((held.clone(), reads));
                    let rules = if opened {
                        let (v, r, rules) = open_certain(&certain, &held, &p.name)
                            .map_err(|fix| self.refuse(op.span, fix))?;
                        assigned.open = Some(OpenSet {
                            path: path.clone(),
                            value: v,
                            read: r,
                        });
                        rules
                    } else {
                        let rule = self
                            .typer
                            .rule(p.value_type, e, &certain, &held, &p.name)
                            .map(|r| vec![r]);
                        self.name_declared(&table, p, rule)
                            .map_err(|fix| self.refuse(op.span, fix))?
                    };
                    for r in rules {
                        let (bad, code, message) = self.rule_parts(r, &p.name);
                        if let Some(bad) = bad {
                            item.update.checks.push(RowCheck {
                                sql: format!("SELECT 1 {row} AND ({bad})"),
                                code,
                                message,
                            });
                        }
                    }
                }
            }
            if required {
                let null = format!("h.{} IS NULL", quote(&held));
                match &value {
                    NewValue::Entry(..) => item.values.push(check_step(refusal(
                        self.feature,
                        &not_null,
                        &format!("FROM {HELD_SQL} AS h WHERE {applies} AND {null}"),
                    ))),
                    _ => item.update.checks.push(RowCheck {
                        sql: format!("SELECT 1 {row} AND {null}"),
                        code: format!("{REFUSAL_PREFIX}{}", self.feature),
                        message: not_null,
                    }),
                }
            }
            if fixed {
                item.update.checks.push(RowCheck {
                    sql: format!(
                        "SELECT 1 FROM {HELD_SQL} AS h JOIN main.{} AS w ON {} WHERE h.rowid = ?1 AND {} AND NOT {}",
                        quote(&table),
                        same_key("w", std::slice::from_ref(&key)),
                        assigned.present("h"),
                        assigned.holds()
                    ),
                    code: format!("{REFUSAL_PREFIX}{}", self.feature),
                    message: format!("the column {} of {table} holds the key, a relationship, or a generated value, which SET does not change: give the value it holds, or delete the row and create it again", assigned.column),
                });
            } else if !opened && self.m.may_be_referenced(&table, &assigned.column) {
                // no `ON UPDATE` action runs, and no reference is left dangling
                let (t, c) = (text(&table), text(&assigned.column));
                item.values.push(check_step(refusal(
                    self.feature,
                    &format!("a foreign key references the column {} of {table}, which SET does not change: delete the row and create it again", assigned.column),
                    &format!(
                        "FROM {HELD_SQL} AS h WHERE {applies} AND EXISTS (SELECT 1 FROM pragma_table_list AS t, pragma_foreign_key_list(t.name, t.schema) AS f \
                         WHERE t.schema = 'main' AND f.\"table\" = {t} COLLATE NOCASE AND (f.\"to\" = {c} COLLATE NOCASE \
                         OR (f.\"to\" IS NULL AND EXISTS (SELECT 1 FROM pragma_table_xinfo({t}, 'main') AS x WHERE x.pk > 0 AND x.name = {c} COLLATE NOCASE))))"
                    ),
                )));
            }
            item.update.columns.push(assigned.clone());
            item.columns.push(Target { assigned, value });
        }
        Ok(item)
    }

    /// The value of a property written by name: a key of a map, or a value to compute.
    /// `json` is the held column for the JSON type, where the value is a key of a map.
    fn value(&mut self, value: &'a Expr, p: &Property, json: String) -> NewValue<'a> {
        if *value == Expr::Null {
            return NewValue::Null;
        }
        // `vector(row.v, n, FLOAT32)` of a key of a map is held and packed as a vector of n
        let (value, dimensions) = match value {
            Expr::Call(Func::Vector, args)
                if matches!(p.value_type, ValueType::Vector | ValueType::Bytes)
                    && self.typer.entry(&args[0]).is_some_and(|e| !odd_key(e.key)) =>
            {
                match args[1] {
                    Expr::Int(n) => (&args[0], Some(n)),
                    _ => (value, None),
                }
            }
            _ => (value, None),
        };
        match self.typer.entry(value) {
            Some(entry) if !odd_key(entry.key) => {
                let written_to = dimensions.map_or(key_use(p.value_type), |_| VECTOR_KEY);
                self.map_parameter(
                    entry.parameter,
                    entry.list,
                    vec![(entry.key.to_owned(), written_to)],
                );
                NewValue::Entry(entry.base, vec![entry.key], json, dimensions, None)
            }
            _ => {
                let list = matches!(
                    self.typer.certain(value),
                    Some(Certain::Is(Type::List(_) | Type::Json))
                ) || p.value_type == ValueType::Json;
                NewValue::Computed(value, list)
            }
        }
    }

    /// `vector(row.v, n, FLOAT32)` as a written value: its key may hold a float32 array, as a key
    /// that is written to a vector property as it is.
    fn vector_of_entry(&mut self, value: &'a Expr) {
        if let Expr::Call(Func::Vector, args) = value
            && let Some(entry) = self.typer.entry(&args[0])
            && !odd_key(entry.key)
        {
            self.map_parameter(
                entry.parameter,
                entry.list,
                vec![(entry.key.to_owned(), VECTOR_KEY)],
            );
        }
    }

    fn map_parameter(&mut self, parameter: &str, list: bool, keys: Vec<(String, u8)>) {
        let feature = self.feature;
        let read = &mut self
            .entries
            .entry(parameter.to_owned())
            .or_insert((list, BTreeMap::new(), feature))
            .1;
        for (key, written_to) in keys {
            *read.entry(key).or_default() |= written_to;
        }
    }

    fn no_property(&self, table: &str, name: &str, span: Span) -> Error {
        self.refuse(span, crate::resolve::no_column(self.m, table, name))
    }

    /// The condition on which a rule stops the statement, with the code and message of that.
    fn rule_parts(&self, rule: Rule, name: &str) -> (Option<String>, String, String) {
        match rule {
            Rule::None => (None, String::new(), String::new()),
            Rule::Refuse(bad, fix) => (Some(bad), format!("{REFUSAL_PREFIX}{}", self.feature), fix),
            Rule::MapValue(bad) => (
                Some(bad),
                "Neo.ClientError.Statement.TypeError".to_owned(),
                format!(
                    "property {name}: a property value is a simple value or a list of them, not a map"
                ),
            ),
        }
    }
}

/// Every relationship that the statement writes, where a `CREATE` or a `MERGE` does.
fn all_links<'p, 'a>(parts: &'p [Part<'a>]) -> impl Iterator<Item = &'p linking::Linked<'a>> {
    parts.iter().flat_map(Part::relationships).chain(
        parts
            .iter()
            .filter_map(Part::merge)
            .filter_map(|m| m.linked.as_ref()),
    )
}

/// Whether a value of `properties` reads a node or a relationship.
fn reads_entity<'e>(bound: &Bound, values: impl IntoIterator<Item = &'e Expr>) -> bool {
    values.into_iter().any(|value| {
        bound
            .vars
            .iter()
            .enumerate()
            .any(|(v, var)| !matches!(var.kind, VarKind::Value(_)) && resolve::mentions(value, v))
    })
}

/// A key that a JSON path does not find in every case.
fn odd_key(key: &str) -> bool {
    key.contains(|c: char| c == '"' || c == '\\' || c.is_control())
}

/// A value of a held column as text that no two different values share.
fn exact(column: &str) -> String {
    let c = quote(column);
    format!(
        "CASE typeof({c}) WHEN 'text' THEN 'T' || hex({c}) WHEN 'blob' THEN 'B' || hex({c}) ELSE quote({c}) END"
    )
}

/// The checks that the order of the held rows, which neither Cypher nor SQL fixes, does not
/// change what one `SET` clause leaves: no row reads a column of a node or relationship that
/// another row writes, and two rows that write one column of one write it from the same inputs.
fn order_checks(clause: &[Item<'_>]) -> Vec<Step> {
    // by table: the writes, each as one `SELECT` of the key and the row
    let mut writes: BTreeMap<String, Vec<(usize, &Item<'_>, &Target<'_>)>> = BTreeMap::new();
    for (i, item) in clause.iter().enumerate() {
        for c in &item.columns {
            writes
                .entry(item.update.table.to_ascii_lowercase())
                .or_default()
                .push((i, item, c));
        }
    }
    let mut out = Vec::new();
    let rows_of = |item: &Item<'_>, c: &Target<'_>| {
        let k = quote(&item.update.key.1);
        format!(
            "FROM {HELD_SQL} AS h WHERE {k} IS NOT NULL AND {}",
            c.assigned.present("h")
        )
    };
    for (table, written) in &writes {
        // reads of a column that this clause writes
        let mut reads = Vec::new();
        for reader in clause {
            for (_, r) in &reader.reads {
                for (_, read_table, key, columns) in &r.entities {
                    if !read_table.eq_ignore_ascii_case(table) {
                        continue;
                    }
                    let touched = written.iter().any(|(_, _, c)| {
                        columns
                            .as_ref()
                            .is_none_or(|x| x.contains(&c.assigned.column.to_ascii_lowercase()))
                    });
                    if touched {
                        reads.push(format!(
                            "SELECT {} AS k, rowid AS r, 0 AS w FROM {HELD_SQL} WHERE {} IS NOT NULL AND {} IS NOT NULL",
                            quote(key),
                            quote(key),
                            quote(&reader.update.key.1)
                        ));
                    }
                }
            }
        }
        if !reads.is_empty() {
            let mut all: Vec<String> = written
                .iter()
                .map(|(_, item, c)| {
                    format!(
                        "SELECT {} AS k, rowid AS r, 1 AS w {}",
                        quote(&item.update.key.1),
                        rows_of(item, c)
                    )
                })
                .collect();
            all.extend(reads);
            all.dedup();
            out.push(check_step(refusal(
                written[0].1.update.feature,
                &format!("one row of the statement reads a property of {table} that another row writes, and Cypher fixes no order of the rows: write each node or relationship from one row, or send a statement for each step"),
                &format!(
                    "FROM ({}) GROUP BY k HAVING max(w) = 1 AND min(w) = 0 AND count(DISTINCT r) > 1",
                    all.join(" UNION ALL ")
                ),
            )));
        }
        // two rows that write one column of one node or relationship
        // (a key of a JSON column is a column of its own here: two keys do not conflict)
        let mut columns: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
        for (i, item, c) in written {
            let mut inputs = vec![i.to_string()];
            match &c.value {
                NewValue::Null => {}
                NewValue::Entry(_, _, json, ..) => {
                    inputs.push(exact(&c.assigned.held));
                    inputs.push(exact(json));
                }
                NewValue::Computed(..) => {
                    for (_, r) in item.reads.iter().filter(|(h, _)| *h == c.assigned.held) {
                        inputs.extend(r.entities.iter().map(|(_, _, key, _)| exact(key)));
                        inputs.extend(r.values.iter().map(|(_, held)| exact(held)));
                    }
                }
            }
            columns
                .entry((
                    c.assigned.column.to_ascii_lowercase(),
                    c.assigned
                        .open
                        .as_ref()
                        .map_or_else(String::new, |o| o.path.clone()),
                ))
                .or_default()
                .push(format!(
                    "SELECT {} AS k, rowid AS r, {} AS s {}",
                    quote(&item.update.key.1),
                    inputs.join(" || ',' || "),
                    rows_of(item, c)
                ));
        }
        for ((column, _), selects) in columns {
            out.push(check_step(refusal(
                written[0].1.update.feature,
                &format!("two rows of the statement write the column {column} of one row of {table} from different values, and Cypher fixes no order of the rows: keep one row for each node or relationship, as with WITH and an aggregation"),
                &format!(
                    "FROM ({}) GROUP BY k HAVING count(DISTINCT r) > 1 AND count(DISTINCT s) > 1",
                    selects.join(" UNION ALL ")
                ),
            )));
        }
    }
    out
}

/// The read-back of every column that a `SET` or an `ON MATCH SET` wrote, after all writes of
/// the statement, against the last item that wrote it. Each clause says whether it is a
/// `MERGE`, whose rows may change one node one after another: there a later row's write is the
/// later one. The rows of a `SET` that write one node write the same.
fn final_read_back(clauses: &[(&[Item<'_>], bool)]) -> Vec<Step> {
    let mut out = Vec::new();
    let all: Vec<(usize, usize, &Item<'_>, bool)> = clauses
        .iter()
        .enumerate()
        .flat_map(|(s, (items, merge))| {
            items
                .iter()
                .enumerate()
                .map(move |(i, item)| (s, i, item, *merge))
        })
        .collect();
    for &(s, i, item, merge) in &all {
        for c in item.update.columns.iter().filter(|c| !c.fixed) {
            let mut conditions = vec![
                format!("h.{} IS NOT NULL", quote(&item.update.key.1)),
                c.present("h"),
            ];
            if let Some(when) = &item.update.when {
                conditions.push(format!("h.{} IS NOT NULL", quote(when)));
            }
            for &(later_s, later_i, later, _) in &all {
                // the rows whose write by `later` comes after this one
                let rows = if later_s > s {
                    ""
                } else if later_s < s {
                    continue;
                } else if merge && later_i > i {
                    "g.rowid >= h.rowid AND "
                } else if merge {
                    "g.rowid > h.rowid AND "
                } else if later_i > i {
                    "g.rowid = h.rowid AND "
                } else {
                    continue;
                };
                if !later.update.table.eq_ignore_ascii_case(&item.update.table) {
                    continue;
                }
                for other in &later.update.columns {
                    if !other.column.eq_ignore_ascii_case(&c.column) {
                        continue;
                    }
                    let applies =
                        later.update.when.as_ref().map_or_else(String::new, |w| {
                            format!(" AND g.{} IS NOT NULL", quote(w))
                        });
                    conditions.push(format!(
                        "NOT EXISTS (SELECT 1 FROM {HELD_SQL} AS g WHERE {rows}g.{} = h.{} AND {}{applies})",
                        quote(&later.update.key.1),
                        quote(&item.update.key.1),
                        other.present("g")
                    ));
                }
            }
            conditions.push(format!(
                "(SELECT count(*) FROM main.{} AS w WHERE {} AND {}) <> 1",
                quote(&item.update.table),
                same_key("w", std::slice::from_ref(&item.update.key)),
                c.holds()
            ));
            out.push(check_step(refusal(
                item.update.feature,
                &format!("a row of {} does not hold what the statement wrote: a trigger, or another part of the schema, changed or removed it; check the table's triggers", item.update.table),
                &format!("FROM {HELD_SQL} AS h WHERE {}", conditions.join(" AND ")),
            )));
        }
    }
    out
}

/// A writing clause, compiled.
enum Part<'a> {
    Create {
        nodes: Vec<(&'a NewNode, Compiled)>,
        /// The relationships written after the nodes.
        links: Vec<Link>,
        /// Every relationship of the clause, those of the nodes' inserts too.
        relationships: Vec<linking::Linked<'a>>,
    },
    Set(Vec<Item<'a>>),
    Merge(Box<merging::Merging<'a>>),
}

impl<'a> Part<'a> {
    fn nodes(&self) -> &[(&'a NewNode, Compiled)] {
        match self {
            Part::Create { nodes, .. } => nodes,
            Part::Set(_) | Part::Merge(_) => &[],
        }
    }

    fn relationships(&self) -> &[linking::Linked<'a>] {
        match self {
            Part::Create { relationships, .. } => relationships,
            Part::Set(_) | Part::Merge(_) => &[],
        }
    }

    fn links(&self) -> &[Link] {
        match self {
            Part::Create { links, .. } => links,
            Part::Set(_) | Part::Merge(_) => &[],
        }
    }

    /// The items that change nodes and relationships.
    fn items(&self) -> &[Item<'a>] {
        match self {
            Part::Set(items) => items,
            Part::Merge(merge) => &merge.items,
            Part::Create { .. } => &[],
        }
    }

    fn items_mut(&mut self) -> &mut [Item<'a>] {
        match self {
            Part::Set(items) => items,
            Part::Merge(merge) => &mut merge.items,
            Part::Create { .. } => &mut [],
        }
    }

    fn merge(&self) -> Option<&merging::Merging<'a>> {
        match self {
            Part::Merge(merge) => Some(merge),
            _ => None,
        }
    }
}

/// The program of a write: the bound statement has one writing clause or more after its reading
/// clauses, then at most a `RETURN`, or it goes on after a `WITH` ([`chain`]).
/// One call of `apoc.merge.relationship` whose type is a value, as its clauses are compiled.
struct TypedCall<'a> {
    /// Where its first write is among the parts.
    at: usize,
    var: VarId,
    only: &'a resolve::Only,
    guard: &'a resolve::Guard,
    written: usize,
    /// The types that its writes refuse, each with why.
    dropped: Vec<(String, String)>,
    failed: Option<Error>,
}

pub(crate) fn compile(
    text_: &str,
    bound: &Bound,
    mapping: &Mapping,
    dialect: Dialect,
) -> Result<Program, Error> {
    match chain::compile(text_, bound, mapping, dialect)? {
        Some(program) => Ok(program),
        None => compile_part(text_, bound, bound, mapping, dialect, None),
    }
}

/// The program of one write, or of one part of a statement that goes on after it writes: `full`
/// is the whole statement, `bound` the clauses of this part, and `link` where the part stands.
/// A part that is not the last one ends with the `WITH` whose rows the next part starts from.
fn compile_part(
    text_: &str,
    full: &Bound,
    bound: &Bound,
    mapping: &Mapping,
    dialect: Dialect,
    link: Option<&chain::Link>,
) -> Result<Program, Error> {
    let seed = link.and_then(|l| l.seed.as_deref());
    // the `WITH` that ends a part is not the `RETURN` of the statement
    let carrying = matches!(bound.clauses.last(), Some(Clause::Project(p)) if !p.last);
    let first = bound
        .clauses
        .iter()
        .position(|c| {
            matches!(
                c,
                Clause::Create { .. }
                    | Clause::Merge { .. }
                    | Clause::MergeRelationship { .. }
                    | Clause::Set(_)
                    | Clause::Delete { .. }
            )
        })
        // a last part that writes nothing: it reads, and returns
        .unwrap_or_else(|| {
            bound
                .clauses
                .len()
                .saturating_sub(usize::from(link.is_some()))
        });
    let (reading, rest) = bound.clauses.split_at(first);
    let mut writes: Vec<&Clause> = Vec::new();
    let mut returning = None;
    for (i, c) in rest.iter().enumerate() {
        match c {
            Clause::Create { .. }
            | Clause::Merge { .. }
            | Clause::MergeRelationship { .. }
            | Clause::Set(_)
            | Clause::Delete { .. }
                if returning.is_none() =>
            {
                writes.push(c)
            }
            Clause::Project(p) if (p.last || i + 1 == rest.len()) && returning.is_none() => {
                returning = Some(p);
            }
            _ => {
                return Err(syntax::refuse(
                    text_,
                    "write.multipart",
                    Span::default(),
                    Some("end the statement after its writes and an optional RETURN: split it into statements in one transaction block"),
                )
                .into());
            }
        }
    }
    let mut w = Writer {
        text: text_,
        m: mapping,
        typer: Typer::new(full, mapping),
        notices: Vec::new(),
        entries: BTreeMap::new(),
        feature: CREATE_NODE,
        keys: BTreeSet::new(),
        packs: BTreeMap::new(),
        constructed: BTreeMap::new(),
        bytes: BTreeSet::new(),
        call_keys: None,
    };
    let mut parts: Vec<Part<'_>> = Vec::new();
    // whether an earlier clause changes properties, so a value read before the first write
    // may be stale
    let mut set_before = false;
    // the `DELETE` clauses, which end the writes, and the variables they remove
    let mut deletes: Vec<removal::Clause<'_>> = Vec::new();
    let deleted: BTreeSet<VarId> = writes
        .iter()
        .filter_map(|c| match c {
            Clause::Delete { targets, .. } => Some(targets),
            _ => None,
        })
        .flatten()
        .map(|t| t.var)
        .collect();
    let creating: Vec<(&[NewNode], &[NewRel])> = writes
        .iter()
        .filter_map(|c| match c {
            Clause::Create {
                nodes,
                relationships,
            } => Some((nodes.as_slice(), relationships.as_slice())),
            _ => None,
        })
        .collect();
    let new_nodes: BTreeSet<VarId> = creating
        .iter()
        .flat_map(|(nodes, _)| nodes.iter().map(|n| n.var))
        .collect();
    let merged: BTreeSet<VarId> = writes
        .iter()
        .filter_map(|c| match c {
            Clause::Merge { node, .. } => Some(node.var),
            Clause::MergeRelationship { rel, .. } => Some(rel.var),
            _ => None,
        })
        .collect();
    if !merged.is_empty()
        && let Some(Clause::Delete { detach, span, .. }) =
            writes.iter().find(|c| matches!(c, Clause::Delete { .. }))
    {
        w.feature = if *detach { DETACH_DELETE } else { DELETE };
        return Err(w.refuse(
            *span,
            "DELETE in a statement with a MERGE is not built yet: send it as a statement of its own, in the same transaction block".to_owned(),
        ));
    }
    let placed = w.place(&creating)?;
    // the columns of new rows that an update fills after their insert
    let mut later: BTreeMap<VarId, Vec<String>> = BTreeMap::new();
    for (rel, edge) in placed.iter().flat_map(|p| &p.links) {
        if edge.holder.is_some() {
            later
                .entry(rel.from)
                .or_default()
                .extend(edge.source.to.columns.iter().cloned());
        }
    }
    let mut placed = placed.into_iter();
    // the calls of `apoc.merge.relationship` whose type is a value
    let mut calls: Vec<TypedCall<'_>> = Vec::new();
    for (s, clause) in writes.iter().enumerate() {
        if let Some(first) = deletes.first()
            && !matches!(clause, Clause::Delete { .. })
        {
            w.feature = if first.detach { DETACH_DELETE } else { DELETE };
            return Err(w.refuse(
                first.span,
                "a CREATE or SET after a DELETE is not built yet: write it before the DELETE, or send it as a statement of its own, in the same transaction block".to_owned(),
            ));
        }
        match clause {
            Clause::Create {
                nodes,
                relationships,
            } => {
                // a CREATE reads its values before the first write
                let values = nodes
                    .iter()
                    .map(|n| {
                        let all = n
                            .properties
                            .iter()
                            .map(|(_, e)| e)
                            .chain(n.open.iter().map(|(_, e)| e));
                        (CREATE_NODE, n.span, all.collect::<Vec<_>>())
                    })
                    .chain(relationships.iter().map(|r| {
                        (
                            CREATE_REL,
                            r.span,
                            r.properties
                                .iter()
                                .map(|(_, e)| e)
                                .chain(r.open.iter().map(|(_, e)| e))
                                .collect(),
                        )
                    }));
                for (feature, span, properties) in values {
                    if set_before && reads_entity(bound, properties) {
                        return Err(w.refuse_at(
                            feature,
                            span,
                            "a CREATE after a SET cannot read a node or relationship yet: send it as a statement of its own, in the same transaction block".to_owned(),
                        ));
                    }
                }
                let Some(place) = placed.next() else {
                    continue;
                };
                let mut compiled = Vec::new();
                let mut linked = Vec::new();
                for (n, fills) in &place.nodes {
                    let later = later.get(&n.var).cloned().unwrap_or_default();
                    let (node, relationships) = w.node(CREATE_NODE, n, fills, later, &new_nodes)?;
                    compiled.push((*n, node));
                    linked.extend(relationships);
                }
                let mut links = Vec::new();
                for (rel, edge) in &place.links {
                    let (link, relationship) = w.link(CREATE_REL, rel, edge, &new_nodes)?;
                    links.push(link);
                    linked.push(relationship);
                }
                parts.push(Part::Create {
                    nodes: compiled,
                    links,
                    relationships: linked,
                });
            }
            Clause::Set(ops) => {
                set_before = true;
                let mut items = Vec::new();
                for (i, op) in ops.iter().enumerate() {
                    items.push(w.item(op, s, i, false)?);
                    if deleted.contains(&op.target) {
                        return Err(w.refuse(
                            op.span,
                            "the statement also deletes what this writes: leave the SET out"
                                .to_owned(),
                        ));
                    }
                }
                parts.push(Part::Set(items));
            }
            Clause::Merge {
                node,
                pattern,
                on_match,
                ..
            } => {
                if set_before
                    && reads_entity(
                        bound,
                        node.properties
                            .iter()
                            .map(|(_, e)| e)
                            .chain(node.open.iter().map(|(_, e)| e)),
                    )
                {
                    return Err(w.refuse_at(
                        MERGE_NODE,
                        node.span,
                        "a MERGE after a SET cannot read a node or relationship yet: send it as a statement of its own, in the same transaction block".to_owned(),
                    ));
                }
                set_before |= !on_match.is_empty();
                let merge = w.merge_node(node, *pattern, on_match, s, &new_nodes)?;
                parts.push(Part::Merge(Box::new(merge)));
            }
            Clause::MergeRelationship {
                rel,
                pattern,
                on_match,
                call,
                ..
            } => {
                let only = call.as_ref().and_then(|c| c.only.as_ref());
                // the clauses of one call read the same values, before any of them writes
                let first = only.is_none_or(|o| o.guard.is_some());
                let read = rel
                    .properties
                    .iter()
                    .map(|(_, e)| e)
                    .chain(rel.open.iter().map(|(_, e)| e))
                    .chain(only.map(|o| &o.value));
                if first && set_before && reads_entity(bound, read) {
                    return Err(w.refuse_at(
                        MERGE_REL,
                        rel.span,
                        "a MERGE after a SET cannot read a node or relationship yet: send it as a statement of its own, in the same transaction block".to_owned(),
                    ));
                }
                set_before |= !on_match.is_empty();
                if let Some(only) = only
                    && let Some(guard) = &only.guard
                {
                    let string = if let Some(entry) = w.typer.entry(&only.value) {
                        w.map_parameter(
                            entry.parameter,
                            entry.list,
                            vec![(entry.key.to_owned(), OTHER_KEY)],
                        );
                        true
                    } else {
                        matches!(
                            w.typer.certain(&only.value),
                            Some(Certain::Stored | Certain::Is(Type::String | Type::Null))
                        )
                    };
                    if !string {
                        return Err(w.refuse_at(
                            MERGE_REL,
                            rel.span,
                            "apoc.merge.relationship needs a type that is a string on every row: pass it as a string, a string column, or a key of a row, as row.type after UNWIND $rows AS row".to_owned(),
                        ));
                    }
                    calls.push(TypedCall {
                        at: parts.len(),
                        var: rel.var,
                        only,
                        guard,
                        written: 0,
                        dropped: Vec::new(),
                        failed: None,
                    });
                }
                // what a clause that fails leaves behind
                let before = only.filter(|o| o.kind.is_some()).map(|_| {
                    (
                        w.keys.clone(),
                        w.entries.clone(),
                        w.packs.clone(),
                        w.bytes.clone(),
                        w.notices.len(),
                    )
                });
                match w.merge_link(rel, *pattern, on_match, call.as_deref(), s, &new_nodes) {
                    Ok(merge) => {
                        if let Some(typed) = calls.last_mut().filter(|_| only.is_some()) {
                            typed.written += 1;
                        }
                        parts.push(Part::Merge(Box::new(merge)));
                    }
                    Err(e) => {
                        // a table that cannot take the call refuses the rows of its type only
                        let (Some((keys, entries, packs, bytes, notices)), Some(typed)) =
                            (before, calls.last_mut())
                        else {
                            return Err(e);
                        };
                        (w.keys, w.entries, w.packs, w.bytes) = (keys, entries, packs, bytes);
                        w.notices.truncate(notices);
                        let kind = only.and_then(|o| o.kind.clone()).unwrap_or_default();
                        typed.dropped.push((kind, e.to_string()));
                        typed.failed.get_or_insert(e);
                    }
                }
            }
            Clause::Delete {
                detach,
                targets,
                span,
            } => deletes.push(removal::Clause {
                detach: *detach,
                targets,
                span: *span,
            }),
            _ => {}
        }
    }
    for typed in calls {
        if let Some(e) = typed.failed.filter(|_| typed.written == 0) {
            return Err(e);
        }
        if let Some(Part::Merge(merge)) = parts.get_mut(typed.at) {
            let entry = w.typer.entry(&typed.only.value).is_some();
            let mut checks =
                merging::guard_steps(typed.var, typed.only, typed.guard, entry, &typed.dropped);
            checks.append(&mut merge.checks);
            merge.checks = checks;
        }
    }
    let creates: Vec<&(&NewNode, Compiled)> = parts.iter().flat_map(Part::nodes).collect();
    let relationships: Vec<&linking::Linked<'_>> =
        parts.iter().flat_map(Part::relationships).collect();
    // what the RETURN reads of the rows before and after the writes; `created` holds what the
    // writes bind: the new nodes and relationships, and the nodes of each MERGE
    let created: BTreeSet<VarId> = creates
        .iter()
        .map(|(n, _)| n.var)
        .chain(relationships.iter().map(|r| r.rel.var))
        .chain(merged.iter().copied())
        .collect();
    let mut keep: Vec<(Keep<'_>, String)> = Vec::new();
    let mut returned: Vec<(VarId, String)> = Vec::new();
    let mut matched = Vec::new();
    if let Some(p) = returning {
        let read: Vec<&Expr> = p
            .items
            .iter()
            .map(|i| &i.expr)
            .chain(p.order_by.iter().map(|(e, _)| e))
            .collect();
        let mut before = bound_by(reading);
        before.extend(seed.into_iter().flatten().map(|(v, _)| *v));
        // `startNode(r)` and `endNode(r)` read a variable that no pattern writes
        if !deleted.is_empty() {
            w.feature = DELETE;
        }
        for kind in bound.vars.iter().map(|var| &var.kind) {
            let VarKind::Relationship { start, end, .. } = kind else {
                continue;
            };
            let unbound = [*start, *end]
                .into_iter()
                .flatten()
                .filter(|e| !before.contains(e) && !created.contains(e));
            for e in unbound {
                if read.iter().any(|x| resolve::mentions(x, e)) {
                    if carrying {
                        return Err(chain::refuse(
                            text_,
                            "a WITH after a write does not read the ends of a relationship: name the nodes in the pattern, and pass them on",
                        ));
                    }
                    return Err(w.refuse(
                        Span::default(),
                        "RETURN after a write does not read the ends of a relationship: name the nodes in the pattern, and return them".to_owned(),
                    ));
                }
            }
        }
        for v in before.iter().chain(created.iter()).copied() {
            if !read.iter().any(|e| resolve::mentions(e, v)) {
                continue;
            }
            let no = |fix: &str| {
                if carrying {
                    chain::refuse(
                        text_,
                        "a WITH after a write passes on a node of one label, or a relationship of one edge table with a key of one column",
                    )
                } else {
                    w.refuse(Span::default(), fix.to_owned())
                }
            };
            if deleted.contains(&v) {
                if !read.iter().all(|e| only_counted(e, v)) {
                    return Err(syntax::refuse_with(
                        text_,
                        DELETE,
                        Span::default(),
                        "RETURN reads what the statement deletes inside count() only: take the other values before the DELETE, as in WITH n, n.name AS name DELETE n RETURN name".to_owned(),
                    )
                    .into());
                }
                let held = removal::held_id(v);
                keep.push((Keep::Key(v), held.clone()));
                returned.push((v, held));
                continue;
            }
            match &bound.vars[v].kind {
                VarKind::Node { labels } => {
                    let [label] = labels.as_slice() else {
                        return Err(no(
                            "RETURN after a write reads a node of one table: match it with its labels, or RETURN its values through WITH before the write",
                        ));
                    };
                    let source = &mapping.nodes[*label];
                    // a statement that goes on after a write carries every column of a key
                    if source.key.len() != 1 && link.is_none() {
                        return Err(no(
                            "RETURN after a write reads a node whose table has a key of one column: leave the node out of RETURN, and match it in a statement of its own",
                        ));
                    }
                    let held = held_key(v, 0);
                    if !created.contains(&v) {
                        let columns: Vec<(String, String)> = source
                            .key
                            .iter()
                            .enumerate()
                            .map(|(i, k)| (k.clone(), held_key(v, i)))
                            .collect();
                        if let [(_, held)] = columns.as_slice() {
                            keep.push((Keep::Key(v), held.clone()));
                        } else {
                            keep.extend(
                                columns
                                    .iter()
                                    .enumerate()
                                    .map(|(i, (_, held))| (Keep::KeyColumn(v, i), held.clone())),
                            );
                        }
                        matched.push((source.table.clone(), columns));
                    }
                    returned.push((v, held));
                }
                VarKind::Value(t)
                    if holds(t)
                        || (carrying && matches!(t, Type::Map | Type::Json | Type::Any)) =>
                {
                    let held = format!("v{v}");
                    keep.push((Keep::Value(v), held.clone()));
                    returned.push((v, held));
                }
                VarKind::Value(_) => {
                    return Err(no(
                        "RETURN after a write reads values of simple types and lists of them from before the write: RETURN this one in a statement of its own",
                    ));
                }
                VarKind::Relationship {
                    sources,
                    start,
                    end,
                } => {
                    let table = match sources.as_slice() {
                        [source] => match &mapping.relationships[*source].origin {
                            RelationshipOrigin::Table { table, key } if key.len() == 1 => {
                                Some((table.clone(), key[0].clone()))
                            }
                            _ => None,
                        },
                        _ => None,
                    };
                    let ends = [*start, *end]
                        .into_iter()
                        .flatten()
                        .any(|e| read.iter().any(|x| resolve::mentions(x, e)));
                    let (Some((table, key)), false) = (table, ends) else {
                        return Err(no(
                            "RETURN after a write reads a relationship of one edge table with a key of one column, without its ends: match it in a statement of its own, in the same transaction block",
                        ));
                    };
                    let held = held_key(v, 0);
                    // a new relationship is read back by itself
                    if !created.contains(&v) {
                        keep.push((Keep::Key(v), held.clone()));
                        matched.push((table, vec![(key, held.clone())]));
                    }
                    returned.push((v, held));
                }
            }
        }
    }
    let written = creates
        .iter()
        .map(|(n, _)| (n.var, &n.properties))
        .chain(relationships.iter().map(|r| (r.rel.var, &r.rel.properties)))
        .chain(writes.iter().filter_map(|c| match c {
            Clause::Merge { node, .. } => Some((node.var, &node.properties)),
            Clause::MergeRelationship { rel, .. } => Some((rel.var, &rel.properties)),
            _ => None,
        }));
    let opened = creates
        .iter()
        .map(|(n, _)| (n.var, n.properties.len(), &n.open))
        .chain(
            relationships
                .iter()
                .map(|r| (r.rel.var, r.rel.properties.len(), &r.rel.open)),
        )
        .chain(writes.iter().filter_map(|c| match c {
            Clause::Merge { node, .. } => Some((node.var, node.properties.len(), &node.open)),
            Clause::MergeRelationship { rel, .. } => {
                Some((rel.var, rel.properties.len(), &rel.open))
            }
            _ => None,
        }));
    for (var, base, open) in opened {
        for (j, (_, value)) in open.iter().enumerate() {
            let i = base + j;
            let list = matches!(
                w.typer.certain(value),
                Some(Certain::Is(Type::List(_) | Type::Json))
            );
            keep.push((Keep::Written(value, list), held_value(var, i)));
            if let Some(entry) = w.typer.entry(value) {
                keep.push((
                    Keep::EntryType(entry.base, vec![entry.key]),
                    held_type(var, i),
                ));
            }
        }
    }
    for (var, properties) in written {
        for (i, (_, value)) in properties.iter().enumerate() {
            let list = matches!(
                w.typer.certain(value),
                Some(Certain::Is(Type::List(_) | Type::Json))
            );
            keep.push((Keep::Written(value, list), held_value(var, i)));
            if let Some(entry) = w.typer.entry(value) {
                keep.push((
                    Keep::EntryType(entry.base, vec![entry.key]),
                    held_type(var, i),
                ));
            }
        }
    }
    // what the SETs need of the reading part: keys, values, and keys of maps
    let kept = |keep: &[(Keep<'_>, String)], name: &str| keep.iter().any(|(_, n)| n == name);
    for &v in &deleted {
        let held = removal::held_id(v);
        if !kept(&keep, &held) {
            keep.push((Keep::Key(v), held));
        }
    }
    // a node that a MERGE binds gets its key as the statement runs
    for &v in &w.keys {
        let held = held_key(v, 0);
        if !merged.contains(&v) && !kept(&keep, &held) {
            keep.push((Keep::Key(v), held));
        }
    }
    for part in parts.iter().filter_map(Part::merge) {
        // a row without a key could not be addressed
        let (Last::Node, Made::Insert(insert)) = (&part.last, &part.step.made) else {
            if part.keys().len() == 1 && matches!(part.last, Last::Edge { .. }) {
                w.keys.insert(part.var);
            }
            continue;
        };
        w.keys.insert(part.var);
        if let Some((column, _)) = insert.key.first() {
            matched.push((
                insert.table.clone(),
                vec![(column.clone(), held_key(part.var, 0))],
            ));
        }
    }
    // the type of each call's rows, and its map of `onCreateProps`
    for c in &writes {
        if let Clause::MergeRelationship {
            rel,
            call: Some(call),
            ..
        } = c
            && let Some(only) = &call.only
        {
            keep.push((Keep::Written(&only.value, false), held_type_of(rel.var)));
            if let Some(entry) = w.typer.entry(&only.value) {
                keep.push((
                    Keep::EntryType(entry.base, vec![entry.key]),
                    held_json_type_of(rel.var),
                ));
            }
        }
    }
    for part in &mut parts {
        if let Part::Merge(merge) = part
            && let Some(create) = &mut merge.create
        {
            keep.append(&mut create.keeps);
        }
    }
    let mut computes = Vec::new();
    for part in &mut parts {
        for item in part.items_mut() {
            keep.append(&mut item.keeps);
            for (held, reads) in &item.reads {
                for (v, name) in &reads.values {
                    if !kept(&keep, name) {
                        keep.push((Keep::Value(*v), name.clone()));
                    }
                }
                let Some(NewValue::Computed(expr, list)) = item
                    .columns
                    .iter()
                    .find(|c| c.assigned.held == *held)
                    .map(|c| &c.value)
                else {
                    continue;
                };
                let vars = reads
                    .entities
                    .iter()
                    .map(|(v, _, key, _)| (*v, key.clone()))
                    .chain(reads.values.iter().cloned())
                    .collect();
                computes.push(Compute {
                    expr,
                    list: *list,
                    vars,
                    pack: w.packs.get(held).map(|(d, _)| *d),
                });
            }
        }
    }
    // a value for a vector column is packed as it is held
    let keep: Vec<(Keep<'_>, String)> = keep
        .into_iter()
        .map(|(k, name)| match w.packs.get(&name) {
            Some((d, target))
                if matches!(k, Keep::Written(..) | Keep::Entry(..) | Keep::Cleaned(..)) =>
            {
                // a MERGE binds its node while it runs: no reading column to test
                let target = target.filter(|t| !merged.contains(t));
                let k = match w.constructed.get(&name) {
                    Some(n) => {
                        let packed = Packed {
                            dimensions: Some(*n),
                            vector_type: VectorType::Float32,
                        };
                        Keep::Vector(Box::new(k), packed, target)
                    }
                    None => k,
                };
                (Keep::Vector(Box::new(k), *d, target), name)
            }
            _ if w.bytes.contains(&name) => (Keep::Bytes(Box::new(k)), name),
            _ => (k, name),
        })
        .collect();
    let planned = plan::plan_write(
        text_,
        bound,
        mapping,
        reading,
        &keep,
        HELD,
        returning.map(|p| (p, returned.as_slice())),
        seed,
        &deleted,
        &computes,
    )?;
    let mut computed = planned.computes.iter();
    for part in &mut parts {
        for item in part.items_mut() {
            for (held, _) in &item.reads {
                let Some((plan, binds)) = computed.next() else {
                    continue;
                };
                item.update.compute.push((
                    format!(
                        "UPDATE {HELD_SQL} SET {} = (SELECT q.\"c\" FROM ({}) AS q WHERE q.\"r\" = {}.rowid) WHERE rowid = ?{}",
                        quote(held),
                        render::render(plan, dialect),
                        quote(HELD),
                        binds.len() + 1
                    ),
                    binds.clone(),
                ));
            }
        }
    }

    let mut steps = Vec::new();
    // a temporary table or view of the caller's with the name of a mapped table would take the
    // reads, while the writes go to the table itself
    let names: BTreeSet<String> = mapping
        .nodes
        .iter()
        .map(|n| n.table.as_str())
        .chain(mapping.relationships.iter().map(|r| match &r.origin {
            RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table } => {
                table.as_str()
            }
        }))
        .map(text)
        .collect();
    let names = names.into_iter().collect::<Vec<_>>().join(", ");
    // HumemDB's own temporary tables are the ones that nearly always exist: leaving them out
    // first keeps the long list of names from being built when there is nothing else to compare
    steps.push(check_step(refusal(
        CREATE_NODE,
        "a temporary table or view has the name of a mapped table: drop it, or rename it, before writing",
        &format!(
            "FROM temp.sqlite_schema WHERE type IN ('table', 'view') AND name NOT IN ({}, {}, {}) \
             AND name COLLATE NOCASE IN ({names})",
            text(HELD),
            text(GONE),
            text(chain::CARRIED)
        ),
    )));
    steps.extend(planned.checks.iter().cloned().map(check_step));

    let mut held: Vec<String> = vec!["one".to_owned()];
    held.extend(keep.iter().map(|(_, name)| name.clone()));
    let mut all = held.clone();
    for (_, c) in parts.iter().flat_map(Part::nodes) {
        all.extend(c.insert.key.iter().map(|(_, k)| k.clone()));
    }
    for r in all_links(&parts) {
        all.extend(r.held.iter().cloned());
    }
    for merge in parts.iter().filter_map(Part::merge) {
        for k in merge.keys() {
            if !all.contains(k) {
                all.push(k.clone());
            }
        }
        all.extend([merge.found.clone(), merge.inserted.clone()]);
    }
    let created_maps = parts
        .iter()
        .filter_map(Part::merge)
        .filter_map(|m| m.create.as_ref());
    for item in parts.iter().flat_map(Part::items).chain(created_maps) {
        for c in &item.update.columns {
            if !all.contains(&c.held) {
                all.push(c.held.clone());
            }
        }
        all.extend(item.update.patch.iter().map(|p| p.held.clone()));
    }
    let list = |names: &[String]| {
        names
            .iter()
            .map(|n| quote(n))
            .collect::<Vec<_>>()
            .join(", ")
    };
    // columns without a type keep every value as it is
    steps.push(Step::Hold {
        columns: list(&all),
    });
    steps.push(Step::Execute {
        sql: format!(
            "INSERT INTO {HELD_SQL} ({}) {}",
            list(&held),
            render::render(&planned.reading, dialect)
        ),
        binds: planned.reading_binds.clone(),
    });
    // a row whose key is null would read as a target that is null
    let mut addressed: BTreeSet<(String, String)> = BTreeSet::new();
    for &v in &w.keys {
        let entity = w.entity(v, Span::default())?;
        addressed.insert((entity.table, entity.key));
    }
    // the checks of the order compare rows of a table by one key
    let tables: BTreeSet<String> = addressed
        .iter()
        .map(|(table, _)| table.to_ascii_lowercase())
        .collect();
    if tables.len() < addressed.len() {
        return Err(w.refuse(
            Span::default(),
            "the statement addresses one table by two keys, as nodes and as relationships: send a statement for each".to_owned(),
        ));
    }
    for (table, key) in &addressed {
        steps.push(check_step(refusal(
            SET_PROPERTY,
            &format!("the table {table} holds a row whose key {key} is null, which a write cannot address: give every row a key"),
            &format!("FROM main.{} WHERE {} IS NULL", quote(table), quote(key)),
        )));
    }
    for r in parts.iter().flat_map(Part::relationships) {
        steps.extend(r.schema.iter().cloned());
    }
    // the checks of the clauses up to the first MERGE run before the first write; those of a
    // later clause just before it, when the nodes that the MERGEs bind have their keys
    let first_merge = parts
        .iter()
        .position(|p| p.merge().is_some())
        .unwrap_or(parts.len());
    let checks = |part: &Part<'_>| -> Vec<Step> {
        match part {
            Part::Create {
                nodes,
                relationships,
                ..
            } => nodes
                .iter()
                .flat_map(|(_, c)| c.values.iter())
                .chain(relationships.iter().flat_map(|r| r.values.iter()))
                .cloned()
                .collect(),
            Part::Set(items) => items
                .iter()
                .flat_map(|item| item.values.iter().cloned())
                .chain(order_checks(items))
                .collect(),
            Part::Merge(merge) => merge.checks.clone(),
        }
    };
    for part in &parts[..first_merge] {
        steps.extend(checks(part));
    }
    let removal = w.deletes(&deletes)?;
    steps.extend(removal.before);
    for (i, part) in parts.iter().enumerate() {
        if i >= first_merge {
            steps.extend(checks(part));
        }
        let updates = |items: &[Item<'_>]| items.iter().map(|item| item.update.clone()).collect();
        steps.push(match part {
            Part::Create { nodes, .. } => Step::Create(Create {
                nodes: nodes.iter().map(|(_, c)| c.insert.clone()).collect(),
                relationships: part.links().to_vec(),
            }),
            Part::Set(items) => Step::Set(Set {
                items: updates(items),
            }),
            Part::Merge(merge) => Step::Merge(Box::new(Merge {
                on_match: updates(&merge.items),
                ..merge.step.clone()
            })),
        });
    }
    steps.extend(removal.steps);
    // the guards, over what the tables hold after every write
    // the rows by which each relationship that the statement creates is held: the new row of
    // an edge table, or the row at the start of a foreign key
    let own_rows: Vec<(usize, Vec<(String, String)>)> = all_links(&parts)
        .map(|r| {
            let source = &mapping.relationships[r.rel.source];
            let rows = if matches!(source.origin, RelationshipOrigin::ForeignKey { .. }) {
                source
                    .from
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        let at = mapping
                            .node_of(&source.from.table)
                            .and_then(|n| {
                                mapping.nodes[n]
                                    .key
                                    .iter()
                                    .position(|k| k.eq_ignore_ascii_case(c))
                            })
                            .unwrap_or(i);
                        (c.clone(), held_key(r.rel.from, at))
                    })
                    .collect()
            } else {
                r.key.clone()
            };
            (r.rel.source, rows)
        })
        .collect();
    for (_, c) in parts.iter().flat_map(Part::nodes) {
        steps.push(check_step(c.read_back.clone()));
        let node = &mapping.nodes[c.source];
        for (fix, rest) in dangling(mapping, node, &c.insert.key, &own_rows, None) {
            let step = check_step(refusal(CREATE_NODE, &fix, &rest));
            if !steps.contains(&step) {
                steps.push(step);
            }
        }
    }
    for r in parts.iter().flat_map(Part::relationships) {
        steps.push(r.read_back.clone());
    }
    let sets: Vec<(&[Item<'_>], bool)> = parts
        .iter()
        .map(|p| (p.items(), p.merge().is_some()))
        .collect();
    steps.extend(final_read_back(&sets));
    // what a MERGE inserted still holds what the insert wrote, but for what a later item
    // changes, and what it found is still there
    for (i, part) in parts.iter().enumerate() {
        let Some(merge) = part.merge() else { continue };
        let feature = merge.step.feature;
        let table = &merge.step.table;
        let changed: Vec<&str> = parts[i..]
            .iter()
            .flat_map(Part::items)
            .filter(|item| item.update.table.eq_ignore_ascii_case(table))
            .flat_map(|item| {
                let patched = item.update.patch.iter().map(|p| p.column.as_str());
                item.update
                    .columns
                    .iter()
                    .map(|c| c.column.as_str())
                    .chain(patched)
            })
            .collect();
        let fix = format!(
            "a row that the statement wrote into {table} does not hold what was written, or is gone: a trigger, or another part of the schema, changed or removed it; check the table's triggers"
        );
        match (&merge.last, &merge.step.made) {
            (Last::Node, Made::Insert(insert)) => {
                let mut same = vec![same_key("w", &insert.key)];
                same.extend(
                    insert
                        .columns
                        .iter()
                        .filter(|w| !changed.iter().any(|c| c.eq_ignore_ascii_case(&w.column)))
                        .map(Written::kept),
                );
                steps.push(check_step(refusal(
                    feature,
                    &fix,
                    &format!(
                        "FROM {HELD_SQL} AS h WHERE h.{} IS NOT NULL AND (SELECT count(*) FROM main.{} AS w WHERE {}) <> 1",
                        quote(&merge.inserted),
                        quote(table),
                        same.join(" AND ")
                    ),
                )));
            }
            (Last::Edge { from, start, end }, Made::Insert(insert)) => {
                let mut row = vec![same_key("w", &insert.key)];
                row.extend(
                    insert
                        .columns
                        .iter()
                        .filter(|w| !changed.iter().any(|c| c.eq_ignore_ascii_case(&w.column)))
                        .map(Written::kept),
                );
                if let Some(o) = insert
                    .open
                    .as_ref()
                    .filter(|o| !changed.iter().any(|c| c.eq_ignore_ascii_case(&o.column)))
                {
                    row.extend(o.kept());
                }
                let ends = format!("{} AND {}", same_key("a", start), same_key("b", end));
                let exists = |row: &str, flag: &str| {
                    format!(
                        "h.{} IS NOT NULL AND (SELECT count(*) FROM {from} WHERE {row} AND {ends}) <> 1",
                        quote(flag)
                    )
                };
                // a row that this MERGE made is one relationship, with what it wrote; a row it
                // found is still one relationship between the two nodes
                steps.push(check_step(refusal(
                    feature,
                    &fix,
                    &format!(
                        "FROM {HELD_SQL} AS h WHERE {} OR {}",
                        exists(&row.join(" AND "), &merge.inserted),
                        exists(&row[0], &merge.found)
                    ),
                )));
            }
            (_, _) => {
                if let Some(linked) = &merge.linked {
                    steps.push(linked.read_back.clone());
                }
            }
        }
    }
    // by table: the key of each insert, with the held column that is set on the rows that made
    // it, where not all do
    type Inserted<'k> = (&'k [(String, String)], Option<&'k str>);
    let mut keys: BTreeMap<&str, Vec<Inserted<'_>>> = BTreeMap::new();
    let rows = parts.iter().flat_map(Part::links).filter_map(|l| match l {
        Link::Row(insert) => Some(insert),
        Link::Column(_) => None,
    });
    for insert in parts
        .iter()
        .flat_map(Part::nodes)
        .map(|(_, c)| &c.insert)
        .chain(rows)
    {
        keys.entry(&insert.table)
            .or_default()
            .push((&insert.key, None));
    }
    for merge in parts.iter().filter_map(Part::merge) {
        if let Made::Insert(insert) = &merge.step.made {
            keys.entry(&insert.table)
                .or_default()
                .push((&insert.key, Some(merge.inserted.as_str())));
        }
    }
    for (table, inserts) in &keys {
        let columns: Vec<String> = (0..inserts[0].0.len()).map(|i| format!("c{i}")).collect();
        let selects: Vec<String> = inserts
            .iter()
            .map(|(key, inserted)| {
                let items: Vec<String> = key
                    .iter()
                    .zip(&columns)
                    .map(|((_, held), c)| format!("{} AS {c}", quote(held)))
                    .collect();
                let only = inserted
                    .map_or_else(String::new, |c| format!(" WHERE {} IS NOT NULL", quote(c)));
                format!("SELECT {} FROM {HELD_SQL}{only}", items.join(", "))
            })
            .collect();
        // a trigger that removes a new row lets SQLite give its rowid to the next one
        steps.push(check_step(refusal(
            CREATE_NODE,
            &format!("two rows that the statement created in {table} ended with one key: a trigger removed a row; check the table's triggers"),
            &format!(
                "FROM ({}) GROUP BY {} HAVING count(*) > 1",
                selects.join(" UNION ALL "),
                columns.join(", ")
            ),
        )));
    }
    for (table, key) in matched {
        steps.push(check_step(refusal(
            CREATE_NODE,
            &format!("a row of {table} that the statement matched is gone after its writes: check the table's triggers"),
            &format!(
                "FROM {HELD_SQL} AS h WHERE h.{} IS NOT NULL AND NOT EXISTS \
                 (SELECT 1 FROM main.{} AS w WHERE {})",
                quote(&key[0].1),
                quote(&table),
                same_key("w", &key)
            ),
        )));
    }
    steps.extend(removal.after);
    let mut written: BTreeSet<&str> = keys.keys().copied().collect();
    written.extend(removal.tables.iter().map(String::as_str));
    for item in parts.iter().flat_map(Part::items) {
        written.insert(&item.update.table);
    }
    for r in all_links(&parts) {
        written.insert(&r.table);
    }
    let tables: Vec<String> = written.iter().map(|t| text(t)).collect();
    // HumemDB's own triggers keep its search tables, and are not named
    // the triggers of the main schema are known from the mapping, which is read again when the
    // schema changes: when none is on these tables, only the temporary schema is asked, which
    // holds HumemDB's own tables and the caller's, not the thousand tables of a large file
    let main = if mapping.may_have_trigger(written.iter().copied()) {
        "SELECT type, name, tbl_name FROM main.sqlite_schema UNION ALL "
    } else {
        ""
    };
    steps.push(Step::Notice {
        sql: format!(
            "SELECT 'the table ' || tbl_name || ' has the trigger ' || name || \
             ', which may run with this write: its work is not part of the statement' \
             FROM ({main}SELECT type, name, tbl_name FROM temp.sqlite_schema) \
             WHERE type = 'trigger' AND name NOT LIKE 'humemdb\\_%' ESCAPE '\\' \
             AND tbl_name COLLATE NOCASE IN ({}) ORDER BY tbl_name, name",
            tables.join(", ")
        ),
    });
    for r in all_links(&parts) {
        for notice in &r.notices {
            if !steps.contains(notice) {
                steps.push(notice.clone());
            }
        }
    }
    steps.extend(removal.notices);
    steps.extend(removal.end);
    let mut binds: Vec<Bind> = planned.reading_binds.clone();
    if let Some((plan, b)) = &planned.returning {
        let sql = render::render(plan, dialect);
        // A node or relationship is read back by its key, and one whose key is null would read
        // as nulls. What this statement made has a key, so a row elsewhere in its table refuses
        // nothing.
        for (v, _) in &returned {
            if created.contains(v)
                || deleted.contains(v)
                || link.is_some_and(|l| l.made.contains(v))
            {
                continue;
            }
            let (table, key) = match &bound.vars[*v].kind {
                VarKind::Node { labels } if labels.len() == 1 => {
                    let source = &mapping.nodes[labels[0]];
                    // the next part finds the node again by its key, and would find every row
                    // that shares one
                    if carrying {
                        w.facts(&source.table, &source.key, Span::default())?;
                    }
                    (source.table.clone(), source.key.clone())
                }
                // the next part finds it again too, so its table must take what a write needs
                VarKind::Relationship { .. } if carrying => {
                    let entity = w.entity(*v, Span::default())?;
                    (entity.table, vec![entity.key])
                }
                // a `RETURN` only reads the row, which may be of a view
                VarKind::Relationship { sources, .. } => match sources.as_slice() {
                    [source] => match &mapping.relationships[*source].origin {
                        RelationshipOrigin::Table { table, key } => (table.clone(), key.clone()),
                        _ => continue,
                    },
                    _ => continue,
                },
                _ => continue,
            };
            for column in &key {
                let check = check_step(refusal(
                    SET_PROPERTY,
                    &format!(
                        "the table {table} holds a row whose key {column} is null, which a write cannot address: give every row a key"
                    ),
                    &format!(
                        "FROM main.{} WHERE {} IS NULL",
                        quote(&table),
                        quote(column)
                    ),
                ));
                // two variables may be rows of one table
                if !steps.contains(&check) {
                    steps.push(check);
                }
            }
        }
        if carrying {
            let mut columns = vec!["one".to_owned()];
            for item in returning.iter().flat_map(|p| &p.items) {
                columns.push(chain::column(item.var));
                if let VarKind::Node { labels } = &bound.vars[item.var].kind
                    && let [label] = labels.as_slice()
                {
                    let width = mapping.nodes[*label].key.len();
                    columns.extend((1..width).map(|i| held_key(item.var, i)));
                }
            }
            steps.push(Step::Carry {
                columns: list(&columns),
            });
            steps.push(Step::Execute {
                sql: format!(
                    "INSERT INTO temp.{} ({}) {sql}",
                    quote(chain::CARRIED),
                    list(&columns)
                ),
                binds: b.clone(),
            });
        } else {
            steps.push(Step::Query {
                sql,
                binds: b.clone(),
            });
        }
        binds.extend(b.iter().cloned());
    }
    // emptied, not dropped: a schema change would make every statement prepare again
    steps.push(execute_step(format!("DELETE FROM {HELD_SQL}")));

    let parameters = bound
        .parameters
        .iter()
        .map(|name| Parameter {
            name: name.clone(),
            json: binds.iter().any(|b| b.parameter == *name && b.json),
            // filled by `compile_with_types`, from the statement as a whole
            reads: Vec::new(),
            // a SKIP or LIMIT takes an integer, so such a parameter is no map
            check: if bound.count_parameters.contains(name) {
                Some(ParameterCheck::NonNegativeInteger)
            } else {
                w.entries.get(name).map(|(list, keys, feature)| {
                    let with = |wanted: fn(u8) -> bool| {
                        keys.iter()
                            .filter(|(_, u)| wanted(**u))
                            .map(|(k, _)| k.clone())
                            .collect()
                    };
                    ParameterCheck::MapEntries {
                        list: *list,
                        keys: keys.keys().cloned().collect(),
                        bytes: with(|u| u & BYTES_KEY != 0),
                        // bytes and something else under one key: in both, so null alone
                        vectors: with(|u| {
                            u == VECTOR_KEY || (u & BYTES_KEY != 0 && u != BYTES_KEY)
                        }),
                        feature,
                    }
                })
            },
        })
        .collect();
    let mut notes = bound.notices.clone();
    for n in std::mem::take(&mut w.notices) {
        if !notes.contains(&n) {
            notes.push(n);
        }
    }
    // a runner takes these paths instead of the steps, which only a whole statement may
    let whole = link.is_none();
    let direct = direct::plan(
        &w.typer,
        &bound.clauses,
        mapping,
        &parts,
        &names,
        returning.is_some(),
    );
    let upsert = upsert::plan(
        &w.typer,
        &bound.clauses,
        mapping,
        &parts,
        &names,
        returning.is_some(),
    );
    let relate = relate::plan(
        &w.typer,
        &bound.clauses,
        mapping,
        &parts,
        &names,
        returning.is_some(),
    );
    let (direct, upsert, relate) = (
        direct.filter(|_| whole),
        upsert.filter(|_| whole),
        relate.filter(|_| whole),
    );
    let mut program = Program::new(
        fold_checks(steps),
        parameters,
        bound
            .columns(mapping)
            .into_iter()
            .map(|(name, ty)| crate::Column {
                name,
                ty,
                entity: None,
            })
            .collect(),
        Access::Write,
        notes,
    );
    program.direct = direct;
    program.upsert = upsert;
    program.relate = relate;
    Ok(program)
}
