//! Writes: `CREATE` of nodes (#48, part 2).
//!
//! A statement is read in full before it writes. Its [`Program`] holds the rows of the reading
//! part, with every value to write, in the temporary table [`HELD`]; checks the values against
//! the types the mapping declares; inserts the nodes, one row at a time ([`create`]); reads every
//! written row back; and runs the `RETURN` over the held rows joined to the tables again. A write
//! leaves the graph Neo4j would, or fails and changes nothing: what a table cannot do that way is
//! refused with the fix, when the statement compiles where that is known there, else by a check
//! while it runs. The runner gives the whole program one transaction (`BEGIN IMMEDIATE` outside
//! a block) and a savepoint that a failure rolls back.
//!
//! This module does no I/O. [`create`] is the loop of a [`Step::Create`], run through the
//! [`Host`] that a runner implements over its connection.

use std::collections::{BTreeMap, BTreeSet};

use crate::mapping::{Mapping, NodeSource, RelationshipOrigin, TableFacts, ValueType};
use crate::plan::{self, Bind, Keep};
use crate::render::{self, quote};
use crate::resolve::{
    self, Agg, BinaryOp, Bound, CREATE_NODE, Clause, Expr, Func, NewNode, Notice, Type, UnaryOp,
    VarId, VarKind,
};
use crate::syntax::{self, Span};
use crate::temporal::{self, Form};
use crate::{Access, Dialect, Error, Parameter, ParameterCheck, Program, REFUSAL_PREFIX, Step};

/// The temporary table that holds the rows of the reading part while a write runs. The program
/// creates it and drops it again; a runner keeps its creation from counting as a table of the
/// caller's own.
pub const HELD: &str = "humemdb_held";

/// [`HELD`], named so that no table of another schema can stand in for it.
const HELD_SQL: &str = "temp.\"humemdb_held\"";

/// What a statement changed, as Neo4j counts it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counters {
    pub nodes_created: u64,
    pub nodes_deleted: u64,
    pub relationships_created: u64,
    pub relationships_deleted: u64,
    pub properties_set: u64,
}

/// One `CREATE` clause: for each held row, in order, each of its nodes.
#[derive(Debug, Clone, PartialEq)]
pub struct Create {
    pub nodes: Vec<Insert>,
}

/// The insert of one node of a `CREATE`.
#[derive(Debug, Clone, PartialEq)]
pub struct Insert {
    pub table: String,
    /// The columns the statement writes. A column whose held value is null is left out of the
    /// insert, as Neo4j sets no property that is null.
    pub columns: Vec<Written>,
    /// The key columns, each with the held column that keeps the new row's key.
    pub key: Vec<(String, String)>,
    /// The node as written, for messages: its labels, and where it is in the statement.
    pub node: String,
    pub line: usize,
    pub column: usize,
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
        let mut s = String::from("SELECT 1");
        for c in &self.columns {
            s.push_str(&format!(", {} IS NOT NULL", quote(&c.held)));
        }
        format!("{s} FROM {HELD_SQL} WHERE rowid = ?1")
    }

    /// The insert for the held row `?1`, with the columns that have a value. It returns the key
    /// of the new row. `OR ABORT` overrides a table's own `ON CONFLICT` clause.
    fn insert(&self, present: &[bool]) -> String {
        let written: Vec<&Written> = self
            .columns
            .iter()
            .zip(present)
            .filter(|(_, p)| **p)
            .map(|(c, _)| c)
            .collect();
        let key: Vec<String> = self.key.iter().map(|(c, _)| quote(c)).collect();
        let table = format!("main.{}", quote(&self.table));
        // the row number is read whatever is written, so that one text serves every row
        if written.is_empty() {
            return format!(
                "INSERT OR ABORT INTO {table} DEFAULT VALUES RETURNING {}",
                key.join(", ")
            );
        }
        let columns: Vec<String> = written.iter().map(|c| quote(&c.column)).collect();
        let values: Vec<String> = written.iter().map(|c| quote(&c.held)).collect();
        format!(
            "INSERT OR ABORT INTO {table} ({}) SELECT {} FROM {HELD_SQL} WHERE rowid = ?1 \
             RETURNING {}",
            columns.join(", "),
            values.join(", "),
            key.join(", ")
        )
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
    /// The rows that the last `INSERT` changed itself (`sqlite3_changes`).
    fn changes(&mut self) -> u64;
    fn integer(value: i64) -> Self::Value;
    fn as_integer(value: &Self::Value) -> Option<i64>;
    fn is_null(value: &Self::Value) -> bool;
}

/// Why a [`Step::Create`] stopped. The runner rolls the statement back.
#[derive(Debug)]
pub enum Stopped<E> {
    /// SQLite raised it, at the insert of this node: a constraint of the table, for example.
    Insert {
        error: E,
        node: String,
        line: usize,
        column: usize,
    },
    /// SQLite raised it elsewhere.
    Failed(E),
    /// The table did not take the write as written: the support matrix id and the fix.
    Refused { feature: &'static str, fix: String },
}

/// What a [`Step::Create`] did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Created {
    pub counters: Counters,
    /// Columns that took their default on some row, since the value written was null.
    pub notices: Vec<String>,
}

/// Run one `CREATE`: for each held row, in order, insert each node, check that exactly one row
/// came to be and that it has a key, and keep that key on the held row. The program's checks
/// after it read every written row back.
pub fn create<H: Host>(host: &mut H, create: &Create) -> Result<Created, Stopped<H::Error>> {
    let count = host
        .rows(&format!("SELECT count(*) FROM {HELD_SQL}"), &[])
        .map_err(Stopped::Failed)?;
    let count = count
        .first()
        .and_then(|r| r.first())
        .and_then(H::as_integer)
        .unwrap_or(0);
    let mut done = Created::default();
    for row in 1..=count {
        let row = [H::integer(row)];
        for node in &create.nodes {
            let refused = |why: &str| Stopped::Refused {
                feature: CREATE_NODE,
                fix: format!("{}:{}: CREATE {}: {why}", node.line, node.column, node.node),
            };
            let flags = host.rows(&node.present(), &row).map_err(Stopped::Failed)?;
            let present: Vec<bool> = flags
                .first()
                .map(|r| r.iter().skip(1).map(|v| H::as_integer(v) == Some(1)))
                .map(Iterator::collect)
                .unwrap_or_default();
            if present.len() != node.columns.len() {
                return Err(refused("a held row of the statement is gone"));
            }
            // `DEFAULT VALUES` has no placeholder
            let binds: &[H::Value] = if present.contains(&true) { &row } else { &[] };
            let inserted =
                host.rows(&node.insert(&present), binds)
                    .map_err(|error| Stopped::Insert {
                        error,
                        node: node.node.clone(),
                        line: node.line,
                        column: node.column,
                    })?;
            let changed = host.changes();
            let [key] = inserted.as_slice() else {
                return Err(refused(&format!(
                    "the table {} did not keep the row: a trigger skipped it; change the trigger, or insert the row in SQL",
                    node.table
                )));
            };
            if changed != 1 {
                return Err(refused(&format!(
                    "the insert changed {changed} rows of the table {} where it must change one; check the table's triggers",
                    node.table
                )));
            }
            if key.iter().any(H::is_null) {
                return Err(refused(&format!(
                    "the new row of the table {} has no key: give the key in the pattern, or give its column a default",
                    node.table
                )));
            }
            let mut binds = row.to_vec();
            binds.extend(key.iter().cloned());
            host.rows(&node.keep(), &binds).map_err(Stopped::Failed)?;
            done.counters.nodes_created += 1;
            for (c, present) in node.columns.iter().zip(&present) {
                if *present {
                    done.counters.properties_set += 1;
                } else if let Some(default) = &c.default {
                    let notice = default_notice(&node.table, &c.column, default);
                    if !done.notices.contains(&notice) {
                        done.notices.push(notice);
                    }
                }
            }
        }
    }
    Ok(done)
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
fn refusal(fix: &str, rest: &str) -> String {
    format!(
        "SELECT {}, {} {rest} LIMIT 1",
        text(&format!("{REFUSAL_PREFIX}{CREATE_NODE}")),
        text(fix)
    )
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

/// The checks that no row already names a node that the statement created, which would give the
/// node a relationship that Neo4j would not: a dangling reference left by a deferred or switched
/// off foreign key, or by a relationship that no foreign key enforces.
fn dangling(m: &Mapping, node: &NodeSource, key: &[(String, String)]) -> Vec<String> {
    let mut out = Vec::new();
    for r in &m.relationships {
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
            let on: Vec<String> = e
                .referenced
                .iter()
                .zip(&e.columns)
                .map(|(referenced, column)| {
                    format!("n.{} = r.{}", quote(referenced), quote(column))
                })
                .collect();
            let fix = format!(
                "a row of the table {holder} already refers to the new node's key, so the node would start with a {} relationship: delete or correct that row first",
                r.rel_type
            );
            out.push(refusal(
                &fix,
                &format!(
                    "FROM {HELD_SQL} AS h JOIN main.{} AS n ON {} JOIN main.{} AS r ON {}",
                    quote(&node.table),
                    same_key("n", key),
                    quote(holder),
                    on.join(" AND ")
                ),
            ));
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

/// The one thing certain of a value that is any one of `values`.
fn unify(values: impl IntoIterator<Item = Option<Certain>>) -> Option<Certain> {
    let mut out = Certain::Is(Type::Null);
    for v in values {
        let v = v?;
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
                    // `Any` is the element of an empty list
                    (name, Type::List(t)) if matches!(**t, Type::Map | Type::Any) => {
                        Some((name, true))
                    }
                    _ => None,
                },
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
                Source::Element(_) => None,
            },
            _ => None,
        }
    }

    fn element(&self, list: &Expr) -> Option<Certain> {
        match self.certain(list)? {
            Certain::Is(Type::Null) => Some(Certain::Is(Type::Null)),
            Certain::Is(Type::List(t)) if scalar(&t) || t.is_temporal() => Some(Certain::Is(*t)),
            // a list parameter that is empty, or whose numbers and strings differ in type: it
            // holds no boolean, list, or date, which its type would name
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
            Func::Abs => self.certain(args.first()?).filter(number),
            Func::Size => match self.certain(args.first()?)? {
                Certain::Is(Type::String | Type::List(_) | Type::Null) => is(Type::Integer),
                _ => None,
            },
            Func::Head | Func::Last => self.element(args.first()?),
            Func::Split => takes(&string).then(|| Certain::Is(Type::List(Box::new(Type::String)))),
            Func::Keys | Func::Labels => is(Type::List(Box::new(Type::String))),
            Func::Type => is(Type::String),
            Func::Properties => is(Type::Map),
            Func::Id => None,
        }
    }

    fn certain(&self, e: &Expr) -> Option<Certain> {
        use BinaryOp as B;
        let is = |t: Type| Some(Certain::Is(t));
        let list = |t: Type| is(Type::List(Box::new(t)));
        match e {
            Expr::Null => is(Type::Null),
            Expr::Bool(_) | Expr::IsNull(..) | Expr::Exists(..) => is(Type::Boolean),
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
                (Agg::Sum, Some(x)) => self.certain(x).filter(number),
                (Agg::Min | Agg::Max, Some(x)) => self.certain(x),
                (Agg::Collect, Some(x)) => match self.certain(x)? {
                    Certain::Is(t) if scalar(&t) || t.is_temporal() => list(t),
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
        ValueType::Json => match certain {
            Certain::Is(Type::Json) => Ok(()),
            Certain::Is(Type::List(t)) if scalar(t) && **t != Type::Bytes => Ok(()),
            // an empty list, or a list that the check below reads item by item
            Certain::Is(Type::List(t)) if matches!(**t, Type::Null | Type::Any) => Ok(()),
            _ => Err(format!(
                "the property {name} takes a list of booleans, integers, floats, or strings, all of one type and with no null"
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
        ValueType::Bytes => {
            return Err(format!(
                "the property {name} is bytes, which a key of a map does not keep: pass them as a parameter of their own"
            ));
        }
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
    dangling: Vec<String>,
}

struct Writer<'a> {
    text: &'a str,
    m: &'a Mapping,
    typer: Typer<'a>,
    notices: Vec<Notice>,
    /// The parameters whose maps the writes read: whether each is a list, and the keys read.
    entries: BTreeMap<String, (bool, BTreeSet<String>)>,
}

impl<'a> Writer<'a> {
    fn refuse(&self, span: Span, fix: String) -> Error {
        syntax::refuse_with(self.text, CREATE_NODE, span, fix).into()
    }

    fn facts(&self, source: &NodeSource, span: Span) -> Result<&TableFacts, Error> {
        let table = &source.table;
        let Some(facts) = self.m.tables.get(table) else {
            return Err(self.refuse(
                span,
                format!("the table {table} is not described to the compiler, so it cannot be written (Mapping::describe)"),
            ));
        };
        if facts.view || table.eq_ignore_ascii_case(HELD) {
            return Err(self.refuse(
                span,
                format!("{table} is not an ordinary table: write to the tables behind it in SQL"),
            ));
        }
        if !facts
            .unique
            .iter()
            .any(|u| !u.is_empty() && u.iter().all(|c| has(&source.key, c)))
        {
            return Err(self.refuse(
                span,
                format!(
                    "nothing keeps the key of {table} unique, so a new row could not be told from another: run CREATE UNIQUE INDEX {} ON {}({})",
                    quote(&format!("{table}_key")),
                    quote(table),
                    source.key.iter().map(|k| quote(k)).collect::<Vec<_>>().join(", ")
                ),
            ));
        }
        Ok(facts)
    }

    fn node(&mut self, node: &'a NewNode) -> Result<Compiled, Error> {
        let m = self.m;
        let source = &m.nodes[node.source];
        let table = &source.table;
        let facts = self.facts(source, node.span)?.clone();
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
        let mut columns: Vec<Written> = Vec::new();
        let mut values = Vec::new();
        for (i, (property, value)) in node.properties.iter().enumerate() {
            let p = &source.properties[*property];
            let Some(c) = column(&p.column) else {
                return Err(self.refuse(
                    node.span,
                    format!(
                        "the table {table} has no column {}: add it, or correct the mapping",
                        p.column
                    ),
                ));
            };
            if c.generated {
                return Err(self.refuse(
                    node.span,
                    format!(
                        "the column {} of {table} is generated: leave the property {} out",
                        c.name, p.name
                    ),
                ));
            }
            if let Some(rel_type) = relationship(&p.column) {
                return Err(self.refuse(
                    node.span,
                    format!("the column {} of {table} holds the relationship {rel_type}, so it is not written as a property: leave {} out, and set the column in SQL (CREATE of a relationship is not built yet)", c.name, p.name),
                ));
            }
            if source
                .properties
                .iter()
                .any(|o| o.name != p.name && o.column.eq_ignore_ascii_case(&p.column))
                || columns
                    .iter()
                    .any(|w| w.column.eq_ignore_ascii_case(&p.column))
            {
                return Err(self.refuse(
                    node.span,
                    format!("the column {} of {table} backs more than one property: insert the row in SQL", c.name),
                ));
            }
            let held = held_value(node.var, i);
            let rules = match self.typer.entry(value) {
                Some(entry) => {
                    // SQLite does not find every such key in a JSON path
                    if entry.key.contains(|c: char| c == '"' || c == '\\' || c.is_control()) {
                        return Err(self.refuse(
                            node.span,
                            format!("the value of {} is read under a key with a quote, a backslash, or a control character: rename the key", p.name),
                        ));
                    }
                    let (_, keys) = self
                        .entries
                        .entry(entry.parameter.to_owned())
                        .or_insert((entry.list, BTreeSet::new()));
                    keys.insert(entry.key.to_owned());
                    let json = held_type(node.var, i);
                    entry_rules(p.value_type, &held, &json, &p.name, entry.key)
                }
                None => {
                    let Some(certain) = self.typer.certain(value) else {
                        return Err(self.refuse(
                            node.span,
                            format!("the statement does not fix one type for the value of {} on every row, so a boolean, a list, or a date could be written as another type: pass the value as a parameter of its own, read it from a mapped property, or read it under one key of a parameter's map, as row.id after UNWIND $rows AS row", p.name),
                        ));
                    };
                    rule(p.value_type, &certain, &held, &p.name).map(|r| vec![r])
                }
            }
            .map_err(|fix| self.refuse(node.span, fix))?;
            for r in rules {
                match r {
                    Rule::None => {}
                    Rule::Refuse(bad, fix) => values.push(check_step(refusal(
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
        for c in &facts.columns {
            if columns.iter().any(|w| w.column == c.name) {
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
                return Err(self.refuse(
                    node.span,
                    format!("the column {} of {table} holds the relationship {rel_type}, and {why}: insert the row in SQL (CREATE of a relationship is not built yet)", c.name),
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
                    format!("the key column {} of {table} is not generated: give it in the pattern, as in {{{property}: $value}}", c.name),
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
        for (c, _) in &related {
            same.push(format!("w.{} IS NULL", quote(c)));
        }
        let read_back = refusal(
            &format!(
                "a row that the statement inserted into {table} does not hold what was written: a trigger, a column's type, or another part of the schema changed or removed it; check the table's triggers and declared types"
            ),
            &format!(
                "FROM {HELD_SQL} AS h WHERE (SELECT count(*) FROM main.{} AS w WHERE {}) <> 1",
                quote(table),
                same.join(" AND ")
            ),
        );
        let dangling = dangling(m, source, &key);
        let (line, column) = node.span.line_column(self.text);
        Ok(Compiled {
            insert: Insert {
                table: table.clone(),
                columns,
                key,
                node: node_text,
                line,
                column,
            },
            values,
            read_back,
            dangling,
        })
    }
}

fn held_key(v: VarId, i: usize) -> String {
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
                    for s in &p.steps {
                        out.extend([s.rel, s.node]);
                    }
                }
            }
            Clause::Unwind { var, .. } => {
                out.insert(*var);
            }
            Clause::Search(s) => out.extend([s.node, s.score]),
            Clause::Project(p) => out.extend(p.items.iter().map(|i| i.var)),
            Clause::Create(_) => {}
        }
    }
    out
}

/// Whether a value of this type comes back from a held column as it went in.
fn holds(t: &Type) -> bool {
    let simple = |t: &Type| scalar(t) || t.is_temporal() || *t == Type::Null;
    simple(t) || matches!(t, Type::List(x) if simple(x))
}

/// The program of a write: the bound statement has one `CREATE` clause or more after its reading
/// clauses, then at most a `RETURN`.
pub(crate) fn compile(
    text_: &str,
    bound: &Bound,
    mapping: &Mapping,
    dialect: Dialect,
) -> Result<Program, Error> {
    let first = bound
        .clauses
        .iter()
        .position(|c| matches!(c, Clause::Create(_)))
        .unwrap_or(bound.clauses.len());
    let (reading, rest) = bound.clauses.split_at(first);
    let mut creates = Vec::new();
    let mut returning = None;
    for c in rest {
        match c {
            Clause::Create(nodes) if returning.is_none() => creates.push(nodes),
            Clause::Project(p) if p.last && returning.is_none() => returning = Some(p),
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
        typer: Typer::new(bound, mapping),
        notices: Vec::new(),
        entries: BTreeMap::new(),
    };
    let mut compiled = Vec::new();
    for nodes in &creates {
        let mut clause = Vec::new();
        for n in nodes.iter() {
            clause.push((n, w.node(n)?));
        }
        compiled.push(clause);
    }
    // what the RETURN reads of the rows before and after the writes
    let created: BTreeMap<VarId, &NewNode> = creates
        .iter()
        .flat_map(|c| c.iter())
        .map(|n| (n.var, n))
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
        let before = bound_by(reading);
        for v in before.iter().chain(created.keys()).copied() {
            if !read.iter().any(|e| resolve::mentions(e, v)) {
                continue;
            }
            let no = |fix: &str| w.refuse(Span::default(), fix.to_owned());
            match &bound.vars[v].kind {
                VarKind::Node { labels } => {
                    let [label] = labels.as_slice() else {
                        return Err(no(
                            "RETURN after a write reads a node of one table: match it with its labels, or RETURN its values through WITH before the CREATE",
                        ));
                    };
                    let source = &mapping.nodes[*label];
                    if source.key.len() != 1 {
                        return Err(no(
                            "RETURN after a write reads a node whose table has a key of one column: leave the node out of RETURN, and match it in a statement of its own",
                        ));
                    }
                    let held = held_key(v, 0);
                    if !created.contains_key(&v) {
                        keep.push((Keep::Key(v), held.clone()));
                        matched.push((source, held.clone()));
                    }
                    returned.push((v, held));
                }
                VarKind::Value(t) if holds(t) => {
                    let held = format!("v{v}");
                    keep.push((Keep::Value(v), held.clone()));
                    returned.push((v, held));
                }
                VarKind::Value(_) => {
                    return Err(no(
                        "RETURN after a write reads values of simple types and lists of them from before the write: RETURN this one in a statement of its own",
                    ));
                }
                VarKind::Relationship { .. } => {
                    return Err(no(
                        "RETURN after a write does not read a relationship yet: match it in a statement of its own, in the same transaction block",
                    ));
                }
            }
        }
    }
    for clause in &creates {
        for n in clause.iter() {
            for (i, (_, value)) in n.properties.iter().enumerate() {
                let list = matches!(
                    w.typer.certain(value),
                    Some(Certain::Is(Type::List(_) | Type::Json))
                );
                keep.push((Keep::Written(value, list), held_value(n.var, i)));
                if let Some(entry) = w.typer.entry(value) {
                    keep.push((Keep::EntryType(entry.base, entry.key), held_type(n.var, i)));
                }
            }
        }
    }
    let planned = plan::plan_write(
        text_,
        bound,
        mapping,
        reading,
        &keep,
        HELD,
        returning.map(|p| (p, returned.as_slice())),
    )?;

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
    steps.push(check_step(refusal(
        "a temporary table or view has the name of a mapped table: drop it, or rename it, before writing",
        &format!(
            "FROM temp.sqlite_schema WHERE type IN ('table', 'view') AND name COLLATE NOCASE IN ({names})"
        ),
    )));
    steps.extend(planned.checks.iter().cloned().map(check_step));

    let mut held: Vec<String> = vec!["one".to_owned()];
    held.extend(keep.iter().map(|(_, name)| name.clone()));
    let mut all = held.clone();
    for (_, c) in compiled.iter().flatten() {
        all.extend(c.insert.key.iter().map(|(_, k)| k.clone()));
    }
    let list = |names: &[String]| {
        names
            .iter()
            .map(|n| quote(n))
            .collect::<Vec<_>>()
            .join(", ")
    };
    // columns without a type keep every value as it is
    steps.push(execute_step(format!(
        "CREATE TEMP TABLE {} ({})",
        quote(HELD),
        list(&all)
    )));
    steps.push(Step::Execute {
        sql: format!(
            "INSERT INTO {HELD_SQL} ({}) {}",
            list(&held),
            render::render(&planned.reading, dialect)
        ),
        binds: planned.reading_binds.clone(),
    });
    for (_, c) in compiled.iter().flatten() {
        steps.extend(c.values.iter().cloned());
    }
    for clause in &compiled {
        steps.push(Step::Create(Create {
            nodes: clause.iter().map(|(_, c)| c.insert.clone()).collect(),
        }));
    }
    // the guards, over what the tables hold after every write
    for (_, c) in compiled.iter().flatten() {
        steps.push(check_step(c.read_back.clone()));
        for sql in &c.dangling {
            let step = check_step(sql.clone());
            if !steps.contains(&step) {
                steps.push(step);
            }
        }
    }
    let mut keys: BTreeMap<&str, Vec<&[(String, String)]>> = BTreeMap::new();
    for (_, c) in compiled.iter().flatten() {
        keys.entry(&c.insert.table).or_default().push(&c.insert.key);
    }
    for (table, inserts) in &keys {
        let columns: Vec<String> = (0..inserts[0].len()).map(|i| format!("c{i}")).collect();
        let selects: Vec<String> = inserts
            .iter()
            .map(|key| {
                let items: Vec<String> = key
                    .iter()
                    .zip(&columns)
                    .map(|((_, held), c)| format!("{} AS {c}", quote(held)))
                    .collect();
                format!("SELECT {} FROM {HELD_SQL}", items.join(", "))
            })
            .collect();
        // a trigger that removes a new row lets SQLite give its rowid to the next one
        steps.push(check_step(refusal(
            &format!("two nodes that the statement created in {table} ended with one key: a trigger removed a row; check the table's triggers"),
            &format!(
                "FROM ({}) GROUP BY {} HAVING count(*) > 1",
                selects.join(" UNION ALL "),
                columns.join(", ")
            ),
        )));
    }
    for (source, held) in matched {
        let key = [(source.key[0].clone(), held.clone())];
        steps.push(check_step(refusal(
            &format!("a node of {} that the statement matched is gone after its writes: check the table's triggers", source.table),
            &format!(
                "FROM {HELD_SQL} AS h WHERE h.{} IS NOT NULL AND NOT EXISTS \
                 (SELECT 1 FROM main.{} AS w WHERE {})",
                quote(&held),
                quote(&source.table),
                same_key("w", &key)
            ),
        )));
    }
    let tables: Vec<String> = keys.keys().map(|t| text(t)).collect();
    // HumemDB's own triggers keep its search tables, and are not named
    steps.push(Step::Notice {
        sql: format!(
            "SELECT 'the table ' || tbl_name || ' has the trigger ' || name || \
             ', which may run with this write: its work is not part of the statement' \
             FROM (SELECT type, name, tbl_name FROM main.sqlite_schema \
             UNION ALL SELECT type, name, tbl_name FROM temp.sqlite_schema) \
             WHERE type = 'trigger' AND name NOT LIKE 'humemdb\\_%' ESCAPE '\\' \
             AND tbl_name COLLATE NOCASE IN ({}) ORDER BY tbl_name, name",
            tables.join(", ")
        ),
    });
    let mut binds: Vec<Bind> = planned.reading_binds.clone();
    if let Some((plan, b)) = &planned.returning {
        steps.push(Step::Query {
            sql: render::render(plan, dialect),
            binds: b.clone(),
        });
        binds.extend(b.iter().cloned());
    }
    steps.push(execute_step(format!("DROP TABLE {HELD_SQL}")));

    let parameters = bound
        .parameters
        .iter()
        .map(|name| Parameter {
            name: name.clone(),
            json: binds.iter().any(|b| b.parameter == *name && b.json),
            // a SKIP or LIMIT takes an integer, so such a parameter is no map
            check: if bound.count_parameters.contains(name) {
                Some(ParameterCheck::NonNegativeInteger)
            } else {
                w.entries
                    .get(name)
                    .map(|(list, keys)| ParameterCheck::MapEntries {
                        list: *list,
                        keys: keys.iter().cloned().collect(),
                        feature: CREATE_NODE,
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
    Ok(Program {
        steps,
        parameters,
        columns: bound
            .columns(mapping)
            .into_iter()
            .map(|(name, ty)| crate::Column { name, ty })
            .collect(),
        access: Access::Write,
        notes,
    })
}
