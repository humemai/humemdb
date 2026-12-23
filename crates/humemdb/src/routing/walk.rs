//! The walk over the tree. It carries its depth and gives up at `MAX_DEPTH`.
use std::collections::BTreeSet;

use sqlite3_parser::ast::{
    As, Expr, FromClause, FunctionCallOrder, FunctionTail, JoinConstraint, JoinOperator, JoinType,
    Literal, OneSelect, Over, ResultColumn, Select, SelectTable, UnaryOperator,
};

use super::{
    rules::{self, Arg, Operand},
    scope::{Alias, Catalog, Clause, Col, Scope, Source},
    types::{Ex, T},
};
use crate::Value;

/// Deeper than this, the statement stays on SQLite (part 1's limit).
pub const MAX_DEPTH: usize = 200;
const TOO_DEEP: &str = "nested too deeply to type";

#[derive(Debug, Default)]
pub struct Typed {
    /// The result columns.
    pub columns: Vec<Col>,
    /// The expressions typed.
    pub expressions: usize,
    /// Why some expression has no type: one entry for each cause, where the unknown begins.
    pub unknowns: BTreeSet<String>,
    pub refusals: Vec<String>,
    /// Names of the columns under a `sum` that are INTEGER (for the token rules on integer sums).
    pub int_sums: BTreeSet<String>,
    pub deepest: usize,
}

/// The CTEs in sight; `None` while its own body is walked (a recursive reference).
type Ctes = Vec<(String, Option<Vec<Col>>)>;
type R<T> = Result<T, String>;

pub struct Walk<'c> {
    catalog: &'c Catalog,
    params: &'c [Value],
    out: Typed,
}

/// The name without its quotes, lowercase.
fn name_of(raw: &str) -> String {
    let b = raw.as_bytes();
    let inner = match (b.first(), raw.len()) {
        (Some(b'"'), 2..) => raw[1..raw.len() - 1].replace("\"\"", "\""),
        (Some(b'`'), 2..) => raw[1..raw.len() - 1].replace("``", "`"),
        (Some(b'['), 2..) => raw[1..raw.len() - 1].to_string(),
        (Some(b'\''), 2..) => raw[1..raw.len() - 1].replace("''", "'"),
        _ => raw.to_string(),
    };
    // as SQLite matches names, and `lower()` in the catalog: ASCII only
    inner.to_ascii_lowercase()
}

fn quoted(raw: &str) -> bool {
    raw.starts_with(['"', '`', '[', '\''])
}

fn alias_of(a: &Option<As<'_>>) -> Option<String> {
    a.as_ref().map(|a| match a {
        As::As(n) | As::Elided(n) => name_of(n.0),
    })
}

/// The expression without brackets around it.
fn unbracketed<'a, 'b>(mut e: &'a Expr<'b>) -> &'a Expr<'b> {
    while let Expr::Parenthesized(v) = e
        && v.len() == 1
    {
        e = &v[0];
    }
    e
}

/// The expression without brackets around it and signs before it.
fn bare<'a, 'b>(mut e: &'a Expr<'b>) -> &'a Expr<'b> {
    loop {
        e = match e {
            Expr::Parenthesized(v) if v.len() == 1 => &v[0],
            Expr::Unary(UnaryOperator::Negative | UnaryOperator::Positive, x) => x,
            _ => return e,
        };
    }
}

fn operand(e: &Expr<'_>, ex: Ex) -> Operand {
    let exact = match bare(e) {
        Expr::Literal(Literal::Numeric(_)) | Expr::Variable(_) => true,
        Expr::FunctionCall { name, .. } | Expr::FunctionCallStar { name, .. } => {
            name_of(name.0) == "count"
        }
        _ => false,
    };
    Operand { ex, exact }
}

fn parameter(p: &Value) -> Ex {
    match p {
        Value::Integer(_) => Ex::new(T::Integer, false),
        Value::Boolean(_) => Ex {
            cond: true,
            ..Ex::new(T::Integer, false)
        },
        Value::Real(_) => Ex::new(T::Real, false),
        Value::Text(_) | Value::Date(_) | Value::DateTime(_) => Ex::new(T::Text, false),
        Value::Blob(_) => Ex::new(T::Blob, false),
        Value::Null => Ex::new(T::Null, true),
        // no SQL value: the statement cannot be bound
        Value::List(_) | Value::Map(_) | Value::Entity(_) => Ex::UNKNOWN,
    }
}

impl<'c> Walk<'c> {
    pub fn new(catalog: &'c Catalog, params: &'c [Value]) -> Self {
        Walk {
            catalog,
            params,
            out: Typed::default(),
        }
    }

    pub fn statement(mut self, s: &Select<'_>) -> R<Typed> {
        self.out.columns = self.select(s, None, &Vec::new(), 0)?;
        Ok(self.out)
    }

    fn enter(&mut self, depth: usize) -> R<usize> {
        let d = depth + 1;
        if d > MAX_DEPTH {
            return Err(TOO_DEEP.into());
        }
        self.out.deepest = self.out.deepest.max(d);
        Ok(d)
    }

    fn unknown(&mut self, why: impl Into<String>) -> Ex {
        self.out.unknowns.insert(why.into());
        Ex::UNKNOWN
    }

    fn select(
        &mut self,
        s: &Select<'_>,
        outer: Option<&Scope<'_>>,
        ctes: &Ctes,
        depth: usize,
    ) -> R<Vec<Col>> {
        self.query(s, outer, ctes, depth, None)
    }

    /// `own` is set for the body of a CTE, with the CTE's column names: the last of `ctes` is then
    /// the CTE itself, and the arms after the first read the types of the first.
    fn query(
        &mut self,
        s: &Select<'_>,
        outer: Option<&Scope<'_>>,
        ctes: &Ctes,
        depth: usize,
        own: Option<Option<&[String]>>,
    ) -> R<Vec<Col>> {
        let depth = self.enter(depth)?;
        let own_at = ctes.len().saturating_sub(1);
        let mut ctes = ctes.clone();
        if let Some(with) = &s.with {
            for cte in with.ctes {
                let name = name_of(cte.tbl_name.0);
                let names: Option<Vec<String>> = cte
                    .columns
                    .map(|c| c.iter().map(|c| name_of(c.col_name.0)).collect());
                ctes.push((name, None));
                let mut cols =
                    self.query(cte.select, outer, &ctes, depth, Some(names.as_deref()))?;
                if let Some(names) = &names {
                    for (c, n) in cols.iter_mut().zip(names) {
                        c.name.clone_from(n);
                    }
                }
                ctes.last_mut().expect("just pushed").1 = Some(cols);
            }
        }
        let compound = s.body.compounds.is_some();
        // with a compound select, ORDER BY names result columns, not the sources of one arm
        let order = (!compound).then_some(s);
        let (mut cols, _) = self.one(&s.body.select, outer, &ctes, depth, order)?;
        if let Some(names) = own
            && compound
            && !cols.is_empty()
        {
            let mut first = cols.clone();
            for (c, n) in first.iter_mut().zip(names.into_iter().flatten()) {
                c.name.clone_from(n);
            }
            ctes[own_at].1 = Some(first);
        }
        for c in s.body.compounds.iter().flatten() {
            let (arm, _) = self.one(&c.select, outer, &ctes, depth, None)?;
            for (a, b) in cols.iter_mut().zip(&arm) {
                let joined = a.ex.join(b.ex);
                if joined.t == T::Unknown && a.ex.t != T::Unknown && b.ex.t != T::Unknown {
                    self.unknown("arms of a compound select with different types");
                }
                a.ex = joined;
            }
        }
        if compound {
            // ORDER BY of a compound select names result columns
            let aliases = cols
                .iter()
                .map(|c| Alias {
                    name: c.name.clone(),
                    ex: c.ex,
                    counts: false,
                    same: false,
                })
                .collect();
            let scope = Scope {
                aliases,
                parent: outer,
                ..Scope::default()
            };
            for term in s.order_by.into_iter().flatten() {
                let clause = match &term.expr {
                    Expr::Id(_) => Clause::OrderTerm,
                    _ => Clause::OrderExpr,
                };
                self.expr(&term.expr, &scope, &ctes, clause, depth)?;
            }
        }
        if let Some(limit) = s.limit {
            let scope = Scope {
                parent: outer,
                ..Scope::default()
            };
            self.expr(&limit.expr, &scope, &ctes, Clause::Select, depth)?;
            if let Some(o) = &limit.offset {
                self.expr(o, &scope, &ctes, Clause::Select, depth)?;
            }
        }
        Ok(cols)
    }

    /// One `SELECT` core, with the `ORDER BY` of `order` when it belongs to it.
    fn one(
        &mut self,
        s: &OneSelect<'_>,
        outer: Option<&Scope<'_>>,
        ctes: &Ctes,
        depth: usize,
        order: Option<&Select<'_>>,
    ) -> R<(Vec<Col>, ())> {
        let depth = self.enter(depth)?;
        let (columns, from, where_clause, group_by, having, window_clause) = match s {
            OneSelect::Select {
                columns,
                from,
                where_clause,
                group_by,
                having,
                window_clause,
                ..
            } => (columns, from, where_clause, group_by, having, window_clause),
            OneSelect::Values(rows) => {
                let scope = Scope {
                    parent: outer,
                    ..Scope::default()
                };
                let mut cols: Vec<Col> = Vec::new();
                for row in rows.iter() {
                    for (i, e) in row.iter().enumerate() {
                        let ex = self.expr(e, &scope, ctes, Clause::Select, depth)?;
                        match cols.get_mut(i) {
                            Some(c) => c.ex = c.ex.join(ex),
                            None => cols.push(Col {
                                name: format!("column{}", i + 1),
                                ex,
                                faithful: true,
                            }),
                        }
                    }
                }
                return Ok((cols, ()));
            }
        };
        let mut scope = Scope {
            parent: outer,
            ..Scope::default()
        };
        let mut on = Vec::new();
        if let Some(from) = from {
            self.from(from, outer, ctes, depth, &mut scope.sources, &mut on)?;
        }
        for e in on {
            let ex = self.expr(e, &scope, ctes, Clause::From, depth)?;
            rules::condition(ex, &mut self.out.refusals);
        }
        let mut cols = Vec::new();
        for column in columns.iter() {
            match column {
                ResultColumn::Star | ResultColumn::TableStar(_) => {
                    let only = match column {
                        ResultColumn::TableStar(n) => Some(name_of(n.0)),
                        _ => None,
                    };
                    for source in &scope.sources {
                        if only.is_some() && source.name != only {
                            continue;
                        }
                        if source.open {
                            self.unknown("`*` of a source whose columns are not known");
                            self.out.refusals.push("`*` of unknown columns".into());
                        }
                        for c in &source.cols {
                            if !c.faithful {
                                self.out.refusals.push(
                                    "`*` includes a column of another type in the copy".into(),
                                );
                            }
                            if c.ex.t == T::Unknown {
                                self.unknown(if c.faithful {
                                    "a column of a subquery or CTE that is unknown inside it"
                                } else {
                                    "a column without a faithful declared type (none, DATE, NUMERIC, BOOLEAN)"
                                });
                            }
                            self.out.expressions += 1;
                            cols.push(c.clone());
                        }
                    }
                }
                ResultColumn::Expr(e, alias) => {
                    let ex = self.expr(e, &scope, ctes, Clause::Select, depth)?;
                    let column = match unbracketed(e) {
                        Expr::Id(i) => Some(name_of(i.0)),
                        Expr::Qualified(_, n) | Expr::DoublyQualified(_, _, n) => {
                            Some(name_of(n.0))
                        }
                        _ => None,
                    };
                    let name = match alias_of(alias) {
                        Some(a) => {
                            let counts = matches!(e, Expr::FunctionCall { name, .. } | Expr::FunctionCallStar { name, .. }
                                if matches!(name_of(name.0).as_str(), "count" | "sum" | "avg"));
                            let same = column.as_deref() == Some(a.as_str());
                            scope.aliases.push(Alias {
                                name: a.clone(),
                                ex,
                                counts,
                                same,
                            });
                            a
                        }
                        None => column.unwrap_or_else(|| "?".into()),
                    };
                    cols.push(Col {
                        name,
                        ex,
                        faithful: true,
                    });
                }
            }
        }
        if let Some(e) = where_clause {
            let ex = self.expr(e, &scope, ctes, Clause::Where, depth)?;
            rules::condition(ex, &mut self.out.refusals);
        }
        for e in group_by.iter().flat_map(|g| g.iter()) {
            self.expr(e, &scope, ctes, Clause::Group, depth)?;
        }
        if let Some(e) = having {
            let ex = self.expr(e, &scope, ctes, Clause::Having, depth)?;
            rules::condition(ex, &mut self.out.refusals);
        }
        for w in window_clause.iter().flat_map(|w| w.iter()) {
            for e in w.window.partition_by.iter().flat_map(|p| p.iter()) {
                self.expr(e, &scope, ctes, Clause::Select, depth)?;
            }
            for t in w.window.order_by.iter().flat_map(|p| p.iter()) {
                self.expr(&t.expr, &scope, ctes, Clause::Select, depth)?;
            }
        }
        for term in order.and_then(|s| s.order_by).into_iter().flatten() {
            let clause = match &term.expr {
                Expr::Id(_) => Clause::OrderTerm,
                _ => Clause::OrderExpr,
            };
            self.expr(&term.expr, &scope, ctes, clause, depth)?;
        }
        Ok((cols, ()))
    }

    /// The sources of a `FROM` clause, and its `ON` conditions, which are typed once all sources are in.
    fn from<'e, 'b>(
        &mut self,
        from: &'e FromClause<'b>,
        outer: Option<&Scope<'_>>,
        ctes: &Ctes,
        depth: usize,
        sources: &mut Vec<Source>,
        on: &mut Vec<&'e Expr<'b>>,
    ) -> R<()> {
        let depth = self.enter(depth)?;
        let start = sources.len();
        if let Some(t) = from.select {
            self.table(t, outer, ctes, depth, sources, on)?;
        }
        for join in from.joins.iter().flatten() {
            let before = sources.len();
            self.table(&join.table, outer, ctes, depth, sources, on)?;
            let kind = match join.operator {
                JoinOperator::TypedJoin(Some(k)) => k,
                _ => JoinType::empty(),
            };
            let nullable = |s: &mut [Source]| {
                for c in s.iter_mut().flat_map(|s| s.cols.iter_mut()) {
                    c.ex.null = true;
                }
            };
            if kind.contains(JoinType::LEFT) {
                nullable(&mut sources[before..]);
            }
            if kind.contains(JoinType::RIGHT) {
                nullable(&mut sources[start..before]);
            }
            match &join.constraint {
                Some(JoinConstraint::On(e)) => on.push(e),
                // a node without a rule means SQLite
                Some(JoinConstraint::Using(_)) => {
                    self.out
                        .refusals
                        .push("`JOIN ... USING` has no rule".into());
                }
                None => {}
            }
        }
        Ok(())
    }

    fn table<'e, 'b>(
        &mut self,
        t: &'e SelectTable<'b>,
        outer: Option<&Scope<'_>>,
        ctes: &Ctes,
        depth: usize,
        sources: &mut Vec<Source>,
        on: &mut Vec<&'e Expr<'b>>,
    ) -> R<()> {
        match t {
            SelectTable::Table(q, alias, _) => {
                let table = name_of(q.name.0);
                let cte = q
                    .db_name
                    .is_none()
                    .then(|| ctes.iter().rev().find(|c| c.0 == table))
                    .flatten();
                let found = match cte {
                    Some(c) => c.1.clone(),
                    None => self.catalog.tables.get(&table).cloned(),
                };
                let open = found.is_none();
                if open {
                    self.unknown(if cte.is_some() {
                        "a recursive CTE's reference to itself"
                    } else {
                        "a name that is no table of the schema (a view, a virtual table)"
                    });
                }
                sources.push(Source {
                    name: Some(alias_of(alias).unwrap_or(table)),
                    cols: found.unwrap_or_default(),
                    open,
                });
            }
            SelectTable::TableCall(q, args, alias) => {
                let scope = Scope {
                    parent: outer,
                    sources: sources.clone(),
                    ..Scope::default()
                };
                for e in args.iter().flat_map(|a| a.iter()) {
                    self.expr(e, &scope, ctes, Clause::From, depth)?;
                }
                let name = name_of(q.name.0);
                self.unknown(format!("the table function `{name}`"));
                sources.push(Source {
                    name: Some(alias_of(alias).unwrap_or(name)),
                    cols: Vec::new(),
                    open: true,
                });
            }
            SelectTable::Select(s, alias) => {
                let cols = self.select(s, outer, ctes, depth)?;
                sources.push(Source {
                    name: alias_of(alias),
                    cols,
                    open: false,
                });
            }
            SelectTable::Sub(from, _) => self.from(from, outer, ctes, depth, sources, on)?,
        }
        Ok(())
    }

    fn column(&mut self, table: Option<&str>, raw: &str, scope: &Scope<'_>, clause: Clause) -> Ex {
        let name = name_of(raw);
        let mut at = Some(scope);
        let mut inner = true;
        while let Some(s) = at {
            let found = s.column(table, &name).cloned();
            let alias = table
                .is_none()
                .then(|| s.aliases.iter().find(|a| a.name == name))
                .flatten()
                .cloned();
            // ORDER BY takes a lone name as the result column first
            if clause == Clause::OrderTerm
                && inner
                && let Some(a) = &alias
            {
                return a.ex;
            }
            if let Some(c) = found {
                if !c.faithful {
                    self.out.refusals.push(format!(
                        "column `{name}` is held in the copy with another type"
                    ));
                    return self.unknown(
                        "a column without a faithful declared type (none, DATE, NUMERIC, BOOLEAN)",
                    );
                }
                // a numeric column that is also a result name: where the two engines could differ
                if let Some(a) = alias
                    && !a.same
                    && c.ex.number()
                    && clause != Clause::Select
                    && !(a.counts && clause == Clause::Where && inner)
                {
                    self.out
                        .refusals
                        .push(format!("`{name}` is both a result name and a column"));
                }
                if c.ex.t == T::Unknown {
                    return self.unknown("a column of a subquery or CTE that is unknown inside it");
                }
                return c.ex;
            }
            if let Some(a) = alias
                && clause != Clause::Select
            {
                return a.ex;
            }
            // a source whose columns are not known may hold the name, before any scope around it
            if s.sources.iter().any(|source| source.open) {
                return Ex::UNKNOWN;
            }
            at = s.parent;
            inner = false;
        }
        // a subquery's column without a name of its own (`?`) may be the one that is meant
        let unnamed = scope
            .sources
            .iter()
            .any(|s| s.cols.iter().any(|c| c.name == "?"));
        if table.is_none() && raw.starts_with('"') && !scope.open() && !unnamed {
            // SQLite reads an unknown double-quoted name as a string
            return Ex::new(T::Text, false);
        }
        if table.is_none() && (name == "true" || name == "false") {
            return Ex {
                cond: true,
                ..Ex::new(T::Integer, false)
            };
        }
        if matches!(name.as_str(), "rowid" | "_rowid_" | "oid") {
            return Ex::new(T::Integer, true);
        }
        if scope.open() {
            // the source that is not known is already counted
            return Ex::UNKNOWN;
        }
        self.unknown("a name that no source declares")
    }

    fn list(
        &mut self,
        items: &[Expr<'_>],
        scope: &Scope<'_>,
        ctes: &Ctes,
        clause: Clause,
        depth: usize,
    ) -> R<Vec<Ex>> {
        items
            .iter()
            .map(|e| self.expr(e, scope, ctes, clause, depth))
            .collect()
    }

    fn tail(
        &mut self,
        t: &FunctionTail<'_>,
        scope: &Scope<'_>,
        ctes: &Ctes,
        clause: Clause,
        depth: usize,
    ) -> R<()> {
        if let Some(e) = t.filter_clause {
            let ex = self.expr(e, scope, ctes, clause, depth)?;
            rules::condition(ex, &mut self.out.refusals);
        }
        if let Some(Over::Window(w)) = t.over_clause {
            for e in w.partition_by.iter().flat_map(|p| p.iter()) {
                self.expr(e, scope, ctes, clause, depth)?;
            }
            for s in w.order_by.iter().flat_map(|p| p.iter()) {
                self.expr(&s.expr, scope, ctes, clause, depth)?;
            }
        }
        Ok(())
    }

    fn expr(
        &mut self,
        e: &Expr<'_>,
        scope: &Scope<'_>,
        ctes: &Ctes,
        clause: Clause,
        depth: usize,
    ) -> R<Ex> {
        let depth = self.enter(depth)?;
        // a name inside a larger ORDER BY expression is not a lone term
        let inner = if clause == Clause::OrderTerm {
            Clause::OrderExpr
        } else {
            clause
        };
        macro_rules! typed {
            ($e:expr) => {
                self.expr($e, scope, ctes, inner, depth)?
            };
        }
        let ex = match e {
            Expr::Id(i) => self.column(None, i.0, scope, clause),
            Expr::Name(n) => self.column(None, n.0, scope, clause),
            Expr::Qualified(t, n) => self.column(Some(&name_of(t.0)), n.0, scope, inner),
            Expr::DoublyQualified(_, t, n) => self.column(Some(&name_of(t.0)), n.0, scope, inner),
            Expr::Literal(l) => match l {
                Literal::Numeric(n) if n.contains(['.', 'e', 'E']) && !n.starts_with("0x") => {
                    Ex::new(T::Real, false)
                }
                Literal::Numeric(n) if n.parse::<i64>().is_ok() || n.starts_with("0x") => {
                    Ex::new(T::Integer, false)
                }
                Literal::Numeric(_) => Ex::new(T::Real, false),
                Literal::String(_) | Literal::Keyword(_) => Ex::new(T::Text, false),
                Literal::Blob(_) => Ex::new(T::Blob, false),
                Literal::Null => Ex::new(T::Null, true),
                Literal::CurrentDate | Literal::CurrentTime | Literal::CurrentTimestamp => {
                    Ex::new(T::Text, false)
                }
            },
            Expr::Variable(_) => {
                // the tree has no positions, and the walk is not in the order of the text: a `?` has a
                // type only when all parameters have the same one
                let all: Vec<Ex> = self.params.iter().map(parameter).collect();
                match all.first() {
                    Some(first) if all.iter().all(|p| p.t == first.t && p.cond == first.cond) => {
                        all.into_iter().reduce(Ex::join).expect("one at least")
                    }
                    _ => self.unknown("parameters of different types, or without a value"),
                }
            }
            Expr::Parenthesized(v) => {
                let all = self.list(v, scope, ctes, inner, depth)?;
                if all.len() == 1 {
                    all[0]
                } else {
                    self.unknown("a row value")
                }
            }
            Expr::Unary(op, x) => {
                let x = typed!(x);
                let ex = rules::unary(*op, x, &mut self.out.refusals);
                if ex.t == T::Unknown && x.t != T::Unknown {
                    self.unknown("a sign before a text or a blob");
                }
                ex
            }
            Expr::Binary(l, op, r) => {
                let a = typed!(l);
                let b = typed!(r);
                let ex = rules::binary(*op, operand(l, a), operand(r, b), &mut self.out.refusals);
                if ex.t == T::Unknown && a.t != T::Unknown && b.t != T::Unknown {
                    self.unknown("arithmetic on a text or a blob, or `->>`");
                }
                ex
            }
            Expr::Between {
                lhs, start, end, ..
            } => {
                let parts = [
                    operand(lhs, typed!(lhs)),
                    operand(start, typed!(start)),
                    operand(end, typed!(end)),
                ];
                rules::between(parts, &mut self.out.refusals);
                Ex::condition(parts.iter().any(|p| p.ex.null))
            }
            Expr::InList { lhs, rhs, .. } => {
                let l = typed!(lhs);
                let mut items = Vec::new();
                let mut columns = false;
                for i in rhs.iter().flat_map(|r| r.iter()) {
                    let ex = typed!(i);
                    columns |= matches!(
                        bare(i),
                        Expr::Id(_) | Expr::Qualified(..) | Expr::DoublyQualified(..)
                    );
                    items.push(operand(i, ex));
                }
                rules::in_list(operand(lhs, l), &items, columns, &mut self.out.refusals);
                Ex::condition(l.null || items.iter().any(|i| i.ex.null))
            }
            Expr::InSelect { lhs, rhs, .. } => {
                let l = typed!(lhs);
                let cols = self.select(rhs, Some(scope), ctes, depth)?;
                let r = cols.first().map_or(Ex::UNKNOWN, |c| c.ex);
                if cols.len() == 1 {
                    rules::comparison(
                        operand(lhs, l),
                        Operand {
                            ex: r,
                            exact: false,
                        },
                        &mut self.out.refusals,
                    );
                } else {
                    self.out
                        .refusals
                        .push("IN of a subquery of several columns".into());
                }
                Ex::condition(l.null || r.null)
            }
            Expr::InTable { lhs, args, .. } => {
                typed!(lhs);
                for a in args.iter().flat_map(|a| a.iter()) {
                    typed!(a);
                }
                self.out.refusals.push("IN of a table".into());
                Ex::condition(true)
            }
            Expr::Exists(s) => {
                self.select(s, Some(scope), ctes, depth)?;
                Ex::condition(false)
            }
            Expr::Subquery(s) => {
                let cols = self.select(s, Some(scope), ctes, depth)?;
                match cols.as_slice() {
                    // no row gives NULL
                    [c] => Ex { null: true, ..c.ex },
                    _ => self.unknown("a row value"),
                }
            }
            Expr::IsNull(x) | Expr::NotNull(x) => {
                typed!(x);
                Ex::condition(false)
            }
            Expr::Like {
                lhs, rhs, escape, ..
            } => {
                let a = typed!(lhs);
                let b = typed!(rhs);
                if let Some(x) = escape {
                    typed!(x);
                }
                Ex::condition(a.null || b.null)
            }
            Expr::Case {
                base,
                when_then_pairs,
                else_expr,
            } => {
                if let Some(x) = base {
                    typed!(x);
                }
                let mut arms: Option<Ex> = None;
                for (when, then) in when_then_pairs.iter() {
                    typed!(when);
                    let t = typed!(then);
                    arms = Some(arms.map_or(t, |a| a.join(t)));
                }
                let other = match else_expr {
                    Some(x) => typed!(x),
                    None => Ex::new(T::Null, true),
                };
                let ex = arms.map_or(other, |a| a.join(other));
                if ex.t == T::Unknown {
                    self.unknown("`CASE` with arms of different types");
                }
                ex
            }
            Expr::Cast { expr, type_name } => {
                let x = typed!(expr);
                let t = type_name.as_ref().map(|t| super::types::column(t.name).t);
                match t {
                    Some(t @ (T::Integer | T::Real | T::Text | T::Blob)) => Ex::new(t, x.null),
                    _ => self.unknown("`CAST` to a type that is not INTEGER, REAL, TEXT, or BLOB"),
                }
            }
            Expr::Collate(x, _) => typed!(x),
            Expr::Raise(..) => self.unknown("`RAISE`"),
            Expr::FunctionCallStar { name, filter_over } => {
                if let Some(t) = filter_over {
                    self.tail(t, scope, ctes, inner, depth)?;
                }
                rules::function(&name_of(name.0), &[])
            }
            Expr::FunctionCall {
                name,
                distinctness,
                args,
                order_by,
                filter_over,
            } => {
                let name = name_of(name.0);
                let mut typed_args = Vec::new();
                for a in args.iter().flat_map(|a| a.iter()) {
                    let ex = typed!(a);
                    // `exact_form` and the integer-sum rules see only a name without quotes
                    typed_args.push(Arg {
                        ex,
                        bare_column: matches!(a, Expr::Id(i) if !quoted(i.0)),
                    });
                }
                if let Some(FunctionCallOrder::SortList(s)) = order_by {
                    for s in s.iter() {
                        typed!(&s.expr);
                    }
                }
                if let Some(t) = filter_over {
                    self.tail(t, scope, ctes, inner, depth)?;
                }
                if name == "sum"
                    && let Some([Expr::Id(i)]) = args
                    && typed_args[0].bare_column
                    && typed_args[0].ex.number()
                    && typed_args[0].ex.t == T::Integer
                {
                    self.out.int_sums.insert(name_of(i.0));
                }
                rules::aggregate(
                    &name,
                    &typed_args,
                    distinctness.is_some(),
                    &mut self.out.refusals,
                );
                let ex = rules::function(&name, &typed_args);
                if ex.t == T::Unknown && typed_args.iter().all(|a| a.ex.t != T::Unknown) {
                    let mixes =
                        matches!(name.as_str(), "coalesce" | "ifnull" | "iif" | "min" | "max");
                    self.unknown(if mixes {
                        format!("`{name}` of values of different types")
                    } else {
                        format!("the function `{name}`")
                    });
                }
                ex
            }
        };
        self.out.expressions += 1;
        Ok(ex)
    }
}
