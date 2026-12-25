//! `advise` (#901): which index would serve a statement. Nothing is created in the database.
//!
//! The method is that of SQLite's `sqlite3_expert`: make each candidate index on a copy of the
//! schema, with no rows, and keep it only when `EXPLAIN QUERY PLAN` on the copy uses it. The
//! extension itself is not used: it learns what a statement filters from the column constraints
//! of virtual tables, so it suggests nothing for `json_extract(doc, '$.user')` or `lower(name)`.

use std::cmp::Reverse;

use fallible_iterator::FallibleIterator as _;
use humemdb_cypher::{Access, Step, open_graph, write};
use sqlite3_parser::{
    Bump,
    ast::{
        As, Cmd, Expr, FromClause, InsertBody, JoinConstraint, OneSelect, Operator, ResultColumn,
        Select, SelectTable, SortOrder, Stmt,
    },
    dialect::TokenType,
    lexer::{
        Scanner,
        sql::{Parser, Tokenizer},
    },
};

use crate::{
    Connection, Database, Error, OwnedTransaction, Result, Rows, Shared, Transaction, Value,
    WriteHost, pgvector, register_functions, register_vec1, value_type, vector_sql,
};

impl Database {
    /// The indexes that would serve a SQL or Cypher statement, one row each, with the columns
    /// `action` (`create index`, or `rewrite` when an index exists and the statement is written
    /// with another expression), `statement` (SQL to run as it is: the `CREATE INDEX`, or the
    /// statement written so that the index serves it), and `why`. No rows: nothing to suggest.
    ///
    /// The statement is not run and nothing is created: each suggestion was tried on a copy of
    /// the schema, without the rows, and SQLite's plan there uses it. Whether an index is worth
    /// what it costs every write is the caller's choice. `params` are those of a Cypher
    /// statement, as [`Database::explain`] reads them; a SQL statement needs none.
    pub fn advise(&self, statement: &str, params: &[(&str, Value)]) -> Result<Rows> {
        let sh = &*self.shared;
        self.on_writer(|c| c.advise(sh, statement, params))
    }
}

impl Transaction<'_> {
    /// [`Database::advise`], with the schema as the transaction sees it.
    pub fn advise(&self, statement: &str, params: &[(&str, Value)]) -> Result<Rows> {
        self.conn.block_open()?;
        self.conn.advise(self.shared, statement, params)
    }
}

impl OwnedTransaction {
    /// [`Database::advise`], as [`Transaction::advise`].
    pub fn advise(&self, statement: &str, params: &[(&str, Value)]) -> Result<Rows> {
        self.held().advise(statement, params)
    }
}

struct Advice {
    action: &'static str,
    statement: String,
    why: String,
}

impl Connection {
    fn advise(&self, sh: &Shared, statement: &str, params: &[(&str, Value)]) -> Result<Rows> {
        crate::check_params(params)?;
        let copy = self.schema_copy()?;
        let mut found = Vec::new();
        if is_sql(statement) {
            let sql = pgvector(statement)?;
            // a statement that SQLite refuses is an error here too
            plan(&copy, &sql)?;
            examine(&copy, &sql, true, &mut found)?;
        } else {
            let version = self.mapping_version(sh)?;
            let types = params
                .iter()
                .map(|(n, v)| ((*n).to_owned(), value_type(v)))
                .collect();
            let program = self.compile(sh, statement, &types, version, false)?;
            if program.access != Access::Schema {
                for step in &program.steps {
                    let sqls: Vec<&str> = match step {
                        Step::Query { sql, .. }
                        | Step::Execute { sql, .. }
                        | Step::Check { sql, .. } => vec![sql],
                        Step::Choose(c) => vec![&c.probe, &c.scan],
                        Step::Delete(d) => d.removals.iter().map(|r| r.sql.as_str()).collect(),
                        // the temporary tables that hold the rows of a write, for the steps after
                        Step::Hold { columns } => {
                            write::hold(&mut WriteHost(&copy), columns)?;
                            Vec::new()
                        }
                        Step::Gone { columns } => {
                            write::hold_gone(&mut WriteHost(&copy), columns)?;
                            Vec::new()
                        }
                        _ => Vec::new(),
                    };
                    for sql in sqls {
                        if plan(&copy, sql).is_ok() {
                            examine(&copy, sql, false, &mut found)?;
                        }
                    }
                }
            }
        }
        let columns: std::sync::Arc<[String]> =
            ["action", "statement", "why"].map(str::to_owned).into();
        let mut rows = Rows::with_columns(columns);
        for a in found {
            for v in [a.action, &a.statement, &a.why] {
                rows.push_value(Value::from(v))?;
            }
            rows.end_row()?;
        }
        Ok(rows)
    }

    /// A database in memory with the tables, indexes, and views of this one, no rows, and the
    /// statistics of `ANALYZE`, so that SQLite plans on it as it does here.
    fn schema_copy(&self) -> Result<rusqlite::Connection> {
        let copy = rusqlite::Connection::open_in_memory()?;
        register_vec1(&copy)?;
        register_functions(&copy)?;
        vector_sql::register(&copy)?;
        // `main` first: an index names its table alone, which is the temporary one when there is one
        for schema in ["main", "temp"] {
            let mut st = self.conn.prepare(&format!(
                "SELECT sql FROM {schema}.sqlite_schema WHERE sql IS NOT NULL \
                 AND type IN ('table', 'index', 'view') \
                 ORDER BY type = 'view', type = 'index', rowid"
            ))?;
            let mut found = st.query([])?;
            while let Some(row) = found.next()? {
                // what cannot be made again (a shadow table of a virtual table, which is made
                // with it, or `sqlite_sequence`) is left out
                let mut sql: String = row.get(0)?;
                // SQLite stores `CREATE TEMP TABLE` as `CREATE TABLE`
                if schema == "temp" {
                    for kind in ["TABLE", "VIEW"] {
                        if let Some(rest) = sql.strip_prefix(&format!("CREATE {kind} ")) {
                            sql = format!("CREATE TEMP {kind} {rest}");
                        }
                    }
                }
                let _ = copy.execute_batch(&sql);
            }
        }
        let analyzed: bool = self.conn.query_row(
            "SELECT count(*) FROM main.sqlite_schema WHERE name = 'sqlite_stat1'",
            [],
            |r| r.get(0),
        )?;
        if analyzed {
            copy.execute_batch("ANALYZE sqlite_schema")?;
            let mut st = self
                .conn
                .prepare("SELECT tbl, idx, stat FROM main.sqlite_stat1")?;
            let mut found = st.query([])?;
            while let Some(r) = found.next()? {
                let row: [Option<String>; 3] = [r.get(0)?, r.get(1)?, r.get(2)?];
                copy.execute(
                    "INSERT INTO sqlite_stat1 VALUES (?1, ?2, ?3)",
                    rusqlite::params_from_iter(row),
                )?;
            }
            copy.execute_batch("ANALYZE sqlite_schema")?;
        }
        Ok(copy)
    }
}

/// Whether the text is SQL: Cypher starts with none of these words, but for `WITH`.
fn is_sql(text: &str) -> bool {
    let mut scanner = Scanner::new(Tokenizer::new());
    let Ok((start, token, end)) = scanner.scan(text.as_bytes()) else {
        return false;
    };
    if token.is_none() {
        return true;
    }
    match text[start..end].to_ascii_lowercase().as_str() {
        "select" | "insert" | "update" | "delete" | "replace" | "values" => true,
        "with" => pgvector(text).is_ok_and(|sql| {
            let bump = Bump::new();
            Parser::new(&bump, sql.as_bytes()).next().is_ok()
        }),
        _ => false,
    }
}

struct Token<'a> {
    start: usize,
    end: usize,
    text: &'a str,
}

fn tokens(sql: &str) -> Result<Vec<Token<'_>>> {
    let mut scanner = Scanner::new(Tokenizer::new());
    let mut out = Vec::new();
    loop {
        let (start, token, end) = scanner
            .scan(sql.as_bytes())
            .map_err(|e| Error::Misuse(format!("advise cannot read the statement: {e}")))?;
        let Some((_, kind)) = token else {
            return Ok(out);
        };
        if kind != TokenType::TK_SEMI {
            out.push(Token {
                start,
                end,
                text: &sql[start..end],
            });
        }
    }
}

fn unquote(name: &str) -> &str {
    let b = name.as_bytes();
    match (b.first(), b.last()) {
        (Some(b'"'), Some(b'"')) | (Some(b'`'), Some(b'`')) | (Some(b'['), Some(b']'))
            if b.len() > 1 =>
        {
            &name[1..name.len() - 1]
        }
        _ => name,
    }
}

/// Where `wanted` stands in the statement, as byte ranges: a word in any case, a string as written.
fn spans(statement: &[Token<'_>], wanted: &[Token<'_>]) -> Vec<(usize, usize)> {
    if wanted.is_empty() {
        return Vec::new();
    }
    statement
        .windows(wanted.len())
        .filter(|w| {
            w.iter().zip(wanted).all(|(a, b)| {
                if a.text.starts_with('\'') {
                    a.text == b.text
                } else {
                    a.text.eq_ignore_ascii_case(b.text)
                }
            })
        })
        .map(|w| (w[0].start, w[w.len() - 1].end))
        .collect()
}

fn lines_of(sql: &str, columns: &[String]) -> Vec<String> {
    let Ok(t) = tokens(sql) else {
        return Vec::new();
    };
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < t.len() {
        // `alias.column` is `column`
        if i + 2 < t.len() && t[i + 1].text == "." {
            i += 2;
            continue;
        }
        let text = t[i].text;
        if text.starts_with('\'') {
            out.push(text.to_owned());
        } else {
            let word = unquote(text).to_ascii_lowercase();
            let quoted_column =
                word.len() != text.len() && columns.iter().any(|c| c.eq_ignore_ascii_case(&word));
            out.push(if quoted_column || word.len() == text.len() {
                word
            } else {
                text.to_owned()
            });
        }
        i += 1;
    }
    out
}

/// One indexed or filtered expression.
#[derive(Clone)]
struct Key {
    /// As it is written in `CREATE INDEX`: without the table's name.
    text: String,
    /// The same text for every way of writing it that SQLite takes as the same expression.
    same: String,
    /// The same text for `json_extract(c, '$.a')` and `c ->> '$.a'`, which SQLite does not
    /// take as the same; `None` for any other expression.
    json: Option<String>,
    /// The expression as the statement writes it, when it came from a statement.
    written: Option<String>,
}

/// Whether the first `(` closes at the end.
fn wrapped(words: &[String]) -> bool {
    let mut depth = 0i32;
    for (i, w) in words.iter().enumerate() {
        match w.as_str() {
            "(" => depth += 1,
            ")" => depth -= 1,
            _ => {}
        }
        if depth == 0 {
            return i > 0 && i + 1 == words.len();
        }
    }
    false
}

/// A JSON path without the quotes that no label of it needs: `$."a"` is `$.a`, and `$."a.b"`,
/// one label, stays apart from `$.a.b`, two.
fn bare_path(path: &str) -> String {
    let plain = |l: &str| !l.is_empty() && l.chars().all(|c| c.is_alphanumeric() || c == '_');
    let parts: Vec<&str> = path.split('"').collect();
    let mut out = String::new();
    for (i, part) in parts.iter().enumerate() {
        if i % 2 == 0 || plain(part) {
            out.push_str(part);
        } else {
            out.push('"');
            out.push_str(part);
            out.push('"');
        }
    }
    out
}

fn key(text: &str, columns: &[String]) -> Key {
    let mut text = text;
    let mut words = lines_of(text, columns);
    // `((doc ->> '$.a'))` is the same index as `(doc ->> '$.a')`
    while wrapped(&words) {
        text = &text[1..text.len() - 1];
        words = lines_of(text, columns);
    }
    let path = |p: &str| {
        let p = p.strip_prefix('\'')?.strip_suffix('\'')?;
        let p = match p.strip_prefix('$') {
            Some(rest) => bare_path(rest),
            None if !p.is_empty() && p.chars().all(|c| c.is_alphanumeric() || c == '_') => {
                format!(".{p}")
            }
            None => return None,
        };
        Some(p)
    };
    let w: Vec<&str> = words.iter().map(String::as_str).collect();
    let json = match w.as_slice() {
        ["json_extract", "(", column, ",", p, ")"] | [column, "->>", p] => {
            path(p).map(|p| format!("{column} {p}"))
        }
        _ => None,
    };
    Key {
        text: text.to_owned(),
        same: words.join(" "),
        json,
        written: None,
    }
}

/// A table that the statement reads, under the name it reads it by.
struct Source {
    alias: String,
    table: String,
    columns: Vec<String>,
    /// Filtered by a value known before the table is read.
    equal: Vec<Key>,
    range: Vec<Key>,
    /// Compared with another table of the same `FROM`.
    join: Vec<Key>,
    order: Vec<(Key, bool)>,
}

fn plan(copy: &rusqlite::Connection, sql: &str) -> Result<Vec<String>> {
    let mut st = copy.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
    let mut rows = st.raw_query();
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(r.get(3)?);
    }
    Ok(out)
}

/// The tables of one statement with what it filters them by.
fn sources(copy: &rusqlite::Connection, sql: &str) -> Vec<Source> {
    let bump = Bump::new();
    let mut parser = Parser::new(&bump, sql.as_bytes());
    let Ok(Some(Cmd::Stmt(stmt))) = parser.next() else {
        return Vec::new();
    };
    let Ok(written) = tokens(sql) else {
        return Vec::new();
    };
    let mut walk = Walk {
        copy,
        sql,
        written,
        derived: Vec::new(),
        out: Vec::new(),
    };
    walk.stmt(&stmt);
    walk.out
}

struct Walk<'a> {
    copy: &'a rusqlite::Connection,
    sql: &'a str,
    written: Vec<Token<'a>>,
    derived: Vec<Derived>,
    out: Vec<Source>,
}

/// A column of a subquery in a `FROM` that SQLite reads as part of the statement around it, as the
/// compiled SQL of Cypher has around every table: a filter on it is a filter on what it selects.
struct Derived {
    alias: String,
    column: String,
    /// The table of the `FROM` it reads, as [`Reads::One`].
    source: Option<usize>,
    text: String,
}

/// The expression as `sql` writes it, found by its tokens, since the tree keeps no positions.
fn written_in(sql: &str, tokens_of_sql: &[Token<'_>], printed: &str) -> Option<String> {
    let wanted = tokens(printed).ok()?;
    let (start, end) = *spans(tokens_of_sql, &wanted).first()?;
    Some(sql[start..end].to_owned())
}

/// Which table of the `FROM` an expression reads.
enum Reads {
    /// None: a value, a parameter, a column of an outer query, or a subquery.
    Nothing,
    One(usize),
    /// Several, or a form that no index holds.
    Other,
}

impl Walk<'_> {
    fn stmt(&mut self, stmt: &Stmt<'_>) {
        match stmt {
            Stmt::Select(select) => self.select(select),
            Stmt::Insert {
                body: InsertBody::Select(select, _),
                ..
            } => self.select(select),
            Stmt::Delete {
                tbl_name,
                where_clause,
                ..
            } => {
                let alias = tbl_name.alias.as_ref().unwrap_or(&tbl_name.name).0;
                let mut own = Vec::new();
                own.extend(self.source(tbl_name.name.0, alias));
                self.filters(&mut own, where_clause.iter());
                self.out.append(&mut own);
            }
            Stmt::Update {
                tbl_name,
                from,
                where_clause,
                ..
            } => {
                let alias = tbl_name.alias.as_ref().unwrap_or(&tbl_name.name).0;
                let mut own = Vec::new();
                own.extend(self.source(tbl_name.name.0, alias));
                let mut on = Vec::new();
                if let Some(from) = from {
                    self.from(from, &mut own, &mut on);
                }
                self.filters(&mut own, where_clause.iter().chain(on));
                self.out.append(&mut own);
            }
            _ => {}
        }
    }

    fn source(&self, table: &str, alias: &str) -> Option<Source> {
        let table = unquote(table);
        // a view or a virtual table takes no index
        let real: bool = self
            .copy
            .query_row(
                "SELECT count(*) FROM (SELECT type, name, sql FROM sqlite_schema UNION ALL \
                 SELECT type, name, sql FROM temp.sqlite_schema) WHERE type = 'table' \
                 AND name = ?1 COLLATE NOCASE AND sql NOT LIKE 'CREATE VIRTUAL%'",
                [table],
                |r| r.get(0),
            )
            .ok()?;
        if !real {
            return None;
        }
        let mut st = self
            .copy
            .prepare("SELECT name FROM pragma_table_xinfo(?1)")
            .ok()?;
        let columns = st
            .query_map([table], |r| r.get(0))
            .ok()?
            .collect::<std::result::Result<_, _>>()
            .ok()?;
        Some(Source {
            alias: unquote(alias).to_owned(),
            table: table.to_owned(),
            columns,
            equal: Vec::new(),
            range: Vec::new(),
            join: Vec::new(),
            order: Vec::new(),
        })
    }

    /// A `SELECT` with a scope of its own: what one flattens is not seen by another, whose
    /// tables are numbered on their own.
    fn select(&mut self, select: &Select<'_>) {
        let outer = std::mem::take(&mut self.derived);
        self.select_in(select);
        self.derived = outer;
    }

    fn select_in(&mut self, select: &Select<'_>) {
        if let Some(with) = &select.with {
            for cte in with.ctes {
                self.select(cte.select);
            }
        }
        let mut own = self.one(&select.body.select);
        match &select.body.compounds {
            Some(compounds) => {
                self.out.append(&mut own);
                for c in compounds {
                    self.derived.clear();
                    let mut own = self.one(&c.select);
                    self.out.append(&mut own);
                }
            }
            None => {
                // an order that one index of one table can give
                let keys: Option<Vec<(usize, Key, bool)>> = select.order_by.and_then(|order| {
                    order
                        .iter()
                        .map(|s| match self.reads(&s.expr, &own) {
                            Reads::One(i) => Some((
                                i,
                                self.key_of(&s.expr, &own[i]),
                                matches!(s.order, Some(SortOrder::Desc)),
                            )),
                            _ => None,
                        })
                        .collect()
                });
                if let Some(keys) = keys
                    && let Some(&(first, ..)) = keys.first()
                    && keys.iter().all(|k| k.0 == first)
                {
                    own[first].order = keys.into_iter().map(|(_, k, d)| (k, d)).collect();
                }
                self.out.append(&mut own);
            }
        }
    }

    fn one(&mut self, one: &OneSelect<'_>) -> Vec<Source> {
        let OneSelect::Select {
            from, where_clause, ..
        } = one
        else {
            return Vec::new();
        };
        let mut own = Vec::new();
        let mut on = Vec::new();
        if let Some(from) = from {
            self.from(from, &mut own, &mut on);
        }
        self.filters(&mut own, where_clause.iter().copied().chain(on));
        own
    }

    fn from<'b>(
        &mut self,
        from: &'b FromClause<'b>,
        own: &mut Vec<Source>,
        on: &mut Vec<&'b Expr<'b>>,
    ) {
        let tables = from.select.into_iter().map(|t| (t, None)).chain(
            from.joins
                .iter()
                .flatten()
                .map(|j| (&j.table, j.constraint.as_ref())),
        );
        for (table, constraint) in tables {
            match table {
                SelectTable::Table(name, alias, _) => {
                    let alias = match alias {
                        Some(As::As(n) | As::Elided(n)) => n.0,
                        None => name.name.0,
                    };
                    own.extend(self.source(name.name.0, alias));
                }
                SelectTable::Select(select, alias) => {
                    let alias = alias.as_ref().map(|a| match a {
                        As::As(n) | As::Elided(n) => unquote(n.0),
                    });
                    if !self.flatten(select, alias.unwrap_or_default(), own, on) {
                        self.select(select);
                    }
                }
                SelectTable::Sub(inner, _) => self.from(inner, own, on),
                SelectTable::TableCall(..) => {}
            }
            if let Some(JoinConstraint::On(e)) = constraint {
                on.push(e);
            }
        }
    }

    /// Read a plain subquery of a `FROM` as part of the statement around it, as SQLite does;
    /// `false` when it is not plain.
    fn flatten<'b>(
        &mut self,
        select: &'b Select<'b>,
        alias: &str,
        own: &mut Vec<Source>,
        on: &mut Vec<&'b Expr<'b>>,
    ) -> bool {
        if select.with.is_some() || select.limit.is_some() || select.body.compounds.is_some() {
            return false;
        }
        let OneSelect::Select {
            distinctness: None,
            columns,
            from: Some(from),
            where_clause,
            group_by: None,
            having: None,
            ..
        } = &select.body.select
        else {
            return false;
        };
        self.from(from, own, on);
        on.extend(where_clause.iter().copied());
        for column in *columns {
            let ResultColumn::Expr(e, name) = column else {
                continue;
            };
            let name = match (name, e) {
                (Some(As::As(n) | As::Elided(n)), _) => n.0,
                (None, Expr::Id(id)) => id.0,
                (None, Expr::Qualified(_, n)) => n.0,
                _ => continue,
            };
            let source = match self.reads(e, own) {
                Reads::One(i) => Some(i),
                Reads::Nothing => None,
                Reads::Other => continue,
            };
            let text = self.text_of(e);
            self.derived.push(Derived {
                alias: alias.to_owned(),
                column: unquote(name).to_owned(),
                source,
                text,
            });
        }
        true
    }

    fn derived(&self, alias: Option<&str>, column: &str) -> Option<&Derived> {
        let column = unquote(column);
        self.derived.iter().rev().find(|d| {
            d.column.eq_ignore_ascii_case(column)
                && alias.is_none_or(|a| d.alias.eq_ignore_ascii_case(unquote(a)))
        })
    }

    /// The expression as the statement writes it, or the parser's own print of it when it writes
    /// something another way, with a column of a flattened subquery as what that selects.
    fn text_of(&self, e: &Expr<'_>) -> String {
        let printed = e.to_string();
        let text = written_in(self.sql, &self.written, &printed).unwrap_or(printed);
        if self.derived.is_empty() {
            return text;
        }
        let t = tokens(&text).unwrap_or_default();
        let mut out = String::new();
        let (mut i, mut from) = (0, 0);
        while i + 2 < t.len() {
            if t[i + 1].text == "."
                && let Some(d) = self.derived(Some(t[i].text), t[i + 2].text)
            {
                out.push_str(&text[from..t[i].start]);
                out.push_str(&d.text);
                from = t[i + 2].end;
                i += 2;
            }
            i += 1;
        }
        out.push_str(&text[from..]);
        out
    }

    fn filters<'b>(&mut self, own: &mut [Source], exprs: impl Iterator<Item = &'b Expr<'b>>) {
        let mut todo: Vec<&Expr<'_>> = exprs.collect();
        todo.reverse();
        while let Some(e) = todo.pop() {
            match e {
                Expr::Binary(l, Operator::And, r) => todo.extend([*r, *l]),
                Expr::Parenthesized(inner) if inner.len() == 1 => todo.push(&inner[0]),
                Expr::Binary(l, Operator::Equals | Operator::Is, r) => {
                    self.compare(own, l, r, true);
                    self.compare(own, r, l, true);
                }
                Expr::Binary(
                    l,
                    Operator::Less
                    | Operator::LessEquals
                    | Operator::Greater
                    | Operator::GreaterEquals,
                    r,
                ) => {
                    self.compare(own, l, r, false);
                    self.compare(own, r, l, false);
                }
                Expr::Between {
                    lhs,
                    not: false,
                    start,
                    end,
                } => {
                    if matches!(self.reads(end, own), Reads::Nothing) {
                        self.compare(own, lhs, start, false);
                    }
                }
                Expr::InList {
                    lhs, not: false, ..
                } => self.filtered(own, lhs),
                Expr::InSelect {
                    lhs,
                    not: false,
                    rhs,
                } => {
                    self.filtered(own, lhs);
                    self.select(rhs);
                }
                Expr::InTable {
                    lhs, not: false, ..
                } => self.filtered(own, lhs),
                Expr::IsNull(inner) => self.filtered(own, inner),
                Expr::Exists(select) | Expr::Subquery(select) => self.select(select),
                _ => {}
            }
        }
    }

    fn filtered(&mut self, own: &mut [Source], e: &Expr<'_>) {
        if let Reads::One(i) = self.reads(e, own) {
            let k = self.key_of(e, &own[i]);
            own[i].equal.push(k);
        }
    }

    /// `side` compared with `other`.
    fn compare(&mut self, own: &mut [Source], side: &Expr<'_>, other: &Expr<'_>, equal: bool) {
        if let Expr::Subquery(select) = other {
            self.select(select);
        }
        let Reads::One(i) = self.reads(side, own) else {
            return;
        };
        let joined = match self.reads(other, own) {
            Reads::Nothing => false,
            Reads::One(j) if j != i && equal => true,
            _ => return,
        };
        let k = self.key_of(side, &own[i]);
        let source = &mut own[i];
        match (joined, equal) {
            (true, _) => source.join.push(k),
            (false, true) => source.equal.push(k),
            (false, false) => source.range.push(k),
        }
    }

    fn reads(&self, e: &Expr<'_>, own: &[Source]) -> Reads {
        let column = |name: &str| {
            let name = unquote(name);
            let mut found = own
                .iter()
                .enumerate()
                .filter(|(_, s)| s.columns.iter().any(|c| c.eq_ignore_ascii_case(name)));
            match (found.next(), found.next()) {
                (Some((i, _)), None) => Reads::One(i),
                (Some(_), Some(_)) => Reads::Other,
                _ => Reads::Nothing,
            }
        };
        let qualified = |table: &str| {
            let table = unquote(table);
            own.iter()
                .position(|s| s.alias.eq_ignore_ascii_case(table))
                .map_or(Reads::Nothing, Reads::One)
        };
        let all = |parts: &[&Expr<'_>]| {
            let mut out = Reads::Nothing;
            for p in parts {
                out = match (out, self.reads(p, own)) {
                    (x, Reads::Nothing) => x,
                    (Reads::Nothing, x) => x,
                    (Reads::One(a), Reads::One(b)) if a == b => Reads::One(a),
                    _ => Reads::Other,
                };
            }
            out
        };
        let inner = |d: &Derived| d.source.map_or(Reads::Nothing, Reads::One);
        match e {
            Expr::Id(id) => self.derived(None, id.0).map_or_else(|| column(id.0), inner),
            Expr::Name(name) => self
                .derived(None, name.0)
                .map_or_else(|| column(name.0), inner),
            Expr::Qualified(table, name) => self
                .derived(Some(table.0), name.0)
                .map_or_else(|| qualified(table.0), inner),
            Expr::DoublyQualified(_, table, _) => qualified(table.0),
            Expr::Literal(_) | Expr::Variable(_) | Expr::Subquery(_) => Reads::Nothing,
            Expr::FunctionCall { args, .. } => {
                all(&args.iter().copied().flatten().collect::<Vec<_>>())
            }
            Expr::Binary(l, _, r) => all(&[l, r]),
            Expr::Unary(_, x) | Expr::Collate(x, _) | Expr::Cast { expr: x, .. } => all(&[x]),
            Expr::Parenthesized(inner) => all(&inner.iter().collect::<Vec<_>>()),
            _ => Reads::Other,
        }
    }

    /// The key that `e` filters `source` by.
    fn key_of(&self, e: &Expr<'_>, source: &Source) -> Key {
        let printed = e.to_string();
        let written = written_in(self.sql, &self.written, &printed);
        let text = self.text_of(e);
        // without the table's name, which `CREATE INDEX` does not take
        let t = tokens(&text).unwrap_or_default();
        let mut bare = String::new();
        let (mut i, mut from) = (0, 0);
        while i + 1 < t.len() {
            let name = unquote(t[i].text);
            if t[i + 1].text == "." && name.eq_ignore_ascii_case(&source.alias) {
                bare.push_str(&text[from..t[i].start]);
                from = t[i + 1].end;
                i += 1;
            }
            i += 1;
        }
        bare.push_str(&text[from..]);
        Key {
            written,
            ..key(&bare, &source.columns)
        }
    }
}

struct Index {
    name: String,
    unique: bool,
    keys: Vec<Key>,
}

/// The indexes of a table, the row id among them; a partial index serves only some statements
/// and is left out.
fn indexes(copy: &rusqlite::Connection, source: &Source) -> Result<Vec<Index>> {
    let mut out = Vec::new();
    let mut st = copy.prepare(
        "SELECT name FROM pragma_table_info(?1) WHERE pk = 1 AND upper(type) = 'INTEGER' \
         AND (SELECT count(*) FROM pragma_table_info(?1) WHERE pk > 0) = 1",
    )?;
    for name in st.query_map([&source.table], |r| r.get::<_, String>(0))? {
        out.push(Index {
            name: String::new(),
            unique: true,
            keys: vec![key(&name?, &source.columns)],
        });
    }
    let mut st =
        copy.prepare("SELECT name, \"unique\" FROM pragma_index_list(?1) WHERE partial = 0")?;
    let listed: Vec<(String, bool)> = st
        .query_map([&source.table], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<std::result::Result<_, _>>()?;
    for (name, unique) in listed {
        // the expressions are only in the text of the index
        let sql: Option<String> = copy.query_row(
            "SELECT max(sql) FROM (SELECT name, sql FROM sqlite_schema UNION ALL \
             SELECT name, sql FROM temp.sqlite_schema) WHERE name = ?1",
            [&name],
            |r| r.get(0),
        )?;
        let mut st = copy.prepare(
            "SELECT name, coll FROM pragma_index_xinfo(?1) WHERE key = 1 ORDER BY seqno",
        )?;
        let columns: Vec<(Option<String>, String)> = st
            .query_map([&name], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<std::result::Result<_, _>>()?;
        let bump = Bump::new();
        let parsed = sql
            .as_deref()
            .and_then(|s| match Parser::new(&bump, s.as_bytes()).next() {
                Ok(Some(Cmd::Stmt(Stmt::CreateIndex { columns, .. }))) => {
                    let t = tokens(s).unwrap_or_default();
                    Some(
                        columns
                            .iter()
                            .map(|c| {
                                let printed = c.expr.to_string();
                                written_in(s, &t, &printed).unwrap_or(printed)
                            })
                            .collect::<Vec<_>>(),
                    )
                }
                _ => None,
            });
        let keys = columns
            .into_iter()
            .enumerate()
            .map(|(i, (column, collation))| {
                // a column in an order other than its own serves no plain comparison
                let other = column.as_deref().is_some_and(|c| {
                    let own = copy.column_metadata(None::<&str>, source.table.as_str(), c);
                    own.is_ok_and(|m| {
                        m.1.is_some_and(|own| {
                            !own.to_string_lossy().eq_ignore_ascii_case(&collation)
                        })
                    })
                });
                let text = column
                    .or_else(|| parsed.as_ref().and_then(|p| p.get(i).cloned()))
                    .unwrap_or_default();
                let mut k = key(&text, &source.columns);
                if other {
                    k.same = format!("{} collate {collation}", k.same);
                }
                k
            })
            .collect();
        out.push(Index { name, unique, keys });
    }
    Ok(out)
}

/// How many terms of the filter the plan's index searches for `alias` hold, and whether the plan
/// sorts for `ORDER BY`. Two parts of a statement may read a table under one name: the one that
/// is served least counts.
fn held(plan: &[String], alias: &str) -> (usize, bool) {
    let terms = plan
        .iter()
        .filter_map(|l| {
            let (kind, rest) = l.split_once(' ')?;
            let rest = rest.strip_prefix(alias)?;
            if !(rest.is_empty() || rest.starts_with(' ')) {
                return None;
            }
            match kind {
                "SCAN" => Some(0),
                "SEARCH" if rest.contains("AUTOMATIC") => Some(0),
                "SEARCH" => Some(rest.matches('?').count()),
                _ => None,
            }
        })
        .min()
        .unwrap_or(0);
    let sorts = plan.iter().any(|l| l == "USE TEMP B-TREE FOR ORDER BY");
    (terms, sorts)
}

/// The terms that the index `name` is searched by, `None` when the plan does not use it.
fn used(plan: &[String], name: &str) -> Option<usize> {
    let marker = format!("INDEX {name}");
    plan.iter()
        .filter_map(|l| l.split_once(&marker))
        .filter(|(_, rest)| rest.is_empty() || rest.starts_with(' '))
        .map(|(_, rest)| rest.matches('?').count())
        .max()
}

fn quote(name: &str) -> String {
    let plain = !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && i32::try_from(name.len()).is_ok_and(|n| {
            // SAFETY: the pointer and the length are those of `name`, which SQLite only reads.
            unsafe { rusqlite::ffi::sqlite3_keyword_check(name.as_ptr().cast(), n) == 0 }
        });
    if plain {
        name.to_owned()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// A name for the index that nothing in the schema has: the table and what it indexes.
fn index_name(copy: &rusqlite::Connection, table: &str, keys: &[&Key]) -> Result<String> {
    let mut base = table.to_owned();
    for k in keys {
        let text = k.json.as_deref().unwrap_or(&k.same);
        for word in text.split(|c: char| !c.is_alphanumeric()) {
            // the column of the documents says less than the field
            if !word.is_empty() && !(k.json.is_some() && text.starts_with(&format!("{word} "))) {
                base.push('_');
                base.push_str(word);
            }
        }
    }
    let mut name = base.clone();
    let mut n = 1;
    while copy.query_row(
        "SELECT count(*) FROM (SELECT name FROM sqlite_schema UNION ALL \
         SELECT name FROM temp.sqlite_schema) WHERE name = ?1 COLLATE NOCASE",
        [&name],
        |r| r.get::<_, bool>(0),
    )? {
        n += 1;
        name = format!("{base}_{n}");
    }
    Ok(name)
}

/// The candidate to keep so far for one table.
struct Best {
    /// The terms of the filter it holds, then whether it removes the sort, then fewer columns.
    score: (usize, bool, Reverse<usize>),
    name: String,
    ddl: String,
    list: Vec<String>,
}

/// Add to `found` what would serve `sql` better, trying each index on the copy. `own` is whether
/// `sql` is the caller's text, which can be written another way, and not what Cypher compiles to.
fn examine(
    copy: &rusqlite::Connection,
    sql: &str,
    own: bool,
    found: &mut Vec<Advice>,
) -> Result<()> {
    let mut made: Vec<(String, Advice)> = Vec::new();
    for source in sources(copy, sql) {
        let before = plan(copy, sql)?;
        let (terms, sorts) = held(&before, &source.alias);
        let have = indexes(copy, &source)?;
        if own && rewrite(copy, sql, &source, &have, terms, found)? {
            continue;
        }
        // a lookup by a unique key reads one row, and nothing holds it better
        let equal: Vec<&str> = source.equal.iter().map(|k| k.same.as_str()).collect();
        if have.iter().any(|i| {
            i.unique
                && !i.keys.is_empty()
                && i.keys.iter().all(|k| equal.contains(&k.same.as_str()))
        }) {
            continue;
        }
        let mut best: Option<Best> = None;
        for keys in candidates(&source) {
            let names: Vec<&Key> = keys.iter().map(|(k, _)| *k).collect();
            if have.iter().any(|i| {
                i.keys.len() >= names.len()
                    && i.keys.iter().zip(&names).all(|(a, b)| a.same == b.same)
            }) {
                continue;
            }
            let list: Vec<String> = keys
                .iter()
                .map(|(k, desc)| {
                    let column = source
                        .columns
                        .iter()
                        .find(|c| c.eq_ignore_ascii_case(unquote(&k.text)));
                    let text = column.map_or_else(|| k.text.clone(), |c| quote(c));
                    if *desc { format!("{text} DESC") } else { text }
                })
                .collect();
            // the open graph knows its own indexes by their names, and holds one property in each
            let open: Vec<(String, String, Vec<String>)> = open_keys(&source, &names)
                .into_iter()
                .map(|(property, text)| {
                    let property = [property.as_str()];
                    let list = vec!["kind".to_owned(), text];
                    (
                        open_graph::index_name(&property),
                        open_graph::index_ddl(&property),
                        list,
                    )
                })
                .collect();
            let options = if open.is_empty() {
                let name = index_name(copy, &source.table, &names)?;
                let ddl = format!(
                    "CREATE INDEX IF NOT EXISTS {} ON {} ({})",
                    quote(&name),
                    quote(&source.table),
                    list.join(", ")
                );
                vec![(name, ddl, list)]
            } else {
                open
            };
            for (name, ddl, list) in options {
                // an index that is there, or an expression that no index may hold (`random()`)
                if have.iter().any(|i| i.name == name) || copy.execute_batch(&ddl).is_err() {
                    continue;
                }
                let after = plan(copy, sql)?;
                copy.execute_batch(&format!("DROP INDEX {}", quote(&name)))?;
                let Some(uses) = used(&after, &name) else {
                    continue;
                };
                let ordered = sorts && !held(&after, &source.alias).1;
                let score = (uses, ordered, Reverse(list.len()));
                if (uses > terms || ordered) && best.as_ref().is_none_or(|b| score > b.score) {
                    best = Some(Best {
                        score,
                        name,
                        ddl,
                        list,
                    });
                }
            }
        }
        if let Some(Best {
            score: (uses, ..),
            name,
            ddl,
            list,
        }) = best
        {
            // kept on the copy, so that the next table is planned with it
            copy.execute_batch(&ddl)?;
            let table = &source.table;
            let why = if uses <= terms {
                format!(
                    "{table}: the rows are sorted for ORDER BY; an index on {} gives them in order",
                    list.join(", ")
                )
            } else if terms == 0 {
                format!(
                    "{table}: no index serves the filter on {}, so the whole table is read",
                    list.join(", ")
                )
            } else {
                format!(
                    "{table}: the index in use holds only part of the filter; one on {} holds more",
                    list.join(", ")
                )
            };
            made.push((
                name,
                Advice {
                    action: "create index",
                    statement: ddl,
                    why,
                },
            ));
        }
    }
    // a later index may have changed the plan so that an earlier one is not used
    let after = plan(copy, sql)?;
    for (name, advice) in made {
        if used(&after, &name).is_some() && !found.iter().any(|f| f.statement == advice.statement) {
            found.push(advice);
        }
    }
    Ok(())
}

/// The properties that an index of the open graph's nodes could be on, each with the expression.
fn open_keys(source: &Source, keys: &[&Key]) -> Vec<(String, String)> {
    if !source.table.eq_ignore_ascii_case("humemdb_open_node") {
        return Vec::new();
    }
    keys.iter()
        .filter_map(|k| {
            k.json.as_deref()?.strip_prefix("props .")?;
            // as `open_graph::index_ddl` writes it: json_extract(props, '$."key"')
            let (_, path) = k.text.split_once("'$.\"")?;
            let (key, _) = path.rsplit_once("\"'")?;
            Some((key.replace("''", "'").replace("\\\"", "\""), k.text.clone()))
        })
        .collect()
}

/// The indexes to try for one table, each a list of expressions with "descending".
fn candidates(source: &Source) -> Vec<Vec<(&Key, bool)>> {
    fn add<'a>(list: &mut Vec<(&'a Key, bool)>, k: &'a Key, desc: bool) {
        if !list.iter().any(|(x, _)| x.same == k.same) {
            list.push((k, desc));
        }
    }
    let mut equal = Vec::new();
    for k in &source.equal {
        add(&mut equal, k, false);
    }
    let mut out = Vec::new();
    let mut filter = equal.clone();
    if let Some(k) = source.range.first() {
        add(&mut filter, k, false);
    }
    out.push(filter);
    for k in &source.join {
        let mut joined = vec![(k, false)];
        for (k, _) in &equal {
            add(&mut joined, k, false);
        }
        if let Some(k) = source.range.first() {
            add(&mut joined, k, false);
        }
        out.push(joined);
    }
    if !source.order.is_empty() {
        let mut ordered = equal;
        for (k, desc) in &source.order {
            add(&mut ordered, k, *desc);
        }
        out.push(ordered);
    }
    out.retain(|c| !c.is_empty());
    out
}

/// `form` for the bytes `start..end` of a statement: in parentheses when it is an operator
/// expression and what stands beside it could take a part of it.
fn in_place(statement: &[Token<'_>], start: usize, end: usize, form: &str) -> String {
    const SAFE: [&str; 20] = [
        "where", "and", "or", "not", "on", "(", ")", ",", "=", "==", "<", "<=", ">", ">=", "in",
        "is", "between", "order", "group", "limit",
    ];
    let safe = |t: Option<&Token<'_>>| {
        t.is_none_or(|t| SAFE.contains(&t.text.to_ascii_lowercase().as_str()))
    };
    let call = form.trim_end().ends_with(')');
    let before = statement.iter().rev().find(|t| t.end <= start);
    let after = statement.iter().find(|t| t.start >= end);
    if call || (safe(before) && safe(after)) {
        form.to_owned()
    } else {
        format!("({form})")
    }
}

/// An index that is there for a field the statement reads another way: say how to write it.
fn rewrite(
    copy: &rusqlite::Connection,
    sql: &str,
    source: &Source,
    have: &[Index],
    terms: usize,
    found: &mut Vec<Advice>,
) -> Result<bool> {
    for filtered in source.equal.iter().chain(&source.range).chain(&source.join) {
        let (Some(json), Some(written)) = (&filtered.json, &filtered.written) else {
            continue;
        };
        let keys = || have.iter().flat_map(|i| i.keys.iter().map(move |k| (i, k)));
        if keys().any(|(_, k)| k.same == filtered.same) {
            continue;
        }
        let Some((index, indexed)) = keys().find(|(_, k)| k.json.as_ref() == Some(json)) else {
            continue;
        };
        // the indexed form, with the table's name where the statement had it
        let t = tokens(written)?;
        let table = t
            .windows(2)
            .find(|w| w[1].text == "." && unquote(w[0].text).eq_ignore_ascii_case(&source.alias))
            .map(|w| w[0].text);
        let mut form = String::new();
        let mut from = 0;
        for token in tokens(&indexed.text)? {
            form.push_str(&indexed.text[from..token.start]);
            if let Some(table) = table
                && source
                    .columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(unquote(token.text)))
            {
                form.push_str(table);
                form.push('.');
            }
            form.push_str(token.text);
            from = token.end;
        }
        // the same words may stand where no filter is, as in the list of a `SELECT`: a place is
        // rewritten only when the plan then holds more of the filter by the index
        let mut statement = sql.to_owned();
        let mut holds = terms;
        loop {
            let all = tokens(&statement)?;
            let better = spans(&all, &t).into_iter().find_map(|(start, end)| {
                let text = format!(
                    "{}{}{}",
                    &statement[..start],
                    in_place(&all, start, end, &form),
                    &statement[end..]
                );
                let uses = used(&plan(copy, &text).ok()?, &index.name)?;
                (uses > holds).then_some((uses, text))
            });
            let Some((uses, text)) = better else {
                break;
            };
            (holds, statement) = (uses, text);
        }
        if holds == terms {
            continue;
        }
        let why = format!(
            "{}: the index {} is on {}, and SQLite uses it only for that expression, not for {}",
            source.table, index.name, indexed.text, written
        );
        if !found.iter().any(|f| f.statement == statement) {
            found.push(Advice {
                action: "rewrite",
                statement,
                why,
            });
        }
        return Ok(true);
    }
    Ok(false)
}
