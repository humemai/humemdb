//! The only caller of `sqlite3-parser`. It parses only what SQLite has prepared: SQLite refuses what is
//! nested too deeply to be safe to walk (`docs/research/experiments/typed-routing`).
use fallible_iterator::FallibleIterator as _;
use sqlite3_parser::{
    Bump,
    ast::{Cmd, Expr, OneSelect, ResultColumn, SelectTable, Stmt},
    dialect::TokenType,
    lexer::{
        Scanner,
        sql::{Parser, Tokenizer},
    },
};

use super::{scope::Catalog, types::ZeroChoice, walk};
use crate::Value;

/// Parse one statement and check it. `Ok` is the text DuckDB gets, `Err` the reason to stay on SQLite.
pub fn rewritten(
    sql: &str,
    params: &[Value],
    catalog: &Catalog,
) -> Result<(String, ZeroChoice), String> {
    // the walk names a subquery without a name `_hdb_src1` and so on
    if sql.to_ascii_lowercase().contains(walk::GENERATED) {
        return Err(format!(
            "a name that begins `{}` is the router's own",
            walk::GENERATED
        ));
    }
    if limit_comma(sql)? {
        return Err("`LIMIT a, b` has its offset first in SQLite".into());
    }
    let bump = Bump::new();
    let mut parser = Parser::new(&bump, sql.as_bytes());
    let cmd = parser.next().map_err(|e| format!("parse: {e}"))?;
    let Some(Cmd::Stmt(Stmt::Select(select))) = cmd else {
        return Err("the statement does not begin with SELECT".into());
    };
    if !matches!(parser.next(), Ok(None)) {
        return Err("more than one statement".into());
    }
    walk::statement(select, params, catalog)
}

/// Whether the statement hands out rows of one table as they are (#985): `*` or plain columns, with no
/// filter, grouping, sort, join, `DISTINCT`, or aggregate (a `LIMIT` reads less, so it counts too). Such a
/// read has little to gain on DuckDB, so it starts and pays for no work on the copy.
pub fn plain_full_read(sql: &str) -> bool {
    plain(sql, |_, _| true)
}

/// Whether the statement is such a read and hands out every column of its table, as `SELECT *` does. DuckDB then has
/// nothing to leave out, and takes 1.4 to 2.4 times as long as SQLite (`bench/route-scenario/results/2026-12-26-full-read`).
pub fn whole_table(sql: &str, catalog: &Catalog) -> bool {
    plain(sql, |table, columns| {
        let mut named = std::collections::HashSet::new();
        for c in columns {
            let name = match c {
                ResultColumn::Star | ResultColumn::TableStar(_) => return true,
                ResultColumn::Expr(Expr::Id(n), _) => n.0,
                ResultColumn::Expr(
                    Expr::Name(n) | Expr::Qualified(_, n) | Expr::DoublyQualified(_, _, n),
                    _,
                ) => n.0,
                _ => return false,
            };
            named.insert(walk::name_of(name));
        }
        catalog
            .tables
            .get(&walk::name_of(table))
            .is_some_and(|all| all.iter().all(|c| named.contains(&c.name)))
    })
}

/// Whether the statement is a plain read of one table, of which `more` says so too, given the table and the columns.
fn plain(sql: &str, more: impl Fn(&str, &[ResultColumn<'_>]) -> bool) -> bool {
    let bump = Bump::new();
    let mut parser = Parser::new(&bump, sql.as_bytes());
    let Ok(Some(Cmd::Stmt(Stmt::Select(s)))) = parser.next() else {
        return false;
    };
    let OneSelect::Select {
        distinctness: None,
        columns,
        from: Some(from),
        where_clause: None,
        group_by: None,
        having: None,
        window_clause: None,
    } = &s.body.select
    else {
        return false;
    };
    let Some(SelectTable::Table(table, ..)) = &from.select else {
        return false;
    };
    s.with.is_none()
        && s.body.compounds.is_none()
        && s.order_by.is_none()
        && from.joins.is_none()
        && columns.iter().all(|c| {
            matches!(
                c,
                ResultColumn::Star
                    | ResultColumn::TableStar(_)
                    | ResultColumn::Expr(
                        Expr::Id(_)
                            | Expr::Name(_)
                            | Expr::Qualified(..)
                            | Expr::DoublyQualified(..),
                        _
                    )
            )
        })
        && more(table.name.0, columns)
}

/// Whether some `LIMIT` is written `LIMIT a, b`. The parser gives that the tree of `LIMIT a OFFSET b`
/// (fixed upstream in gwenn/lemon-rs `8c187b87e`, in no release yet), so only the tokens tell.
fn limit_comma(sql: &str) -> Result<bool, String> {
    let mut scanner = Scanner::new(Tokenizer::new());
    // the depth of brackets, and the depths at which a `LIMIT` was seen
    let (mut depth, mut limits) = (0usize, Vec::new());
    loop {
        let (_, token, _) = scanner
            .scan(sql.as_bytes())
            .map_err(|e| format!("parse: {e}"))?;
        let Some((_, token)) = token else {
            return Ok(false);
        };
        match token {
            TokenType::TK_LP => depth += 1,
            TokenType::TK_RP => {
                limits.retain(|d| *d < depth);
                depth = depth.saturating_sub(1);
            }
            TokenType::TK_COMMA if limits.last() == Some(&depth) => return Ok(true),
            TokenType::TK_LIMIT => limits.push(depth),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_rows_of_one_table_as_they_are_are_a_plain_read() {
        for sql in [
            "SELECT * FROM t",
            "SELECT a, \"b\" AS c FROM main.t",
            "SELECT t.*, t.a, main.t.b FROM t LIMIT 10 OFFSET 5",
        ] {
            assert!(super::plain_full_read(sql), "{sql}");
        }
        for sql in [
            "SELECT * FROM t WHERE a = 1",
            "SELECT * FROM t ORDER BY a",
            "SELECT a FROM t GROUP BY a",
            "SELECT DISTINCT a FROM t",
            "SELECT count(*) FROM t",
            "SELECT a + 1 FROM t",
            "SELECT * FROM t JOIN u USING (a)",
            "SELECT * FROM t, u",
            "SELECT * FROM (SELECT * FROM t)",
            "WITH c AS (SELECT 1) SELECT * FROM c",
            "SELECT a FROM t UNION SELECT a FROM u",
            "SELECT 1",
        ] {
            assert!(!super::plain_full_read(sql), "{sql}");
        }
    }

    #[test]
    fn a_whole_table_is_every_column_of_it() {
        let mut catalog = super::Catalog::default();
        for name in ["a", "b"] {
            catalog.add("t".into(), name.into(), "INTEGER", true);
        }
        for (sql, whole) in [
            ("SELECT * FROM t", true),
            ("SELECT x.*, a FROM main.T AS x LIMIT 9", true),
            ("SELECT b, \"A\" AS c FROM t", true),
            ("SELECT t.b, main.t.a, a FROM t", true),
            ("SELECT a FROM t", false),
            ("SELECT a, a AS b FROM t", false),
            ("SELECT a, b FROM unknown", false),
            ("SELECT * FROM t WHERE a = 1", false),
            ("SELECT * FROM t ORDER BY a", false),
        ] {
            assert_eq!(super::whole_table(sql, &catalog), whole, "{sql}");
        }
    }
}
