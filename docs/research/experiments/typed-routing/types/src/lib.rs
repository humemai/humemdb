//! Prototype for part 2 of #857: scopes and types of a `SELECT` from the tree of `sqlite3-parser`.
//! It is not wired into `query`.
pub mod catalog;
pub mod rules;
pub mod scope;
pub mod today;
pub mod types;
pub mod walk;

use fallible_iterator::FallibleIterator as _;
use sqlite3_parser::{
    Bump,
    ast::{Cmd, Stmt},
    lexer::sql::Parser,
};

pub use catalog::Catalog;
pub use today::Value;
pub use walk::{MAX_DEPTH, Typed};

/// Parse one statement and type it. `Err` is a reason to stay on SQLite before any rule.
pub fn typed(sql: &str, params: &[Value], catalog: &Catalog) -> Result<Typed, String> {
    let bump = Bump::new();
    let mut parser = Parser::new(&bump, sql.as_bytes());
    let cmd = parser.next().map_err(|e| format!("parse: {e}"))?;
    let Some(Cmd::Stmt(Stmt::Select(select))) = cmd else {
        return Err("not a SELECT".into());
    };
    walk::Walk::new(catalog, params).statement(select)
}

/// The typed version of today's rules: `Ok` when the statement may run on the copy.
pub fn verdict(sql: &str, params: &[Value], catalog: &Catalog) -> Result<(), String> {
    if catalog.collation {
        return Err("the schema declares a collation, which DuckDB does not share".into());
    }
    let typed = typed(sql, params, catalog)?;
    today::token_rules(sql, params, &|name| typed.int_sums.contains(name))?;
    match typed.refusals.into_iter().next() {
        Some(r) => Err(r),
        None => Ok(()),
    }
}
