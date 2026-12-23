//! The only caller of `sqlite3-parser`.
use fallible_iterator::FallibleIterator as _;
use sqlite3_parser::{
    Bump,
    ast::{Cmd, Stmt},
    lexer::sql::Parser,
};

use super::{
    scope::Catalog,
    walk::{Typed, Walk},
};
use crate::Value;

/// Parse one statement and type it. `Err` is a reason to stay on SQLite before any rule.
pub fn typed(sql: &str, params: &[Value], catalog: &Catalog) -> Result<Typed, String> {
    let bump = Bump::new();
    let mut parser = Parser::new(&bump, sql.as_bytes());
    let cmd = parser.next().map_err(|e| format!("parse: {e}"))?;
    let Some(Cmd::Stmt(Stmt::Select(select))) = cmd else {
        return Err("not a SELECT".into());
    };
    Walk::new(catalog, params).statement(select)
}
