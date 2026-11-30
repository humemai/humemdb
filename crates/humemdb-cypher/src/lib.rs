//! humemdb-cypher: Cypher reads over your own SQLite tables, through a mapping, compiled to SQL.
//!
//! Pre-alpha. The crate does no I/O: it takes text and a mapping and returns SQL. The design is in
//! `docs/research/cypher-architecture.md`, and the decisions are on the state page, `docs/README.md`.
//!
//! The stages so far: [`syntax`] (text to a tree) and [`resolve`] (names bound against the
//! [`mapping`]).

pub mod mapping;
pub mod resolve;
pub mod syntax;

use std::fmt;

/// The crate name, so that the workspace has something to build and test.
pub const NAME: &str = "humemdb-cypher";

/// An error of meaning: a name that is not in scope, an aggregation where none is allowed, an
/// expression that always fails. `code` is the class of the error Neo4j raises for it
/// (`SyntaxError`, `ArithmeticError`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Semantic {
    pub code: &'static str,
    pub message: String,
    pub span: syntax::Span,
    pub line: usize,
    pub column: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Error {
    Syntax(syntax::SyntaxError),
    /// Not in version 0: the support matrix id and the fix.
    Unsupported(syntax::Unsupported),
    Semantic(Semantic),
    Mapping(mapping::MappingError),
}

impl From<syntax::Error> for Error {
    fn from(e: syntax::Error) -> Self {
        match e {
            syntax::Error::Syntax(s) => Error::Syntax(s),
            syntax::Error::Unsupported(u) => Error::Unsupported(u),
        }
    }
}

impl From<mapping::MappingError> for Error {
    fn from(e: mapping::MappingError) -> Self {
        Error::Mapping(e)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Syntax(e) => e.fmt(f),
            Error::Unsupported(e) => e.fmt(f),
            Error::Semantic(e) => write!(f, "{}:{}: {}", e.line, e.column, e.message),
            Error::Mapping(e) => write!(f, "mapping: {e:?}"),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_crate_has_its_name() {
        assert_eq!(NAME, "humemdb-cypher");
    }

    #[test]
    fn compile_returns_one_query_with_its_columns_and_parameters() {
        let m = resolve::tests::sample();
        let q = "MATCH (p:Person) WHERE p.id IN $ids RETURN p.name AS name, p";
        let p = compile(q, &m, Dialect::Sqlite, &Options::default()).unwrap();
        let cols: Vec<_> = p.columns.iter().map(|c| (c.name.as_str(), &c.ty)).collect();
        assert_eq!(
            cols,
            [
                ("name", &resolve::Type::String),
                ("p", &resolve::Type::Node)
            ]
        );
        assert_eq!(
            p.parameters,
            [Parameter {
                name: "ids".into(),
                json: true
            }]
        );
        let Step::Query { sql, binds } = &p.steps[0];
        assert!(sql.contains("json_each(?1)"), "{sql}");
        assert_eq!(binds.len(), 1);
        assert_eq!(p.access, Access::ReadOnly);
    }
}
