//! humemdb-cypher: Cypher reads over your own SQLite tables, through a mapping, compiled to SQL.
//!
//! Pre-alpha. The crate does no I/O: it takes text and a mapping and returns SQL. The design is in
//! `docs/research/cypher-architecture.md`, and the decisions are on the state page, `docs/README.md`.
//!
//! The stages: [`syntax`] (text to a tree), [`resolve`] (names bound against the [`mapping`]),
//! [`plan`] (relational operators), [`render`] (SQL text), joined by [`compile`].

pub mod mapping;
pub mod plan;
pub mod render;
pub mod resolve;
pub mod syntax;

use std::fmt;

pub use render::Dialect;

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

/// What [`compile`] may do besides the defaults.
#[derive(Debug, Clone, Copy, Default)]
pub struct Options {
    pub limits: syntax::Limits,
}

/// One statement to run. Version 0 reads, so there is one `Query`.
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    /// Run `sql` with one value per placeholder, `?1` being `binds[0]`.
    Query { sql: String, binds: Vec<plan::Bind> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    ReadOnly,
}

/// A parameter the query reads, and whether it is sent as JSON text (a list or a map).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parameter {
    pub name: String,
    pub json: bool,
}

/// A result column: its name and its Cypher type. A node comes as a JSON object of its
/// properties with `_labels`, a relationship with `_type`; lists and maps as JSON text; booleans
/// as 0 and 1; dates and datetimes as ISO-8601 text. Inside a map (a map literal, a map
/// projection, `properties()`), a date comes as `{"$date": text}` and a datetime as
/// `{"$datetime": text}`, since the column type cannot say which entries they are.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    pub ty: resolve::Type,
}

/// What [`compile`] returns: the steps to run, in order, and how to read their rows.
#[derive(Debug, Clone, PartialEq)]
pub struct Program {
    pub steps: Vec<Step>,
    pub parameters: Vec<Parameter>,
    pub columns: Vec<Column>,
    pub access: Access,
    /// Labels, types, and properties the mapping does not have, as Neo4j notifies them.
    pub notes: Vec<resolve::Notice>,
}

/// Compile one Cypher read against a mapping.
pub fn compile(
    query: &str,
    mapping: &mapping::Mapping,
    dialect: Dialect,
    options: &Options,
) -> Result<Program, Error> {
    let tree = syntax::parse_with(&syntax::Decypher, query, &options.limits)?;
    let bound = resolve::resolve(query, &tree, mapping)?;
    let planned = plan::plan(query, &bound, mapping)?;
    let sql = render::render(&planned.plan, dialect);
    let parameters = bound
        .parameters
        .iter()
        .map(|name| Parameter {
            name: name.clone(),
            json: planned.binds.iter().any(|b| b.parameter == *name && b.json),
        })
        .collect();
    Ok(Program {
        steps: vec![Step::Query {
            sql,
            binds: planned.binds,
        }],
        parameters,
        columns: planned
            .columns
            .into_iter()
            .map(|(name, ty)| Column { name, ty })
            .collect(),
        access: Access::ReadOnly,
        notes: bound.notices,
    })
}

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
