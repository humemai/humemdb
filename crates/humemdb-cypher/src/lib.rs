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
mod schema;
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

/// One statement to run. A runner runs the steps of a program in order, inside one savepoint
/// that it releases when every step succeeded and rolls back otherwise. New kinds of step will
/// come (writes, searches), so a runner refuses a step it does not know.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Step {
    /// Run `sql` with one value per placeholder, `?1` being `binds[0]`; its rows are the result,
    /// read with [`Program::columns`].
    Query { sql: String, binds: Vec<plan::Bind> },
    /// Run `sql`, which returns no rows, with one value per placeholder. A schema command is
    /// `Execute` steps: the record table ([`mapping::RECORD_DDL`]), then for each object its row
    /// of the record and its `CREATE ... IF NOT EXISTS` (or its `DROP ... IF EXISTS`). SQLite's
    /// `IF NOT EXISTS` is silent, so no notice says that the index was there already. A unique
    /// index over values that repeat fails with SQLite's `UNIQUE constraint failed`, which is
    /// where Neo4j raises `Neo.ClientError.Schema.ConstraintCreationFailed`.
    Execute { sql: String, binds: Vec<plan::Bind> },
    /// Run `sql`, with one value per placeholder, before the steps after it. When it returns a
    /// row, the runner stops, rolls back, and raises the error of that row, its first column the
    /// Neo4j code and its second the message; a code that starts with [`REFUSAL_PREFIX`] is a
    /// refusal instead, the rest of the code its support matrix id and the message its fix. A
    /// read with a search procedure starts with them: they name the fix when the FTS5 table, the
    /// `vec1` table, or the `vec1` extension is missing on the caller's connection, since
    /// `compile` cannot see it. So do schema commands: a uniqueness constraint where a range index
    /// has the same keys, a full-text or vector index without its extension, and a `DROP` of
    /// what the record does not hold.
    Check { sql: String, binds: Vec<plan::Bind> },
}

/// The start of the code of a [`Step::Check`] row that refuses rather than fails:
/// `HumemDB.Unsupported.schema.drop.user`.
pub const REFUSAL_PREFIX: &str = "HumemDB.Unsupported.";

/// What a program does to the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Access {
    /// Reads only: every step is a `Query`, after the `Check` steps of a search.
    ReadOnly,
    /// Creates or drops indexes, search tables, and triggers, and writes the record: `Execute`
    /// steps, after the `Check` steps that may stop them, and no rows come back.
    Schema,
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

/// Compile one Cypher read, or one schema command (`CREATE [FULLTEXT | VECTOR] INDEX ... IF NOT
/// EXISTS`, `CREATE CONSTRAINT ... IF NOT EXISTS ... IS UNIQUE`, `DROP INDEX`, `DROP
/// CONSTRAINT`), against a mapping. A caller that runs schema commands reads the record into
/// the mapping first ([`mapping::Mapping::record`]), so that a `DROP` and a search find what the
/// earlier commands created.
pub fn compile(
    query: &str,
    mapping: &mapping::Mapping,
    dialect: Dialect,
    options: &Options,
) -> Result<Program, Error> {
    let tree = match syntax::parse_statement_with(&syntax::Decypher, query, &options.limits)? {
        syntax::ast::Statement::Query(tree) => tree,
        syntax::ast::Statement::Schema(s) => return schema::compile(query, &s, mapping, dialect),
    };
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
    let mut steps: Vec<Step> = planned
        .checks
        .into_iter()
        .map(|sql| Step::Check {
            sql,
            binds: Vec::new(),
        })
        .collect();
    steps.push(Step::Query {
        sql,
        binds: planned.binds,
    });
    Ok(Program {
        steps,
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
        let Step::Query { sql, binds } = &p.steps[0] else {
            panic!("{:?}", p.steps)
        };
        assert!(sql.contains("json_each(?1)"), "{sql}");
        assert_eq!(binds.len(), 1);
        assert_eq!(p.access, Access::ReadOnly);
    }
}
