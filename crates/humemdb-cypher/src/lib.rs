//! humemdb-cypher: Cypher reads and writes (`CREATE`, `MERGE` of a node or a relationship, `SET`,
//! `REMOVE`, `DELETE`, and `DETACH DELETE`) over your own SQLite tables, through a mapping, compiled to SQL.
//!
//! Pre-alpha. The crate does no I/O: it takes text and a mapping and returns SQL. The design is in
//! `docs/research/cypher-architecture.md`, and the decisions are on the state page, `docs/README.md`.
//!
//! The stages: [`syntax`] (text to a tree), [`resolve`] (names bound against the [`mapping`]),
//! [`plan`] (relational operators), [`render`] (SQL text), joined by [`compile`]; a write goes
//! on through [`write`].

use std::collections::BTreeMap;

pub mod functions;
pub mod graph_ddl;
pub mod graph_schema;
pub mod mapping;
pub mod open_graph;
pub mod plan;
mod prune;
mod reads;
pub mod render;
pub mod resolve;
mod schema;
mod seed;
pub mod syntax;
pub mod temporal;
pub mod traversal;
mod walk_ends;
pub mod write;

use std::fmt;

pub use render::Dialect;
pub use schema::{OLD_VECTOR_PREFIX, vector_index_again, vector_index_name};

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
#[derive(Debug, Clone, Copy)]
pub struct Options {
    pub limits: syntax::Limits,
    /// Return a node or relationship that is a whole column of a read (`RETURN n`) as typed
    /// columns (see [`Column::entity`]) instead of one JSON text. Off by default, which keeps
    /// the column contract of [`Column`] as it was; a runner that reads the entity columns turns
    /// it on (#268).
    pub node_columns: bool,
    /// A filtered vector search compares the rows that its filter selects when they are this many or
    /// fewer, and searches the index for them otherwise ([`Step::Choose`]). A runner gives the
    /// limit of its index, as `humemdb_vector::COMPARE_UP_TO`; without one every search compares
    /// the rows, which is exact.
    pub search_scan_up_to: i64,
    /// Make the form of a read for the analytical copy ([`Program::scan`], [`Program::copy`]) when
    /// it could be heavy (#49). Off by default, so that a build without a copy pays nothing for it.
    pub copy_form: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            limits: syntax::Limits::default(),
            node_columns: false,
            search_scan_up_to: i64::MAX,
            copy_form: false,
        }
    }
}

/// One statement to run. Before the first step, a runner applies the [`Parameter::check`] of
/// every parameter of the program to its value and raises the error of the first that fails,
/// running nothing ([`ParameterCheck::violation`]); the SQL does not repeat these checks. Then it
/// runs the steps in order, inside one savepoint that it releases when every step succeeded and
/// rolls back otherwise. A program that writes ([`Access::Write`]) also needs the write lock
/// before its first step: outside a transaction block, the runner begins one with `BEGIN
/// IMMEDIATE` and commits it. New kinds of step will come, so a runner refuses a step, or a
/// parameter check, that it does not know.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Step {
    /// Run `sql` with one value per placeholder, `?1` being `binds[0]`; its rows are the result,
    /// read with [`Program::columns`].
    Query { sql: String, binds: Vec<plan::Bind> },
    /// A read whose vector search has a filter inside it (`SEARCH n IN (VECTOR INDEX ... WHERE
    /// ...)`), with two plans, the first exact and the second approximate. Run `probe`, which
    /// returns one integer, the number of rows the filter selects counted up to `scan_up_to + 1`.
    /// When it is `scan_up_to` or less, run `scan`, which ranks only the rows selected; otherwise
    /// run `index`, which gives the index the rows to search among. The rows of the one that ran are the result, read with
    /// [`Program::columns`].
    Choose(Box<Choice>),
    /// Run `sql`, which returns no rows, with one value per placeholder. A schema command is
    /// `Execute` steps: the record table ([`mapping::RECORD_DDL`]), then for each object its row
    /// of the record and its `CREATE ... IF NOT EXISTS` (or its `DROP ... IF EXISTS`). SQLite's
    /// `IF NOT EXISTS` is silent, so no notice says that the index was there already. A unique
    /// index over values that repeat fails with SQLite's `UNIQUE constraint failed`, which is
    /// where Neo4j raises `Neo.ClientError.Schema.ConstraintCreationFailed`.
    Execute { sql: String, binds: Vec<plan::Bind> },
    /// Make a vector index with `humemdb_vector::create_index`, or `create_index_over_keys`,
    /// unless the database has the table `humemdb_vector_<index>_meta` already.
    CreateVectorIndex(Box<NewVectorIndex>),
    /// Remove a vector index with `humemdb_vector::drop_index`.
    DropVectorIndex { index: String },
    /// Run `sql`, with one value per placeholder, before the steps after it. When it returns a
    /// row, the runner stops, rolls back, and raises the error of that row, its first column the
    /// Neo4j code and its second the message; a code that starts with [`REFUSAL_PREFIX`] is a
    /// refusal instead, the rest of the code its support matrix id and the message its fix. A
    /// read with a search procedure starts with them: they name the fix when the FTS5 table, the
    /// vector index, or the search function of `humemdb-vector` is missing on the caller's connection, since
    /// `compile` cannot see it. So do schema commands: a uniqueness constraint where a range index
    /// has the same keys, a full-text or vector index without its extension, and a `DROP` of
    /// what the record does not hold.
    Check { sql: String, binds: Vec<plan::Bind> },
    /// Write the nodes and relationships of one `CREATE`, row by row, with [`write::create`].
    Create(write::Create),
    /// Update the rows of one `SET` or `REMOVE`, row by row, with [`write::set`].
    Set(write::Set),
    /// Bind or create the nodes of one `MERGE`, row by row, with [`write::merge`].
    Merge(Box<write::Merge>),
    /// Remove rows, or empty relationship columns, for the `DELETE` clauses, with
    /// [`write::delete`].
    Delete(write::Delete),
    /// Run `sql`, which takes no values. A row of it means that the statement breaks a rule
    /// that Neo4j checks at the commit: its first column is the Neo4j code and its second the
    /// message. A statement that runs in a transaction of its own stops with that error. In a
    /// transaction block of the caller's, where Neo4j would let a later statement repair it, it
    /// stops with a refusal instead, of `feature` and with `fix`.
    Guard {
        sql: String,
        feature: &'static str,
        fix: String,
    },
    /// Run `sql`, which takes no values; the first column of each row is a notice of the
    /// result.
    Notice { sql: String },
    /// Have the temporary table [`write::HELD`] ready and empty, with the columns `columns`
    /// (the list of a `CREATE TABLE`), with [`write::hold`]. A write program keeps the table
    /// after it ends, emptied, so that the next call of the same shape does not change the
    /// schema and prepare every statement again.
    Hold { columns: String },
    /// The same for the temporary table [`write::GONE`] of a `DELETE`, a `WITHOUT ROWID` table
    /// with the definition `columns` (its columns and its primary key), with
    /// [`write::hold_gone`].
    Gone { columns: String },
    /// The same for the temporary table [`write::CARRIED`], which holds the rows that one part
    /// of a statement passes to the next, with [`write::hold_carried`].
    Carry { columns: String },
}

/// The vector index of a [`Step::CreateVectorIndex`].
#[derive(Debug, Clone, PartialEq)]
pub struct NewVectorIndex {
    /// Its name in `humemdb-vector` ([`vector_index_name`]).
    pub index: String,
    pub table: String,
    /// The key table and the column of `table` that its `key` holds, for a table whose key is not
    /// its `INTEGER PRIMARY KEY`.
    pub keys: Option<(String, String)>,
    pub column: String,
    /// `None`: the first vector gives them.
    pub dimensions: Option<i64>,
    pub similarity: mapping::Similarity,
}

/// The two plans of a [`Step::Choose`] and what picks between them.
#[derive(Debug, Clone, PartialEq)]
pub struct Choice {
    pub probe: String,
    pub probe_binds: Vec<plan::Bind>,
    pub scan_up_to: i64,
    pub scan: String,
    pub scan_binds: Vec<plan::Bind>,
    pub index: String,
    pub index_binds: Vec<plan::Bind>,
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
    /// Writes rows of the mapped tables ([`write`]): `Check`, `Execute`, `Create`, `Merge`,
    /// `Set`, `Delete`, `Guard`, and `Notice` steps, and a `Query` when the statement has a
    /// `RETURN`.
    Write,
}

/// A parameter the query reads, whether it is sent as JSON text (a list or a map), and the check
/// its value must pass before the program runs.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Parameter {
    pub name: String,
    pub json: bool,
    /// When set, the runner applies it to the value before the first step, and raises its
    /// error instead of running the program ([`ParameterCheck::violation`]).
    pub check: Option<ParameterCheck>,
    /// What the statement reads or compares of the value. JSON, which carries a list or a map,
    /// has no bytes, so the runner refuses a list, map, or node parameter that holds bytes where
    /// one of these reads them.
    pub reads: Vec<Read>,
}

impl Parameter {
    /// A parameter with no check.
    pub fn new(name: impl Into<String>, json: bool) -> Parameter {
        Parameter {
            name: name.into(),
            json,
            check: None,
            reads: Vec::new(),
        }
    }
}

/// A part of a parameter's value that a statement reads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Read {
    /// The keys into the value; `None` is each element of a list.
    pub path: Vec<Option<String>>,
    /// Whether what the value there holds is read too, and not only the value itself (which
    /// `UNWIND` reads where it is bytes and no list).
    pub deep: bool,
}

/// A rule for a parameter's value that the SQL cannot apply itself, so the runner applies it
/// before it runs the steps. New rules may come, so a runner that does not know one refuses the
/// program.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ParameterCheck {
    /// The whole of a `SKIP` or `LIMIT`: an integer of 0 or more. Neo4j 2026.10.2 raises
    /// `Neo.ClientError.Statement.ArgumentError` for anything else, and
    /// `Neo.ClientError.Statement.TypeError` for null, where SQLite would read a negative `LIMIT`
    /// as no limit and fail on a float with `datatype mismatch`. The message starts with the
    /// TCK's detail: `NegativeIntegerArgument` for a negative integer, `InvalidArgumentType` for
    /// any other value (the TCK asks for a `SyntaxError` with that detail).
    NonNegativeInteger,
    /// A write takes values from the maps of this parameter, under `keys`. The SQL reads them
    /// from JSON text, which cannot say that a value was a date, a datetime, or bytes, so the
    /// value is null or a map (with `list`, null or a list of maps and nulls) that holds none of
    /// these under the keys ([`CheckedValue::Maps`]). Bytes are the exception where the
    /// property says what they are: a key of `bytes` holds bytes or null, and a key of
    /// `vectors` may hold bytes of whole 32-bit floats, which the runner passes on as the list
    /// of the floats. A key that is in both holds null alone. Anything else is a refusal: the code of
    /// [`ParameterCheck::violation`] starts with [`REFUSAL_PREFIX`].
    MapEntries {
        list: bool,
        keys: Vec<String>,
        /// The keys that are written to a bytes property.
        bytes: Vec<String>,
        /// The keys that are written to a vector property.
        vectors: Vec<String>,
        /// The support matrix id of the write.
        feature: &'static str,
    },
}

/// What an entry of a map holds that JSON text does not keep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unkept {
    /// A date or a datetime, which would be written as a string.
    Temporal,
    /// Bytes, which would be written as a list.
    Bytes,
    /// Anything but bytes under a key that is written to a bytes property.
    NotBytes,
    /// A key that is written both to a bytes property and to a vector: no value but null serves
    /// both.
    TwoKinds,
    /// Bytes under a vector's key that are not whole 32-bit floats.
    NotFloats,
}

/// What a runner knows of a parameter's value when it applies a [`ParameterCheck`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckedValue {
    Integer(i64),
    Null,
    /// For [`ParameterCheck::MapEntries`]: a value of the shape it asks for (with `list`, a
    /// list of maps and nulls, else a map), and what a value under one of its keys holds, in a
    /// list or a map too, that JSON text does not keep.
    Maps(Option<Unkept>),
    /// Any other value: a float (`2.0` too), a string, a boolean, a list, or a map.
    Other,
}

impl ParameterCheck {
    /// The code and message of the error that the value of parameter `name` raises, or `None`
    /// when it passes. The code is Neo4j's, or starts with [`REFUSAL_PREFIX`] for a refusal, as
    /// in a [`Step::Check`] row.
    pub fn violation(&self, name: &str, value: CheckedValue) -> Option<(String, String)> {
        match self {
            ParameterCheck::MapEntries {
                list,
                keys,
                feature,
                ..
            } => {
                let shape = if *list { "a list of maps" } else { "a map" };
                let keys = keys.join(", ");
                let fix = match value {
                    CheckedValue::Null | CheckedValue::Maps(None) => return None,
                    CheckedValue::Maps(Some(Unkept::Temporal)) => format!(
                        "a map of ${name} holds a date or a datetime under a key that the statement writes ({keys}), and it would be written as a string: pass it as a parameter of its own"
                    ),
                    CheckedValue::Maps(Some(Unkept::NotBytes)) => format!(
                        "a map of ${name} holds a value that is not bytes under a key that the statement writes to a bytes property ({keys}): pass bytes, or null. A key that is also written to a property of another kind takes null alone: use two keys"
                    ),
                    CheckedValue::Maps(Some(Unkept::TwoKinds)) => format!(
                        "a map of ${name} holds a value under a key that the statement writes both to a bytes property and to a vector ({keys}): use two keys, one for the bytes and one for the vector"
                    ),
                    CheckedValue::Maps(Some(Unkept::NotFloats)) => format!(
                        "a map of ${name} holds bytes under a key that the statement writes to a vector ({keys}), and their number is not a multiple of 4: a vector takes whole 32-bit floats"
                    ),
                    CheckedValue::Maps(Some(Unkept::Bytes)) => format!(
                        "a map of ${name} holds bytes under a key that the statement writes ({keys}), and they would be written as a list: pass them as a parameter of their own"
                    ),
                    CheckedValue::Integer(_) | CheckedValue::Other => {
                        format!("the statement writes the keys {keys} of ${name}: pass {shape}")
                    }
                };
                Some((format!("{REFUSAL_PREFIX}{feature}"), fix))
            }
            ParameterCheck::NonNegativeInteger => {
                let (code, detail, why) = match value {
                    CheckedValue::Integer(n) if n >= 0 => return None,
                    CheckedValue::Integer(n) => (
                        "Neo.ClientError.Statement.ArgumentError",
                        "NegativeIntegerArgument",
                        format!("{n} is negative"),
                    ),
                    CheckedValue::Null => (
                        "Neo.ClientError.Statement.TypeError",
                        "InvalidArgumentType",
                        "the value is null".to_owned(),
                    ),
                    CheckedValue::Maps(_) | CheckedValue::Other => (
                        "Neo.ClientError.Statement.ArgumentError",
                        "InvalidArgumentType",
                        "the value is not an integer".to_owned(),
                    ),
                };
                Some((
                    code.to_owned(),
                    format!(
                        "{detail}: ${name}: SKIP and LIMIT take an integer of 0 or more, and {why}"
                    ),
                ))
            }
        }
    }
}

/// A result column: its name and its Cypher type. A node comes as a JSON object of its
/// properties with `_labels`, a relationship with `_type`; lists and maps as JSON text; booleans
/// as 0 and 1; dates and datetimes as ISO-8601 text. Inside a map (a map literal, a map
/// projection, `properties()`), a date comes as `{"$date": text}` and a datetime as
/// `{"$datetime": text}`, since the column type cannot say which entries they are.
///
/// With [`Options::node_columns`], a column of type node or relationship of a read has `entity`
/// set, and it is not one SQL column but `1 + entity.properties.len()` consecutive ones, so the
/// SQL column of a later result column is its index in `columns` plus the extra columns of the
/// entity columns before it. The first holds the tag: for a node the JSON list of its labels, for
/// a relationship its type as text, and NULL when the node or relationship is absent (an
/// `OPTIONAL MATCH` that found nothing), in which case the value is null and the rest are
/// ignored. Then one SQL column for each of `entity.properties`, in order, holding the property
/// as the mapping stores it (a boolean as 0 and 1, a list or map as JSON text, a date as text),
/// read with the property's type as a column of that type is; NULL means the entity has no such
/// property.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    pub ty: resolve::Type,
    pub entity: Option<EntityColumns>,
}

/// The SQL columns of a node or relationship column, after its tag (see [`Column`]).
#[derive(Debug, Clone, PartialEq)]
pub struct EntityColumns {
    /// A relationship, whose tag is its type and whose value has `_type`; else a node, whose tag
    /// is its labels and whose value has `_labels`.
    pub relationship: bool,
    /// The properties it can have, in mapping order, with their types.
    pub properties: Vec<(String, resolve::Type)>,
}

/// What [`compile`] returns: the steps to run, in order, and how to read their rows.
#[derive(Debug, Clone, PartialEq)]
pub struct Program {
    pub steps: Vec<Step>,
    pub parameters: Vec<Parameter>,
    pub columns: Vec<Column>,
    /// The names of `columns`, made once with the program, so that every run shares them.
    pub column_names: std::sync::Arc<[String]>,
    /// The types of `columns`, made once with the program.
    pub column_types: std::sync::Arc<[resolve::Type]>,
    pub access: Access,
    /// Labels, types, and properties the mapping does not have, as Neo4j notifies them.
    pub notes: Vec<resolve::Notice>,
    /// The full-text indexes the statement searches, one plain line each (`fulltext index
    /// notes_text (tokenizer porter unicode61)`), for `EXPLAIN`: the tokenizer decides which
    /// words match, and an index made before the default changed keeps its own.
    pub searches: Vec<String>,
    /// A read of one query whose plan could be heavy (see [`plan::may_scan`]): the only programs
    /// that a router has any reason to look at (#49).
    pub scan: bool,
    /// The same read for the analytical copy, rendered for DuckDB from a plan that reads a column
    /// as the copy holds it, made only when `scan` is set, once, with the program (#49). `None` when
    /// the plan needs something that the copy does not have.
    pub copy: Option<CopyRead>,
    /// For a `CREATE` of nodes of one table that has a simple shape: the plan of the direct
    /// insert, which a runner may take instead of the steps (see [`write::Direct`]).
    pub direct: Option<write::Direct>,
    /// For a `MERGE` of a node on its key, or a `MATCH` by key with `SET`, that has a simple shape:
    /// the plan of the direct path, which a runner may take instead of the steps (see
    /// [`write::Upsert`]).
    pub upsert: Option<write::Upsert>,
    /// For a `CREATE` or `MERGE` of one relationship between two nodes found by their keys, or
    /// a `CREATE` that makes one or both of the nodes with the relationship (#987): the
    /// plan of the direct path, which a runner may take instead of the steps (see
    /// [`write::Relate`]).
    pub relate: Option<write::Relate>,
}

/// A read written for the analytical copy: `sql` numbers its placeholders as `?1`, and `binds`
/// says what each is, as [`Step::Query`] does.
#[derive(Debug, Clone, PartialEq)]
pub struct CopyRead {
    pub sql: String,
    pub binds: Vec<plan::Bind>,
}

impl Program {
    /// A program with the shared names and types of its columns made.
    pub(crate) fn new(
        steps: Vec<Step>,
        parameters: Vec<Parameter>,
        columns: Vec<Column>,
        access: Access,
        notes: Vec<resolve::Notice>,
    ) -> Program {
        Program {
            steps,
            parameters,
            column_names: columns.iter().map(|c| c.name.clone()).collect(),
            column_types: columns.iter().map(|c| c.ty.clone()).collect(),
            columns,
            access,
            notes,
            searches: Vec::new(),
            scan: false,
            copy: None,
            direct: None,
            upsert: None,
            relate: None,
        }
    }
}

/// Compile one Cypher read, one write (`CREATE`, `MERGE` of a node, `SET`, `REMOVE`,
/// `DELETE`), or one schema command (`CREATE [FULLTEXT | VECTOR] INDEX ... IF NOT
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
    compile_with_types(query, mapping, dialect, options, &BTreeMap::new())
}

/// [`compile`] for parameter values of the given types (a parameter not named is `Any`). The
/// rules that compare, add, and convert across types then apply to a parameter as to a literal
/// of its type: `p.age = $x` with a string finds no row, and `$a + $b` with two strings
/// concatenates, where SQLite would convert `'30'` to `30` or add the strings as 0. A runner
/// that knows its values compiles with their types (a list's from its elements' with
/// [`resolve::Type::list_of`]) and keeps one program per set of types.
pub fn compile_with_types(
    query: &str,
    mapping: &mapping::Mapping,
    dialect: Dialect,
    options: &Options,
    parameter_types: &BTreeMap<String, resolve::Type>,
) -> Result<Program, Error> {
    let tree = match syntax::parse_statement_with(&syntax::Decypher, query, &options.limits)? {
        syntax::ast::Statement::Query(tree) => tree,
        syntax::ast::Statement::Schema(s) => return schema::compile(query, &s, mapping, dialect),
    };
    let original = mapping;
    // the open graph's relationships, a source for each type the statement names
    let expanded = open_graph::expand(
        mapping,
        &open_graph::named_types(&tree),
        open_graph::deletes(&tree) || open_graph::names_no_type(&tree),
        &open_graph::written_types(&tree),
    );
    let mapping: &mapping::Mapping = &expanded;
    let bound = resolve::resolve_with(query, &tree, mapping, parameter_types)?;
    if tree.clauses.iter().any(|c| {
        matches!(
            c,
            syntax::ast::Clause::Create(_)
                | syntax::ast::Clause::Merge(_)
                | syntax::ast::Clause::Set(_)
                | syntax::ast::Clause::Delete(_)
        )
    }) {
        let mut program = write::compile(query, &bound, mapping, dialect)?;
        let vectors = program
            .parameters
            .iter()
            .filter_map(|p| match &p.check {
                Some(ParameterCheck::MapEntries { list, vectors, .. }) => {
                    Some((p.name.clone(), (*list, vectors.clone())))
                }
                _ => None,
            })
            .collect();
        let mut reads = reads::of(&bound, vectors);
        for p in &mut program.parameters {
            p.reads = reads.remove(&p.name).unwrap_or_default();
        }
        program.searches = searches(&bound, mapping);
        // a lookup of open nodes by a key is served by an index, made in the transaction of the
        // statement (it rolls back with it), once: a key that has one adds nothing
        if let Some(open) = mapping.open.as_ref().filter(|o| o.writable) {
            let mut ensure: Vec<Step> = Vec::new();
            for key in open_graph::lookup_keys(&tree, mapping) {
                if !open.indexed.contains(&open_graph::index_name(&[&key])) {
                    ensure.push(Step::Execute {
                        sql: open_graph::index_ddl(&[&key]),
                        binds: Vec::new(),
                    });
                }
            }
            if !ensure.is_empty() {
                ensure.append(&mut program.steps);
                program.steps = ensure;
                // a step that is put before the program is not run by a direct plan
                program.direct = None;
                program.upsert = None;
                program.relate = None;
            }
        }
        // MERGE of a label that a table of the user's carries, and that the open graph holds
        // nodes of too: it would not find them and would make a second one
        if let Some(open) = &mapping.open {
            let mut guards: Vec<Step> = open_graph::merged_labels(&tree)
                .into_iter()
                .filter(|l| open.held.contains(l))
                .map(|l| Step::Check {
                    sql: open_graph::merge_guard(&l),
                    binds: Vec::new(),
                })
                .collect();
            if !guards.is_empty() {
                guards.append(&mut program.steps);
                program.steps = guards;
                // the guard refuses a statement that a direct plan would run
                program.direct = None;
                program.upsert = None;
                program.relate = None;
            }
        }
        return Ok(program);
    }
    let planned = plan::plan_with(query, &bound, mapping, options.node_columns)?;
    let probe = plan::search_probe(query, &bound, mapping)?;
    let sql = render::render(&planned.plan, dialect);
    let scan = options.copy_form
        && !planned.key_seeded
        && !planned.walked
        && plan::may_scan(&planned.plan);
    let mut reads = reads::of(&bound, reads::Vectors::new());
    let parameters = bound
        .parameters
        .iter()
        .map(|name| Parameter {
            name: name.clone(),
            json: planned.binds.iter().any(|b| b.parameter == *name && b.json),
            check: bound
                .count_parameters
                .contains(name)
                .then_some(ParameterCheck::NonNegativeInteger),
            reads: reads.remove(name).unwrap_or_default(),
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
    match probe {
        // a filter inside the search: the same read planned for both methods, and a count that
        // picks one when it runs
        Some(probe) => {
            let other = plan::plan_searching(
                query,
                &bound,
                mapping,
                options.node_columns,
                plan::SearchMethod::Index,
            )?;
            steps.push(Step::Choose(Box::new(Choice {
                probe: render::probe(&probe, options.search_scan_up_to, dialect),
                probe_binds: probe.binds,
                scan_up_to: options.search_scan_up_to,
                scan: sql,
                scan_binds: planned.binds,
                index: render::render(&other.plan, dialect),
                index_binds: other.binds,
            })));
        }
        None => steps.push(Step::Query {
            sql,
            binds: planned.binds,
        }),
    }
    // a type that no table declares and the open graph may hold: none may have been written
    if let Some(open) = original.open.as_ref().filter(|o| o.edge.is_some()) {
        let _ = open;
        for kind in open_graph::named_types(&tree) {
            if !original.relationships.iter().any(|r| r.rel_type == kind) {
                steps.push(Step::Notice {
                    sql: open_graph::type_never_written(&kind),
                });
            }
        }
    }
    // a lookup by a key that has no index yet scans: say how to make one
    if let Some(open) = &mapping.open {
        for key in open_graph::lookup_keys(&tree, mapping) {
            if !open.indexed.contains(&open_graph::index_name(&[&key])) {
                steps.push(Step::Notice {
                    sql: format!(
                        "SELECT {} WHERE EXISTS (SELECT 1 FROM {} LIMIT 1)",
                        open_graph::literal(&format!(
                            "no index serves a lookup by the property {key} of the open graph: a write that looks it up makes one, or run CREATE INDEX IF NOT EXISTS FOR (n:Label) ON (n.`{key}`)"
                        )),
                        open_graph::NODE_TABLE
                    ),
                });
            }
        }
    }
    // a label that only the open graph holds, and that no node has yet
    for label in &bound.open_labels {
        steps.push(Step::Notice {
            sql: open_graph::never_written(label),
        });
    }
    let mut program = Program::new(
        steps,
        parameters,
        {
            let mut entities = planned.entities.into_iter();
            planned
                .columns
                .into_iter()
                .map(|(name, ty)| Column {
                    name,
                    ty,
                    entity: entities.next().flatten(),
                })
                .collect()
        },
        Access::ReadOnly,
        bound.notices.clone(),
    );
    program.searches = searches(&bound, mapping);
    program.scan = scan && matches!(program.steps.as_slice(), [Step::Query { .. }]);
    if program.scan {
        // a plan of its own: read as the copy holds the columns; left out when it asks for a check
        // or has other columns than the SQLite plan
        program.copy = plan::plan_for_copy(query, &bound, mapping)
            .ok()
            .filter(|c| c.checks.is_empty() && c.entities.iter().all(Option::is_none))
            .map(|c| CopyRead {
                sql: render::render(&c.plan, Dialect::DuckDb),
                binds: c.binds,
            });
    }
    Ok(program)
}

/// The full-text indexes that `bound` searches, each once, as [`Program::searches`] has them.
fn searches(bound: &resolve::Bound, mapping: &mapping::Mapping) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for clause in &bound.clauses {
        let resolve::Clause::Search(s) = clause else {
            continue;
        };
        let index = &mapping.search[s.index];
        if index.kind != mapping::SearchKind::FullText {
            continue;
        }
        let line = format!(
            "fulltext index {} (tokenizer {})",
            index.name,
            index.tokenizer.as_deref().unwrap_or("unknown")
        );
        if !out.contains(&line) {
            out.push(line);
        }
    }
    out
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
                json: true,
                check: None,
                reads: vec![Read {
                    path: Vec::new(),
                    deep: true
                }]
            }]
        );
        let Step::Query { sql, binds } = &p.steps[0] else {
            panic!("{:?}", p.steps)
        };
        assert!(sql.contains("json_each(?1)"), "{sql}");
        assert_eq!(binds.len(), 1);
        assert_eq!(p.access, Access::ReadOnly);
    }

    fn sql(q: &str) -> String {
        let m = resolve::tests::sample();
        let p = compile(q, &m, Dialect::Sqlite, &Options::default()).unwrap();
        let Step::Query { sql, .. } = &p.steps[0] else {
            panic!("{:?}", p.steps)
        };
        sql.clone()
    }

    #[test]
    fn the_start_of_a_substring_does_not_overflow_at_the_largest_integer() {
        // substr counts from 1, so the start is one more than the literal (#394)
        assert!(
            sql("RETURN substring('abc', 9223372036854775807) AS x")
                .contains("9223372036854775807")
        );
        assert!(sql("RETURN substring('abc', 4, 2) AS x").contains(", 5, 2)"));
    }

    #[test]
    fn negating_the_smallest_integer_is_checked_at_run_time_not_folded() {
        // the literal -9223372036854775808 is one integer, so its negation does not fit (#391)
        for q in [
            "RETURN - -9223372036854775808 AS x",
            "RETURN -(-9223372036854775808) AS x",
            "RETURN -(- -9223372036854775808) AS x",
        ] {
            let s = sql(q);
            assert!(s.contains("humemdb_neg(-9223372036854775808)"), "{q}: {s}");
        }
    }

    #[test]
    fn negating_the_integer_next_to_the_smallest_compiles_and_the_smallest_literal_is_kept() {
        let s = sql("RETURN -9223372036854775808 AS x");
        assert!(
            s.contains("-9223372036854775808") && !s.contains("humemdb_neg"),
            "{s}"
        );
        for q in [
            "RETURN -(-9223372036854775807) AS x",
            "RETURN - -9223372036854775807 AS x",
        ] {
            assert!(sql(q).contains("humemdb_neg("), "{q}");
        }
        assert!(sql("RETURN -(9223372036854775807) AS x").contains("-9223372036854775807"));
    }

    #[test]
    fn a_skip_or_limit_parameter_carries_its_check() {
        let m = resolve::tests::sample();
        let q = "MATCH (p:Person) WHERE p.age > $min RETURN p.name SKIP $s LIMIT $l";
        let p = compile(q, &m, Dialect::Sqlite, &Options::default()).unwrap();
        let checks: Vec<_> = p
            .parameters
            .iter()
            .map(|x| (x.name.as_str(), x.check.clone()))
            .collect();
        let count = Some(ParameterCheck::NonNegativeInteger);
        assert_eq!(checks, [("l", count.clone()), ("min", None), ("s", count)]);
        let c = ParameterCheck::NonNegativeInteger;
        assert_eq!(c.violation("l", CheckedValue::Integer(0)), None);
        assert_eq!(c.violation("l", CheckedValue::Integer(2)), None);
        for (bad, want, detail) in [
            (
                CheckedValue::Integer(-1),
                "ArgumentError",
                "NegativeIntegerArgument",
            ),
            (CheckedValue::Other, "ArgumentError", "InvalidArgumentType"),
            (CheckedValue::Null, "TypeError", "InvalidArgumentType"),
        ] {
            let (code, message) = c.violation("l", bad).expect("a violation");
            assert_eq!(code, format!("Neo.ClientError.Statement.{want}"), "{bad:?}");
            assert!(message.starts_with(detail), "{bad:?}: {message}");
        }
        assert_eq!(Parameter::new("x", true).check, None);
    }

    fn program(q: &str) -> Program {
        let m = resolve::tests::sample();
        let options = Options {
            copy_form: true,
            ..Options::default()
        };
        compile(q, &m, Dialect::Sqlite, &options).unwrap()
    }

    #[test]
    fn with_the_default_options_no_form_for_the_copy_is_made() {
        let m = resolve::tests::sample();
        let q = "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) RETURN count(*) AS n";
        let p = compile(q, &m, Dialect::Sqlite, &Options::default()).unwrap();
        assert!(!p.scan && p.copy.is_none());
        assert!(program(q).scan);
    }

    #[test]
    fn a_read_from_one_node_is_not_a_scan_but_an_equality_on_another_property_is() {
        // the key of the node, by a constant or a parameter, in the pattern or in WHERE
        for q in [
            "MATCH (p:Person {id: $id})-[:KNOWS]->(f) RETURN count(f) AS n",
            "MATCH (p:Person {id: 7})-[:KNOWS]->(f) RETURN count(f) AS n",
            "MATCH (p:Person) WHERE p.id = $id RETURN count(*) AS n",
            "MATCH (p:Person {id: $id})-[:KNOWS]->(f)-[:KNOWS]->(g) RETURN count(g) AS n",
            // an OR of keys, and a key beside an OR
            "MATCH (p:Person) WHERE p.id = 1 OR p.id = 2 RETURN count(*) AS n",
            "MATCH (p:Person) WHERE p.id = 1 AND (p.age = 2 OR p.age = 3) RETURN count(*) AS n",
        ] {
            let p = program(q);
            assert!(!p.scan && p.copy.is_none(), "{q}");
        }
        // the name is not unique: such a count may touch many rows
        for q in [
            "MATCH (p:Person {name: 'x'}) RETURN count(*) AS n",
            "MATCH (p:Person) WHERE p.age = $a RETURN count(*) AS n",
            // the key does not fix the rows under one side of an OR, or under a NOT
            "MATCH (p:Person) WHERE p.id = 1 OR p.age = $a RETURN count(*) AS n",
            "MATCH (p:Person) WHERE p.age = $a OR p.id = 1 RETURN count(*) AS n",
            "MATCH (p:Person) WHERE NOT p.id = 1 RETURN count(*) AS n",
        ] {
            assert!(program(q).scan, "{q}");
        }
    }

    #[test]
    fn only_a_read_that_could_be_heavy_has_a_form_for_the_copy() {
        // a pattern over the whole graph, and an aggregate
        for q in [
            "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person), (a)-[:KNOWS]->(c) RETURN count(*) AS n",
            "MATCH (p:Person) RETURN p.age AS age, count(*) AS n ORDER BY age",
            "MATCH (p:Person) RETURN min(p.age) AS lo, max(p.name) AS hi",
        ] {
            let p = program(q);
            assert!(p.scan, "{q}");
            assert!(p.copy.is_some(), "{q}");
        }
        // a lookup, a walk from one node, a path, and a plain read are looked at by nothing
        for q in [
            "MATCH (p:Person {id: 1}) RETURN p.name AS n",
            "MATCH (p:Person {id: $id})-[:KNOWS]->(f)-[:KNOWS]->(g) RETURN g.name AS n",
            "MATCH (p:Person {id: 1})-[:KNOWS*1..3]->(f) RETURN count(*) AS n",
            "MATCH (p:Person) RETURN p.name AS n LIMIT 3",
        ] {
            let p = program(q);
            assert!(!p.scan && p.copy.is_none(), "{q}");
        }
    }

    #[test]
    fn the_form_for_the_copy_leaves_out_what_only_sqlites_types_need() {
        let q =
            "MATCH (p:Person) WHERE p.age > 5 RETURN p.age AS age, min(p.age) AS lo ORDER BY age";
        let p = program(q);
        let Step::Query { sql, .. } = &p.steps[0] else {
            panic!("{:?}", p.steps)
        };
        // SQLite's form tests the stored type of a column of numbers, the copy's does not
        assert!(sql.contains("typeof(") && sql.contains("< ''"), "{sql}");
        let copy = &p.copy.as_ref().expect("a form for the copy").sql;
        assert!(
            !copy.contains("typeof(") && !copy.contains("< ''"),
            "{copy}"
        );
        assert!(copy.contains("NULLS LAST"), "{copy}");
        assert_eq!(p.copy.as_ref().unwrap().binds.len(), 0);
    }

    #[test]
    fn a_join_with_no_condition_is_a_cross_join_for_duckdb() {
        let q = "MATCH (a:Person), (b:Person) RETURN count(*) AS n";
        let m = resolve::tests::sample();
        let tree = syntax::parse(q).unwrap();
        let bound = resolve::resolve(q, &tree, &m).unwrap();
        let planned = plan::plan_for_copy(q, &bound, &m).unwrap();
        let duck = render::render(&planned.plan, Dialect::DuckDb);
        let lite = render::render(&planned.plan, Dialect::Sqlite);
        assert!(duck.contains("CROSS JOIN"), "{duck}");
        assert!(lite.contains(" JOIN ") && !lite.contains("CROSS"), "{lite}");
    }
}
