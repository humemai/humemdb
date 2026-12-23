//! Schema commands bound against the mapping and rendered: `CREATE INDEX ... IF NOT EXISTS`,
//! `CREATE CONSTRAINT ... IS UNIQUE`, `CREATE FULLTEXT INDEX`, `CREATE VECTOR INDEX`, and `DROP
//! INDEX` and `DROP CONSTRAINT` on what they created (support matrix rows `schema.index.create`,
//! `schema.constraint.unique`, `schema.index.vector_fulltext`, and `schema.drop.own`).
//!
//! An index becomes one SQLite index per table that carries the label (or the relationship type)
//! and maps every key, named as the statement names it (`<name>_<table>` when there are several
//! tables), or `humemdb_<table>_<columns>` when it gives no name. A uniqueness constraint becomes
//! one unique index, so it needs the label on exactly one table: a unique index on each of
//! several tables would not hold across them. SQLite's `IF NOT EXISTS` is silent, so the caller
//! gets no notice where Neo4j notifies that the index or constraint exists already.
//!
//! A full-text index becomes an FTS5 table over the mapped table (`content=`, so the text is not
//! copied), a vector index a `vec1` table filled from the mapped column, each kept in sync by an
//! insert, a delete, and an update trigger on the mapped table. Both address a row by an integer
//! `rowid`: an integer key is that `rowid`. Any other key (text, say) goes through a key table
//! beside them (`rid INTEGER PRIMARY KEY AUTOINCREMENT`, `key` unique), the FTS5 table then keeps
//! its own copy of the text, and a search maps the `rid` back to the key (humemdb#238). Every object a command creates
//! is written to the record ([`RECORD_TABLE`]) in the same program, and a `DROP` reads the
//! record, through [`Mapping::record`], to drop exactly those objects.

use crate::mapping::{
    Collation, Mapping, Property, RECORD_DDL, RECORD_TABLE, Recorded, RelationshipOrigin,
    SearchIndex, SearchKind, Similarity, ValueType, json_strings,
};
use crate::render::{Dialect, quote};
use crate::syntax::ast::{Name, Schema, SchemaKind, SchemaTarget, SchemaValue};
use crate::syntax::{self, Span};
use crate::{Access, Error, Program, REFUSAL_PREFIX, Step};

/// The prefix of the FTS5 table of a full-text index: `humemdb_fts_<index name>`.
pub(crate) const FTS_PREFIX: &str = "humemdb_fts_";
/// The prefix of the `vec1` table of a vector index: `humemdb_vec_<index name>`.
pub const VEC_PREFIX: &str = "humemdb_vec_";
/// The one column of the `vec1` table of a vector index.
pub(crate) const VECTOR_COLUMN: &str = "vector";
/// The prefix of the key table of a search index over a table with a key that is not an integer:
/// `humemdb_key_<index name>`.
pub(crate) const KEY_PREFIX: &str = "humemdb_key_";

const SEARCH_ROW: &str = "schema.index.vector_fulltext";

fn refuse(query: &str, feature: &'static str, span: Span, fix: &'static str) -> Error {
    match syntax::refuse(query, feature, span, Some(fix)) {
        syntax::Error::Unsupported(u) => Error::Unsupported(u),
        syntax::Error::Syntax(s) => Error::Syntax(s),
    }
}

/// Whether the value `v` is a vector of an index with `dimensions` (`None`: any): a blob of that
/// many 32-bit floats. Backfill and the maintenance triggers put only such a row in the `vec1`
/// table, and a filtered scan reads only such a row.
pub(crate) fn vector_valid(v: &str, dimensions: Option<i64>) -> String {
    // vec1 itself refuses a value that is not finite, on insert
    let blob = dimensions.map_or(format!("length({v}) % 4 = 0 AND length({v}) > 0"), |d| {
        format!("length({v}) = {}", d * 4)
    });
    format!("CASE WHEN typeof({v}) = 'blob' THEN {blob} ELSE 0 END")
}

/// The tables the command covers, each with the columns of its keys in the order written.
fn targets(s: &Schema, mapping: &Mapping) -> (usize, Vec<(String, Vec<String>)>) {
    let mut candidates: Vec<(&str, Vec<(&str, &str)>)> = Vec::new();
    match &s.target {
        SchemaTarget::Label(l) => {
            for n in mapping.nodes.iter().filter(|n| n.labels.contains(&l.text)) {
                let props = n
                    .properties
                    .iter()
                    .map(|p| (p.name.as_str(), p.column.as_str()));
                candidates.push((n.table.as_str(), props.collect()));
            }
        }
        SchemaTarget::RelationshipType(t) => {
            for r in mapping
                .relationships
                .iter()
                .filter(|r| r.rel_type == t.text)
            {
                let table = match &r.origin {
                    RelationshipOrigin::Table { table, .. } => table,
                    RelationshipOrigin::ForeignKey { table } => table,
                };
                let props = r
                    .properties
                    .iter()
                    .map(|p| (p.name.as_str(), p.column.as_str()));
                candidates.push((table.as_str(), props.collect()));
            }
        }
    }
    let carriers = candidates.len();
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    for (table, props) in candidates {
        let columns: Option<Vec<String>> = s
            .properties
            .iter()
            .map(|k| {
                props
                    .iter()
                    .find(|(name, _)| *name == k.text)
                    .map(|(_, c)| (*c).to_owned())
            })
            .collect();
        if let Some(columns) = columns {
            let t = (table.to_owned(), columns);
            if !out.contains(&t) {
                out.push(t);
            }
        }
    }
    (carriers, out)
}

fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn check(sql: String) -> Step {
    Step::Check {
        sql,
        binds: Vec::new(),
    }
}

fn exec(sql: String) -> Step {
    Step::Execute {
        sql,
        binds: Vec::new(),
    }
}

/// A check that always stops the program with Neo4j's error.
fn fail(code: &str, message: &str) -> Step {
    check(format!(
        "SELECT {} AS code, {} AS message",
        literal(code),
        literal(message)
    ))
}

/// The check before a uniqueness constraint: a row when a plain (not unique, not partial) index
/// of `table` has exactly `columns`, in order. Neo4j 2026.10.2 refuses the constraint then, even
/// with `IF NOT EXISTS` (`Neo.ClientError.Schema.IndexAlreadyExists`, recorded in the `schema`
/// suite of the conformance cases).
/// A traversal index (#510) is not an index that the user made: it never stands in the way.
fn index_check(table: &str, columns: &[String]) -> String {
    let mut keys = format!(
        "(SELECT count(*) FROM pragma_index_info(l.name, 'main')) = {}",
        columns.len()
    );
    for (i, c) in columns.iter().enumerate() {
        keys.push_str(&format!(
            " AND (SELECT name FROM pragma_index_info(l.name, 'main') WHERE seqno = {i}) = {}",
            literal(c)
        ));
    }
    format!(
        "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an \
         index ' || l.name || ' on these keys of ' || {table} || '; a constraint cannot be \
         created until the index has been dropped' AS message FROM pragma_index_list({table}, 'main') AS l \
         WHERE l.\"unique\" = 0 AND l.partial = 0 AND l.name NOT LIKE 'humemdb!_traversal!_%' \
         ESCAPE '!' AND {keys} LIMIT 1",
        table = literal(table)
    )
}

/// The check that the name of a uniqueness constraint is free, or is the unique index on these
/// keys already: `CREATE UNIQUE INDEX IF NOT EXISTS` skips any object of that name, and a
/// constraint must not report success for the other one.
fn name_check(name: &str, table: &str, columns: &[String]) -> String {
    let mut same = format!(
        "s.type = 'index' AND s.tbl_name = {} AND (SELECT \"unique\" FROM pragma_index_list({}, 'main') \
         WHERE name = s.name) = 1 AND (SELECT count(*) FROM pragma_index_info(s.name, 'main')) = {}",
        literal(table),
        literal(table),
        columns.len()
    );
    for (i, c) in columns.iter().enumerate() {
        same.push_str(&format!(
            " AND (SELECT name FROM pragma_index_info(s.name, 'main') WHERE seqno = {i}) = {}",
            literal(c)
        ));
    }
    format!(
        "SELECT 'Neo.ClientError.Schema.ConstraintAlreadyExists' AS code, 'There already exists \
         an object named ' || s.name || ' that is not the uniqueness constraint on these keys of \
         ' || {} || '; use another name' AS message FROM sqlite_schema AS s WHERE s.name = {} \
         AND NOT ({same}) LIMIT 1",
        literal(table),
        literal(name)
    )
}

fn index_name(
    given: Option<&Name>,
    kind: SchemaKind,
    table: &str,
    columns: &[String],
    several: bool,
) -> String {
    match given {
        Some(n) if several => format!("{}_{table}", n.text),
        Some(n) => n.text.clone(),
        None => {
            let mut name = format!("humemdb_{table}_{}", columns.join("_"));
            name.push_str(match kind {
                SchemaKind::Unique => "_unique",
                SchemaKind::FullText => "_fulltext",
                SchemaKind::Vector => "_vector",
                _ => "",
            });
            name
        }
    }
}

/// What the record says about one Cypher index or constraint.
struct Entry<'a> {
    name: &'a str,
    kind: &'a str,
    entity: &'a str,
    table: &'a str,
    columns: &'a [String],
    similarity: Option<&'a str>,
    dimensions: Option<i64>,
    tokenizer: Option<&'a str>,
}

impl Entry<'_> {
    /// The record's row for one object. With `if_new`, the row is written only when no object of
    /// that name exists yet, so that an index the user made under the same name never becomes
    /// HumemDB's (the step then runs before the `CREATE ... IF NOT EXISTS`).
    fn insert(&self, object_type: &str, object: &str, sql: &str, if_new: bool) -> Step {
        let opt = |s: Option<&str>| s.map_or("NULL".to_owned(), literal);
        let mut q = format!(
            "INSERT OR IGNORE INTO {RECORD_TABLE} (name, kind, entity, tbl, columns, similarity, \
             dimensions, tokenizer, type, object, sql) SELECT {}, {}, {}, {}, {}, {}, {}, {}, {}, \
             {}, {}",
            literal(self.name),
            literal(self.kind),
            literal(self.entity),
            literal(self.table),
            literal(&json_strings(self.columns)),
            opt(self.similarity),
            self.dimensions.map_or("NULL".to_owned(), |d| d.to_string()),
            opt(self.tokenizer),
            literal(object_type),
            literal(object),
            literal(sql)
        );
        if if_new {
            q.push_str(&format!(
                " WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = {})",
                literal(object)
            ));
        }
        exec(q)
    }
}

/// The steps of a uniqueness constraint on `columns` of `table`, for a label, as `CREATE
/// CONSTRAINT ... REQUIRE n.p IS UNIQUE` makes it: the check, the record, the unique index.
/// The graph schema (#511) uses it for a key or a uniqueness constraint on a table it made.
pub(crate) fn unique_steps(
    given: Option<&str>,
    label: &str,
    table: &str,
    columns: &[String],
    mapping: &Mapping,
) -> Vec<Step> {
    let name = given.map_or_else(
        || format!("humemdb_{table}_{}_unique", columns.join("_")),
        str::to_owned,
    );
    let cols: Vec<String> = columns
        .iter()
        .map(|c| match mapping.collation(table, c) {
            Collation::Binary => quote(c),
            _ => format!("{} COLLATE BINARY", quote(c)),
        })
        .collect();
    let sql = format!(
        "CREATE UNIQUE INDEX IF NOT EXISTS main.{} ON {} ({})",
        quote(&name),
        quote(table),
        cols.join(", ")
    );
    let entry = Entry {
        name: &name,
        kind: "UNIQUENESS",
        entity: label,
        table,
        columns,
        similarity: None,
        dimensions: None,
        tokenizer: None,
    };
    vec![
        check(index_check(table, columns)),
        check(name_check(&name, table, columns)),
        exec(RECORD_DDL.to_owned()),
        entry.insert("index", &name, &sql, true),
        exec(sql),
    ]
}

pub(crate) fn compile(
    query: &str,
    s: &Schema,
    mapping: &Mapping,
    dialect: Dialect,
) -> Result<Program, Error> {
    debug_assert_eq!(dialect, Dialect::Sqlite, "a schema command is for SQLite");
    let creates = matches!(
        s.kind,
        SchemaKind::Index | SchemaKind::Unique | SchemaKind::FullText | SchemaKind::Vector
    );
    if creates && !s.if_not_exists {
        let row = match s.kind {
            SchemaKind::Unique => "schema.constraint.unique",
            SchemaKind::Index => "schema.index.create",
            _ => SEARCH_ROW,
        };
        return Err(refuse(
            query,
            row,
            s.span,
            "add IF NOT EXISTS: without it Neo4j's error depends on what exists already, which \
             compile() cannot see",
        ));
    }
    let steps = match s.kind {
        SchemaKind::Key | SchemaKind::NotNull | SchemaKind::Type => {
            return Err(refuse(
                query,
                "schema.constraint.unique",
                s.span,
                "a key, NOT NULL, or type constraint declares the graph schema: run it on a \
                 connection (compile alone cannot see the tables)",
            ));
        }
        SchemaKind::DropIndex { if_exists } => drop(s, mapping, false, if_exists),
        SchemaKind::DropConstraint { if_exists } => drop(s, mapping, true, if_exists),
        SchemaKind::FullText | SchemaKind::Vector => search(query, s, mapping)?,
        SchemaKind::Index | SchemaKind::Unique => range(query, s, mapping)?,
    };
    Ok(Program::new(
        steps,
        Vec::new(),
        Vec::new(),
        Access::Schema,
        Vec::new(),
    ))
}

fn range(query: &str, s: &Schema, mapping: &Mapping) -> Result<Vec<Step>, Error> {
    let row = match s.kind {
        SchemaKind::Unique => "schema.constraint.unique",
        _ => "schema.index.create",
    };
    let target = match &s.target {
        SchemaTarget::Label(n) | SchemaTarget::RelationshipType(n) => n,
    };
    if s.kind == SchemaKind::Unique && matches!(s.target, SchemaTarget::RelationshipType(_)) {
        return Err(refuse(
            query,
            row,
            target.span,
            "uniqueness on a relationship type is not built; create a unique index in SQL on the \
             relationship's table",
        ));
    }
    let (carriers, tables) = targets(s, mapping);
    if carriers == 0
        && matches!(s.target, SchemaTarget::Label(_))
        && mapping.open.as_ref().is_some_and(|o| o.writable)
    {
        return open_range(query, s, target, row);
    }
    if carriers == 0 {
        if mapping.open.is_none() && matches!(s.target, SchemaTarget::Label(_)) {
            return Err(
                match syntax::refuse_with(
                    query,
                    row,
                    target.span,
                    format!(
                        "no table of the mapping carries this label or type; map a table to it first, or keep names that nobody declared: {}",
                        crate::open_graph::SWITCH_ON
                    ),
                ) {
                    syntax::Error::Unsupported(u) => Error::Unsupported(u),
                    syntax::Error::Syntax(s) => Error::Syntax(s),
                },
            );
        }
        return Err(refuse(
            query,
            row,
            target.span,
            "no table of the mapping carries this label or type; map a table to it first",
        ));
    }
    if tables.is_empty() {
        return Err(refuse(
            query,
            row,
            s.properties.first().map_or(s.span, |p| p.span),
            "a key of the command is not a property of the mapping; map its column first",
        ));
    }
    if s.kind == SchemaKind::Unique && (carriers > 1 || tables.len() > 1) {
        return Err(refuse(
            query,
            row,
            target.span,
            "the label is on several tables, and a unique index on each would not hold across \
             them; create the unique indexes in SQL",
        ));
    }
    let several = tables.len() > 1;
    let (unique, kind) = if s.kind == SchemaKind::Unique {
        ("UNIQUE ", "UNIQUENESS")
    } else {
        ("", "RANGE")
    };
    let mut steps: Vec<Step> = Vec::new();
    if s.kind == SchemaKind::Unique {
        let (table, columns) = &tables[0];
        steps.push(check(index_check(table, columns)));
    }
    steps.push(exec(RECORD_DDL.to_owned()));
    for (table, columns) in &tables {
        let name = index_name(s.name.as_ref(), s.kind, table, columns, several);
        // an index of Cypher compares as Cypher does, whatever the column declares (#235)
        let cols: Vec<String> = columns
            .iter()
            .map(|c| match mapping.collation(table, c) {
                Collation::Binary => quote(c),
                _ => format!("{} COLLATE BINARY", quote(c)),
            })
            .collect();
        let sql = format!(
            "CREATE {unique}INDEX IF NOT EXISTS main.{} ON {} ({})",
            quote(&name),
            quote(table),
            cols.join(", ")
        );
        let entry = Entry {
            name: s.name.as_ref().map_or(&name, |n| &n.text),
            kind,
            entity: &target.text,
            table,
            columns,
            similarity: None,
            dimensions: None,
            tokenizer: None,
        };
        steps.push(entry.insert("index", &name, &sql, true));
        steps.push(exec(sql));
    }
    Ok(steps)
}

/// An index on properties of a label that only the open graph holds (#752): one index on the label
/// column and the properties' JSON keys, for every label, named by its keys.
fn open_range(
    query: &str,
    s: &Schema,
    target: &Name,
    row: &'static str,
) -> Result<Vec<Step>, Error> {
    if s.kind == SchemaKind::Unique {
        return Err(refuse(
            query,
            row,
            target.span,
            "uniqueness of a property of the open graph is not built; declare the label, as in CREATE NODE TABLE, to keep a key unique",
        ));
    }
    use crate::open_graph::{NODE_TABLE, index_ddl, index_name};
    let keys: Vec<&str> = s.properties.iter().map(|p| p.text.as_str()).collect();
    let name = index_name(&keys);
    let sql = index_ddl(&keys);
    let columns: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
    let entry = Entry {
        name: s.name.as_ref().map_or(&name, |n| &n.text),
        kind: "RANGE",
        entity: &target.text,
        table: NODE_TABLE,
        columns: &columns,
        similarity: None,
        dimensions: None,
        tokenizer: None,
    };
    Ok(vec![
        exec(RECORD_DDL.to_owned()),
        // the name is HumemDB's own (a write may have made the index already): the record
        // takes it under the given name, so that DROP INDEX finds it
        entry.insert("index", &name, &sql, false),
        exec(sql),
    ])
}

const FULLTEXT_OPTIONS_FIX: &str = "a full-text index reads `fulltext.analyzer` ('cjk' becomes \
     FTS5's trigram tokenizer, 'standard-no-stop-words' and 'standard' its porter unicode61 tokenizer) \
     and `fulltext.eventually_consistent`; send the command without the other options";

const VECTOR_OPTIONS_FIX: &str = "a vector index reads `vector.dimensions` (1 to 4096) and \
     `vector.similarity_function` ('cosine' or 'euclidean'), and ignores the vector.hnsw and \
     vector.quantization settings; send the command without the other options";

/// The table a search index ranks: a node table, or the edge table of a relationship type, whose
/// rows are relationships. Both have a key of one column and properties, which is all the
/// index reads of them.
struct Indexed<'a> {
    table: &'a str,
    key: &'a [String],
    properties: &'a [Property],
}

fn indexed<'a>(
    query: &str,
    s: &Schema,
    name: &Name,
    mapping: &'a Mapping,
) -> Result<Indexed<'a>, Error> {
    let relationship = matches!(s.target, SchemaTarget::RelationshipType(_));
    let found = if relationship {
        let sources: Vec<_> = mapping
            .relationships
            .iter()
            .filter(|r| r.rel_type == name.text)
            .collect();
        match sources.as_slice() {
            [] => Err(
                "no table of the mapping carries this relationship type; map a table to it first",
            ),
            [one] => match &one.origin {
                RelationshipOrigin::Table { table, .. }
                    if mapping.relationships.iter().any(|r| {
                        r.rel_type != name.text
                            && matches!(&r.origin, RelationshipOrigin::Table { table: t, .. } if t == table)
                    }) =>
                {
                    Err(
                        "this relationship type shares its table with another type, and a search \
                         index ranks the rows of one table as one type; give the type a table of \
                         its own",
                    )
                }
                RelationshipOrigin::Table { table, .. } if mapping.node_of(table).is_some() => {
                    Err(
                        "this relationship type is on a table that the mapping also gives as a \
                         node table, and a search index on that table ranks its rows as nodes, \
                         so relationship search could not find it; give the edges a table of \
                         their own that is not a node table. An index of this name that already \
                         exists is a node index: keep it by removing this statement from the \
                         script, or drop it",
                    )
                }
                RelationshipOrigin::Table { table, key } => Ok(Indexed {
                    table,
                    key,
                    properties: &one.properties,
                }),
                RelationshipOrigin::ForeignKey { .. } => Err(
                    "this relationship is a foreign key of a node table, which has no table of \
                     its own and holds no properties; give the relationship an edge table with \
                     the vector as a column, and index that",
                ),
            },
            _ => Err(
                "the relationship type is on several tables, and a search index ranks the rows \
                 of one table; give the relationships to search a type of their own",
            ),
        }
    } else {
        let sources: Vec<usize> = mapping.sources_of(&name.text).collect();
        match sources.as_slice() {
            [] => Err("no table of the mapping carries this label; map a table to it first"),
            [one] => {
                let n = &mapping.nodes[*one];
                Ok(Indexed {
                    table: &n.table,
                    key: &n.key,
                    properties: &n.properties,
                })
            }
            _ => Err(
                "the label is on several tables, and a search index ranks the rows of one table; \
                 give the rows to search a label of their own",
            ),
        }
    };
    let n = found.map_err(|fix| refuse(query, SEARCH_ROW, name.span, fix))?;
    if n.key.len() != 1 {
        return Err(refuse(
            query,
            SEARCH_ROW,
            name.span,
            "a search index needs a table whose key is one column, not several; a table with a \
             composite key has no single value to give the FTS5 or vec1 table as its row",
        ));
    }
    Ok(n)
}

/// `CREATE FULLTEXT INDEX` and `CREATE VECTOR INDEX`: the FTS5 or `vec1` table, filled once, the
/// three triggers that keep it in sync with the mapped table, and the record of all four.
fn search(query: &str, s: &Schema, mapping: &Mapping) -> Result<Vec<Step>, Error> {
    let fulltext = s.kind == SchemaKind::FullText;
    let (SchemaTarget::Label(label) | SchemaTarget::RelationshipType(label)) = &s.target;
    if fulltext && matches!(s.target, SchemaTarget::RelationshipType(_)) {
        return Err(refuse(
            query,
            SEARCH_ROW,
            label.span,
            "a full-text index on a relationship type is not built, since \
             db.index.fulltext.queryRelationships is not (#119); index a node label, or make a \
             vector index on the relationship type",
        ));
    }
    let mut similarity = Similarity::Cosine;
    let mut dimensions = None;
    let mut tokenizer = "porter unicode61";
    for (k, v) in &s.options {
        let ok = match (fulltext, k.text.as_str(), v) {
            (true, "fulltext.analyzer", SchemaValue::String(a)) => {
                match a.to_ascii_lowercase().as_str() {
                    "cjk" => tokenizer = "trigram",
                    "standard-no-stop-words" | "standard" => tokenizer = "porter unicode61",
                    _ => return Err(refuse(query, SEARCH_ROW, k.span, FULLTEXT_OPTIONS_FIX)),
                }
                true
            }
            (true, "fulltext.eventually_consistent", SchemaValue::Boolean(_)) => true,
            (false, "vector.dimensions", SchemaValue::Integer(d)) if (1..=4096).contains(d) => {
                dimensions = Some(*d);
                true
            }
            (false, "vector.similarity_function", SchemaValue::String(f)) => {
                match f.to_ascii_lowercase().as_str() {
                    "cosine" => similarity = Similarity::Cosine,
                    "euclidean" => similarity = Similarity::Euclidean,
                    _ => return Err(refuse(query, SEARCH_ROW, k.span, VECTOR_OPTIONS_FIX)),
                }
                true
            }
            (false, key, _) => {
                key.starts_with("vector.hnsw.") || key.starts_with("vector.quantization.")
            }
            _ => false,
        };
        if !ok {
            let fix = if fulltext {
                FULLTEXT_OPTIONS_FIX
            } else {
                VECTOR_OPTIONS_FIX
            };
            return Err(refuse(query, SEARCH_ROW, k.span, fix));
        }
    }
    let n = indexed(query, s, label, mapping)?;
    // an integer key is the rowid of the FTS5 or vec1 table; any other key goes through a key
    // table, which gives each key an integer of its own (rid)
    // (a key that the mapping does not expose as a property has no type to read: it is taken as
    // an integer, and a text value fails the write with SQLite's `datatype mismatch`)
    let direct = n
        .properties
        .iter()
        .find(|p| p.column == n.key[0])
        .is_none_or(|p| matches!(p.value_type, ValueType::Integer));
    let mut columns: Vec<String> = Vec::new();
    for k in &s.properties {
        let Some(p) = n.properties.iter().find(|p| p.name == k.text) else {
            return Err(refuse(
                query,
                SEARCH_ROW,
                k.span,
                "a key of the command is not a property of the mapping; map its column first",
            ));
        };
        if !fulltext
            && !matches!(
                p.value_type,
                ValueType::Json
                    | ValueType::Any
                    | ValueType::String
                    | ValueType::Bytes
                    | ValueType::Vector
            )
        {
            return Err(refuse(
                query,
                SEARCH_ROW,
                k.span,
                "a vector index reads a list of numbers stored as a BLOB of 32-bit floats, or as \
                 JSON text; map the column as a BLOB",
            ));
        }
        if !columns.contains(&p.column) {
            columns.push(p.column.clone());
        }
    }
    let kind = if fulltext { "FULLTEXT" } else { "VECTOR" };
    let name = index_name(s.name.as_ref(), s.kind, n.table, &columns, false);
    let search_table = format!("{}{name}", if fulltext { FTS_PREFIX } else { VEC_PREFIX });
    let key_table = format!("{KEY_PREFIX}{name}");
    let index = SearchIndex {
        name: name.clone(),
        kind: if fulltext {
            SearchKind::FullText
        } else {
            SearchKind::Vector(similarity)
        },
        table: n.table.to_owned(),
        search_table: search_table.clone(),
        key_table: (!direct).then(|| key_table.clone()),
        columns: if fulltext {
            columns.clone()
        } else {
            vec![VECTOR_COLUMN.to_owned()]
        },
        node_column: (!fulltext).then(|| columns[0].clone()),
        tokenizer: fulltext.then(|| tokenizer.to_owned()),
    };
    let (t, key, st) = (quote(n.table), quote(&n.key[0]), quote(&search_table));
    let kt = quote(&key_table);
    let cols: Vec<String> = columns.iter().map(|c| quote(c)).collect();
    let mut watched = vec![key.clone()];
    watched.extend(cols.iter().filter(|c| **c != key).cloned());
    let watched = watched.join(", ");
    let not_recorded = format!(
        "NOT EXISTS (SELECT 1 FROM {RECORD_TABLE} WHERE name = {} AND object = {})",
        literal(&name),
        literal(&search_table)
    );
    let trigger = |suffix: &str| format!("{search_table}_{suffix}");
    let list = cols.join(", ");
    // the vector of a row is valid when it is a JSON array of the declared length
    // a blob of that many 32-bit floats
    let valid = |v: &str| vector_valid(v, dimensions);
    // `vec1` is given the blob as it is
    let packed = |v: &str| v.to_owned();
    // a value that is not a blob of the index's vectors is refused
    let refuse_blob = |v: &str| {
        let what = dimensions.map_or("a multiple of 4 bytes".to_owned(), |d| {
            format!("{} bytes ({d} floats)", d * 4)
        });
        format!(
            "SELECT RAISE(ABORT, 'the vector column holds {what} of finite 32-bit floats, as a blob: write it with vec1_from_json(''[...]'') or bind a float32 blob of that length') WHERE {v} IS NOT NULL AND NOT ({});",
            valid(v)
        )
    };
    let distance = match similarity {
        Similarity::Cosine => "cos",
        Similarity::Euclidean => "l2",
    };
    // what a search table is made with, and what it holds from the start
    let mut create: Vec<String> = Vec::new();
    let mut fill: Vec<String> = Vec::new();
    let mut rebuild: Vec<String> = Vec::new();
    if !direct {
        // the key column has the collation of the node key, so that two keys the table takes as
        // one are one here too (a NULL key is not searchable: it has no value to map)
        let collate = match mapping.collation(n.table, &n.key[0]) {
            Collation::Binary | Collation::Unknown => String::new(),
            Collation::NoCase => " COLLATE NOCASE".to_owned(),
            Collation::RTrim => " COLLATE RTRIM".to_owned(),
            Collation::Other(c) => format!(" COLLATE {}", quote(&c)),
        };
        create.push(format!(
            "CREATE TABLE IF NOT EXISTS {kt} (rid INTEGER PRIMARY KEY AUTOINCREMENT, key{collate} \
             NOT NULL UNIQUE)"
        ));
        fill.push(format!(
            "INSERT INTO {kt}(key) SELECT {t}.{key} FROM {t} WHERE {t}.{key} IS NOT NULL AND \
             {not_recorded}"
        ));
    }
    if fulltext {
        // with a key table, the FTS5 table keeps its own copy of the text: its rows are the rids
        let content = if direct {
            format!(
                ", content={}, content_rowid={}",
                literal(n.table),
                literal(&n.key[0])
            )
        } else {
            String::new()
        };
        create.push(format!(
            "CREATE VIRTUAL TABLE IF NOT EXISTS {st} USING fts5({list}{content}, tokenize={})",
            literal(tokenizer)
        ));
        if direct {
            fill.push(format!(
                "INSERT INTO {st}({st}) SELECT 'rebuild' WHERE {not_recorded}"
            ));
        } else {
            let from_t = cols
                .iter()
                .map(|c| format!("{t}.{c}"))
                .collect::<Vec<_>>()
                .join(", ");
            fill.push(format!(
                "INSERT INTO {st}(rowid, {list}) SELECT {kt}.rid, {from_t} FROM {kt} JOIN {t} ON \
                 {t}.{key} = {kt}.key WHERE {not_recorded}"
            ));
        }
    } else {
        create.push(format!(
            "CREATE VIRTUAL TABLE IF NOT EXISTS {st} USING vec1({VECTOR_COLUMN})"
        ));
        let c = &cols[0];
        if direct {
            fill.push(format!(
                "INSERT INTO {st}(rowid, {VECTOR_COLUMN}) SELECT {key}, {} \
                 FROM {t} WHERE {} AND {not_recorded}",
                packed(c),
                valid(c)
            ));
        } else {
            fill.push(format!(
                "INSERT INTO {st}(rowid, {VECTOR_COLUMN}) SELECT {kt}.rid, {} \
                 FROM {kt} JOIN {t} ON {t}.{key} = {kt}.key WHERE {} AND {not_recorded}",
                packed(&format!("{t}.{c}")),
                valid(&format!("{t}.{c}"))
            ));
        }
        rebuild.push(format!(
            "INSERT INTO {st}(cmd, arg) SELECT 'rebuild', '{{index:\"flat\", \
             distance:\"{distance}\"}}' WHERE {not_recorded}"
        ));
    }
    // the triggers: what one row adds to the search table, and what it takes away
    let (insert, delete, update) = if direct {
        let (insert, delete) = if fulltext {
            let vals = |row: &str| {
                cols.iter()
                    .map(|c| format!("{row}.{c}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            (
                format!(
                    "INSERT INTO {st}(rowid, {list}) VALUES (new.{key}, {});",
                    vals("new")
                ),
                format!(
                    "INSERT INTO {st}({st}, rowid, {list}) VALUES ('delete', old.{key}, {});",
                    vals("old")
                ),
            )
        } else {
            let c = &cols[0];
            (
                format!(
                    "{} INSERT INTO {st}(rowid, {VECTOR_COLUMN}) SELECT new.{key}, {} WHERE {};",
                    refuse_blob(&format!("new.{c}")),
                    packed(&format!("new.{c}")),
                    valid(&format!("new.{c}"))
                ),
                format!("DELETE FROM {st} WHERE rowid = old.{key};"),
            )
        };
        let update = format!("{delete} {insert}");
        (insert, delete, update)
    } else {
        // `retire` takes a key out of the search table and the key table, `add` puts the row
        // that the node table holds under that key back, with a new rid. `add` reads the row
        // from the table, so a trigger of the user's that ran first is seen. The insert trigger
        // retires first: with recursive triggers off, a row that `REPLACE` removed fired no
        // delete trigger, and its key would still be in the key table.
        let retire = |k: &str| {
            format!(
                "DELETE FROM {st} WHERE rowid = (SELECT rid FROM {kt} WHERE key = {k}); \
                 DELETE FROM {kt} WHERE key = {k};"
            )
        };
        let add = |k: &str| {
            let (what, values) = if fulltext {
                (
                    list.clone(),
                    cols.iter()
                        .map(|c| format!("{t}.{c}"))
                        .collect::<Vec<_>>()
                        .join(", "),
                )
            } else {
                (
                    VECTOR_COLUMN.to_owned(),
                    packed(&format!("{t}.{}", cols[0])),
                )
            };
            let when = if fulltext {
                String::new()
            } else {
                format!(" AND {}", valid(&format!("{t}.{}", cols[0])))
            };
            format!(
                "{} INSERT INTO {kt}(key) SELECT {t}.{key} FROM {t} WHERE {t}.{key} = {k}; \
                 INSERT INTO {st}(rowid, {what}) SELECT {kt}.rid, {values} FROM {kt} JOIN {t} ON \
                 {t}.{key} = {kt}.key WHERE {kt}.key = {k}{when};",
                if fulltext {
                    String::new()
                } else {
                    refuse_blob(&format!("new.{}", cols[0]))
                }
            )
        };
        let (new, old) = (format!("new.{key}"), format!("old.{key}"));
        (
            format!("{} {}", retire(&new), add(&new)),
            retire(&old),
            format!("{} {} {}", retire(&old), retire(&new), add(&new)),
        )
    };
    let triggers = [
        (
            trigger("insert"),
            format!(
                "CREATE TRIGGER IF NOT EXISTS {} AFTER INSERT ON {t} BEGIN {insert} END",
                quote(&trigger("insert"))
            ),
        ),
        (
            trigger("delete"),
            format!(
                "CREATE TRIGGER IF NOT EXISTS {} AFTER DELETE ON {t} BEGIN {delete} END",
                quote(&trigger("delete"))
            ),
        ),
        (
            trigger("update"),
            format!(
                "CREATE TRIGGER IF NOT EXISTS {} AFTER UPDATE OF {watched} ON {t} BEGIN {update} \
                 END",
                quote(&trigger("update"))
            ),
        ),
    ];
    let sim = match similarity {
        Similarity::Cosine => "cosine",
        Similarity::Euclidean => "euclidean",
    };
    let entry = Entry {
        name: &name,
        kind,
        entity: &label.text,
        table: n.table,
        columns: &columns,
        similarity: (!fulltext).then_some(sim),
        dimensions,
        tokenizer: fulltext.then_some(tokenizer),
    };
    // SQLite names compare without regard to ASCII case, so `i` and `I` would share one search
    // table: the second command would rebuild the first index's table under its own metric
    if let Some(other) = mapping.search.iter().find(|o| {
        o.search_table != search_table && o.search_table.eq_ignore_ascii_case(&search_table)
    }) {
        let fix = format!(
            "an index named {} already exists, and SQLite compares names without regard to \
             case, so {name} would share its tables: drop {0} first, or choose a name that \
             differs by more than case",
            other.name
        );
        return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix).into());
    }
    // `IF NOT EXISTS` is no success for an index that does not fit its table (#817): it is
    // refused, with the statements that make it again
    if let Some(fix) = mapping.broken_index(&name) {
        return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix.to_owned()).into());
    }
    let mut steps = vec![extension_check(&index)];
    if !fulltext {
        if let Some(fix) = mapping.legacy_vector_index(n.table, &columns[0]) {
            return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix).into());
        }
        // a vector stored as JSON text would be left out of the index without a word
        let c = &cols[0];
        steps.push(check(format!(
            "SELECT {} AS code, {} AS message FROM {t} WHERE typeof({t}.{c}) = 'text' LIMIT 1",
            literal(&format!("{REFUSAL_PREFIX}{SEARCH_ROW}")),
            literal(&format!(
                "the column {} of {} holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE {t} SET {c} = vec1_from_json({c}) WHERE typeof({c}) = 'text'",
                columns[0], n.table
            ))
        )));
        // so would a blob of the wrong length: the backfill skips it and a search omits it.
        // An index that exists is left as it is (IF NOT EXISTS), whatever dimensions this one names.
        let exists = mapping
            .record
            .iter()
            .any(|r| r.name == name && r.object == search_table);
        if !exists {
            let (bytes, wrong) = dimensions.map_or(
                (
                    "a multiple of 4 bytes".to_owned(),
                    format!("length({c}) % 4 <> 0 OR length({c}) = 0"),
                ),
                |d| {
                    (
                        format!("{} bytes ({d} floats)", d * 4),
                        format!("length({c}) <> {}", d * 4),
                    )
                },
            );
            steps.push(check(format!(
            "SELECT {} AS code, {} AS message FROM {t} WHERE typeof({c}) = 'blob' AND ({wrong}) LIMIT 1",
            literal(&format!("{REFUSAL_PREFIX}{SEARCH_ROW}")),
            literal(&format!(
                "the column {} of {} holds a blob that is not {bytes} of 32-bit floats, which a vector index would leave out: set the vector to NULL for those rows, as in UPDATE {t} SET {c} = NULL WHERE typeof({c}) = 'blob' AND ({wrong}), or write it again with the right length, as in UPDATE {t} SET {c} = vec1_from_json('[...]') WHERE ...",
                columns[0], n.table
            ))
        )));
        }
    }
    steps.push(exec(RECORD_DDL.to_owned()));
    steps.extend(create.iter().cloned().map(exec));
    steps.extend(fill.into_iter().map(exec));
    steps.extend(rebuild.into_iter().map(exec));
    steps.extend(triggers.iter().map(|(_, sql)| exec(sql.clone())));
    // the search table is the last of `create`; its record row comes first, since `DROP`
    // reads the extension it needs from it
    steps.push(entry.insert("table", &search_table, &create[create.len() - 1], false));
    if !direct {
        steps.push(entry.insert("table", &key_table, &create[0], false));
    }
    for (object, sql) in &triggers {
        steps.push(entry.insert("trigger", object, sql, false));
    }
    Ok(steps)
}

/// The check that the extension of a search index (FTS5 or vec1) is on the caller's connection,
/// with the fix a search names (its first check), as a refusal: the command cannot run there.
fn extension_check(index: &SearchIndex) -> Step {
    let search = crate::plan::search_checks(index).remove(0);
    check(search.replacen(
        &literal(crate::plan::SEARCH_FAILED),
        &literal(&format!("{REFUSAL_PREFIX}{SEARCH_ROW}")),
        1,
    ))
}

const USER_FIX: &str = "HumemDB drops only the indexes and constraints that its own schema \
     commands created (the record in humemdb_objects); this one is not in it, so drop it in SQL";

/// `DROP INDEX` and `DROP CONSTRAINT`: the objects the record holds under the name, newest
/// first, and their rows; a refusal for an index or table of that name that the record does not
/// hold; Neo4j's error for a name that is nowhere, unless `IF EXISTS`.
fn drop(s: &Schema, mapping: &Mapping, constraint: bool, if_exists: bool) -> Vec<Step> {
    let name = s.name.as_ref().map_or("", |n| n.text.as_str());
    let rows: Vec<&Recorded> = mapping.record.iter().filter(|r| r.name == name).collect();
    let mut steps = Vec::new();
    let Some(first) = rows.first() else {
        steps.push(check(format!(
            "SELECT {} AS code, {} AS message FROM sqlite_schema WHERE type IN ('index', 'table') \
             AND name = {} LIMIT 1",
            literal(&format!("{REFUSAL_PREFIX}schema.drop.user")),
            literal(USER_FIX),
            literal(name)
        )));
        if !if_exists {
            steps.push(if constraint {
                fail(
                    "Neo.DatabaseError.Schema.ConstraintDropFailed",
                    &format!("Unable to drop constraint `{name}`: No such constraint {name}."),
                )
            } else {
                fail(
                    "Neo.DatabaseError.Schema.IndexDropFailed",
                    &format!("Unable to drop index called `{name}`. There is no such index."),
                )
            });
        }
        return steps;
    };
    let is_constraint = first.kind == "UNIQUENESS";
    if is_constraint != constraint {
        steps.push(if constraint {
            fail(
                "Neo.DatabaseError.Schema.ConstraintDropFailed",
                &format!("Unable to drop constraint `{name}`: No such constraint {name}."),
            )
        } else {
            fail(
                "Neo.DatabaseError.Schema.IndexDropFailed",
                &format!("Unable to drop index: Index belongs to constraint: `{name}`"),
            )
        });
        return steps;
    }
    if let Some(v) = rows
        .iter()
        .find(|r| r.kind == "VECTOR" && r.object_type == "table")
    {
        // dropping a vec1 table needs the extension
        let index = SearchIndex {
            name: name.to_owned(),
            kind: SearchKind::Vector(Similarity::Cosine),
            table: v.table.clone(),
            search_table: v.object.clone(),
            key_table: None,
            columns: vec![VECTOR_COLUMN.to_owned()],
            node_column: None,
            tokenizer: None,
        };
        steps.push(extension_check(&index));
    }
    steps.push(exec(format!(
        "DELETE FROM {RECORD_TABLE} WHERE name = {}",
        literal(name)
    )));
    for r in rows.iter().rev() {
        let what = match r.object_type.as_str() {
            "trigger" => "TRIGGER",
            "table" => "TABLE",
            _ => "INDEX",
        };
        steps.push(exec(format!("DROP {what} IF EXISTS {}", quote(&r.object))));
    }
    steps
}

#[cfg(test)]
mod tests {
    use crate::mapping::{NodeSource, Property, ValueType};
    use crate::resolve::tests::sample;
    use crate::{Access, Dialect, Error, Options, Step, compile};

    /// The statements that create the indexes, without the record's own.
    fn sql(q: &str, m: &crate::mapping::Mapping) -> Vec<String> {
        let p = compile(q, m, Dialect::Sqlite, &Options::default())
            .unwrap_or_else(|e| panic!("{q}: {e}"));
        assert_eq!(p.access, Access::Schema);
        assert!(p.columns.is_empty() && p.parameters.is_empty());
        p.steps
            .into_iter()
            .filter_map(|s| match s {
                Step::Execute { sql, binds } => {
                    assert!(binds.is_empty());
                    (!sql.contains("humemdb_objects")).then_some(sql)
                }
                Step::Check { sql, .. } => {
                    assert!(q.contains("CONSTRAINT"), "{q}: a check before an index");
                    assert!(sql.starts_with("SELECT 'Neo.ClientError.Schema.IndexAlreadyExists'"));
                    None
                }
                other => panic!("{q}: a schema program with {other:?}"),
            })
            .collect()
    }

    #[test]
    fn the_check_before_a_constraint_finds_a_plain_index_on_the_same_keys() {
        let m = sample();
        let p = compile(
            "CREATE CONSTRAINT c IF NOT EXISTS FOR (p:Person) REQUIRE (p.name, p.age) IS UNIQUE",
            &m,
            Dialect::Sqlite,
            &Options::default(),
        )
        .unwrap();
        let Step::Check { sql, .. } = &p.steps[0] else {
            panic!("{:?}", p.steps)
        };
        assert!(sql.contains("pragma_index_list('Person', 'main')"), "{sql}");
        assert!(
            sql.contains("seqno = 0) = 'name'") && sql.contains("seqno = 1) = 'age'"),
            "{sql}"
        );
        assert!(
            sql.contains("count(*) FROM pragma_index_info(l.name, 'main')) = 2"),
            "{sql}"
        );
    }

    fn refused(q: &str, m: &crate::mapping::Mapping) -> (&'static str, String) {
        match compile(q, m, Dialect::Sqlite, &Options::default()) {
            Err(Error::Unsupported(u)) => {
                (u.feature, u.fix.map(|f| f.into_owned()).unwrap_or_default())
            }
            other => panic!("{q}: expected a refusal, got {other:?}"),
        }
    }

    #[test]
    fn an_index_is_named_as_the_statement_names_it() {
        let m = sample();
        assert_eq!(
            sql(
                "CREATE INDEX person_name IF NOT EXISTS FOR (p:Person) ON (p.name)",
                &m
            ),
            [r#"CREATE INDEX IF NOT EXISTS main."person_name" ON "Person" ("name")"#]
        );
        assert_eq!(
            sql(
                "CREATE INDEX IF NOT EXISTS FOR (p:Person) ON (p.name, p.age)",
                &m
            ),
            [
                r#"CREATE INDEX IF NOT EXISTS main."humemdb_Person_name_age" ON "Person" ("name", "age")"#
            ]
        );
        assert_eq!(
            sql(
                "CREATE INDEX k IF NOT EXISTS FOR ()-[k:KNOWS]-() ON (k.since)",
                &m
            ),
            [r#"CREATE INDEX IF NOT EXISTS main."k" ON "KNOWS" ("since")"#]
        );
    }

    #[test]
    fn a_constraint_is_a_unique_index_on_one_table() {
        let m = sample();
        assert_eq!(
            sql(
                "CREATE CONSTRAINT person_id IF NOT EXISTS FOR (p:Person) REQUIRE p.id IS UNIQUE",
                &m
            ),
            [r#"CREATE UNIQUE INDEX IF NOT EXISTS main."person_id" ON "Person" ("id")"#]
        );
        assert_eq!(
            sql(
                "CREATE CONSTRAINT IF NOT EXISTS FOR (p:Person) REQUIRE p.name IS UNIQUE",
                &m
            ),
            [
                r#"CREATE UNIQUE INDEX IF NOT EXISTS main."humemdb_Person_name_unique" ON "Person" ("name")"#
            ]
        );
    }

    #[test]
    fn every_object_is_recorded_before_it_is_created_unless_it_exists() {
        let m = sample();
        let p = compile(
            "CREATE INDEX person_name IF NOT EXISTS FOR (p:Person) ON (p.name)",
            &m,
            Dialect::Sqlite,
            &Options::default(),
        )
        .unwrap();
        let sqls: Vec<&str> = p
            .steps
            .iter()
            .map(|s| match s {
                Step::Execute { sql, .. } => sql.as_str(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert!(sqls[0].starts_with("CREATE TABLE IF NOT EXISTS humemdb_objects"));
        assert!(sqls[1].starts_with("INSERT OR IGNORE INTO humemdb_objects"));
        assert!(
            sqls[1].contains("'person_name', 'RANGE', 'Person', 'Person', '[\"name\"]'"),
            "{}",
            sqls[1]
        );
        assert!(sqls[1].ends_with(
            "WHERE NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'person_name')"
        ));
        assert!(sqls[2].starts_with("CREATE INDEX"));
    }

    #[test]
    fn a_label_over_several_tables_gets_one_index_per_table_and_no_constraint() {
        let mut m = sample();
        let mut other = m.nodes.iter().find(|n| n.table == "City").cloned().unwrap();
        other.labels.push("Place".into());
        m.nodes.retain(|n| n.table != "City");
        m.nodes.push(other);
        m.nodes.push(NodeSource {
            labels: vec!["Place".into()],
            table: "Region".into(),
            key: vec!["id".into()],
            properties: vec![Property {
                name: "name".into(),
                column: "title".into(),
                value_type: ValueType::String,
            }],
        });
        assert_eq!(
            sql(
                "CREATE INDEX place_name IF NOT EXISTS FOR (p:Place) ON (p.name)",
                &m
            ),
            [
                r#"CREATE INDEX IF NOT EXISTS main."place_name_City" ON "City" ("name")"#,
                r#"CREATE INDEX IF NOT EXISTS main."place_name_Region" ON "Region" ("title")"#
            ]
        );
        let (id, fix) = refused(
            "CREATE CONSTRAINT IF NOT EXISTS FOR (p:Place) REQUIRE p.name IS UNIQUE",
            &m,
        );
        assert_eq!(id, "schema.constraint.unique");
        assert!(fix.contains("several tables"), "{fix}");
        let (id, fix) = refused(
            "CREATE FULLTEXT INDEX place_text IF NOT EXISTS FOR (p:Place) ON EACH [p.name]",
            &m,
        );
        assert_eq!(id, "schema.index.vector_fulltext");
        assert!(fix.contains("several tables"), "{fix}");
    }

    #[test]
    fn what_the_mapping_lacks_is_refused_with_the_fix() {
        let m = sample();
        for (q, id, words) in [
            (
                "CREATE INDEX i IF NOT EXISTS FOR (n:Nobody) ON (n.x)",
                "schema.index.create",
                "map a table",
            ),
            (
                "CREATE INDEX i IF NOT EXISTS FOR (n:Person) ON (n.email)",
                "schema.index.create",
                "map its column",
            ),
            (
                "CREATE CONSTRAINT c IF NOT EXISTS FOR ()-[k:KNOWS]-() REQUIRE k.since IS UNIQUE",
                "schema.constraint.unique",
                "relationship",
            ),
            (
                "CREATE FULLTEXT INDEX f IF NOT EXISTS FOR ()-[k:KNOWS]-() ON EACH [k.since]",
                "schema.index.vector_fulltext",
                "#119",
            ),
            (
                "CREATE FULLTEXT INDEX f IF NOT EXISTS FOR (p:Person) ON EACH [p.name] OPTIONS {indexConfig: {`fulltext.analyzer`: 'english'}}",
                "schema.index.vector_fulltext",
                "cjk",
            ),
            (
                "CREATE VECTOR INDEX v IF NOT EXISTS FOR (p:Person) ON p.name OPTIONS {indexConfig: {`vector.similarity_function`: 'dot'}}",
                "schema.index.vector_fulltext",
                "euclidean",
            ),
            (
                "CREATE VECTOR INDEX v IF NOT EXISTS FOR (p:Person) ON p.age",
                "schema.index.vector_fulltext",
                "JSON",
            ),
        ] {
            let (f, fix) = refused(q, &m);
            assert_eq!(f, id, "{q}");
            assert!(fix.contains(words), "{q}: {fix}");
        }
    }
}
