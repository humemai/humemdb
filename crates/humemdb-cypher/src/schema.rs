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
//! copied), kept in sync by an insert, a delete, and an update trigger on the mapped table. A vector
//! index is an index of `humemdb-vector` over the mapped column ([`Step::CreateVectorIndex`]), which
//! makes its own triggers. Both address a row by an integer `rowid`: an integer key is that `rowid`.
//! Any other key (text, say) goes through a key table beside them (`rid INTEGER PRIMARY KEY
//! AUTOINCREMENT`, `key` unique), which triggers on the mapped table keep in sync; the FTS5 table
//! then keeps its own copy of the text, the vectors stay in the mapped table alone, and a search
//! maps the `rid` back to the key (humemdb#238). Every object a command creates is written to the record ([`RECORD_TABLE`]) in the same program, and a `DROP` reads the
//! record, through [`Mapping::record`], to drop exactly those objects.

use crate::mapping::{
    Collation, Mapping, Packed, Property, RECORD_DDL, RECORD_TABLE, Recorded, RelationshipOrigin,
    SearchIndex, SearchKind, Similarity, ValueType, json_strings,
};
use crate::render::{Dialect, quote};
use crate::syntax::ast::{Name, Schema, SchemaKind, SchemaTarget, SchemaValue};
use crate::syntax::{self, Span};
use crate::{
    Access, Error, GraphSettings, NewVectorIndex, Program, REFUSAL_PREFIX, Step, VectorType,
};

/// The prefix of the FTS5 table of a full-text index: `humemdb_fts_<index name>`.
pub(crate) const FTS_PREFIX: &str = "humemdb_fts_";
/// The prefix of the tables and triggers that `humemdb-vector` makes for an index:
/// `humemdb_vector_<index>_meta` is the table that every index has.
pub(crate) const VECTOR_PREFIX: &str = "humemdb_vector_";
/// The prefix of the key table of a search index over a table with a key that is not an integer:
/// `humemdb_key_<index name>`.
pub(crate) const KEY_PREFIX: &str = "humemdb_key_";

/// The name that `humemdb-vector` knows the vector index `name` by: letters, digits, and `_`, any
/// other byte as `_` and its two hexadecimal digits. So is a `_` before two such digits, so that no
/// two names become one: `a-b` is `a_2db`, and `a_2db` is `a_5f2db`.
pub fn vector_index_name(name: &str) -> String {
    let mut out = String::new();
    for (i, b) in name.bytes().enumerate() {
        let next = name.as_bytes().get(i + 1..i + 3);
        let like_a_byte = next.is_some_and(|n| n.iter().all(u8::is_ascii_hexdigit));
        if b.is_ascii_alphanumeric() || (b == b'_' && !like_a_byte) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("_{b:02x}"));
        }
    }
    out
}

const SEARCH_ROW: &str = "schema.index.vector_fulltext";

fn refuse(query: &str, feature: &'static str, span: Span, fix: &'static str) -> Error {
    match syntax::refuse(query, feature, span, Some(fix)) {
        syntax::Error::Unsupported(u) => Error::Unsupported(u),
        syntax::Error::Syntax(s) => Error::Syntax(s),
    }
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
        "(SELECT count(*) FROM temp.pragma_index_info(l.name, 'main')) = {}",
        columns.len()
    );
    for (i, c) in columns.iter().enumerate() {
        keys.push_str(&format!(
            " AND (SELECT name FROM temp.pragma_index_info(l.name, 'main') WHERE seqno = {i}) = {}",
            literal(c)
        ));
    }
    format!(
        "SELECT 'Neo.ClientError.Schema.IndexAlreadyExists' AS code, 'There already exists an \
         index ' || l.name || ' on these keys of ' || {table} || '; a constraint cannot be \
         created until the index has been dropped' AS message FROM temp.pragma_index_list({table}, 'main') AS l \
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
        "s.type = 'index' AND s.tbl_name = {} AND (SELECT \"unique\" FROM temp.pragma_index_list({}, 'main') \
         WHERE name = s.name) = 1 AND (SELECT count(*) FROM temp.pragma_index_info(s.name, 'main')) = {}",
        literal(table),
        literal(table),
        columns.len()
    );
    for (i, c) in columns.iter().enumerate() {
        same.push_str(&format!(
            " AND (SELECT name FROM temp.pragma_index_info(s.name, 'main') WHERE seqno = {i}) = {}",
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

/// An unnamed search index keeps its name when its table is renamed, so an unnamed index of a
/// new table of the old name can make the same name, which is no success then: the fix to say.
fn name_of_another(mapping: &Mapping, name: &str, table: &str) -> Option<String> {
    let other = mapping
        .record
        .iter()
        .find(|r| r.name.eq_ignore_ascii_case(name) && !r.table.eq_ignore_ascii_case(table))?;
    Some(format!(
        "the name {name}, which HumemDB gives to this unnamed index, is taken by an index on \
         {}: give this index a name",
        other.table
    ))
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
        SchemaKind::FullText | SchemaKind::Vector => search(query, s, mapping, None)?,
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

/// A name of an index or constraint that starts with `humemdb_` is one that HumemDB gives to an
/// unnamed one, and a table rename changes it: a statement does not write one.
pub(crate) fn refuse_our_name(query: &str, s: &Schema) -> Result<(), Error> {
    match &s.name {
        Some(n) if n.text.to_ascii_lowercase().starts_with("humemdb_") => Err(refuse(
            query,
            "schema.constraint.unique",
            n.span,
            "index and constraint names that start with humemdb_ are HumemDB's, which a table \
             rename changes: write another name, or leave the name out",
        )),
        _ => Ok(()),
    }
}

fn range(query: &str, s: &Schema, mapping: &Mapping) -> Result<Vec<Step>, Error> {
    refuse_our_name(query, s)?;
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
    if carriers == 0 {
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
        if s.name.is_none()
            && let Some(fix) = name_of_another(mapping, &name, table)
        {
            return Err(syntax::refuse_with(query, row, target.span, fix).into());
        }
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

const FULLTEXT_OPTIONS_FIX: &str = "a full-text index reads `fulltext.analyzer` ('cjk' becomes \
     FTS5's trigram tokenizer, 'standard-no-stop-words' and 'standard' its porter unicode61 tokenizer) \
     and `fulltext.eventually_consistent`; send the command without the other options";

const VECTOR_TYPE_FIX: &str = "`vector.type` is the type of the numbers that a vector index \
     holds: write 'float32', the default, 'float16', which takes half the space, for data that arrives that way, 'int8', \
     'uint8', or 'bit', or, to round the numbers to codes, 'sq8', 'sq4', or 'sq2'";

const QUANTIZATION_FIX: &str = "the only quantization option is `vector.quantization.bits`: \
     write it once as the integer 1, 2, 4, 8, 16, or 32, or omit it for the default of 8 bits per dimension";

const GRAPH_FIX: &str = "write `vector.max_degree` once as an integer from 8 to 512 (default 32), \
     and `vector.build_list_size` once as an integer from 8 to 4096 (default 64)";

const VECTOR_OPTIONS_FIX: &str = "a vector index reads `vector.dimensions` (1 to 4096), \
     `vector.similarity_function` ('cosine' or 'euclidean'), `vector.type` ('float32', \
     'float16', 'int8', 'uint8', 'bit', 'sq8', 'sq4', or 'sq2'), `vector.quantization.bits` (1, 2, 4, 8, 16, or 32), `vector.max_degree` (8 to 512), \
     and `vector.build_list_size` (8 to 4096), and ignores vector.hnsw settings; send the command without the other options";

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
             composite key has no single value to give the index as its row",
        ));
    }
    Ok(n)
}

/// The program that makes the full-text index of the record `r` again, on the table and columns
/// that `r` names and with its tokenizer, which a command can ask for only if it is one of today's.
/// `mapping` may give the table another label than the one the index was made under.
pub fn remake_fulltext(mapping: &Mapping, r: &Recorded) -> Result<Program, Error> {
    let node = mapping
        .nodes
        .iter()
        .find(|n| n.table.eq_ignore_ascii_case(&r.table));
    let label = node
        .and_then(|n| {
            let kept = n.labels.iter().find(|l| **l == r.entity);
            kept.or_else(|| n.labels.first())
        })
        .map_or(r.table.as_str(), String::as_str);
    let properties: Vec<String> = crate::mapping::parse_json_strings(&r.columns)
        .unwrap_or_default()
        .into_iter()
        .map(|column| {
            node.and_then(|n| n.properties.iter().find(|p| p.column == column))
                .map_or(column, |p| p.name.clone())
        })
        .collect();
    let query = crate::mapping::fulltext_statement(r, label, &properties);
    let crate::syntax::ast::Statement::Schema(s) = crate::syntax::parse_statement(&query)? else {
        unreachable!("CREATE FULLTEXT INDEX is a schema command");
    };
    let steps = search(&query, &s, mapping, r.tokenizer.as_deref())?;
    Ok(Program::new(
        steps,
        Vec::new(),
        Vec::new(),
        Access::Schema,
        Vec::new(),
    ))
}

/// `CREATE FULLTEXT INDEX` and `CREATE VECTOR INDEX`: the FTS5 table, filled once, and the three
/// triggers that keep it in sync with the mapped table, or the index of `humemdb-vector`, and the
/// record of all of them.
/// `kept` is the tokenizer of a full-text index that is made again, in place of the one the command
/// asks for.
fn search(
    query: &str,
    s: &Schema,
    mapping: &Mapping,
    kept: Option<&str>,
) -> Result<Vec<Step>, Error> {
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
    let mut vector_type = None;
    let mut quantization_bits = None;
    let mut max_degree = None;
    let mut build_list_size = None;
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
            (false, "vector.type", SchemaValue::String(t)) => match VectorType::named(t) {
                Some(t) => {
                    vector_type = Some(t);
                    true
                }
                None => return Err(refuse(query, SEARCH_ROW, k.span, VECTOR_TYPE_FIX)),
            },
            (false, "vector.quantization.bits", SchemaValue::Integer(bits))
                if quantization_bits.is_none()
                    && u8::try_from(*bits)
                        .is_ok_and(|b| GraphSettings::QUANTIZATION_BITS.contains(&b)) =>
            {
                quantization_bits = u8::try_from(*bits).ok();
                true
            }
            (false, "vector.max_degree", SchemaValue::Integer(n))
                if max_degree.is_none()
                    && u16::try_from(*n).is_ok_and(|n| GraphSettings::MAX_DEGREES.contains(&n)) =>
            {
                max_degree = u16::try_from(*n).ok();
                true
            }
            (false, "vector.build_list_size", SchemaValue::Integer(n))
                if build_list_size.is_none()
                    && u16::try_from(*n)
                        .is_ok_and(|n| GraphSettings::BUILD_LIST_SIZES.contains(&n)) =>
            {
                build_list_size = u16::try_from(*n).ok();
                true
            }
            (false, "vector.max_degree" | "vector.build_list_size", _) => {
                return Err(refuse(query, SEARCH_ROW, k.span, GRAPH_FIX));
            }
            (false, key, _) if key.starts_with("vector.quantization.") => {
                return Err(refuse(query, SEARCH_ROW, k.span, QUANTIZATION_FIX));
            }
            (false, key, _) => key.starts_with("vector.hnsw."),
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
    let default = GraphSettings::default();
    let graph = GraphSettings {
        quantization_bits: quantization_bits.unwrap_or(default.quantization_bits),
        max_degree: max_degree.unwrap_or(default.max_degree),
        build_list_size: build_list_size.unwrap_or(default.build_list_size),
    };
    let n = indexed(query, s, label, mapping)?;
    // an integer key is the row id of the search table; any other key goes through a key table,
    // which gives each key an integer of its own (rid)
    // (a key that the mapping does not expose as a property has no type to read: it is taken as
    // an integer, and a text value fails the write with SQLite's `datatype mismatch`)
    let integer = n
        .properties
        .iter()
        .find(|p| p.column == n.key[0])
        .is_none_or(|p| matches!(p.value_type, ValueType::Integer));
    let tokenizer = kept.unwrap_or(tokenizer);
    // a vector index reads the row itself by its id, so the key must be that id
    let direct = if fulltext {
        integer
    } else {
        mapping.is_row_id(n.table, &n.key[0]).unwrap_or(integer)
    };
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
        let declared = mapping
            .tables
            .get(n.table)
            .and_then(|facts| facts.columns.iter().find(|c| c.name == p.column))
            .and_then(|c| humemdb_vector_form::stored_declaration(&c.declared));
        if !fulltext && let Some((ty, size)) = declared {
            let size = i64::try_from(size).expect("a vector dimension fits in i64");
            if vector_type.is_some_and(|t| t != ty) || dimensions.is_some_and(|d| d != size) {
                let fix = format!(
                    "the column {} of {} declares {} vectors of {size} dimensions: \
                     omit `vector.type` and `vector.dimensions` or use '{}' and {size}",
                    p.column,
                    n.table,
                    ty.name(),
                    ty.name()
                );
                return Err(syntax::refuse_with(query, SEARCH_ROW, k.span, fix).into());
            }
            vector_type = Some(ty);
            dimensions = Some(size);
        }
        if !fulltext
            && declared.is_none()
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
                "a vector index reads a list of numbers stored as a BLOB of 32-bit or 16-bit floats, or as \
                 JSON text; map the column as a BLOB",
            ));
        }
        if !columns.contains(&p.column) {
            columns.push(p.column.clone());
        }
    }
    let vector_type = vector_type.unwrap_or_default();
    if !fulltext
        && dimensions
            .and_then(|d| usize::try_from(d).ok())
            .is_some_and(|d| !vector_type.takes(d))
    {
        let fix = format!(
            "a {} vector has a multiple of {} numbers: write such a `vector.dimensions`",
            vector_type.name(),
            vector_type.per_byte()
        );
        return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix).into());
    }
    let name = index_name(s.name.as_ref(), s.kind, n.table, &columns, false);
    let search_table = if fulltext {
        format!("{FTS_PREFIX}{name}")
    } else {
        vector_index_name(&name)
    };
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
        columns: columns.clone(),
        tokenizer: fulltext.then(|| tokenizer.to_owned()),
        graph: (!fulltext).then_some(graph),
    };
    // SQLite names compare without regard to ASCII case, so `i` and `I` would share one search
    // table
    if let Some(other) = mapping.search.iter().find(|o| {
        o.name != name
            && matches!(o.kind, SearchKind::FullText) == fulltext
            && o.search_table.eq_ignore_ascii_case(&search_table)
    }) {
        let fix = format!(
            "an index named {} already exists, and SQLite compares names without regard to \
             case, so {name} would share its tables: drop {0} first, or choose a name that \
             differs by more than case",
            other.name
        );
        return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix).into());
    }
    if s.name.is_none()
        && let Some(fix) = name_of_another(mapping, &name, n.table)
    {
        return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix).into());
    }
    // `IF NOT EXISTS` is no success for an index that does not fit its table (#817): it is
    // refused, with the statements that make it again
    if let Some(fix) = mapping.broken_index(&name) {
        return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix.to_owned()).into());
    }
    let mut steps = vec![extension_check(&index)];
    if !fulltext {
        if let Some(fix) = mapping.broken_vector_index(n.table, &columns[0]) {
            return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix.to_owned()).into());
        }
        // IF NOT EXISTS leaves the existing index in place. A setting that is written must match it.
        if let Some(other) = mapping
            .record
            .iter()
            .find(|r| r.name == name && r.kind == "VECTOR")
        {
            let held = other.graph.unwrap_or_default();
            if quantization_bits.is_some_and(|bits| bits != held.quantization_bits) {
                let existing = held.quantization_bits;
                let fix = format!(
                    "the vector index {name} already uses {existing} bits per dimension: \
                     use `vector.quantization.bits`: {existing}, omit it, or choose another name"
                );
                return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix).into());
            }
            for (option, written, existing) in [
                ("vector.max_degree", max_degree, held.max_degree),
                (
                    "vector.build_list_size",
                    build_list_size,
                    held.build_list_size,
                ),
            ] {
                if written.is_some_and(|n| n != existing) {
                    let fix = format!(
                        "the vector index {name} already has `{option}`: {existing}: \
                         write that, omit it, or choose another name"
                    );
                    return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix).into());
                }
            }
            return Ok(steps);
        }
        // one column holds vectors of one type, which each of its indexes reads
        if let Some(other) = mapping
            .packed(n.table, &columns[0])
            .filter(|other| other.vector_type != vector_type)
        {
            let fix = format!(
                "the column {} of {} has a vector index of {} vectors already, and a column holds vectors of one type: \
                 make this index with `vector.type`: '{2}' too, or drop the other index first",
                columns[0],
                n.table,
                other.vector_type.name()
            );
            return Err(syntax::refuse_with(query, SEARCH_ROW, label.span, fix).into());
        }
        // a vector stored as JSON text is refused with its own fix
        let (t, c) = (quote(n.table), quote(&columns[0]));
        let convert = vector_type.function();
        // from a vector of any type: refused where a number does not fit, never rounded, but for float16
        let converted = match vector_type {
            VectorType::Float16 | VectorType::Sq8 | VectorType::Sq4 | VectorType::Sq2 => {
                format!("{convert}({c})")
            }
            _ => format!("{convert}(vector_to_json({c}))"),
        };
        let size = dimensions.and_then(|d| usize::try_from(d).ok());
        steps.push(check(format!(
            "SELECT {} AS code, {} AS message FROM {t} WHERE typeof({t}.{c}) = 'text' LIMIT 1",
            literal(&format!("{REFUSAL_PREFIX}{SEARCH_ROW}")),
            literal(&format!(
                "the column {} of {} holds a vector as JSON text, which a vector index does not take: convert it first, as in UPDATE {t} SET {c} = {convert}({c}) WHERE typeof({c}) = 'text'",
                columns[0], n.table
            ))
        )));
        // so is a vector of another type, a blob of the wrong length, or a value that is no blob
        let bytes = match (size, vector_type) {
            (Some(d), t @ (VectorType::Float32 | VectorType::Float16)) => {
                format!("{} bytes ({d} floats)", t.bytes(d))
            }
            (Some(d), t) => format!("{} bytes ({d} numbers)", t.bytes(d)),
            (None, VectorType::Float32) => "a multiple of 4 bytes".to_owned(),
            (None, VectorType::Float16) => "2 bytes a number and a last byte 5".to_owned(),
            (None, _) => "an odd count of bytes".to_owned(),
        };
        let numbers = match vector_type {
            VectorType::Float32 => "32-bit floats",
            VectorType::Float16 => "16-bit floats",
            VectorType::Int8 => "int8 numbers",
            VectorType::Uint8 => "uint8 numbers",
            VectorType::Bit => "bits",
            VectorType::Sq8 => "sq8 numbers",
            VectorType::Sq4 => "sq4 numbers",
            VectorType::Sq2 => "sq2 numbers",
        };
        let wrong = format!(
            "typeof({c}) NOT IN ('null', 'text') AND NOT (typeof({c}) = 'blob' AND {})",
            vector_type.sql(&c, size)
        );
        let others: Vec<VectorType> = VectorType::ALL
            .into_iter()
            .filter(|other| *other != vector_type && size.is_none_or(|d| other.takes(d)))
            .collect();
        // what can be converted is not to be set to NULL
        let another = others
            .iter()
            .map(|other| format!("({})", other.sql(&c, size)))
            .collect::<Vec<_>>()
            .join(" OR ");
        let lost = format!("{wrong} AND NOT (typeof({c}) = 'blob' AND ({another}))");
        let which = others
            .iter()
            .map(|other| {
                format!(
                    "WHEN typeof({c}) = 'blob' AND {} THEN {}",
                    other.sql(&c, size),
                    literal(&format!(
                        "the column {} of {} holds {} vectors, and the index is one of {} vectors: convert them first, as in UPDATE {t} SET {c} = {converted}",
                        columns[0], n.table, other.name(), vector_type.name()
                    ))
                )
            })
            .collect::<Vec<_>>()
            .join(" ");
        steps.push(check(format!(
            "SELECT {} AS code, CASE {which} ELSE {} END AS message FROM {t} WHERE {wrong} LIMIT 1",
            literal(&format!("{REFUSAL_PREFIX}{SEARCH_ROW}")),
            literal(&format!(
                "the column {} of {} holds a value that is not a blob of {bytes} of {numbers}, which a vector index does not take: set the vector to NULL for those rows, as in UPDATE {t} SET {c} = NULL WHERE {lost}, or write it again with the right length, as in UPDATE {t} SET {c} = {convert}('[...]') WHERE ...",
                columns[0], n.table
            ))
        )));
        steps.extend(vector_steps(
            mapping,
            &name,
            &label.text,
            n.table,
            &n.key[0],
            direct,
            &columns,
            Packed {
                dimensions,
                vector_type,
            },
            similarity,
            graph,
        ));
        return Ok(steps);
    }
    let (t, key, st) = (quote(n.table), quote(&n.key[0]), quote(&search_table));
    let kt = quote(&key_table);
    let cols: Vec<String> = columns.iter().map(|c| quote(c)).collect();
    let mut watched = vec![key.clone()];
    watched.extend(cols.iter().filter(|c| **c != key).cloned());
    let watched = watched.join(", ");
    let not_recorded = not_recorded(&name, &search_table);
    let trigger = |suffix: &str| format!("{search_table}_{suffix}");
    let list = cols.join(", ");
    // what a search table is made with, and what it holds from the start
    let mut create: Vec<String> = Vec::new();
    let mut fill: Vec<String> = Vec::new();
    if !direct {
        let (made, filled) = key_table_sql(mapping, n.table, &n.key[0], &key_table, &not_recorded);
        create.push(made);
        fill.push(filled);
    }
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
    // the triggers: what one row adds to the search table, and what it takes away
    let (insert, delete, update) = if direct {
        let vals = |row: &str| {
            cols.iter()
                .map(|c| format!("{row}.{c}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let insert = format!(
            "INSERT INTO {st}(rowid, {list}) VALUES (new.{key}, {});",
            vals("new")
        );
        let delete = format!(
            "INSERT INTO {st}({st}, rowid, {list}) VALUES ('delete', old.{key}, {});",
            vals("old")
        );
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
        let values = cols
            .iter()
            .map(|c| format!("{t}.{c}"))
            .collect::<Vec<_>>()
            .join(", ");
        let add = |k: &str| {
            format!(
                "INSERT INTO {kt}(key) SELECT {t}.{key} FROM {t} WHERE {t}.{key} = {k}; \
                 INSERT INTO {st}(rowid, {list}) SELECT {kt}.rid, {values} FROM {kt} JOIN {t} ON \
                 {t}.{key} = {kt}.key WHERE {kt}.key = {k};"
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
    let entry = Entry {
        name: &name,
        kind: "FULLTEXT",
        entity: &label.text,
        table: n.table,
        columns: &columns,
        similarity: None,
        dimensions: None,
        tokenizer: Some(tokenizer),
    };
    steps.push(exec(RECORD_DDL.to_owned()));
    steps.extend(create.iter().cloned().map(exec));
    steps.extend(fill.into_iter().map(exec));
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

/// The condition that the record does not have `object` of the index `name`: a statement that fills
/// a table runs once, whatever `IF NOT EXISTS` found.
fn not_recorded(name: &str, object: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM {RECORD_TABLE} WHERE name = {} AND object = {})",
        literal(name),
        literal(object)
    )
}

/// The statements that make the key table `keys` of a table whose key is `key`, and fill it.
fn key_table_sql(
    mapping: &Mapping,
    table: &str,
    key: &str,
    keys: &str,
    not_recorded: &str,
) -> (String, String) {
    // the key column has the collation of the node key, so that two keys the table takes as
    // one are one here too (a NULL key is not searchable: it has no value to map)
    let collate = match mapping.collation(table, key) {
        Collation::Binary | Collation::Unknown => String::new(),
        Collation::NoCase => " COLLATE NOCASE".to_owned(),
        Collation::RTrim => " COLLATE RTRIM".to_owned(),
        Collation::Other(c) => format!(" COLLATE {}", quote(&c)),
    };
    let (t, key, kt) = (quote(table), quote(key), quote(keys));
    (
        format!(
            "CREATE TABLE IF NOT EXISTS {kt} (rid INTEGER PRIMARY KEY AUTOINCREMENT, key{collate} \
             NOT NULL UNIQUE)"
        ),
        format!(
            "INSERT INTO {kt}(key) SELECT {t}.{key} FROM {t} WHERE {t}.{key} IS NOT NULL AND \
             {not_recorded}"
        ),
    )
}

/// The steps that make the vector index `name` over `columns[0]` of `table`, and record it. With
/// `direct` the key of the table is its row id, and the index is on the table; without it, the
/// index is on a key table that three triggers keep in sync with the table.
#[allow(clippy::too_many_arguments)]
fn vector_steps(
    mapping: &Mapping,
    name: &str,
    entity: &str,
    table: &str,
    key: &str,
    direct: bool,
    columns: &[String],
    packed: Packed,
    similarity: Similarity,
    graph: GraphSettings,
) -> Vec<Step> {
    let dimensions = packed.dimensions;
    let index = vector_index_name(name);
    let recorded = format!("{VECTOR_PREFIX}{index}_meta");
    let key_table = format!("{KEY_PREFIX}{name}");
    let entry = Entry {
        name,
        kind: "VECTOR",
        entity,
        table,
        columns,
        similarity: Some(match similarity {
            Similarity::Cosine => "cosine",
            Similarity::Euclidean => "euclidean",
        }),
        dimensions,
        tokenizer: None,
    };
    let mut steps = vec![exec(RECORD_DDL.to_owned())];
    let mut made = None;
    if !direct {
        let (create, fill) = key_table_sql(
            mapping,
            table,
            key,
            &key_table,
            &not_recorded(name, &recorded),
        );
        steps.push(exec(create.clone()));
        steps.push(exec(fill));
        made = Some(create);
    }
    steps.push(Step::CreateVectorIndex(Box::new(NewVectorIndex {
        index: index.clone(),
        table: table.to_owned(),
        keys: (!direct).then(|| (key_table.clone(), key.to_owned())),
        column: columns[0].clone(),
        dimensions,
        similarity,
        vector_type: packed.vector_type,
        graph,
    })));
    let triggers = if direct {
        // those of `humemdb-vector`, on the table itself: the record names them, so that a table
        // that lost them is seen (#817)
        ["insert", "delete", "update"]
            .map(|e| (format!("{VECTOR_PREFIX}{index}_{e}"), String::new()))
    } else {
        // A written row takes its entry out of the key table and gets one with a new `rid`, which
        // is how the index hears of it. The insert trigger takes the entry out first: with
        // recursive triggers off, a row that `REPLACE` removed fired no delete trigger.
        let (t, k, c, kt) = (
            quote(table),
            quote(key),
            quote(&columns[0]),
            quote(&key_table),
        );
        let retire = |row: &str| format!("DELETE FROM {kt} WHERE key = {row}.{k};");
        let add = format!("INSERT INTO {kt}(key) SELECT {t}.{k} FROM {t} WHERE {t}.{k} = new.{k};");
        [
            ("insert", format!("INSERT ON {t} BEGIN {} {add} END", retire("new"))),
            ("delete", format!("DELETE ON {t} BEGIN {} END", retire("old"))),
            (
                "update",
                format!(
                    "UPDATE OF {k}, {c} ON {t} WHEN old.{k} IS NOT new.{k} OR old.{c} IS NOT new.{c} \
                     BEGIN {} {} {add} END",
                    retire("old"),
                    retire("new")
                ),
            ),
        ]
        .map(|(e, body)| {
            let object = format!("{key_table}_{e}");
            let sql = format!(
                "CREATE TRIGGER IF NOT EXISTS {} AFTER {body}",
                quote(&object)
            );
            steps.push(exec(sql.clone()));
            (object, sql)
        })
    };
    // the row of the index comes first: a mapping reads the index from it
    steps.push(entry.insert("table", &recorded, "", false));
    if let Some(create) = made {
        steps.push(entry.insert("table", &key_table, &create, false));
    }
    for (object, sql) in &triggers {
        steps.push(entry.insert("trigger", object, sql, false));
    }
    steps
}

/// The check that what a search index needs (FTS5 or `humemdb-vector`) is on the caller's connection,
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
    let is_constraint = matches!(first.kind.as_str(), "UNIQUENESS" | "MULTIPLICITY");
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
    // its own rows only: a declared table can have the name too
    let objects: Vec<String> = rows.iter().map(|r| literal(&r.object)).collect();
    steps.push(exec(format!(
        "DELETE FROM {RECORD_TABLE} WHERE name = {} AND object IN ({})",
        literal(name),
        objects.join(", ")
    )));
    for r in rows.iter().rev() {
        if r.object_type == "table" && r.object.starts_with(VECTOR_PREFIX) {
            steps.push(Step::DropVectorIndex {
                index: vector_index_name(name),
            });
            continue;
        }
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
    #[test]
    fn no_two_vector_index_names_become_one() {
        let named = super::vector_index_name;
        assert_eq!(named("doc_v"), "doc_v");
        assert_eq!(named("a-b"), "a_2db");
        assert_eq!(named("a_2db"), "a_5f2db");
        // every name of up to five of these
        let letters = ["_", "-", "2", "d", "5", "f"];
        let mut names = vec![String::new()];
        let mut seen = std::collections::HashSet::new();
        for _ in 0..5 {
            names = names
                .iter()
                .flat_map(|n| letters.map(|l| format!("{n}{l}")))
                .collect();
            for n in &names {
                assert!(seen.insert(named(n)), "{n}");
            }
        }
    }

    use crate::mapping::{ColumnFacts, NodeSource, Property, Recorded, TableFacts, ValueType};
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
        assert!(
            sql.contains("temp.pragma_index_list('Person', 'main')"),
            "{sql}"
        );
        assert!(
            sql.contains("seqno = 0) = 'name'") && sql.contains("seqno = 1) = 'age'"),
            "{sql}"
        );
        assert!(
            sql.contains("count(*) FROM temp.pragma_index_info(l.name, 'main')) = 2"),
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

    const CREATE_VECTOR: &str = "CREATE VECTOR INDEX v IF NOT EXISTS FOR (p:Person) ON p.name";

    fn vector_query(config: &str) -> String {
        format!("{CREATE_VECTOR} OPTIONS {{indexConfig: {{{config}}}}}")
    }

    fn vector_steps(query: &str, m: &crate::mapping::Mapping) -> Vec<Step> {
        compile(query, m, Dialect::Sqlite, &Options::default())
            .unwrap_or_else(|e| panic!("{query}: {e}"))
            .steps
    }

    #[test]
    fn vector_code_width_is_independent_of_stored_precision() {
        let m = sample();
        for bits in [1, 2, 4, 8, 16, 32] {
            let query = vector_query(&format!(
                "`vector.type`: 'float16', `vector.quantization.bits`: {bits}"
            ));
            let steps = vector_steps(&query, &m);
            assert!(steps.iter().any(|s| matches!(s,
                Step::CreateVectorIndex(v) if v.graph.quantization_bits == bits
                    && v.vector_type == crate::VectorType::Float16
            )));
        }
        let steps = vector_steps(CREATE_VECTOR, &m);
        assert!(steps.iter().any(|s| matches!(s,
            Step::CreateVectorIndex(v) if v.graph.quantization_bits == 8
                && v.vector_type == crate::VectorType::Float32
        )));
    }

    #[test]
    fn graph_settings_are_taken_in_their_ranges() {
        let m = sample();
        let query = vector_query("`vector.max_degree`: 64, `vector.build_list_size`: 200");
        assert!(vector_steps(&query, &m).iter().any(|s| matches!(s,
            Step::CreateVectorIndex(v) if v.graph.max_degree == 64 && v.graph.build_list_size == 200
        )));
        for config in [
            "`vector.max_degree`: 7",
            "`vector.max_degree`: 513",
            "`vector.max_degree`: '32'",
            "`vector.max_degree`: 32, `vector.max_degree`: 64",
            "`vector.build_list_size`: 7",
            "`vector.build_list_size`: 4097",
            "`vector.build_list_size`: -64",
            "`vector.build_list_size`: 64.0",
        ] {
            let q = vector_query(config);
            assert!(
                compile(&q, &m, Dialect::Sqlite, &Options::default()).is_err(),
                "{q}"
            );
        }
    }

    #[test]
    fn explicit_unsupported_or_repeated_quantization_is_refused() {
        let m = sample();
        for config in [
            "`vector.quantization.bits`: 0",
            "`vector.quantization.bits`: 3",
            "`vector.quantization.bits`: 257",
            "`vector.quantization.bits`: '4'",
            "`vector.quantization.bits`: true",
            "`vector.quantization.type`: 'binary'",
            "`vector.quantization.enabled`: false",
        ] {
            let (_, fix) = refused(&vector_query(config), &m);
            assert!(fix.contains("vector.quantization.bits"), "{config}: {fix}");
        }
        for config in [
            "`vector.quantization.bits`: 4, `vector.quantization.bits`: 2",
            "`vector.quantization.bits`: 4.0",
            "`vector.quantization.bits`: -1",
        ] {
            let q = vector_query(config);
            assert!(
                compile(&q, &m, Dialect::Sqlite, &Options::default()).is_err(),
                "{q}"
            );
        }
    }

    #[test]
    fn vector_width_survives_mapping_reload_and_repair() {
        for (stored, effective) in [(None, 8), (Some(2), 2)] {
            let mut m = sample();
            m.record(vec![Recorded {
                name: "v".into(),
                kind: "VECTOR".into(),
                table: "Person".into(),
                columns: r#"["name"]"#.into(),
                object_type: "table".into(),
                object: "humemdb_vector_v_meta".into(),
                graph: stored.map(|bits| crate::GraphSettings {
                    quantization_bits: bits,
                    ..crate::GraphSettings::default()
                }),
                ..Recorded::default()
            }]);
            assert_eq!(
                m.search[0].graph.map(|g| g.quantization_bits),
                Some(effective)
            );
            let matching = vector_query(&format!("`vector.quantization.bits`: {effective}"));
            for q in [CREATE_VECTOR, &matching] {
                assert!(
                    !vector_steps(q, &m)
                        .iter()
                        .any(|s| matches!(s, Step::CreateVectorIndex(_)))
                );
            }
            let (_, fix) = refused(&vector_query("`vector.quantization.bits`: 4"), &m);
            assert!(
                fix.contains(&format!("{effective} bits per dimension")),
                "{fix}"
            );
            m.check_search(&[]);
            let fix = m.broken_index("v").unwrap();
            assert_eq!(
                fix.contains("quantization_bits = 2"),
                effective == 2,
                "{fix}"
            );
        }
    }

    #[test]
    fn vector_index_uses_declared_column_shape_and_refuses_conflicts() {
        for (declared, ty) in [
            ("BLOB vector(3)", crate::VectorType::Float32),
            ("BLOB halfvec(3)", crate::VectorType::Float16),
        ] {
            let mut m = sample();
            m.tables.insert(
                "Person".into(),
                TableFacts {
                    columns: vec![ColumnFacts {
                        name: "name".into(),
                        declared: declared.into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            );
            let steps = vector_steps(CREATE_VECTOR, &m);
            assert!(steps.iter().any(|s| matches!(s,
                Step::CreateVectorIndex(v) if v.vector_type == ty && v.dimensions == Some(3)
            )));
            let (_, fix) = refused(&vector_query("`vector.dimensions`: 4"), &m);
            assert!(fix.contains("3 dimensions"), "{fix}");
            let other = if ty == crate::VectorType::Float16 {
                "float32"
            } else {
                "float16"
            };
            let (_, fix) = refused(&vector_query(&format!("`vector.type`: '{other}'")), &m);
            assert!(fix.contains(ty.name()), "{fix}");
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
