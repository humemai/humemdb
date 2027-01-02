//! The mapping: which of the user's tables are nodes, which are relationships, and how.
//!
//! The model of `docs/research/cypher-mapping.md`: a list of node sources and relationship
//! sources over the user's tables, inferred from a [`Catalog`] and then overridden. This module
//! does no I/O: the caller reads the SQLite catalog into a [`Catalog`] value and stores the
//! mapping where it wants.

use std::collections::{BTreeMap, BTreeSet};

use humemdb_vector_form::{GraphSettings, VectorType};

/// What the database says about its tables, read by the caller.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Catalog {
    pub tables: Vec<Table>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    /// Empty when the table has no primary key.
    pub primary_key: Vec<String>,
    /// Unique constraints other than the primary key.
    pub unique: Vec<Vec<String>>,
    /// Unique indexes made by `CREATE UNIQUE INDEX`, on whole columns and not partial. They key
    /// no table; only a join table's pair of foreign keys counts them (#1328).
    pub unique_indexes: Vec<Vec<String>>,
    /// The columns declared `NOT NULL`.
    pub not_null: Vec<String>,
    /// Whether the primary key has an index of its own. A key of one `INTEGER` column without
    /// one is the rowid, which SQLite fills (`INTEGER PRIMARY KEY DESC` has one).
    pub indexed_primary_key: bool,
    pub foreign_keys: Vec<ForeignKey>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Column {
    pub name: String,
    /// The declared type as written (`INTEGER`, `NVARCHAR(120)`, empty for none).
    pub declared_type: String,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct ForeignKey {
    pub columns: Vec<String>,
    pub table: String,
    /// The referenced columns, in the order of `columns`.
    pub referenced: Vec<String>,
    /// Whether the database enforces it (in SQLite only with `PRAGMA foreign_keys = ON`).
    pub enforced: bool,
}

/// The collation a column is declared with. Cypher compares strings exactly, as `BINARY` does,
/// so the compiler writes `COLLATE BINARY` where it reads a column that has another one; a
/// relationship still joins by the collation of the column it references, as the foreign key
/// does (humemdb#235).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Collation {
    /// SQLite's default, an exact comparison.
    #[default]
    Binary,
    NoCase,
    RTrim,
    /// A collation the application registered.
    Other(String),
    /// A column the database does not tell the collation of, as a column of a view, which
    /// passes on the collation of what it selects. It is compared exactly.
    Unknown,
}

impl Collation {
    /// The collation of the name that `sqlite3_table_column_metadata` gives.
    pub fn named(name: &str) -> Self {
        if name.eq_ignore_ascii_case("BINARY") {
            Collation::Binary
        } else if name.eq_ignore_ascii_case("NOCASE") {
            Collation::NoCase
        } else if name.eq_ignore_ascii_case("RTRIM") {
            Collation::RTrim
        } else {
            Collation::Other(name.to_owned())
        }
    }
}

/// The value type of a property, decided by the mapping and not by the stored value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueType {
    Integer,
    Float,
    String,
    Boolean,
    Bytes,
    /// No declared type: decoded as stored.
    Any,
    /// A list or a map stored as JSON text, as SQLite's `json_array` and `json_object` write it.
    /// Inferred for a column declared `JSON`, and declared by a mapping.
    Json,
    /// A list of one simple type without null, stored as [`ValueType::Json`] is. Declared
    /// (`STRING[]`), never inferred: it reads as JSON, and a write is checked for the type.
    List(ListItem),
    /// A date stored as text, `2026-01-01` ([`crate::temporal`]). Declared, never inferred.
    Date,
    /// A date and time in UTC stored as text, `2026-01-01T09:30:00+00:00`, with `.ffffff` only
    /// when the fraction is not zero ([`crate::temporal`]). Declared, never inferred.
    DateTime,
    /// A date and time without an offset stored as text, `2026-01-01T09:30:00`, with `.ffffff`
    /// only when the fraction is not zero ([`crate::temporal`]). Declared, never inferred.
    LocalDateTime,
    /// A point stored as JSON text, `{"srid": 4326, "coordinates": [x, y]}`. Declared, never
    /// inferred. Point values are later: a statement that reads one is refused.
    Point,
    /// A list of numbers that a vector index covers: a BLOB of packed 32-bit floats. Never declared or inferred: reading a mapping that records a vector
    /// index sets it on the indexed property. A text column that holds a JSON array is read as
    /// before.
    Vector,
}

/// The type of the items of a [`ValueType::List`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListItem {
    Integer,
    Float,
    String,
    Boolean,
}

impl ValueType {
    /// SQLite's affinity rules (section 3.1 of its datatype page), with `BOOL` as boolean and
    /// `JSON` as a JSON property: both have NUMERIC affinity, and their names say what they
    /// hold (#1026). `JSONB` is not `JSON`: `jsonb()` stores a blob.
    pub fn from_declared(t: &str) -> Self {
        let t = t.to_ascii_uppercase();
        if t == "JSON" {
            ValueType::Json
        } else if t.contains("INT") {
            ValueType::Integer
        } else if t.contains("CHAR") || t.contains("CLOB") || t.contains("TEXT") {
            ValueType::String
        } else if t.contains("BLOB") {
            ValueType::Bytes
        } else if t.contains("BOOL") {
            ValueType::Boolean
        } else if t.contains("REAL") || t.contains("FLOA") || t.contains("DOUB") {
            ValueType::Float
        } else if t.is_empty() {
            ValueType::Any
        } else {
            // NUMERIC affinity: DECIMAL, NUMERIC, DATE and the rest
            ValueType::Float
        }
    }
}

/// SQLite's column affinity, from the declared type (section 3.1 of its datatype page).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Affinity {
    Integer,
    Text,
    Blob,
    Real,
    Numeric,
}

impl Affinity {
    pub fn of(t: &str) -> Self {
        let t = t.to_ascii_uppercase();
        if t.contains("INT") {
            Affinity::Integer
        } else if t.contains("CHAR") || t.contains("CLOB") || t.contains("TEXT") {
            Affinity::Text
        } else if t.is_empty() || t.contains("BLOB") {
            Affinity::Blob
        } else if t.contains("REAL") || t.contains("FLOA") || t.contains("DOUB") {
            Affinity::Real
        } else {
            Affinity::Numeric
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Property {
    pub name: String,
    pub column: String,
    pub value_type: ValueType,
}

/// A node table. Every row is one node and carries all of `labels`; a label may be on several
/// tables, and matching it reads each of them (decided 2026-11-30, docs/README.md).
#[derive(Debug, Clone, PartialEq)]
pub struct NodeSource {
    pub labels: Vec<String>,
    pub table: String,
    pub key: Vec<String>,
    pub properties: Vec<Property>,
}

/// One end of a relationship: the node table, the columns that hold the reference, and the key
/// columns of that node they point to.
#[derive(Debug, Clone, PartialEq)]
pub struct End {
    pub table: String,
    pub columns: Vec<String>,
    pub referenced: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RelationshipOrigin {
    /// A table of its own, with its key.
    Table { table: String, key: Vec<String> },
    /// A foreign key of the `from` node's table.
    ForeignKey { table: String },
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelationshipSource {
    pub rel_type: String,
    pub origin: RelationshipOrigin,
    pub from: End,
    pub to: End,
    pub properties: Vec<Property>,
    /// Both references enforced by the database, so a join to an end may be skipped.
    pub enforced: bool,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Mapping {
    pub nodes: Vec<NodeSource>,
    pub relationships: Vec<RelationshipSource>,
    /// The search indexes that `db.index.fulltext.queryNodes` and `db.index.vector.queryNodes`
    /// read, by the names the statements use. Declared, or added by [`Mapping::record`] for the
    /// indexes that `CREATE FULLTEXT INDEX` and `CREATE VECTOR INDEX` created; never inferred.
    pub search: Vec<SearchIndex>,
    /// What the schema commands of HumemDB created in this database, as [`RECORD_READ`] reads
    /// it from [`RECORD_TABLE`]. `DROP INDEX` and `DROP CONSTRAINT` drop only what it holds.
    pub record: Vec<Recorded>,
    /// The search indexes of the record whose objects no longer fit the database (#817), by index
    /// name, with the refusal text that a search, a write, or a second `CREATE` of the index
    /// returns. Set by [`Mapping::check_search`]; an index that is not listed is whole.
    pub broken: BTreeMap<String, (String, usize)>,
    /// The collation of each `(table, column)` that has another one than `BINARY`, set by
    /// [`Mapping::collate`]. A column that is not listed is compared as `BINARY`: a caller
    /// that leaves a column's collation out gets that collation's answers from SQL, which
    /// are not Cypher's.
    pub collations: BTreeMap<(String, String), Collation>,
    /// The type affinity of each `(table, column)` as the database declares it, set by
    /// [`Mapping::declare`]. A column that is not listed has an unknown affinity: the search of
    /// a path needs both sides of a reference to be known and the same.
    pub affinities: BTreeMap<(String, String), Affinity>,
    /// The declared type, in upper case, of each `(table, column)` whose name says dates, times,
    /// or JSON and which SQLite's rules make a number, as `DATETIME` and `JSONB`: a refused
    /// write names it. Set by [`Mapping::declare`].
    pub numeric_names: BTreeMap<(String, String), String>,
    /// What the database says of each node table that a write needs, set by
    /// [`Mapping::describe`]. A write to a table that is not described is refused.
    pub tables: BTreeMap<String, TableFacts>,
    /// The tables that `CREATE NODE TABLE`, `CREATE REL TABLE`, or a constraint declared: the
    /// graph's `ALTER TABLE` changes these, and a refused write names it for them.
    pub declared: BTreeSet<String>,
    /// What the main schema holds that the checks of a write would otherwise ask the database on
    /// every call, set by [`Mapping::know_schema`]. `None` when the caller did not read it: a
    /// write then keeps the checks that ask. The mapping is read again whenever the schema
    /// version changes, so these facts are as old as the schema they were read from.
    pub schema: Option<SchemaFacts>,
}

/// Facts of the main schema that depend on the schema only (#575, #577). Names are in lower case
/// (ASCII, as `COLLATE NOCASE` compares).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SchemaFacts {
    /// The names of the tables, views, and indexes: a new table takes none of them.
    pub names: BTreeSet<String>,
    /// The `(table, column)` pairs that a foreign key of any table of the schema references. A
    /// foreign key without columns references the columns of the primary key of its table.
    pub referenced: BTreeSet<(String, String)>,
    /// The tables that a foreign key references and whose `ON DELETE` is not `NO ACTION` or
    /// `RESTRICT`: a delete of a row of one of them may act on other tables.
    pub acting_parents: BTreeSet<String>,
    /// The tables that have a trigger in the main schema, not counting HumemDB's own.
    pub triggered: BTreeSet<String>,
}

/// What a write has to know of the table it writes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TableFacts {
    /// STRICT tables preserve the storage class of ANY columns.
    pub strict: bool,
    /// A view or a virtual table: not written.
    pub view: bool,
    pub columns: Vec<ColumnFacts>,
    /// The column sets that the primary key and the unique indexes (not partial, on columns
    /// only) keep unique.
    pub unique: Vec<Vec<String>>,
    /// For each of [`TableFacts::unique`], the collation its index compares each column by.
    pub collations: Vec<Vec<String>>,
    /// Columns leading a nonpartial index with binary collation.
    pub lookup: BTreeSet<String>,
    /// Estimated (total rows, rows per leading value) of such indexes after ANALYZE.
    /// A planning hint only, never evidence of uniqueness.
    pub lookup_sizes: BTreeMap<String, (i64, i64)>,
    /// The column that is the rowid (`INTEGER PRIMARY KEY`), which SQLite generates.
    pub rowid: Option<String>,
    /// The columns that cannot hold text: declared `INTEGER` or `REAL` in a `STRICT` table, or the
    /// rowid. A comparison or an order over one needs no test of the stored type (#432).
    pub numbers_only: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ColumnFacts {
    pub name: String,
    /// The type as the table declares it (`INTEGER`, `VARCHAR(20)`), empty for none: it gives the
    /// column's affinity.
    pub declared: String,
    pub not_null: bool,
    /// The default as the schema writes it, `None` for none and for `DEFAULT NULL`.
    pub default: Option<String>,
    /// A generated (or hidden) column, which no statement writes.
    pub generated: bool,
}

/// The query that reads the facts of the table `?1`: its rows go to [`Mapping::describe`] as
/// they come, one [`FactRow`] each.
pub const FACTS_READ: &str = "SELECT 'table', type, wr, strict, 0, NULL FROM temp.pragma_table_list(?1) \
WHERE schema = 'main' \
UNION ALL SELECT 'number', x.name, 0, 0, 0, NULL \
FROM temp.pragma_table_list(?1) AS t, temp.pragma_table_xinfo(?1, 'main') AS x \
WHERE t.schema = 'main' AND t.name = ?1 AND x.hidden = 0 AND ((t.strict AND upper(x.type) IN ('INT', 'INTEGER', 'REAL')) \
OR (t.type = 'table' AND NOT t.wr AND x.pk = 1 AND upper(x.type) = 'INTEGER' \
AND (SELECT count(*) FROM temp.pragma_table_xinfo(?1, 'main') WHERE pk > 0) = 1)) \
UNION ALL SELECT 'column', name, \"notnull\", hidden, pk, dflt_value \
FROM temp.pragma_table_xinfo(?1, 'main') \
UNION ALL SELECT 'decl', name, 0, 0, 0, type FROM temp.pragma_table_xinfo(?1, 'main') \
UNION ALL SELECT 'index', il.name, ix.seqno, il.origin = 'pk', ix.cid, ix.name \
FROM temp.pragma_index_list(?1, 'main') AS il, temp.pragma_index_xinfo(il.name, 'main') AS ix \
WHERE il.\"unique\" AND NOT il.partial AND ix.key \
UNION ALL SELECT 'lookup', ix.name, 0, 0, il.origin = 'pk', il.name \
FROM temp.pragma_index_list(?1, 'main') AS il, temp.pragma_index_xinfo(il.name, 'main') AS ix \
WHERE NOT il.partial AND ix.key AND ix.seqno = 0 AND ix.cid >= 0 AND ix.coll = 'BINARY' \
UNION ALL SELECT 'collation', il.name, ix.seqno, 0, 0, ix.coll \
FROM temp.pragma_index_list(?1, 'main') AS il, temp.pragma_index_xinfo(il.name, 'main') AS ix \
WHERE il.\"unique\" AND NOT il.partial AND ix.key";

/// One row of [`FACTS_READ`], its columns in order.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FactRow {
    pub what: String,
    pub name: String,
    pub first: i64,
    pub second: i64,
    pub third: i64,
    pub text: Option<String>,
}

/// The table in the caller's database where the schema commands record each index, constraint,
/// search table, and trigger they create, in the same transaction as the object itself.
pub const RECORD_TABLE: &str = "humemdb_objects";
/// The prefix of the tables and triggers of the analytical copy (`humemdb`, feature `analytics`, #22):
/// its change log and its state belong to HumemDB, not to the user's data, so no mapping reads them.
pub const ANALYTICS_PREFIX: &str = "humemdb_analytics_";

/// What a schema command runs first, so that the record exists. One row per SQLite object.
pub const RECORD_DDL: &str = "CREATE TABLE IF NOT EXISTS humemdb_objects (\
name TEXT NOT NULL, kind TEXT NOT NULL, entity TEXT NOT NULL, tbl TEXT NOT NULL, \
columns TEXT NOT NULL, similarity TEXT, dimensions INTEGER, tokenizer TEXT, \
type TEXT NOT NULL, object TEXT NOT NULL, sql TEXT NOT NULL, PRIMARY KEY (name, object))";

/// The query that reads the record, in the order of the fields of [`Recorded`]. A caller runs
/// it when [`RECORD_TABLE`] exists (`SELECT 1 FROM sqlite_schema WHERE name = 'humemdb_objects'`)
/// and passes the rows to [`Mapping::record`] before it compiles.
pub const RECORD_READ: &str = "SELECT name, kind, entity, tbl, columns, similarity, dimensions, \
tokenizer, type, object, sql FROM humemdb_objects ORDER BY rowid";

/// One row of the record: one SQLite object that a schema command created.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Recorded {
    /// The name of the index or constraint in Cypher.
    pub name: String,
    /// `RANGE`, `UNIQUENESS`, `FULLTEXT`, or `VECTOR`, as Neo4j names them.
    pub kind: String,
    /// The label or relationship type.
    pub entity: String,
    /// The table of the mapping it covers.
    pub table: String,
    /// The columns of `table` it covers, as a JSON array of strings.
    pub columns: String,
    /// `cosine` or `euclidean`, for a vector index.
    pub similarity: Option<String>,
    /// The declared dimensions of a vector index.
    pub dimensions: Option<i64>,
    /// `trigram` or `porter unicode61` (or the tokenizer an older index was created with), for a full-text index.
    pub tokenizer: Option<String>,
    /// The object's type in `sqlite_schema`: `index`, `table`, or `trigger`.
    pub object_type: String,
    /// The object's name in `sqlite_schema`.
    pub object: String,
    /// The statement that created it.
    pub sql: String,
    /// The type of the vectors of a vector index, which the index itself keeps and not the record: whoever reads the record asks
    /// it of `humemdb_vector::vector_type`.
    pub vector_type: VectorType,
    /// From `humemdb_vector::graph_settings`, kept by the index itself.
    pub graph: Option<GraphSettings>,
}

/// How a value is stored in a vector column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Packed {
    /// `None`: any number
    pub dimensions: Option<i64>,
    pub vector_type: VectorType,
}

/// The Cypher statement that makes the full-text index of the record `r` on `label` and `columns`.
pub(crate) fn fulltext_statement(r: &Recorded, label: &str, columns: &[String]) -> String {
    // quoted where Cypher needs it
    let name = |n: &str| {
        let plain = !n.starts_with(|c: char| c.is_ascii_digit())
            && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        if plain {
            n.to_owned()
        } else {
            format!("`{}`", n.replace('`', "``"))
        }
    };
    let each: Vec<String> = columns.iter().map(|c| format!("n.{}", name(c))).collect();
    // the one analyzer that is not the default one
    let options = if r.tokenizer.as_deref() == Some("trigram") {
        " OPTIONS {indexConfig: {`fulltext.analyzer`: 'cjk'}}"
    } else {
        ""
    };
    format!(
        "CREATE FULLTEXT INDEX `{}` IF NOT EXISTS FOR (n:{}) ON EACH [{}]{options}",
        r.name.replace('`', "``"),
        name(label),
        each.join(", ")
    )
}

/// A JSON array of strings, as the record keeps columns.
pub(crate) fn json_strings(items: &[String]) -> String {
    let mut out = String::from("[");
    for (i, s) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('"');
        for ch in s.chars() {
            match ch {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
                c => out.push(c),
            }
        }
        out.push('"');
    }
    out.push(']');
    out
}

/// The strings of a JSON array of strings; `None` for anything else.
pub(crate) fn parse_json_strings(text: &str) -> Option<Vec<String>> {
    let mut chars = text.trim().chars().peekable();
    let mut out = Vec::new();
    if chars.next()? != '[' {
        return None;
    }
    loop {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        match chars.next()? {
            ']' if out.is_empty() => return Some(out),
            '"' => {}
            _ => return None,
        }
        let mut s = String::new();
        loop {
            match chars.next()? {
                '"' => break,
                '\\' => match chars.next()? {
                    'u' => {
                        let hex: String = (0..4).filter_map(|_| chars.next()).collect();
                        s.push(char::from_u32(u32::from_str_radix(&hex, 16).ok()?)?);
                    }
                    'n' => s.push('\n'),
                    't' => s.push('\t'),
                    'r' => s.push('\r'),
                    'b' => s.push('\u{8}'),
                    'f' => s.push('\u{c}'),
                    c => s.push(c),
                },
                c => s.push(c),
            }
        }
        out.push(s);
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        match chars.next()? {
            ',' => {}
            ']' => return Some(out),
            _ => return None,
        }
    }
}

/// The kind of a search index, and how its score is computed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchKind {
    /// An FTS5 table, ranked by `bm25()`. The score is `-bm25()`, so that a higher score is a
    /// better match, as in Neo4j; the values differ from Lucene's (docs in the conformance
    /// crate's README, "Search procedures").
    FullText,
    /// An index of `humemdb-vector`, with the score computed from the stored vector as Neo4j
    /// computes it for this similarity.
    Vector(Similarity),
}

/// The similarity of a vector index, as Neo4j's `vector.similarity_function` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Similarity {
    /// Score `(1 + cos) / 2`.
    Cosine,
    /// Score `1 / (1 + d²)`.
    Euclidean,
}

/// A search index over one node table or edge table: the FTS5 table or the index of `humemdb-vector` that
/// holds it, whose row ids are the table's single integer key column, or, for another key, the `rid`
/// of a key table.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchIndex {
    /// The index name in the statements (`db.index.vector.queryNodes('name', ...)`).
    pub name: String,
    pub kind: SearchKind,
    /// The node table or edge table whose rows the index ranks; its key is one column.
    pub table: String,
    /// The FTS5 table, or the name of the index in `humemdb-vector`.
    pub search_table: String,
    /// The key table of an index over a table whose key is not an integer: `rid INTEGER PRIMARY
    /// KEY AUTOINCREMENT` and the node key, unique. `search_table` then holds `rid` as its
    /// `rowid`, and a search maps it back to the key. `None` for an integer key, which is the
    /// `rowid` of `search_table` itself.
    pub key_table: Option<String>,
    /// The columns of `search_table`: for FTS5 the indexed text columns (the `LIKE` fallback
    /// for queries shorter than three characters on a `trigram` table reads them), for a vector
    /// index the one column of `table` that holds the vector.
    pub columns: Vec<String>,
    /// For a full-text index, the FTS5 tokenizer it was created with (`porter unicode61`,
    /// `trigram`, or what an older index has), read from the record. `None` for a vector index
    /// and for an index the mapping declares, whose table the record does not describe.
    pub tokenizer: Option<String>,
    /// How a vector index's graph is made. `None` for full-text indexes.
    pub graph: Option<GraphSettings>,
}

/// What inference reports so that a person can check it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Note {
    /// No primary key and no unique constraint: not mapped. Declare a key to map it.
    NoKey { table: String },
    /// A junction table became a relationship; its direction is a guess.
    GuessedDirection { rel_type: String, table: String },
    /// Two foreign keys and a key of its own: kept as a node, could be a relationship.
    Ambiguous { table: String },
    /// A junction table that other tables reference (TPC-H `PARTSUPP`): kept as a node, so the
    /// references to it stay relationships.
    ReferencedJunction {
        table: String,
        referenced_by: Vec<String>,
    },
    /// A foreign key to a table that is not a node (a relationship table, or not mapped).
    TargetNotANode {
        table: String,
        columns: Vec<String>,
        target: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MappingError {
    UnknownTable(String),
    UnknownColumn {
        table: String,
        column: String,
    },
    /// A table mapped as two node sources: a node is one row of one table.
    DuplicateTable(String),
    /// A node table with no label.
    NoLabel(String),
    EmptyKey(String),
    /// The two sides of a reference have different numbers of columns.
    ColumnCount(String),
}

/// What [`Mapping::infer`] returns: the proposal and what to check in it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Inference {
    pub mapping: Mapping,
    pub notes: Vec<Note>,
}

fn set(cols: &[String]) -> BTreeSet<&str> {
    cols.iter().map(String::as_str).collect()
}

fn properties(t: &Table, skip: &[String]) -> Vec<Property> {
    t.columns
        .iter()
        .filter(|c| !skip.contains(&c.name))
        .map(|c| Property {
            name: c.name.clone(),
            column: c.name.clone(),
            value_type: ValueType::from_declared(&c.declared_type),
        })
        .collect()
}

/// The relationship type of a foreign key of a node table: the column name as written, or the
/// referenced table for a composite key. No name is made up (#1327, #1353).
fn fk_type(fk: &ForeignKey) -> String {
    match fk.columns.as_slice() {
        [one] => one.clone(),
        _ => fk.table.clone(),
    }
}

/// The unique columns, by a constraint or an index, that are the columns of the table's two
/// foreign keys, in the order they are written.
fn pair_of(t: &Table) -> Option<&Vec<String>> {
    let [a, b] = t.foreign_keys.as_slice() else {
        return None;
    };
    let ends: BTreeSet<&str> = a
        .columns
        .iter()
        .chain(&b.columns)
        .map(String::as_str)
        .collect();
    let read = |c: &String| t.columns.iter().any(|x| x.name == *c);
    t.unique
        .iter()
        .chain(&t.unique_indexes)
        // a generated column is not among the columns, and nothing may join over it
        // two keys that share a column could not be written apart
        .find(|u| {
            ends.len() == a.columns.len() + b.columns.len()
                && u.len() == ends.len()
                && set(u) == ends
                && u.iter().all(read)
        })
}

/// Whether no row can hold a null in the primary key: SQLite fills an `INTEGER PRIMARY KEY`, and
/// lets any other key column of a rowid table be null unless it says `NOT NULL`.
fn never_null(t: &Table) -> bool {
    let rowid = !t.indexed_primary_key
        && matches!(t.primary_key.as_slice(), [k] if t
        .columns
        .iter()
        .any(|c| c.name == *k && c.declared_type.eq_ignore_ascii_case("INTEGER")));
    rowid || t.primary_key.iter().all(|k| t.not_null.contains(k))
}

pub(crate) fn key_of(t: &Table) -> Option<Vec<String>> {
    if !t.primary_key.is_empty() {
        Some(t.primary_key.clone())
    } else {
        t.unique.first().cloned()
    }
}

impl Mapping {
    /// Every `(table, column)` that a statement may read or compare: what a caller passes to
    /// [`Mapping::collate`] before it compiles.
    pub fn compared_columns(&self) -> BTreeSet<(String, String)> {
        let mut out = BTreeSet::new();
        let mut add = |table: &str, columns: &[String]| {
            for c in columns {
                out.insert((table.to_owned(), c.clone()));
            }
        };
        let properties = |p: &[Property]| p.iter().map(|p| p.column.clone()).collect::<Vec<_>>();
        for n in &self.nodes {
            add(&n.table, &n.key);
            add(&n.table, &properties(&n.properties));
        }
        for r in &self.relationships {
            let holder = match &r.origin {
                RelationshipOrigin::Table { table, key } => {
                    add(table, key);
                    table
                }
                RelationshipOrigin::ForeignKey { table } => table,
            };
            add(holder, &properties(&r.properties));
            for end in [&r.from, &r.to] {
                add(holder, &end.columns);
                add(&end.table, &end.referenced);
            }
        }
        out
    }

    /// Say what type the database declares a column with (the `declared_type` that
    /// `sqlite3_table_column_metadata` gives), `None` when it gives none.
    pub fn declare(&mut self, table: &str, column: &str, declared: Option<&str>) {
        let declared = declared.unwrap_or("").to_ascii_uppercase();
        let at = (table.to_owned(), column.to_owned());
        // All planners, including shortest paths, need the same affinity.
        let affinity = if declared == "ANY" && self.tables.get(table).is_some_and(|t| t.strict) {
            Affinity::Blob
        } else {
            Affinity::of(&declared)
        };
        self.affinities.insert(at.clone(), affinity);
        if ValueType::from_declared(&declared) == ValueType::Float
            && Affinity::of(&declared) == Affinity::Numeric
            && ["DATE", "TIME", "JSON"]
                .iter()
                .any(|n| declared.contains(n))
        {
            self.numeric_names.insert(at, declared);
        }
    }

    /// Say what collation the database declares a column with: the name that
    /// `sqlite3_table_column_metadata` gives, or `None` when it gives none for this column, as
    /// for a column of a view.
    pub fn collate(&mut self, table: &str, column: &str, name: Option<&str>) {
        let at = (table.to_owned(), column.to_owned());
        match name.map_or(Collation::Unknown, Collation::named) {
            Collation::Binary => self.collations.remove(&at),
            other => self.collations.insert(at, other),
        };
    }

    /// Set the facts of the main schema that a write would otherwise ask for on every call.
    pub fn know_schema(&mut self, facts: SchemaFacts) {
        self.schema = Some(facts);
    }

    /// Whether a foreign key may reference `column` of `table`: true unless the schema was read
    /// and holds none.
    pub fn may_be_referenced(&self, table: &str, column: &str) -> bool {
        self.schema.as_ref().is_none_or(|s| {
            s.referenced
                .contains(&(table.to_ascii_lowercase(), column.to_ascii_lowercase()))
        })
    }

    /// Whether a delete of rows of `table` may start an `ON DELETE` action: true unless the
    /// schema was read and no foreign key to `table` has one.
    pub fn may_act_on_delete(&self, table: &str) -> bool {
        self.schema
            .as_ref()
            .is_none_or(|s| s.acting_parents.contains(&table.to_ascii_lowercase()))
    }

    /// Whether the main schema may have a trigger on one of `tables`: true unless the schema
    /// was read and none has one.
    pub fn may_have_trigger<'t>(&self, mut tables: impl Iterator<Item = &'t str>) -> bool {
        self.schema
            .as_ref()
            .is_none_or(|s| tables.any(|t| s.triggered.contains(&t.to_ascii_lowercase())))
    }

    /// Say what the database holds of a node table: the rows that [`FACTS_READ`] gave for it.
    /// A caller does this for every node table before it compiles a write.
    pub fn describe(&mut self, table: &str, rows: Vec<FactRow>) {
        let mut facts = TableFacts::default();
        let mut found = false;
        let mut without_rowid = false;
        let mut primary: Vec<(i64, String)> = Vec::new();
        // each unique index: its columns, and whether one is an expression
        let mut indexes: BTreeMap<String, (Vec<String>, bool)> = BTreeMap::new();
        // the collation of each column of each unique index, by its place
        let mut collated: BTreeMap<String, BTreeMap<i64, String>> = BTreeMap::new();
        let mut key_index = false;
        let mut declared: BTreeMap<String, String> = BTreeMap::new();
        for r in rows {
            match r.what.as_str() {
                "table" => {
                    found = true;
                    facts.view = r.name != "table";
                    facts.strict = r.second != 0;
                    without_rowid = r.first != 0;
                }
                "column" => {
                    if r.third > 0 {
                        primary.push((r.third, r.name.clone()));
                    }
                    facts.columns.push(ColumnFacts {
                        name: r.name,
                        not_null: r.first != 0,
                        default: r.text.filter(|d| !d.eq_ignore_ascii_case("null")),
                        generated: r.second != 0,
                        declared: String::new(),
                    });
                }
                "lookup" => {
                    if r.first > 0 && r.second > 0 {
                        // ANALYZE can refresh just one of several indexes
                        // with the same leading column. Require all to agree
                        // that the average and the fraction are small.
                        facts
                            .lookup_sizes
                            .entry(r.name.clone())
                            .and_modify(|(n, avg)| {
                                *n = (*n).min(r.first);
                                *avg = (*avg).max(r.second);
                            })
                            .or_insert((r.first, r.second));
                    }
                    facts.lookup.insert(r.name);
                }
                "index" => {
                    key_index |= r.second != 0;
                    let index = indexes.entry(r.name).or_default();
                    match r.text {
                        Some(column) if r.third >= 0 => index.0.push(column),
                        _ => index.1 = true,
                    }
                }
                "number" => {
                    facts.numbers_only.insert(r.name);
                }
                "decl" => {
                    declared.insert(r.name, r.text.unwrap_or_default());
                }
                "collation" => {
                    if let Some(collation) = r.text {
                        collated
                            .entry(r.name)
                            .or_default()
                            .insert(r.first, collation);
                    }
                }
                _ => {}
            }
        }
        for c in &mut facts.columns {
            c.declared = declared.remove(&c.name).unwrap_or_default();
            // A caller may have supplied the declarations before the table facts.
            if facts.strict && c.declared.eq_ignore_ascii_case("ANY") {
                self.affinities
                    .insert((table.to_owned(), c.name.clone()), Affinity::Blob);
            }
        }
        if !found {
            self.tables.remove(table);
            return;
        }
        for (name, (columns, expression)) in indexes {
            if expression {
                continue;
            }
            let by = collated.remove(&name).unwrap_or_default();
            facts.collations.push(by.into_values().collect());
            facts.unique.push(columns);
        }
        // a primary key of one column without an index of its own is the rowid
        if !facts.view
            && !without_rowid
            && !key_index
            && let [(_, column)] = primary.as_slice()
        {
            facts.rowid = Some(column.clone());
            facts.unique.push(vec![column.clone()]);
            facts.collations.push(vec!["BINARY".to_owned()]);
        }
        self.tables.insert(table.to_owned(), facts);
    }

    /// Whether `column` is the `INTEGER PRIMARY KEY` of `table`, the only key that `VACUUM` keeps
    /// as a row's id. `None` for a table that was not described.
    pub fn is_row_id(&self, table: &str, column: &str) -> Option<bool> {
        self.tables
            .get(table)
            .map(|t| t.rowid.as_deref() == Some(column))
    }

    /// Whether the database says that `column` of `table` cannot hold text (see
    /// [`TableFacts::numbers_only`]). A table that was not described says no.
    pub fn numbers_only(&self, table: &str, column: &str) -> bool {
        self.tables
            .get(table)
            .is_some_and(|t| t.numbers_only.contains(column))
    }

    /// An untyped table column has BLOB affinity. Missing metadata for a view
    /// expression tells us nothing about its affinity.
    pub(crate) fn affinity(&self, (table, column): (&str, &str)) -> Option<Affinity> {
        self.affinities
            .get(&(table.to_owned(), column.to_owned()))
            .copied()
            .or_else(|| {
                let facts = self.tables.get(table)?;
                (!facts.view
                    && facts
                        .columns
                        .iter()
                        .any(|c| c.name == column && c.declared.is_empty()))
                .then_some(Affinity::Blob)
            })
    }

    /// An untyped reference can hold text even when the referenced key is an integer.
    /// Replacing the key with that text loses SQLite's conversion in later joins (#1211).
    pub(crate) fn affinity_differs(&self, a: (&str, &str), b: (&str, &str)) -> bool {
        matches!((self.affinity(a), self.affinity(b)), (Some(x), Some(y)) if x != y)
    }

    /// Let the node key alone set the comparison type, as for a foreign key.
    /// Strip the reference's affinity only when it would change that comparison:
    /// a numeric key already wins, and unary + costs the edge index.
    pub(crate) fn bare_reference(&self, child: (&str, &str), parent: (&str, &str)) -> bool {
        use Affinity::*;
        matches!(
            (self.affinity(parent), self.affinity(child)),
            (Some(Text), Some(Blob | Integer | Numeric | Real))
                | (Some(Blob), Some(Integer | Numeric | Real))
        )
    }

    pub(crate) fn collation(&self, table: &str, column: &str) -> Collation {
        self.collations
            .get(&(table.to_owned(), column.to_owned()))
            .cloned()
            .unwrap_or_default()
    }

    /// Propose a mapping from a catalog, by the rules of the mapping note, in order: no key, not
    /// mapped; a key of exactly the columns of two foreign keys, or a key of its own beside two
    /// foreign keys that are together unique and `NOT NULL`, a relationship, unless another
    /// table references it, then a node with a note; two other foreign keys and a key of its own
    /// that nothing references, a node with a note; else a node. Every foreign key of a node table
    /// then becomes a relationship type.
    pub fn infer(catalog: &Catalog) -> Result<Inference, MappingError> {
        let referenced: BTreeSet<&str> = catalog
            .tables
            .iter()
            .flat_map(|t| t.foreign_keys.iter().map(|f| f.table.as_str()))
            .collect();
        let mut out = Inference::default();
        let mut node_tables = Vec::new();
        for t in &catalog.tables {
            // names that start with `humemdb_` are HumemDB's (the record, the search tables with
            // the shadow tables of FTS5), not the user's data
            if t.name.starts_with("humemdb_") {
                continue;
            }
            let own = key_of(t);
            let Some(mut key) = own.clone().or_else(|| pair_of(t).cloned()) else {
                out.notes.push(Note::NoKey {
                    table: t.name.clone(),
                });
                continue;
            };
            let fk_cols: BTreeSet<&str> = t
                .foreign_keys
                .iter()
                .flat_map(|f| f.columns.iter().map(String::as_str))
                .collect();
            let has_key = |name: &str| {
                catalog
                    .tables
                    .iter()
                    .find(|x| x.name == name)
                    .and_then(key_of)
                    .is_some()
            };
            let ends_are_nodes = t.foreign_keys.iter().all(|f| {
                f.table != t.name && !f.table.starts_with("humemdb_") && has_key(&f.table)
            });
            // the columns that say which end is which: the key itself, or the unique pair beside
            // a key of the table's own, which then tells the relationships apart (#1328)
            let pair = if set(&key) == fk_cols {
                Some(key.clone())
            } else {
                pair_of(t)
                    .filter(|p| {
                        // only a primary key: a unique column may be null in many rows
                        !t.primary_key.is_empty()
                            && never_null(t)
                            && !key.iter().any(|c| fk_cols.contains(c.as_str()))
                            && p.iter().all(|c| t.not_null.contains(c))
                    })
                    .cloned()
            };
            let junction = t.foreign_keys.len() == 2 && pair.is_some() && ends_are_nodes;
            let referenced_junction =
                junction && referenced.iter().any(|r| r.eq_ignore_ascii_case(&t.name));
            // a unique index keys no table: one that is no relationship stays unmapped
            if own.is_none() && (!junction || referenced_junction) {
                out.notes.push(Note::NoKey {
                    table: t.name.clone(),
                });
                continue;
            }
            if referenced_junction {
                // a relationship cannot be the end of another one: keep it a node (decided
                // 2026-11-30, docs/research/cypher-mapping.md, rule 2)
                out.notes.push(Note::ReferencedJunction {
                    table: t.name.clone(),
                    referenced_by: catalog
                        .tables
                        .iter()
                        .filter(|x| x.foreign_keys.iter().any(|f| f.table == t.name))
                        .map(|x| x.name.clone())
                        .collect(),
                });
            } else if let (true, Some(pair)) = (junction, &pair) {
                // a junction table; the foreign key holding the first column of the pair is the
                // source
                let (a, b) = (&t.foreign_keys[0], &t.foreign_keys[1]);
                let (from, to) = if a.columns.contains(&pair[0]) {
                    (a, b)
                } else {
                    (b, a)
                };
                let mut skip = from.columns.clone();
                skip.extend(to.columns.iter().cloned());
                out.mapping.relationships.push(RelationshipSource {
                    rel_type: t.name.clone(),
                    origin: RelationshipOrigin::Table {
                        table: t.name.clone(),
                        key: std::mem::take(&mut key),
                    },
                    from: End {
                        table: from.table.clone(),
                        columns: from.columns.clone(),
                        referenced: from.referenced.clone(),
                    },
                    to: End {
                        table: to.table.clone(),
                        columns: to.columns.clone(),
                        referenced: to.referenced.clone(),
                    },
                    properties: properties(t, &skip),
                    enforced: from.enforced && to.enforced,
                });
                out.notes.push(Note::GuessedDirection {
                    rel_type: t.name.clone(),
                    table: t.name.clone(),
                });
                continue;
            }
            if t.foreign_keys.len() == 2 && !referenced.contains(t.name.as_str()) {
                out.notes.push(Note::Ambiguous {
                    table: t.name.clone(),
                });
            }
            out.mapping.nodes.push(NodeSource {
                labels: vec![t.name.clone()],
                table: t.name.clone(),
                key,
                properties: properties(t, &[]),
            });
            node_tables.push(t);
        }
        for t in node_tables {
            let key = key_of(t).unwrap_or_default();
            for fk in &t.foreign_keys {
                let Some(target) = out.mapping.nodes.iter().find(|n| n.table == fk.table) else {
                    out.notes.push(Note::TargetNotANode {
                        table: t.name.clone(),
                        columns: fk.columns.clone(),
                        target: fk.table.clone(),
                    });
                    continue;
                };
                out.mapping.relationships.push(RelationshipSource {
                    rel_type: fk_type(fk),
                    origin: RelationshipOrigin::ForeignKey {
                        table: t.name.clone(),
                    },
                    from: End {
                        table: t.name.clone(),
                        columns: key.clone(),
                        referenced: key.clone(),
                    },
                    to: End {
                        table: target.table.clone(),
                        columns: fk.columns.clone(),
                        referenced: fk.referenced.clone(),
                    },
                    properties: Vec::new(),
                    enforced: fk.enforced,
                });
            }
        }
        out.mapping.validate(catalog)?;
        Ok(out)
    }

    /// The columns that tell the relationship source `j` apart in `id()` from another foreign
    /// key of its table with the same type (a column `x_id` beside a composite key to a table
    /// `x_id`); empty for every other source.
    pub(crate) fn shared_type_columns(&self, j: usize) -> &[String] {
        fn of(r: &RelationshipSource) -> Option<(&str, &str)> {
            match &r.origin {
                RelationshipOrigin::ForeignKey { table } => Some((&r.rel_type, table)),
                RelationshipOrigin::Table { .. } => None,
            }
        }
        let own = of(&self.relationships[j]);
        let shared = own.is_some()
            && self
                .relationships
                .iter()
                .enumerate()
                .any(|(i, r)| i != j && of(r) == own);
        if shared {
            &self.relationships[j].to.columns
        } else {
            &[]
        }
    }

    /// Check the mapping against the catalog: tables and columns exist, keys are not empty, a
    /// table is one node source with at least one label, and both sides of every reference have
    /// the same number of columns.
    pub fn validate(&self, catalog: &Catalog) -> Result<(), MappingError> {
        let table = |name: &str| {
            catalog
                .tables
                .iter()
                .find(|t| t.name == name)
                .ok_or_else(|| MappingError::UnknownTable(name.to_string()))
        };
        let column = |t: &Table, c: &str| {
            if t.columns.iter().any(|x| x.name == c) {
                Ok(())
            } else {
                Err(MappingError::UnknownColumn {
                    table: t.name.clone(),
                    column: c.to_string(),
                })
            }
        };
        let mut tables = BTreeSet::new();
        for n in &self.nodes {
            if !tables.insert(n.table.as_str()) {
                return Err(MappingError::DuplicateTable(n.table.clone()));
            }
            if n.labels.is_empty() {
                return Err(MappingError::NoLabel(n.table.clone()));
            }
            if n.key.is_empty() {
                return Err(MappingError::EmptyKey(n.table.clone()));
            }
            let t = table(&n.table)?;
            for c in n.key.iter().chain(n.properties.iter().map(|p| &p.column)) {
                column(t, c)?;
            }
        }
        for r in &self.relationships {
            let holder = match &r.origin {
                RelationshipOrigin::Table { table, .. }
                | RelationshipOrigin::ForeignKey { table } => table,
            };
            let t = table(holder)?;
            for e in [&r.from, &r.to] {
                let n = self
                    .nodes
                    .iter()
                    .find(|n| n.table == e.table)
                    .ok_or_else(|| MappingError::UnknownTable(e.table.clone()))?;
                if e.columns.len() != e.referenced.len() {
                    return Err(MappingError::ColumnCount(r.rel_type.clone()));
                }
                for c in &e.columns {
                    column(t, c)?;
                }
                let nt = table(&n.table)?;
                for c in &e.referenced {
                    column(nt, c)?;
                }
            }
        }
        // a search index ranks one node table or edge table by its one key column; its own
        // table is virtual and need not be in the catalog
        for s in &self.search {
            let key = match (self.node_of(&s.table), self.edge_of(&s.table)) {
                (Some(n), _) => &self.nodes[n].key,
                (None, Some(r)) => match &self.relationships[r].origin {
                    RelationshipOrigin::Table { key, .. } => key,
                    RelationshipOrigin::ForeignKey { .. } => {
                        return Err(MappingError::UnknownTable(s.table.clone()));
                    }
                },
                (None, None) => return Err(MappingError::UnknownTable(s.table.clone())),
            };
            let columns = match s.kind {
                SearchKind::FullText => !s.columns.is_empty(),
                SearchKind::Vector(_) => s.columns.len() == 1,
            };
            if key.len() != 1 || !columns {
                return Err(MappingError::ColumnCount(s.name.clone()));
            }
        }
        Ok(())
    }

    /// Take the rows of the record ([`RECORD_READ`]): `DROP` reads them, and each full-text or
    /// vector index they hold becomes a search index of the mapping, unless the mapping declares
    /// one of that name already.
    pub fn record(&mut self, rows: Vec<Recorded>) {
        let is_key_table = |r: &Recorded| r.object.starts_with(crate::schema::KEY_PREFIX);
        for r in &rows {
            if r.object_type != "table" || is_key_table(r) || self.search_index(&r.name).is_some() {
                continue;
            }
            let key_table = rows
                .iter()
                .find(|k| k.name == r.name && k.object_type == "table" && is_key_table(k))
                .map(|k| k.object.clone());
            let kind = match (r.kind.as_str(), r.similarity.as_deref()) {
                ("FULLTEXT", _) => SearchKind::FullText,
                ("VECTOR", Some("euclidean")) => SearchKind::Vector(Similarity::Euclidean),
                ("VECTOR", _) => SearchKind::Vector(Similarity::Cosine),
                _ => continue,
            };
            let columns = parse_json_strings(&r.columns).unwrap_or_default();
            let search_table = match kind {
                SearchKind::FullText => r.object.clone(),
                SearchKind::Vector(_) => crate::vector_index_name(&r.name),
            };
            self.search.push(SearchIndex {
                name: r.name.clone(),
                kind,
                table: r.table.clone(),
                search_table,
                key_table,
                columns,
                tokenizer: r.tokenizer.clone(),
                graph: matches!(kind, SearchKind::Vector(_)).then(|| r.graph.unwrap_or_default()),
            });
        }
        for r in rows
            .iter()
            .filter(|r| r.kind == "VECTOR" && r.object_type == "table")
        {
            let column = parse_json_strings(&r.columns).and_then(|c| c.into_iter().next());
            let Some(column) = column else { continue };
            let nodes = self
                .nodes
                .iter_mut()
                .filter(|n| n.table == r.table)
                .flat_map(|n| n.properties.iter_mut());
            // an index over an edge table covers a property of the relationship
            let edges = self
                .relationships
                .iter_mut()
                .filter(|e| {
                    matches!(&e.origin, RelationshipOrigin::Table { table, .. } if *table == r.table)
                })
                .flat_map(|e| e.properties.iter_mut());
            for p in nodes.chain(edges).filter(|p| p.column == column) {
                p.value_type = ValueType::Vector;
            }
        }
        self.record.extend(rows);
    }

    /// Whether a property of a node table or an edge table, by its column, is a vector.
    pub fn is_vector(&self, table: &str, column: &str) -> bool {
        let nodes = self
            .nodes
            .iter()
            .filter(|n| n.table == table)
            .flat_map(|n| &n.properties);
        let edges = self
            .relationships
            .iter()
            .filter(
                |e| matches!(&e.origin, RelationshipOrigin::Table { table: t, .. } if t == table),
            )
            .flat_map(|e| &e.properties);
        nodes
            .chain(edges)
            .any(|p| p.column == column && p.value_type == ValueType::Vector)
    }

    /// How the vector index over a column of a table has its vectors: `None` when there is no index.
    pub fn packed(&self, table: &str, column: &str) -> Option<Packed> {
        self.record.iter().find_map(|r| {
            let covers = r.kind == "VECTOR" && r.object_type == "table" && r.table == table;
            let first = parse_json_strings(&r.columns).and_then(|c| c.into_iter().next());
            (covers && first.as_deref() == Some(column)).then_some(Packed {
                dimensions: r.dimensions,
                vector_type: r.vector_type,
            })
        })
    }

    /// Check each search index of the record against what `sqlite_schema` holds (#817): its search
    /// table must be there, and each of its triggers must be there and be on the table of the
    /// index. A table dropped and made again, or rebuilt by SQLite's twelve steps, has none of
    /// them: its search table would answer from the rows of the old table, and new rows would
    /// never reach it. `objects` are the `(type, name, tbl_name)` of the main schema, names in
    /// lower case. The mapping is read again whenever the schema version changes, so this costs
    /// one pass per schema version, not one per query.
    pub fn check_search(&mut self, objects: &[(String, String, String)]) {
        self.broken.clear();
        let find = |kind: &str, name: &str| {
            objects
                .iter()
                .find(|(k, n, _)| k == kind && *n == name.to_ascii_lowercase())
        };
        let mut broken = BTreeMap::new();
        for r in self
            .record
            .iter()
            .filter(|r| {
                r.object_type == "table" && matches!(r.kind.as_str(), "FULLTEXT" | "VECTOR")
            })
            .filter(|r| !r.object.starts_with(crate::schema::KEY_PREFIX))
        {
            if broken.contains_key(&r.name) {
                continue;
            }
            let mut problem = None;
            if r.kind == "VECTOR" && parse_json_strings(&r.columns).is_none_or(|c| c.len() != 1) {
                let why = format!(
                    "the vector index {} is broken: its record in humemdb_objects does not name one \
                     column: ",
                    r.name
                );
                let at = why.len();
                let text = format!(
                    "{why}run DROP INDEX `{}`, then CREATE VECTOR INDEX on the column again",
                    r.name.replace('`', "``")
                );
                broken.insert(r.name.clone(), (text, at));
                continue;
            }
            if find("table", &r.object).is_none() {
                problem = Some(format!("its search table {} is gone", r.object));
            }
            for t in self
                .record
                .iter()
                .filter(|t| t.name == r.name && t.object_type == "trigger")
            {
                match find("trigger", &t.object) {
                    None => {
                        problem = Some(format!(
                            "its trigger {} is missing, so the table {} no longer feeds it",
                            t.object, r.table
                        ));
                    }
                    Some((_, _, on)) if !on.eq_ignore_ascii_case(&r.table) => {
                        problem = Some(format!(
                            "its trigger {} is on the table {on}, not on {}",
                            t.object, r.table
                        ));
                    }
                    Some(_) => {}
                }
            }
            if let Some(problem) = problem {
                broken.insert(r.name.clone(), self.search_fix(r, &problem));
            }
        }
        self.broken = broken;
    }

    /// The text that refuses a use of a search index that does not fit its table (#817): the
    /// index, what is wrong, and the statements that make it again.
    fn search_fix(&self, r: &Recorded, problem: &str) -> (String, usize) {
        let why = format!(
            "the {} index {} of the table {} does not fit it: {problem}, which happens when the \
             table was dropped and made again, or rebuilt, outside HumemDB, so a search would \
             answer from the rows of the old table. ",
            if r.kind == "VECTOR" {
                "vector"
            } else {
                "full-text"
            },
            r.name,
            r.table
        );
        let at = why.len();
        (
            format!("{why}Make the index again: {}", self.search_statements(r)),
            at,
        )
    }

    /// The statements that drop a search index and make it again.
    fn search_statements(&self, r: &Recorded) -> String {
        let quoted = format!("`{}`", r.name.replace('`', "``"));
        let columns = parse_json_strings(&r.columns).unwrap_or_default();
        let make = if r.kind == "VECTOR" {
            let metric = if r.similarity.as_deref() == Some("euclidean") {
                "l2"
            } else {
                "cosine"
            };
            let column = columns.first().map_or("embedding", String::as_str);
            let dimensions = r
                .dimensions
                .map_or(String::new(), |d| format!(", dimensions = {d}"));
            let (graph, default) = (r.graph.unwrap_or_default(), GraphSettings::default());
            let settings: String = [
                (
                    "quantization_bits",
                    u16::from(graph.quantization_bits),
                    u16::from(default.quantization_bits),
                ),
                ("max_degree", graph.max_degree, default.max_degree),
                (
                    "build_list_size",
                    graph.build_list_size,
                    default.build_list_size,
                ),
            ]
            .into_iter()
            .filter(|(_, value, default)| value != default)
            .map(|(option, value, _)| format!(", {option} = {value}"))
            .collect();
            let vector_type = match r.vector_type {
                VectorType::Float32 => String::new(),
                t => format!(", type = '{}'", t.name()),
            };
            // quoted where SQL needs it
            let name = |n: &str| {
                let plain = !n.starts_with(|c: char| c.is_ascii_digit())
                    && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
                if plain {
                    n.to_owned()
                } else {
                    crate::render::quote(n)
                }
            };
            format!(
                "CREATE VECTOR INDEX {} ON {}({}) WITH (metric = '{metric}'{dimensions}{vector_type}{settings})",
                name(&r.name),
                name(&r.table),
                name(column)
            )
        } else {
            let label = self
                .nodes
                .iter()
                .find(|n| n.table.eq_ignore_ascii_case(&r.table))
                .and_then(|n| n.labels.first().cloned())
                .unwrap_or_else(|| r.table.clone());
            fulltext_statement(r, &label, &columns)
        };
        format!("run DROP INDEX {quoted}, then {make}")
    }

    /// The refusal for a search index that does not fit its table, if `name` is one (#817).
    pub fn broken_index(&self, name: &str) -> Option<&str> {
        self.broken.get(name).map(|(text, _)| text.as_str())
    }

    /// [`Mapping::broken_index`] as what is wrong and the statements that mend it.
    pub fn broken_index_parts(&self, name: &str) -> Option<(&str, &str)> {
        self.broken.get(name).map(|(text, at)| text.split_at(*at))
    }

    /// The refusal for a write to a vector column that a broken index covers (#817).
    pub fn broken_vector_index(&self, table: &str, column: &str) -> Option<&str> {
        self.search
            .iter()
            .find(|s| {
                s.table == table
                    && matches!(s.kind, SearchKind::Vector(_))
                    && s.columns.first().is_some_and(|c| c == column)
                    && self.broken.contains_key(&s.name)
            })
            .and_then(|s| self.broken_index(&s.name))
    }

    /// The search index of a name, as the statement wrote it.
    pub fn search_index(&self, name: &str) -> Option<usize> {
        self.search.iter().position(|s| s.name == name)
    }

    /// The relationship type of a declared table that is one pair of a type that joins several
    /// (#1324).
    pub fn pair_of(&self, table: &str) -> Option<&str> {
        if !self.declared.iter().any(|t| t.eq_ignore_ascii_case(table)) {
            return None;
        }
        self.relationships.iter().find_map(|r| match &r.origin {
            RelationshipOrigin::Table { table: t, .. }
                if t.eq_ignore_ascii_case(table) && !r.rel_type.eq_ignore_ascii_case(t) =>
            {
                Some(r.rel_type.as_str())
            }
            _ => None,
        })
    }

    /// The node sources (indexes into `nodes`) that carry `label`.
    pub fn sources_of<'a>(&'a self, label: &'a str) -> impl Iterator<Item = usize> + 'a {
        self.nodes
            .iter()
            .enumerate()
            .filter(move |(_, n)| n.labels.iter().any(|l| l == label))
            .map(|(i, _)| i)
    }

    /// The relationship source of an edge table (a table of its own, not a foreign key), if it
    /// is one.
    pub fn edge_of(&self, table: &str) -> Option<usize> {
        self.relationships.iter().position(
            |r| matches!(&r.origin, RelationshipOrigin::Table { table: t, .. } if t == table),
        )
    }

    /// The node source of a table, if it is one.
    pub fn node_of(&self, table: &str) -> Option<usize> {
        self.nodes.iter().position(|n| n.table == table)
    }
}
