//! The mapping override: standard SQL/PGQ `CREATE PROPERTY GRAPH` and `DROP PROPERTY GRAPH`,
//! parsed here, and the mapping read back as the same DDL (#444).
//!
//! The crate does no I/O. [`parse`] turns text into a [`Statement`], [`resolve`] applies a
//! [`GraphDef`] to the mapping that inference proposed (the tables it names replace what
//! inference made of them, every other table keeps its inferred mapping), and [`render`] writes a
//! mapping as a `CREATE PROPERTY GRAPH` that [`parse`] reads back to the same mapping.
//!
//! The subset, which DuckPGQ and Oracle 23ai parse for the same tables (docs/mapping.md):
//!
//! ```text
//! CREATE [OR REPLACE] PROPERTY GRAPH [IF NOT EXISTS] name
//!   VERTEX TABLES ( table [AS alias] [KEY (col, ...)] [LABEL name] [properties] ... [dynamic] , ... )
//!   [EDGE TABLES ( table [AS alias] [KEY (col, ...)]
//!        SOURCE [KEY (col, ...) REFERENCES] vertex [(col, ...)]
//!        DESTINATION [KEY (col, ...) REFERENCES] vertex [(col, ...)]
//!        [LABEL name] [properties] ... , ... )]
//! dynamic    := [DYNAMIC LABEL (col)] [DYNAMIC PROPERTIES (col)]   (vertex tables only)
//! properties := PROPERTIES ARE ALL COLUMNS [EXCEPT (col, ...)] | NO PROPERTIES
//!             | PROPERTIES ( item [, item]... )
//! item       := col [AS name] | CAST(col AS type) AS name
//! DROP PROPERTY GRAPH [IF EXISTS] name
//! ```
//!
//! `NODE TABLES` and `RELATIONSHIP TABLES` are the standard's other names for the two lists.
//! `CAST(col AS type)` is the standard's expression, used for the one thing a property needs
//! that a column's SQL type cannot say (a date, a datetime, a JSON list). Spanner's `DYNAMIC
//! LABEL (col)` and `DYNAMIC PROPERTIES (col)` map a table that stores a node's kind in a column
//! and its other properties in a JSON column; an edge table with either is refused with the reason.

use crate::Message;
use crate::mapping::{
    Catalog, DynamicColumns, End, Mapping, MappingError, NodeSource, Property, RelationshipOrigin,
    RelationshipSource, Table, ValueType, key_of,
};
use std::collections::{BTreeMap, BTreeSet};

/// A statement of this module.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    Create {
        graph: GraphDef,
        or_replace: bool,
        if_not_exists: bool,
    },
    Drop {
        name: String,
        if_exists: bool,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct GraphDef {
    pub name: String,
    pub vertex_tables: Vec<Element>,
    pub edge_tables: Vec<Element>,
}

/// One entry of `VERTEX TABLES` or `EDGE TABLES`.
#[derive(Debug, Clone, PartialEq)]
pub struct Element {
    pub table: String,
    pub alias: Option<String>,
    pub key: Option<Vec<String>>,
    /// `SOURCE` and `DESTINATION`, of an edge table only.
    pub source: Option<EndRef>,
    pub destination: Option<EndRef>,
    pub labels: Vec<LabelDef>,
    /// `DYNAMIC LABEL (col)`: the column that holds the label of each row.
    pub dynamic_label: Option<String>,
    /// `DYNAMIC PROPERTIES (col)`: the JSON column that holds the properties the list leaves out.
    pub dynamic_properties: Option<String>,
}

impl Element {
    /// The name that `SOURCE` and `DESTINATION` use for this element.
    fn name(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.table)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EndRef {
    /// The columns of the edge table.
    pub key: Option<Vec<String>>,
    /// The vertex element it ends at, by its alias or table name.
    pub element: String,
    /// The columns of the vertex that `key` references; its key when `None`.
    pub referenced: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelDef {
    /// `None`: the element's own name.
    pub name: Option<String>,
    pub properties: Option<PropertyList>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PropertyList {
    AllColumns { except: Vec<String> },
    None,
    Columns(Vec<PropertyDef>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct PropertyDef {
    pub column: String,
    pub name: String,
    pub cast: Option<ValueType>,
}

// ---- tokens ----------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    /// A bare word (a keyword or a name) or a double-quoted name; `quoted` words are never
    /// keywords.
    Word {
        text: String,
        quoted: bool,
    },
    Open,
    Close,
    Comma,
    Semicolon,
}

fn tokens(sql: &str) -> Result<Vec<Tok>, Message> {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '-' && chars.get(i + 1) == Some(&'-') {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && chars.get(i + 1) == Some(&'*') {
            i += 2;
            while i < chars.len() && !(chars[i] == '*' && chars.get(i + 1) == Some(&'/')) {
                i += 1;
            }
            i += 2;
        } else if c == '(' {
            out.push(Tok::Open);
            i += 1;
        } else if c == ')' {
            out.push(Tok::Close);
            i += 1;
        } else if c == ',' {
            out.push(Tok::Comma);
            i += 1;
        } else if c == ';' {
            out.push(Tok::Semicolon);
            i += 1;
        } else if c == '"' {
            let mut text = String::new();
            i += 1;
            loop {
                match chars.get(i) {
                    None => {
                        return Err(Message::with_fix(
                            "a quoted name is not closed: ",
                            "add the closing `\"`",
                        ));
                    }
                    Some('"') if chars.get(i + 1) == Some(&'"') => {
                        text.push('"');
                        i += 2;
                    }
                    Some('"') => {
                        i += 1;
                        break;
                    }
                    Some(c) => {
                        text.push(*c);
                        i += 1;
                    }
                }
            }
            out.push(Tok::Word { text, quoted: true });
        } else if c.is_alphanumeric() || c == '_' {
            let start = i;
            while i < chars.len()
                && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '$')
            {
                i += 1;
            }
            out.push(Tok::Word {
                text: chars[start..i].iter().collect(),
                quoted: false,
            });
        } else {
            return Err(format!(
                "unexpected `{c}` in the property graph statement: it takes names, parentheses, \
                 and commas only (a column is a name; an expression other than CAST is not \
                 supported)"
            )
            .into());
        }
    }
    Ok(out)
}

/// Whether the text is a `CREATE [OR REPLACE] PROPERTY GRAPH` or a `DROP PROPERTY GRAPH`, so that
/// the caller routes it here and not to SQLite (which refuses it).
pub fn is_graph_statement(sql: &str) -> bool {
    let Ok(t) = tokens_head(sql) else {
        return false;
    };
    let w = |i: usize, want: &str| match t.get(i) {
        Some(Tok::Word {
            text,
            quoted: false,
        }) => text.eq_ignore_ascii_case(want),
        _ => false,
    };
    (w(0, "create")
        && ((w(1, "property") && w(2, "graph"))
            || (w(1, "or") && w(2, "replace") && w(3, "property") && w(4, "graph"))))
        || (w(0, "drop") && w(1, "property") && w(2, "graph"))
}

/// The first words of a statement, for [`is_graph_statement`]: stops early so that a long
/// statement is not tokenized twice.
fn tokens_head(sql: &str) -> Result<Vec<Tok>, Message> {
    let mut sql = sql;
    loop {
        sql = sql.trim_start();
        if let Some(r) = sql.strip_prefix("--") {
            sql = r.split_once('\n').map_or("", |(_, tail)| tail);
        } else if let Some(r) = sql.strip_prefix("/*") {
            sql = r.split_once("*/").map_or("", |(_, tail)| tail);
        } else {
            break;
        }
    }
    let mut end = 0;
    let mut words = 0;
    let mut in_word = false;
    for (i, c) in sql.char_indices() {
        if c.is_alphanumeric() || c == '_' {
            if !in_word {
                words += 1;
                in_word = true;
            }
        } else {
            in_word = false;
            if words >= 5 {
                end = i;
                break;
            }
        }
        end = i + c.len_utf8();
    }
    tokens(&sql[..end])
}

// ---- parser ----------------------------------------------------------------------------------

struct Parser {
    toks: Vec<Tok>,
    at: usize,
}

type Parsed<T> = Result<T, Message>;

const EXAMPLE: &str = "CREATE PROPERTY GRAPH g VERTEX TABLES (person KEY (id) LABEL Person) \
    EDGE TABLES (knows KEY (src, dst) SOURCE KEY (src) REFERENCES person (id) \
    DESTINATION KEY (dst) REFERENCES person (id) LABEL KNOWS)";

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn near(&self) -> String {
        match self.peek() {
            None => "the end of the statement".into(),
            Some(Tok::Word { text, .. }) => format!("`{text}`"),
            Some(Tok::Open) => "`(`".into(),
            Some(Tok::Close) => "`)`".into(),
            Some(Tok::Comma) => "`,`".into(),
            Some(Tok::Semicolon) => "`;`".into(),
        }
    }

    fn fail<T>(&self, want: &str) -> Parsed<T> {
        Err(Message::with_fix(
            format!(
                "CREATE PROPERTY GRAPH: expected {want} near {}; ",
                self.near()
            ),
            format!("the form is {EXAMPLE}"),
        ))
    }

    fn is_kw(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(Tok::Word { text, quoted: false }) if text.eq_ignore_ascii_case(kw))
    }

    fn kw(&mut self, kw: &str) -> bool {
        let hit = self.is_kw(kw);
        if hit {
            self.at += 1;
        }
        hit
    }

    fn expect_kw(&mut self, kw: &str) -> Parsed<()> {
        if self.kw(kw) {
            Ok(())
        } else {
            self.fail(&format!("`{}`", kw.to_ascii_uppercase()))
        }
    }

    fn expect(&mut self, t: Tok, what: &str) -> Parsed<()> {
        if self.peek() == Some(&t) {
            self.at += 1;
            Ok(())
        } else {
            self.fail(what)
        }
    }

    fn name(&mut self, what: &str) -> Parsed<String> {
        match self.peek() {
            Some(Tok::Word { text, quoted }) => {
                if !quoted && RESERVED.iter().any(|r| text.eq_ignore_ascii_case(r)) {
                    return self.fail(&format!(
                        "{what} (`{text}` is a keyword here: write it in double quotes to use it as a name)"
                    ));
                }
                let text = text.clone();
                self.at += 1;
                Ok(text)
            }
            _ => self.fail(what),
        }
    }

    fn names(&mut self, what: &str) -> Parsed<Vec<String>> {
        self.expect(Tok::Open, "`(`")?;
        let mut out = vec![self.name(what)?];
        while self.peek() == Some(&Tok::Comma) {
            self.at += 1;
            out.push(self.name(what)?);
        }
        self.expect(Tok::Close, "`)` or `,`")?;
        Ok(out)
    }

    fn statement(&mut self) -> Parsed<Statement> {
        let drop = if self.kw("drop") {
            true
        } else {
            self.expect_kw("create")?;
            false
        };
        let or_replace = !drop && self.kw("or");
        if or_replace {
            self.expect_kw("replace")?;
        }
        self.expect_kw("property")?;
        self.expect_kw("graph")?;
        if drop {
            let if_exists = self.kw("if");
            if if_exists {
                self.expect_kw("exists")?;
            }
            let name = self.name("the name of the graph")?;
            self.end()?;
            return Ok(Statement::Drop { name, if_exists });
        }
        let if_not_exists = self.kw("if");
        if if_not_exists {
            self.expect_kw("not")?;
            self.expect_kw("exists")?;
        }
        let name = self.name("the name of the graph")?;
        if !(self.kw("vertex") || self.kw("node")) {
            return self.fail("`VERTEX TABLES`");
        }
        self.expect_kw("tables")?;
        let vertex_tables = self.elements(false)?;
        let mut edge_tables = Vec::new();
        if self.kw("edge") || self.kw("relationship") {
            self.expect_kw("tables")?;
            edge_tables = self.elements(true)?;
        }
        self.end()?;
        Ok(Statement::Create {
            graph: GraphDef {
                name,
                vertex_tables,
                edge_tables,
            },
            or_replace,
            if_not_exists,
        })
    }

    fn end(&mut self) -> Parsed<()> {
        while self.peek() == Some(&Tok::Semicolon) {
            self.at += 1;
        }
        if self.peek().is_some() {
            return self.fail("the end of the statement");
        }
        Ok(())
    }

    fn elements(&mut self, edge: bool) -> Parsed<Vec<Element>> {
        self.expect(Tok::Open, "`(`")?;
        let mut out = vec![self.element(edge)?];
        while self.peek() == Some(&Tok::Comma) {
            self.at += 1;
            out.push(self.element(edge)?);
        }
        self.expect(Tok::Close, "`)` or `,`")?;
        Ok(out)
    }

    fn element(&mut self, edge: bool) -> Parsed<Element> {
        let table = self.name("a table name")?;
        let alias = if self.kw("as") {
            Some(self.name("an alias")?)
        } else {
            None
        };
        let key = if self.kw("key") {
            Some(self.names("a column name")?)
        } else {
            None
        };
        let (mut source, mut destination) = (None, None);
        if edge {
            for _ in 0..2 {
                let is_source = self.is_kw("source");
                if self.kw("source") || self.kw("destination") {
                    let end = self.end_ref()?;
                    if is_source {
                        source = Some(end);
                    } else {
                        destination = Some(end);
                    }
                }
            }
            if source.is_none() || destination.is_none() {
                return Err(format!(
                    "the edge table {table} needs `SOURCE` and `DESTINATION`, in that order: \
                     SOURCE KEY (col) REFERENCES vertex (col) DESTINATION KEY (col) REFERENCES \
                     vertex (col)"
                )
                .into());
            }
        } else if self.is_kw("source") || self.is_kw("destination") {
            return Err(format!(
                "the vertex table {table} has SOURCE or DESTINATION: those belong to a table \
                 under EDGE TABLES"
            )
            .into());
        }
        let labels = self.labels(&table)?;
        let (mut dynamic_label, mut dynamic_properties) = (None, None);
        while self.is_kw("dynamic") {
            self.at += 1;
            let (what, slot) = if self.kw("label") {
                ("DYNAMIC LABEL", &mut dynamic_label)
            } else if self.kw("properties") {
                ("DYNAMIC PROPERTIES", &mut dynamic_properties)
            } else {
                return self.fail("`LABEL (column)` or `PROPERTIES (column)` after DYNAMIC");
            };
            if edge {
                return Err(Message::with_fix(
                    format!(
                        "{what} on the edge table {table} is not supported: an edge type is a fixed \
                     name. "
                    ),
                    "Give each type its own table with LABEL, or keep the edges in a vertex \
                     table's foreign key",
                ));
            }
            if slot.is_some() {
                return Err(Message::with_fix(
                    format!("{table} has {what} twice: "),
                    "write it once",
                ));
            }
            let cols = self.names("a column name")?;
            let [col] = cols.as_slice() else {
                return Err(Message::with_fix(
                    format!("{what} takes one column: "),
                    format!("{what} (column)"),
                ));
            };
            *slot = Some(col.clone());
        }
        Ok(Element {
            table,
            alias,
            key,
            source,
            destination,
            labels,
            dynamic_label,
            dynamic_properties,
        })
    }

    fn end_ref(&mut self) -> Parsed<EndRef> {
        let key = if self.kw("key") {
            let k = self.names("a column name")?;
            self.expect_kw("references")?;
            Some(k)
        } else {
            None
        };
        let element = self.name("the vertex table the edge ends at")?;
        let referenced = if self.peek() == Some(&Tok::Open) {
            Some(self.names("a column name")?)
        } else {
            None
        };
        Ok(EndRef {
            key,
            element,
            referenced,
        })
    }

    /// The `LABEL` and `PROPERTIES` clauses, in the standard's order (`LABEL x PROPERTIES (...)`)
    /// or DuckPGQ's (`PROPERTIES (...) LABEL x`).
    fn labels(&mut self, table: &str) -> Parsed<Vec<LabelDef>> {
        let mut out: Vec<LabelDef> = Vec::new();
        loop {
            if self.kw("label") {
                let name = self.name("a label name")?;
                match out.last_mut() {
                    // `PROPERTIES (...) LABEL x`: the label of the properties before it
                    Some(l) if l.name.is_none() && l.properties.is_some() => l.name = Some(name),
                    _ => out.push(LabelDef {
                        name: Some(name),
                        properties: None,
                    }),
                }
            } else if self.is_kw("properties") || self.is_kw("no") {
                let list = self.property_list()?;
                match out.last_mut() {
                    Some(l) if l.properties.is_none() => l.properties = Some(list),
                    _ => out.push(LabelDef {
                        name: None,
                        properties: Some(list),
                    }),
                }
            } else if self.is_kw("default") {
                return self.fail(
                    "`LABEL name` (there is no DEFAULT LABEL: omit LABEL to use the table's name)",
                );
            } else {
                break;
            }
        }
        if out.len() > 1 && out.iter().any(|l| l.name.is_none()) {
            return Err(Message::with_fix(
                format!("{table} has several label or properties clauses and one has no name: "),
                "give each \
                 `PROPERTIES` its `LABEL name`",
            ));
        }
        Ok(out)
    }

    fn property_list(&mut self) -> Parsed<PropertyList> {
        if self.kw("no") {
            self.expect_kw("properties")?;
            return Ok(PropertyList::None);
        }
        self.expect_kw("properties")?;
        if self.kw("are") || self.is_kw("all") {
            self.expect_kw("all")?;
            self.expect_kw("columns")?;
            let except = if self.kw("except") {
                self.names("a column name")?
            } else {
                Vec::new()
            };
            return Ok(PropertyList::AllColumns { except });
        }
        self.expect(Tok::Open, "`(`, `ARE ALL COLUMNS`, or `ALL COLUMNS`")?;
        let mut items = vec![self.property()?];
        while self.peek() == Some(&Tok::Comma) {
            self.at += 1;
            items.push(self.property()?);
        }
        self.expect(Tok::Close, "`)` or `,`")?;
        Ok(PropertyList::Columns(items))
    }

    fn property(&mut self) -> Parsed<PropertyDef> {
        if self.is_kw("cast") {
            self.at += 1;
            self.expect(Tok::Open, "`(` after CAST")?;
            let column = self.name("a column name")?;
            self.expect_kw("as")?;
            let cast = self.type_name()?;
            self.expect(Tok::Close, "`)`")?;
            if !self.kw("as") {
                return Err(Message::with_fix(
                    format!("CAST({column} AS ...) needs a name: "),
                    format!("write `CAST({column} AS ...) AS {column}`"),
                ));
            }
            let name = self.name("a property name")?;
            return Ok(PropertyDef {
                column,
                name,
                cast: Some(cast),
            });
        }
        let column = self.name("a column name or CAST(column AS type)")?;
        let name = if self.kw("as") {
            self.name("a property name")?
        } else {
            column.clone()
        };
        if self.peek() == Some(&Tok::Open) {
            return Err(Message::with_fix(
                format!(
                    "a property of {column} is an expression: only a column, `column AS name`, and \
                 `CAST(column AS type) AS name` are supported; "
                ),
                "add a view that computes it and \
                 map the view",
            ));
        }
        Ok(PropertyDef {
            column,
            name,
            cast: None,
        })
    }

    fn type_name(&mut self) -> Parsed<ValueType> {
        let mut words: Vec<String> = Vec::new();
        while let Some(Tok::Word {
            text,
            quoted: false,
        }) = self.peek()
        {
            if text.eq_ignore_ascii_case("as") {
                break;
            }
            words.push(text.to_ascii_uppercase());
            self.at += 1;
        }
        // a length or precision, `VARCHAR(20)` or `DECIMAL(10, 2)`
        if self.peek() == Some(&Tok::Open) {
            while self.peek().is_some() && self.peek() != Some(&Tok::Close) {
                self.at += 1;
            }
            self.at += 1;
            while let Some(Tok::Word {
                text,
                quoted: false,
            }) = self.peek()
            {
                words.push(text.to_ascii_uppercase());
                self.at += 1;
            }
        }
        value_type(&words.join(" ")).ok_or_else(|| {
            Message::with_fix(
                format!("CAST to `{}` is not a property type: ", words.join(" ")),
                "use INTEGER, DOUBLE, VARCHAR, BOOLEAN, \
                 BLOB, JSON, DATE, TIMESTAMP (a datetime without an offset), or TIMESTAMP WITH \
                 TIME ZONE (a datetime in UTC)",
            )
        })
    }
}

const RESERVED: &[&str] = &[
    "key",
    "label",
    "properties",
    "source",
    "destination",
    "references",
    "as",
    "vertex",
    "edge",
    "tables",
    "no",
    "dynamic",
    "except",
    "are",
    "all",
    "columns",
    "node",
    "relationship",
];

fn value_type(words: &str) -> Option<ValueType> {
    Some(match words {
        "INTEGER" | "INT" | "BIGINT" | "SMALLINT" | "TINYINT" => ValueType::Integer,
        "DOUBLE" | "DOUBLE PRECISION" | "FLOAT" | "REAL" | "DECIMAL" | "NUMERIC" => {
            ValueType::Float
        }
        "VARCHAR" | "CHAR" | "CHARACTER" | "CHARACTER VARYING" | "TEXT" | "STRING" | "CLOB" => {
            ValueType::String
        }
        "BOOLEAN" | "BOOL" => ValueType::Boolean,
        "BLOB" | "BYTEA" | "BINARY" | "VARBINARY" => ValueType::Bytes,
        "JSON" => ValueType::Json,
        "DATE" => ValueType::Date,
        "TIMESTAMP" | "TIMESTAMP WITHOUT TIME ZONE" => ValueType::LocalDateTime,
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => ValueType::DateTime,
        "POINT" => ValueType::Point,
        _ => return None,
    })
}

pub(crate) fn type_name(t: ValueType) -> Option<&'static str> {
    Some(match t {
        ValueType::Integer => "INTEGER",
        ValueType::Float => "DOUBLE",
        ValueType::String => "VARCHAR",
        ValueType::Boolean => "BOOLEAN",
        ValueType::Bytes | ValueType::Vector => "BLOB",
        ValueType::Json => "JSON",
        ValueType::Date => "DATE",
        ValueType::DateTime => "TIMESTAMP WITH TIME ZONE",
        ValueType::LocalDateTime => "TIMESTAMP",
        ValueType::Point => "POINT",
        ValueType::Any => return None,
    })
}

/// Parse the elements of the tables that `CREATE NODE TABLE` and `CREATE REL TABLE` declared
/// (#511), kept as `VERTEX TABLES (...) EDGE TABLES (...)` without the statement around them (an
/// edge may end at a table that inference maps, so the vertex list may be missing).
pub fn parse_declared(text: &str) -> Result<GraphDef, Message> {
    let toks = tokens(text)?;
    let mut p = Parser { toks, at: 0 };
    let mut def = GraphDef {
        name: "declared".into(),
        vertex_tables: Vec::new(),
        edge_tables: Vec::new(),
    };
    if p.kw("vertex") {
        p.expect_kw("tables")?;
        def.vertex_tables = p.elements(false)?;
    }
    if p.kw("edge") {
        p.expect_kw("tables")?;
        def.edge_tables = p.elements(true)?;
    }
    p.end()?;
    Ok(def)
}

/// One element written as [`parse_declared`] reads it.
pub fn element_text(el: &Element) -> String {
    let mut out = ident(&el.table);
    if let Some(key) = &el.key {
        out.push_str(&format!(" KEY ({})", list(key)));
    }
    for (word, end) in [("SOURCE", &el.source), ("DESTINATION", &el.destination)] {
        if let Some(e) = end {
            out.push_str(&format!(" {word}"));
            if let Some(k) = &e.key {
                out.push_str(&format!(" KEY ({}) REFERENCES", list(k)));
            }
            out.push_str(&format!(" {}", ident(&e.element)));
            if let Some(r) = &e.referenced {
                out.push_str(&format!(" ({})", list(r)));
            }
        }
    }
    match el.labels.first().and_then(|l| l.properties.as_ref()) {
        Some(PropertyList::Columns(items)) if items.is_empty() => out.push_str(" NO PROPERTIES"),
        Some(PropertyList::Columns(items)) => {
            let items: Vec<String> = items
                .iter()
                .map(|p| match p.cast.and_then(type_name) {
                    Some(t) => format!("CAST({} AS {t}) AS {}", ident(&p.column), ident(&p.name)),
                    None if p.name == p.column => ident(&p.column),
                    None => format!("{} AS {}", ident(&p.column), ident(&p.name)),
                })
                .collect();
            out.push_str(&format!(" PROPERTIES ({})", items.join(", ")));
        }
        Some(PropertyList::None) => out.push_str(" NO PROPERTIES"),
        _ => {}
    }
    out
}

/// Parse one statement. The error names what is wrong and the fix.
pub fn parse(sql: &str) -> Result<Statement, Message> {
    let toks = tokens(sql)?;
    let mut p = Parser { toks, at: 0 };
    p.statement()
}

// ---- resolve ---------------------------------------------------------------------------------

fn eq(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

fn find_table<'a>(catalog: &'a Catalog, name: &str) -> Result<&'a Table, Message> {
    catalog
        .tables
        .iter()
        .find(|t| eq(&t.name, name))
        .ok_or_else(|| {
            let known: Vec<&str> = catalog
                .tables
                .iter()
                .filter(|t| !t.name.starts_with("humemdb_"))
                .map(|t| t.name.as_str())
                .collect();
            Message::with_fix(
                format!("the table {name} does not exist: "),
                format!(
                    "create it first, or fix the name (tables: {})",
                    known.join(", ")
                ),
            )
        })
}

fn find_column(t: &Table, name: &str) -> Result<String, Message> {
    t.columns
        .iter()
        .find(|c| eq(&c.name, name))
        .map(|c| c.name.clone())
        .ok_or_else(|| {
            format!(
                "the table {} has no column {name} (columns: {})",
                t.name,
                t.columns
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
            .into()
        })
}

fn columns_of(t: &Table, names: &[String]) -> Result<Vec<String>, Message> {
    names.iter().map(|n| find_column(t, n)).collect()
}

fn same_set(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().all(|x| b.iter().any(|y| eq(x, y)))
}

/// The columns of `el` that `DYNAMIC LABEL` and `DYNAMIC PROPERTIES` name, checked against `t`.
fn dynamic_columns(t: &Table, el: &Element) -> Result<DynamicColumns, Message> {
    let mut d = DynamicColumns::default();
    if let Some(c) = &el.dynamic_label {
        d.label = Some(find_column(t, c)?);
    }
    if let Some(c) = &el.dynamic_properties {
        d.properties = Some(find_column(t, c)?);
    }
    if d.label.is_some() && d.label == d.properties {
        return Err(Message::with_fix(
            format!(
                "{} uses the column {} for DYNAMIC LABEL and DYNAMIC PROPERTIES: the label is a text \
             column and the properties a JSON column, so ",
                el.name(),
                d.label.unwrap_or_default()
            ),
            "name two columns",
        ));
    }
    Ok(d)
}

/// The properties a label of `el` lists, over the table `t`.
fn properties(
    t: &Table,
    el: &Element,
    spec: Option<&PropertyList>,
) -> Result<Vec<Property>, Message> {
    let typed = |column: &str, name: String, cast: Option<ValueType>| -> Property {
        let declared = t
            .columns
            .iter()
            .find(|c| c.name == column)
            .map(|c| c.declared_type.as_str())
            .unwrap_or("");
        Property {
            name,
            column: column.to_owned(),
            value_type: cast.unwrap_or_else(|| ValueType::from_declared(declared)),
        }
    };
    // the dynamic columns are read as the label and the open properties, not as properties of
    // their own, unless a list names them
    let dynamic = dynamic_columns(t, el)?;
    Ok(match spec {
        None | Some(PropertyList::AllColumns { .. }) => {
            let except = match spec {
                Some(PropertyList::AllColumns { except }) => columns_of(t, except)?,
                _ => Vec::new(),
            };
            t.columns
                .iter()
                .filter(|c| !except.contains(&c.name))
                .filter(|c| dynamic.label.as_ref() != Some(&c.name))
                .filter(|c| dynamic.properties.as_ref() != Some(&c.name))
                .map(|c| typed(&c.name, c.name.clone(), None))
                .collect()
        }
        Some(PropertyList::None) => Vec::new(),
        Some(PropertyList::Columns(items)) => {
            let mut out: Vec<Property> = Vec::new();
            for item in items {
                let column = find_column(t, &item.column)?;
                if out.iter().any(|p| p.name == item.name) {
                    return Err(Message::with_fix(
                        format!("{} lists the property {} twice: ", el.name(), item.name),
                        "rename one with `AS name`",
                    ));
                }
                out.push(typed(&column, item.name.clone(), item.cast));
            }
            out
        }
    })
}

/// The labels of an element, with the properties they share. A node source carries one list of
/// properties for all its labels, so labels with different lists are refused.
fn labelled(t: &Table, el: &Element) -> Result<(Vec<String>, Vec<Property>), Message> {
    let default = [LabelDef {
        name: None,
        properties: None,
    }];
    let defs: &[LabelDef] = if el.labels.is_empty() {
        &default
    } else {
        &el.labels
    };
    let mut labels: Vec<String> = Vec::new();
    let mut props: Option<Vec<Property>> = None;
    for l in defs {
        let name = l.name.clone().unwrap_or_else(|| el.name().to_owned());
        let p = properties(t, el, l.properties.as_ref())?;
        match &props {
            None => props = Some(p),
            Some(first) => {
                let mut a = first.clone();
                let mut b = p;
                a.sort_by(|x, y| x.name.cmp(&y.name));
                b.sort_by(|x, y| x.name.cmp(&y.name));
                if a != b {
                    return Err(Message::with_fix(
                        format!(
                            "{} has labels with different PROPERTIES: a row has one set of \
                         properties whatever its labels, so ",
                            el.name()
                        ),
                        format!(
                            "give every LABEL of {} the same \
                         PROPERTIES (per-label properties are not supported yet)",
                            el.name()
                        ),
                    ));
                }
            }
        }
        if labels.contains(&name) {
            return Err(format!("{} names the label {name} twice", el.name()).into());
        }
        labels.push(name);
    }
    Ok((labels, props.unwrap_or_default()))
}

/// Explain a validation failure of the resolved mapping, with the fix.
pub fn explain(e: &MappingError) -> Message {
    match e {
        MappingError::UnknownTable(t) => Message::with_fix(
            format!("the table {t} is not a node table of the graph: "),
            "add it under VERTEX TABLES, or end the edge at another vertex table",
        ),
        MappingError::UnknownColumn { table, column } => {
            format!("the table {table} has no column {column}").into()
        }
        MappingError::DuplicateTable(t) => Message::with_fix(
            format!("the table {t} is a vertex table twice: "),
            "list it once, and give it several LABEL clauses for several labels",
        ),
        MappingError::NoLabel(t) => format!("the vertex table {t} has no label").into(),
        MappingError::EmptyKey(t) => Message::with_fix(
            format!("the vertex table {t} has no key: "),
            "add KEY (column, ...)",
        ),
        MappingError::ColumnCount(r) => Message::with_fix(
            format!("a reference of {r} has a different number of columns on its two sides: "),
            "list as many REFERENCES columns as KEY columns",
        ),
    }
}

/// Apply `def` to `mapping` (the inferred one, or one built in code): the tables the graph names
/// are mapped as it says, and every other table keeps its mapping. The result is checked against
/// the catalog.
pub fn resolve(def: &GraphDef, catalog: &Catalog, mapping: &Mapping) -> Result<Mapping, Message> {
    let mut m = mapping.clone();
    m.listed = def
        .vertex_tables
        .iter()
        .chain(&def.edge_tables)
        .filter(|el| {
            el.labels.iter().any(|l| {
                matches!(
                    l.properties,
                    Some(PropertyList::Columns(_) | PropertyList::None)
                )
            })
        })
        .filter_map(|el| find_table(catalog, &el.table).ok())
        .map(|t| t.name.clone())
        .collect();
    // the names that SOURCE and DESTINATION may use must be unique across both lists
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for el in def.vertex_tables.iter().chain(&def.edge_tables) {
        if !seen.insert(el.name().to_ascii_lowercase()) {
            return Err(Message::with_fix(
                format!("{} is the name of two entries: ", el.name()),
                format!("give one of them an alias (`{} AS other_name`)", el.table),
            ));
        }
    }
    // vertex tables
    let mut nodes: Vec<(NodeSource, String)> = Vec::new();
    let mut dynamics: BTreeMap<String, DynamicColumns> = BTreeMap::new();
    for el in &def.vertex_tables {
        let t = find_table(catalog, &el.table)?;
        let key = match &el.key {
            Some(k) => columns_of(t, k)?,
            None => key_of(t).ok_or_else(|| {
                Message::with_fix(
                    format!(
                        "the vertex table {} has no primary key or unique constraint: ",
                        t.name
                    ),
                    "add KEY (column, ...) to say which columns identify a row",
                )
            })?,
        };
        let (labels, properties) = labelled(t, el)?;
        let dynamic = dynamic_columns(t, el)?;
        if dynamic != DynamicColumns::default() {
            dynamics.insert(t.name.clone(), dynamic);
        }
        nodes.push((
            NodeSource {
                labels,
                table: t.name.clone(),
                key,
                properties,
            },
            el.name().to_owned(),
        ));
    }
    // edge tables
    let mut relationships = Vec::new();
    for el in &def.edge_tables {
        let t = find_table(catalog, &el.table)?;
        let (labels, properties) = labelled(t, el)?;
        let [rel_type] = labels.as_slice() else {
            return Err(Message::with_fix(
                format!(
                    "the edge table {} has {} labels: an edge has one type, so ",
                    el.name(),
                    labels.len()
                ),
                "give it one LABEL (several labels on an edge are not supported yet)",
            ));
        };
        let end = |r: &EndRef, which: &str| -> Result<End, Message> {
            // a vertex table of this graph, or one that inference already maps
            let node = nodes
                .iter()
                .find(|(_, name)| eq(name, &r.element))
                .map(|(n, _)| n)
                .or_else(|| {
                    mapping.nodes.iter().find(|n| {
                        eq(&n.table, &r.element)
                            && !def.edge_tables.iter().any(|e| eq(&e.table, &n.table))
                    })
                })
                .ok_or_else(|| {
                    Message::with_fix(
                        format!(
                            "{which} of the edge table {} names {}, which is not a vertex table: ",
                            el.name(),
                            r.element
                        ),
                        format!(
                            "add it under VERTEX TABLES, or fix the name (vertex tables: {})",
                            nodes
                                .iter()
                                .map(|(_, n)| n.as_str())
                                .chain(mapping.nodes.iter().map(|n| n.table.as_str()))
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                    )
                })?;
            let target = find_table(catalog, &node.table)?;
            let referenced = match &r.referenced {
                Some(c) => columns_of(target, c)?,
                None => node.key.clone(),
            };
            let columns = match &r.key {
                Some(k) => columns_of(t, k)?,
                None => {
                    // the one foreign key of the edge table to that vertex table
                    let fks: Vec<_> = t
                        .foreign_keys
                        .iter()
                        .filter(|f| {
                            eq(&f.table, &node.table) && same_set(&f.referenced, &referenced)
                        })
                        .collect();
                    match fks.as_slice() {
                        [one] => one.columns.clone(),
                        _ => {
                            return Err(Message::with_fix(
                                format!(
                                    "{which} of the edge table {} does not say which columns reference {}: ",
                                    el.name(),
                                    r.element
                                ),
                                format!(
                                    "write {which} KEY (column) REFERENCES {} ({})",
                                    r.element,
                                    referenced.join(", ")
                                ),
                            ));
                        }
                    }
                }
            };
            if columns.len() != referenced.len() {
                return Err(Message::with_fix(
                    format!(
                        "{which} of the edge table {} has {} KEY columns for {} REFERENCES columns: ",
                        el.name(),
                        columns.len(),
                        referenced.len()
                    ),
                    "list as many of each",
                ));
            }
            Ok(End {
                table: node.table.clone(),
                columns,
                referenced,
            })
        };
        let from = end(el.source.as_ref().expect("parsed"), "SOURCE")?;
        let to = end(el.destination.as_ref().expect("parsed"), "DESTINATION")?;
        // a vertex table that holds the edge's own foreign key: the edge is that column
        let own = nodes
            .iter()
            .find(|(n, _)| n.table == t.name)
            .map(|(n, _)| n);
        let origin = match own {
            Some(n)
                if from.table == t.name && from.columns == n.key && from.referenced == n.key =>
            {
                RelationshipOrigin::ForeignKey {
                    table: t.name.clone(),
                }
            }
            _ => {
                let key = match &el.key {
                    Some(k) => columns_of(t, k)?,
                    None => key_of(t).ok_or_else(|| {
                        Message::with_fix(
                            format!(
                                "the edge table {} has no primary key or unique constraint: ",
                                el.name()
                            ),
                            "add KEY (column, ...) to say which columns identify a row",
                        )
                    })?,
                };
                RelationshipOrigin::Table {
                    table: t.name.clone(),
                    key,
                }
            }
        };
        let enforced_fk = |end: &End| {
            t.foreign_keys.iter().any(|f| {
                f.enforced
                    && f.table == end.table
                    && f.columns == end.columns
                    && f.referenced == end.referenced
            })
        };
        let enforced = match origin {
            RelationshipOrigin::ForeignKey { .. } => enforced_fk(&to),
            RelationshipOrigin::Table { .. } => enforced_fk(&from) && enforced_fk(&to),
        };
        relationships.push(RelationshipSource {
            rel_type: rel_type.clone(),
            origin,
            from,
            to,
            properties,
            enforced,
        });
    }
    // the tables the graph names replace what inference made of them: a vertex table's node,
    // and a table named only as an edge table is no node; the relationships a named edge table
    // held; and what no longer has a node to end at
    let vertex: BTreeSet<&str> = nodes.iter().map(|(n, _)| n.table.as_str()).collect();
    let edge: BTreeSet<&str> = relationships
        .iter()
        .map(|r| match &r.origin {
            RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table } => {
                table.as_str()
            }
        })
        .collect();
    let named: BTreeSet<String> = vertex
        .iter()
        .chain(&edge)
        .map(|s| (*s).to_owned())
        .collect();
    m.nodes.retain(|n| !named.contains(&n.table));
    m.dynamic.retain(|table, _| !named.contains(table));
    m.dynamic.extend(dynamics);
    m.relationships.retain(|r| {
        let holder = match &r.origin {
            RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table } => {
                table
            }
        };
        !edge.contains(holder.as_str())
    });
    m.nodes.extend(nodes.into_iter().map(|(n, _)| n));
    m.relationships.extend(relationships);
    let nodes: BTreeSet<String> = m.nodes.iter().map(|n| n.table.clone()).collect();
    m.relationships.retain(|r| {
        let holder = match &r.origin {
            RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table } => {
                table
            }
        };
        // a relationship of a table that is no node (a junction table) holds no node itself
        (nodes.contains(holder) || matches!(r.origin, RelationshipOrigin::Table { .. }))
            && nodes.contains(&r.from.table)
            && nodes.contains(&r.to.table)
    });
    m.validate(catalog).map_err(|e| explain(&e))?;
    Ok(m)
}

// ---- render ----------------------------------------------------------------------------------

pub(crate) fn ident(name: &str) -> String {
    let plain = !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.chars().next().is_some_and(|c| c.is_ascii_digit())
        && !RESERVED.iter().any(|r| eq(r, name))
        && ![
            "create",
            "drop",
            "graph",
            "property",
            "or",
            "replace",
            "if",
            "exists",
            "not",
            "cast",
            "default",
            "references",
            "properties",
        ]
        .iter()
        .any(|r| eq(r, name));
    if plain {
        name.to_owned()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

fn list(names: &[String]) -> String {
    names
        .iter()
        .map(|n| ident(n))
        .collect::<Vec<_>>()
        .join(", ")
}

/// ` KEY (cols)`, left out when the table's own primary key (or first unique constraint) is the
/// key, as the form that DuckPGQ reads has no `KEY` clause at all.
fn key_clause(key: &[String], t: Option<&Table>) -> String {
    if t.and_then(key_of).as_deref() == Some(key) {
        String::new()
    } else {
        format!(" KEY ({})", list(key))
    }
}

/// `PROPERTIES (...) LABEL x`, in the order that DuckPGQ reads and HumemDB reads too; with no
/// properties clause (every column), `LABEL x`, which every product reads.
fn with_label(properties: &str, label: &str) -> String {
    if properties.is_empty() {
        format!("LABEL {label}")
    } else {
        format!("{properties} LABEL {label}")
    }
}

/// The clause that lists a table's properties, empty when they are all its columns under their
/// own names and the types their SQL types give (the default of every product).
fn properties_clause(props: &[Property], t: Option<&Table>) -> String {
    if props.is_empty() {
        return "NO PROPERTIES".into();
    }
    // all columns, under their own names and the types their SQL types give: the standard's
    // short form
    if let Some(t) = t {
        let same = props.len() == t.columns.len()
            && props.iter().zip(&t.columns).all(|(p, c)| {
                p.name == c.name
                    && p.column == c.name
                    && p.value_type == ValueType::from_declared(&c.declared_type)
            });
        if same {
            return String::new();
        }
    }
    let items: Vec<String> = props
        .iter()
        .map(|p| {
            let default = t
                .and_then(|t| t.columns.iter().find(|c| c.name == p.column))
                .map(|c| ValueType::from_declared(&c.declared_type))
                .unwrap_or(ValueType::Any);
            match type_name(p.value_type) {
                Some(ty) if p.value_type != default => {
                    format!("CAST({} AS {ty}) AS {}", ident(&p.column), ident(&p.name))
                }
                _ if p.name == p.column => ident(&p.column),
                _ => format!("{} AS {}", ident(&p.column), ident(&p.name)),
            }
        })
        .collect();
    format!("PROPERTIES ({})", items.join(", "))
}

/// The mapping as one `CREATE PROPERTY GRAPH name` that [`parse`] and [`resolve`] read back to
/// the same mapping: every node source under `VERTEX TABLES`, every relationship source under
/// `EDGE TABLES`.
pub fn render(name: &str, mapping: &Mapping, catalog: &Catalog) -> String {
    let table = |n: &str| catalog.tables.iter().find(|t| t.name == n);
    let mut out = format!("CREATE PROPERTY GRAPH {}", ident(name));
    let mut used: BTreeSet<String> = BTreeSet::new();
    let mut vertex = Vec::new();
    for n in &mapping.nodes {
        used.insert(n.table.to_ascii_lowercase());
    }
    for n in &mapping.nodes {
        let dynamic = mapping.dynamic.get(&n.table);
        // the dynamic columns are not properties in the short form, so the table as it is read
        // back leaves them out
        let own: Option<Table> = table(&n.table).map(|t| {
            let mut t = t.clone();
            if let Some(d) = dynamic {
                t.columns.retain(|c| {
                    d.label.as_ref() != Some(&c.name) && d.properties.as_ref() != Some(&c.name)
                });
            }
            t
        });
        let props = properties_clause(&n.properties, own.as_ref());
        let labels: Vec<String> = n
            .labels
            .iter()
            .map(|l| with_label(&props, &ident(l)))
            .collect();
        let mut tail = String::new();
        if let Some(c) = dynamic.and_then(|d| d.label.as_ref()) {
            tail.push_str(&format!(" DYNAMIC LABEL ({})", ident(c)));
        }
        if let Some(c) = dynamic.and_then(|d| d.properties.as_ref()) {
            tail.push_str(&format!(" DYNAMIC PROPERTIES ({})", ident(c)));
        }
        vertex.push(format!(
            "    {}{} {}{tail}",
            ident(&n.table),
            key_clause(&n.key, table(&n.table)),
            labels.join(" ")
        ));
    }
    out.push_str("\n  VERTEX TABLES (\n");
    out.push_str(&vertex.join(",\n"));
    out.push_str("\n  )");
    let mut edges = Vec::new();
    for r in &mapping.relationships {
        let (holder, key) = match &r.origin {
            RelationshipOrigin::Table { table, key } => (table, key.clone()),
            RelationshipOrigin::ForeignKey { table } => (
                table,
                mapping
                    .nodes
                    .iter()
                    .find(|n| &n.table == table)
                    .map(|n| n.key.clone())
                    .unwrap_or_default(),
            ),
        };
        let mut entry = ident(holder);
        if used.contains(&holder.to_ascii_lowercase()) {
            // the table is a vertex table too (a foreign key), or holds another edge: an alias
            let mut alias = format!("{holder}_{}", r.rel_type);
            let mut n = 2;
            while used.contains(&alias.to_ascii_lowercase()) {
                alias = format!("{holder}_{}_{n}", r.rel_type);
                n += 1;
            }
            used.insert(alias.to_ascii_lowercase());
            entry = format!("{} AS {}", ident(holder), ident(&alias));
        } else {
            used.insert(holder.to_ascii_lowercase());
        }
        let end = |e: &End, which: &str| {
            format!(
                "{which} KEY ({}) REFERENCES {} ({})",
                list(&e.columns),
                ident(&e.table),
                list(&e.referenced)
            )
        };
        let key = match &r.origin {
            RelationshipOrigin::ForeignKey { .. } => String::new(),
            RelationshipOrigin::Table { .. } => key_clause(&key, table(holder)),
        };
        edges.push(format!(
            "    {entry}{key} {} {} {}",
            end(&r.from, "SOURCE"),
            end(&r.to, "DESTINATION"),
            with_label(
                &properties_clause(&r.properties, table(holder)),
                &ident(&r.rel_type)
            ),
        ));
    }
    if !edges.is_empty() {
        out.push_str("\n  EDGE TABLES (\n");
        out.push_str(&edges.join(",\n"));
        out.push_str("\n  )");
    }
    out.push(';');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(sql: &str) -> GraphDef {
        match parse(sql).unwrap() {
            Statement::Create { graph, .. } => graph,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_standard_form_parses() {
        let g = parsed(
            "create property graph g vertex tables (person key (id) label Person properties are all columns except (secret)) \
             edge tables (knows as k key (a, b) source key (a) references person (id) destination key (b) references person \
             properties (since as year, cast(joined as date) as joined, x) label KNOWS)",
        );
        assert_eq!(g.vertex_tables[0].labels[0].name.as_deref(), Some("Person"));
        assert_eq!(
            g.vertex_tables[0].labels[0].properties,
            Some(PropertyList::AllColumns {
                except: vec!["secret".into()]
            })
        );
        let k = &g.edge_tables[0];
        assert_eq!(k.alias.as_deref(), Some("k"));
        // DuckPGQ's order: PROPERTIES before LABEL
        assert_eq!(k.labels.len(), 1);
        assert_eq!(k.labels[0].name.as_deref(), Some("KNOWS"));
        let Some(PropertyList::Columns(items)) = &k.labels[0].properties else {
            panic!()
        };
        assert_eq!(items[1].cast, Some(ValueType::Date));
        assert_eq!(items[0].name, "year");
    }

    #[test]
    fn drop_parses() {
        assert_eq!(
            parse("DROP PROPERTY GRAPH IF EXISTS g;").unwrap(),
            Statement::Drop {
                name: "g".into(),
                if_exists: true
            }
        );
        assert!(is_graph_statement(
            "  -- note\n create or replace property graph g ..."
        ));
        assert!(is_graph_statement("DROP PROPERTY GRAPH g"));
        assert!(!is_graph_statement("DROP TABLE g"));
        assert!(!is_graph_statement("CREATE TABLE property(graph int)"));
    }

    #[test]
    fn errors_name_the_fix() {
        let e = parse(
            "CREATE PROPERTY GRAPH g VERTEX TABLES (p) EDGE TABLES (e SOURCE p DESTINATION p DYNAMIC LABEL (kind))",
        )
        .unwrap_err();
        assert!(e.contains("DYNAMIC LABEL") && e.contains("edge"), "{e}");
        let e = parse("CREATE PROPERTY GRAPH g VERTEX TABLES (p) EDGE TABLES (e)").unwrap_err();
        assert!(e.contains("SOURCE"), "{e}");
        let e = parse("CREATE PROPERTY GRAPH g VERTEX TABLES (p PROPERTIES (a + b))").unwrap_err();
        assert!(e.contains("unexpected"), "{e}");
        let e = parse("CREATE PROPERTY GRAPH g VERTEX TABLES (p PROPERTIES (CAST(a AS date)))")
            .unwrap_err();
        assert!(e.contains("AS a"), "{e}");
        let e =
            parse("CREATE PROPERTY GRAPH g VERTEX TABLES (p PROPERTIES (CAST(a AS money) AS a))")
                .unwrap_err();
        assert!(e.contains("not a property type"), "{e}");
    }
}
