//! The element of a declared table (#511): what `CREATE NODE TABLE`, `CREATE REL TABLE`, and the
//! constraints say of a table in the graph, kept as text in the record of the schema commands.
//!
//! The crate does no I/O. [`parse`] reads the text that [`Element::text`] writes, and [`resolve`]
//! applies the elements to the mapping that inference proposed: a declared table is mapped as its
//! element says, and every other table keeps its inferred mapping.
//!
//! ```text
//! table KEY (col, ...) [TYPE name]
//!   [SOURCE KEY (col, ...) REFERENCES table (col, ...)
//!    DESTINATION KEY (col, ...) REFERENCES table (col, ...)]
//!   NO PROPERTIES | PROPERTIES ( item [, item]... )
//! item := col | CAST(col AS type) AS col
//! ```
//!
//! The text is in database files, so what is written does not change.

use crate::Message;
use crate::mapping::{
    Catalog, End, ListItem, Mapping, MappingError, NodeSource, Property, RelationshipOrigin,
    RelationshipSource, Table, ValueType,
};
use std::collections::BTreeSet;

/// A declared table: a node table, or a relationship table when it has its two ends.
#[derive(Debug, Clone, PartialEq)]
pub struct Element {
    pub table: String,
    pub key: Vec<String>,
    /// `TYPE`: the relationship type, where the table is one pair of a type that joins several
    /// (#1324). Otherwise the type is the table's name.
    pub rel_type: Option<String>,
    /// `SOURCE` and `DESTINATION`, of a relationship table only.
    pub source: Option<EndRef>,
    pub destination: Option<EndRef>,
    pub properties: Vec<PropertyDef>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EndRef {
    /// The columns of the relationship table.
    pub key: Vec<String>,
    /// The node table that the relationship ends at.
    pub table: String,
    /// The columns of the node table that `key` references.
    pub referenced: Vec<String>,
}

/// A column that is a property, under its own name.
#[derive(Debug, Clone, PartialEq)]
pub struct PropertyDef {
    pub column: String,
    /// The type of the property, where the SQL type of the column cannot say it (a date, a
    /// datetime) or the column has none.
    pub cast: Option<ValueType>,
}

impl Element {
    /// The element as [`parse`] reads it.
    pub fn text(&self) -> String {
        let mut out = format!("{} KEY ({})", ident(&self.table), list(&self.key));
        if let Some(t) = &self.rel_type {
            out.push_str(&format!(" TYPE {}", ident(t)));
        }
        for (word, end) in [("SOURCE", &self.source), ("DESTINATION", &self.destination)] {
            if let Some(e) = end {
                out.push_str(&format!(
                    " {word} KEY ({}) REFERENCES {} ({})",
                    list(&e.key),
                    ident(&e.table),
                    list(&e.referenced)
                ));
            }
        }
        if self.properties.is_empty() {
            out.push_str(" NO PROPERTIES");
            return out;
        }
        let items: Vec<String> = self
            .properties
            .iter()
            .map(|p| {
                let column = ident(&p.column);
                match p.cast.and_then(type_name) {
                    Some(t) => format!("CAST({column} AS {t}) AS {column}"),
                    None => column,
                }
            })
            .collect();
        out.push_str(&format!(" PROPERTIES ({})", items.join(", ")));
        out
    }
}

/// A name as the text writes it: as it is when it is a plain word that the text does not use,
/// else in double quotes.
pub(crate) fn ident(name: &str) -> String {
    const WORDS: &[&str] = &[
        "all",
        "are",
        "as",
        "cast",
        "columns",
        "create",
        "default",
        "destination",
        "drop",
        "dynamic",
        "edge",
        "except",
        "exists",
        "graph",
        "if",
        "key",
        "label",
        "no",
        "node",
        "not",
        "or",
        "properties",
        "property",
        "references",
        "relationship",
        "replace",
        "source",
        "tables",
        "vertex",
    ];
    let plain = !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.chars().next().is_some_and(|c| c.is_ascii_digit())
        && !WORDS.iter().any(|r| eq(r, name));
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

fn type_name(t: ValueType) -> Option<&'static str> {
    Some(match t {
        ValueType::Integer => "INTEGER",
        ValueType::Float => "DOUBLE",
        ValueType::String => "VARCHAR",
        ValueType::Boolean => "BOOLEAN",
        ValueType::Bytes | ValueType::Vector => "BLOB",
        ValueType::Json => "JSON",
        ValueType::List(ListItem::Integer) => "INTEGER LIST",
        ValueType::List(ListItem::Float) => "DOUBLE LIST",
        ValueType::List(ListItem::String) => "VARCHAR LIST",
        ValueType::List(ListItem::Boolean) => "BOOLEAN LIST",
        ValueType::Date => "DATE",
        ValueType::DateTime => "TIMESTAMP WITH TIME ZONE",
        ValueType::LocalDateTime => "TIMESTAMP",
        ValueType::Point => "POINT",
        ValueType::Any => return None,
    })
}

// ---- parse -----------------------------------------------------------------------------------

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
}

fn tokens(text: &str) -> Result<Vec<Tok>, Message> {
    let mut chars = text.chars().peekable();
    let mut out = Vec::new();
    while let Some(c) = chars.next() {
        match c {
            c if c.is_whitespace() => {}
            '(' => out.push(Tok::Open),
            ')' => out.push(Tok::Close),
            ',' => out.push(Tok::Comma),
            '"' => {
                let mut name = String::new();
                loop {
                    match chars.next() {
                        None => return Err("a quoted name is not closed".to_owned().into()),
                        Some('"') if chars.next_if_eq(&'"').is_some() => name.push('"'),
                        Some('"') => break,
                        Some(c) => name.push(c),
                    }
                }
                out.push(Tok::Word {
                    text: name,
                    quoted: true,
                });
            }
            c if c.is_alphanumeric() || c == '_' => {
                let mut word = String::from(c);
                while let Some(c) = chars.next_if(|c| c.is_alphanumeric() || *c == '_' || *c == '$')
                {
                    word.push(c);
                }
                out.push(Tok::Word {
                    text: word,
                    quoted: false,
                });
            }
            c => return Err(format!("unexpected `{c}`").into()),
        }
    }
    Ok(out)
}

struct Parser {
    toks: Vec<Tok>,
    at: usize,
}

type Parsed<T> = Result<T, Message>;

impl Parser {
    fn fail<T>(&self, want: &str) -> Parsed<T> {
        Err(format!("expected {want} at word {}", self.at + 1).into())
    }

    fn kw(&mut self, kw: &str) -> bool {
        let hit = matches!(self.toks.get(self.at), Some(Tok::Word { text, quoted: false }) if text.eq_ignore_ascii_case(kw));
        if hit {
            self.at += 1;
        }
        hit
    }

    fn expect_kw(&mut self, kw: &str) -> Parsed<()> {
        if self.kw(kw) {
            Ok(())
        } else {
            self.fail(&format!("`{kw}`"))
        }
    }

    fn take(&mut self, t: Tok) -> bool {
        let hit = self.toks.get(self.at) == Some(&t);
        if hit {
            self.at += 1;
        }
        hit
    }

    fn expect(&mut self, t: Tok, what: &str) -> Parsed<()> {
        if self.take(t) {
            Ok(())
        } else {
            self.fail(what)
        }
    }

    fn name(&mut self) -> Parsed<String> {
        match self.toks.get(self.at) {
            Some(Tok::Word { text, .. }) => {
                let text = text.clone();
                self.at += 1;
                Ok(text)
            }
            _ => self.fail("a name"),
        }
    }

    fn names(&mut self) -> Parsed<Vec<String>> {
        self.expect(Tok::Open, "`(`")?;
        let mut out = vec![self.name()?];
        while self.take(Tok::Comma) {
            out.push(self.name()?);
        }
        self.expect(Tok::Close, "`)` or `,`")?;
        Ok(out)
    }

    fn end_ref(&mut self) -> Parsed<EndRef> {
        self.expect_kw("KEY")?;
        let key = self.names()?;
        self.expect_kw("REFERENCES")?;
        let table = self.name()?;
        let referenced = self.names()?;
        Ok(EndRef {
            key,
            table,
            referenced,
        })
    }

    fn property(&mut self) -> Parsed<PropertyDef> {
        if !self.kw("CAST") {
            return Ok(PropertyDef {
                column: self.name()?,
                cast: None,
            });
        }
        self.expect(Tok::Open, "`(`")?;
        let column = self.name()?;
        self.expect_kw("AS")?;
        let cast = self.value_type()?;
        self.expect(Tok::Close, "`)`")?;
        self.expect_kw("AS")?;
        self.name()?;
        Ok(PropertyDef {
            column,
            cast: Some(cast),
        })
    }

    fn value_type(&mut self) -> Parsed<ValueType> {
        let mut words = Vec::new();
        while let Some(Tok::Word { text, .. }) = self.toks.get(self.at) {
            words.push(text.to_ascii_uppercase());
            self.at += 1;
        }
        let words = words.join(" ");
        [
            ValueType::Integer,
            ValueType::Float,
            ValueType::String,
            ValueType::Boolean,
            ValueType::Bytes,
            ValueType::Json,
            ValueType::List(ListItem::Integer),
            ValueType::List(ListItem::Float),
            ValueType::List(ListItem::String),
            ValueType::List(ListItem::Boolean),
            ValueType::Date,
            ValueType::DateTime,
            ValueType::LocalDateTime,
            ValueType::Point,
        ]
        .into_iter()
        .find(|t| type_name(*t) == Some(words.as_str()))
        .map_or_else(|| self.fail("a property type"), Ok)
    }
}

/// Read one element.
pub fn parse(text: &str) -> Result<Element, Message> {
    let mut p = Parser {
        toks: tokens(text)?,
        at: 0,
    };
    let table = p.name()?;
    p.expect_kw("KEY")?;
    let key = p.names()?;
    let rel_type = if p.kw("TYPE") { Some(p.name()?) } else { None };
    let (mut source, mut destination) = (None, None);
    if p.kw("SOURCE") {
        source = Some(p.end_ref()?);
        p.expect_kw("DESTINATION")?;
        destination = Some(p.end_ref()?);
    }
    let mut properties = Vec::new();
    if p.kw("NO") {
        p.expect_kw("PROPERTIES")?;
    } else {
        p.expect_kw("PROPERTIES")?;
        p.expect(Tok::Open, "`(`")?;
        properties.push(p.property()?);
        while p.take(Tok::Comma) {
            properties.push(p.property()?);
        }
        p.expect(Tok::Close, "`)` or `,`")?;
    }
    if p.at < p.toks.len() {
        return p.fail("the end of the element");
    }
    Ok(Element {
        table,
        key,
        rel_type,
        source,
        destination,
        properties,
    })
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

fn columns_of(t: &Table, names: &[String]) -> Result<Vec<String>, Message> {
    names
        .iter()
        .map(|name| {
            t.columns
                .iter()
                .find(|c| eq(&c.name, name))
                .map(|c| c.name.clone())
                .ok_or_else(|| {
                    let columns: Vec<&str> = t.columns.iter().map(|c| c.name.as_str()).collect();
                    format!(
                        "the table {} has no column {name} (columns: {})",
                        t.name,
                        columns.join(", ")
                    )
                    .into()
                })
        })
        .collect()
}

/// The properties of `el`, over its table `t`.
fn properties(t: &Table, el: &Element) -> Result<Vec<Property>, Message> {
    el.properties
        .iter()
        .map(|p| {
            let column = columns_of(t, std::slice::from_ref(&p.column))?.remove(0);
            let declared = t
                .columns
                .iter()
                .find(|c| c.name == column)
                .map_or("", |c| c.declared_type.as_str());
            Ok(Property {
                name: p.column.clone(),
                value_type: p.cast.unwrap_or_else(|| ValueType::from_declared(declared)),
                column,
            })
        })
        .collect()
}

/// Explain a validation failure of the resolved mapping.
fn explain(e: &MappingError) -> Message {
    match e {
        MappingError::UnknownTable(t) => format!("the table {t} is not a node table").into(),
        MappingError::UnknownColumn { table, column } => {
            format!("the table {table} has no column {column}").into()
        }
        MappingError::DuplicateTable(t) => format!("the table {t} is a node table twice").into(),
        MappingError::NoLabel(t) => format!("the node table {t} has no label").into(),
        MappingError::EmptyKey(t) => format!("the node table {t} has no key").into(),
        MappingError::ColumnCount(r) => {
            format!("a reference of {r} has a different number of columns on its two sides").into()
        }
    }
}

/// Apply the declared node tables and relationship tables to `mapping` (the inferred one, or one
/// built in code). The result is checked against the catalog.
pub fn resolve(
    node_tables: &[Element],
    relationship_tables: &[Element],
    catalog: &Catalog,
    mapping: &Mapping,
) -> Result<Mapping, Message> {
    let mut m = mapping.clone();
    let mut nodes: Vec<NodeSource> = Vec::new();
    for el in node_tables {
        let t = find_table(catalog, &el.table)?;
        nodes.push(NodeSource {
            labels: vec![el.table.clone()],
            table: t.name.clone(),
            key: columns_of(t, &el.key)?,
            properties: properties(t, el)?,
        });
    }
    let mut relationships = Vec::new();
    for el in relationship_tables {
        let t = find_table(catalog, &el.table)?;
        let end = |r: Option<&EndRef>, which: &str| -> Result<End, Message> {
            let r = r.ok_or_else(|| {
                Message::from(format!(
                    "the relationship table {} has no {which}",
                    el.table
                ))
            })?;
            // a declared node table, or one that inference already maps
            let node = nodes
                .iter()
                .find(|n| eq(&n.table, &r.table))
                .or_else(|| {
                    mapping.nodes.iter().find(|n| {
                        eq(&n.table, &r.table)
                            && !relationship_tables.iter().any(|e| eq(&e.table, &n.table))
                    })
                })
                .ok_or_else(|| {
                    Message::from(format!(
                        "the relationship table {} ends at {}, which is not a node table",
                        el.table, r.table
                    ))
                })?;
            let columns = columns_of(t, &r.key)?;
            let referenced = columns_of(find_table(catalog, &node.table)?, &r.referenced)?;
            if columns.len() != referenced.len() {
                return Err(explain(&MappingError::ColumnCount(el.table.clone())));
            }
            Ok(End {
                table: node.table.clone(),
                columns,
                referenced,
            })
        };
        let from = end(el.source.as_ref(), "SOURCE")?;
        let to = end(el.destination.as_ref(), "DESTINATION")?;
        let enforced = [&from, &to].into_iter().all(|end| {
            t.foreign_keys.iter().any(|f| {
                f.enforced
                    && f.table == end.table
                    && f.columns == end.columns
                    && f.referenced == end.referenced
            })
        });
        relationships.push(RelationshipSource {
            rel_type: el.rel_type.clone().unwrap_or_else(|| el.table.clone()),
            origin: RelationshipOrigin::Table {
                table: t.name.clone(),
                key: columns_of(t, &el.key)?,
            },
            from,
            to,
            properties: properties(t, el)?,
            enforced,
        });
    }
    // the declared tables replace what inference made of them: a node table's node, and a
    // relationship table is no node; the relationships a relationship table held; and what no
    // longer has a node to end at
    let edge: BTreeSet<String> = relationship_tables
        .iter()
        .map(|el| find_table(catalog, &el.table).map(|t| t.name.clone()))
        .collect::<Result<_, _>>()?;
    let named: BTreeSet<&String> = nodes.iter().map(|n| &n.table).chain(&edge).collect();
    m.nodes.retain(|n| !named.contains(&n.table));
    let holder = |r: &RelationshipSource| match &r.origin {
        RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table } => {
            table.clone()
        }
    };
    m.relationships.retain(|r| !edge.contains(&holder(r)));
    m.nodes.extend(nodes);
    m.relationships.extend(relationships);
    let nodes: BTreeSet<String> = m.nodes.iter().map(|n| n.table.clone()).collect();
    m.relationships.retain(|r| {
        // a relationship of a table that is no node (a junction table) holds no node itself
        (nodes.contains(&holder(r)) || matches!(r.origin, RelationshipOrigin::Table { .. }))
            && nodes.contains(&r.from.table)
            && nodes.contains(&r.to.table)
    });
    m.validate(catalog).map_err(|e| explain(&e))?;
    Ok(m)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_of_a_file_reads_and_writes_back() {
        for text in [
            "person KEY (id) PROPERTIES (id, name, CAST(born AS DATE) AS born)",
            "\"key\" KEY (\"a b\", \"cast\") NO PROPERTIES",
            "likes_a_b KEY (humemdb_id) TYPE likes SOURCE KEY (src) REFERENCES a (id) \
             DESTINATION KEY (dst) REFERENCES b (id) NO PROPERTIES",
            "knows KEY (humemdb_id) SOURCE KEY (src) REFERENCES person (id) \
             DESTINATION KEY (dst_a, dst_b) REFERENCES \"q\"\"t\" (a, b) \
             PROPERTIES (humemdb_id, CAST(at AS TIMESTAMP WITH TIME ZONE) AS at, \
             CAST(l AS TIMESTAMP) AS l, CAST(n AS DOUBLE) AS n)",
        ] {
            assert_eq!(parse(text).unwrap().text(), text);
        }
    }
}
