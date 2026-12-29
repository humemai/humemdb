//! The direct path of a `CREATE` of nodes of one table (#575): a statement whose only write is
//! `CREATE (:L {p: $x, q: 1})`, or the same under `UNWIND $rows AS r` with values `r.k`, is also
//! compiled to a [`Direct`] plan. A runner that can take the plan checks every value against
//! what the column stores unchanged, and inserts the rows with one prepared statement, instead of
//! holding the rows in a temporary table, checking them there, and reading them back. The plan
//! never decides that something is allowed that the program refuses: on any doubt the runner
//! rolls back to the savepoint of the statement and runs the steps, which give every error.

use super::{
    Compiled, Insert, Mapping, Part, Typer, ValueType, dangling_tables, quote,
    relationship_columns, text,
};
use crate::resolve::{Clause, Expr, NewNode};

/// The most tables that refer to the node's table for which the plan looks each of them up, one
/// prepared statement each. The connection keeps 128 prepared statements (`STATEMENTS` in the
/// `humemdb` crate): more lookups than that would be prepared again on every call, and the steps
/// do better (#575).
pub(super) const MOST_REFERRING: usize = 112;

/// What a column stores unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Want {
    Integer,
    Float,
    Text,
    Blob,
    /// No declared type: any of the four.
    Any,
}

/// Where a value of a new row comes from.
#[derive(Debug, Clone, PartialEq)]
pub enum Source {
    Int(i64),
    Float(f64),
    Str(String),
    /// A parameter of the statement.
    Param(String),
    /// A key of the row of the `UNWIND` list.
    Field(String),
    /// A key of a parameter that is a map.
    Entry(String, String),
}

/// SQLite's affinity of a column (its datatype page, section 3.1), from the declared type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Affinity {
    /// `BLOB`, or no declared type: no value is changed.
    None,
    Integer,
    Real,
    Text,
    Numeric,
}

impl Affinity {
    pub(super) fn of(declared: &str) -> Affinity {
        let d = declared.to_ascii_uppercase();
        if d.contains("INT") {
            Affinity::Integer
        } else if d.contains("CHAR") || d.contains("CLOB") || d.contains("TEXT") {
            Affinity::Text
        } else if d.contains("BLOB") || d.is_empty() {
            Affinity::None
        } else if d.contains("REAL") || d.contains("FLOA") || d.contains("DOUB") {
            Affinity::Real
        } else {
            Affinity::Numeric
        }
    }

    /// Whether a value of the storage class `class` (0 integer, 1 real, 2 text, 3 blob) is kept
    /// as it is by a column of this affinity, whatever the value is.
    pub fn keeps(self, class: u8) -> bool {
        matches!(
            (self, class),
            (Affinity::None, _)
                | (_, 3)
                | (Affinity::Integer | Affinity::Numeric, 0)
                | (Affinity::Real, 1)
                | (Affinity::Text, 2)
        )
    }
}

/// One written column.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub affinity: Affinity,
    pub want: Want,
    pub source: Source,
}

/// The plan: see the module.
#[derive(Debug, Clone, PartialEq)]
pub struct Direct {
    /// The parameter whose list the rows are, for an `UNWIND`.
    pub unwind: Option<String>,
    pub columns: Vec<Column>,
    /// `INSERT OR ABORT ... VALUES (?1, ...)`, one value for each column.
    pub insert: String,
    /// The same with `RETURNING typeof(c1), ...`, for a row whose values a column might change.
    pub checked: String,
    /// A query that returns a row when a temporary table has the name of a mapped table, or a
    /// temporary trigger is on the table: the program tells those, so the plan does not run.
    pub shadow: String,
    /// For each table that refers to the new node, a query by the key (the key columns, in
    /// order, as `?1`, `?2`, ...) that returns a row when a row of it already names the key.
    pub referring: Vec<String>,
    /// The same check for a batch of new nodes, one statement for each referring table over the
    /// whole list of keys; `None` where the shape is not one that it covers.
    pub batch: Option<Vec<Batch>>,
    /// The position among `columns` of each key column.
    pub key: Vec<usize>,
}

pub(super) fn plan<'a>(
    typer: &Typer<'a>,
    clauses: &[Clause],
    mapping: &Mapping,
    parts: &[Part<'a>],
    names: &str,
    returning: bool,
) -> Option<Direct> {
    let [
        Part::Create {
            nodes,
            links,
            relationships,
        },
    ] = parts
    else {
        return None;
    };
    let ([(node, compiled)], true, true, false) = (
        nodes.as_slice(),
        links.is_empty(),
        relationships.is_empty(),
        returning,
    ) else {
        return None;
    };
    let Compiled { insert, .. } = compiled;
    let unwind = match clauses {
        [Clause::Create { .. }] => None,
        [
            Clause::Unwind {
                list: Expr::Param(name, _),
                ..
            },
            Clause::Create { .. },
        ] => Some(name.clone()),
        _ => return None,
    };
    let mut lists = false;
    let new = new_node(typer, mapping, node, insert, &unwind, &mut lists)?;
    if unwind.is_some() && !lists {
        return None;
    }
    let shadow = format!(
        "SELECT 1 FROM temp.sqlite_schema WHERE (type IN ('table', 'view') \
         AND name NOT IN ('humemdb_held', 'humemdb_gone', 'humemdb_carried') AND name COLLATE NOCASE IN ({names})) \
         OR (type = 'trigger' AND tbl_name COLLATE NOCASE = {}) LIMIT 1",
        text(&insert.table)
    );
    Some(Direct {
        unwind,
        columns: new.columns,
        insert: new.insert,
        checked: new.checked,
        shadow,
        referring: new.referring,
        batch: new.batch,
        key: new.key,
    })
}

/// The insert of one new node of a table with nothing else to do, and what is asked about its
/// key afterwards: the fields of [`Direct`] that are the node's.
#[derive(Debug, Clone, PartialEq)]
pub struct NewRow {
    pub columns: Vec<Column>,
    pub insert: String,
    pub checked: String,
    pub referring: Vec<String>,
    pub batch: Option<Vec<Batch>>,
    pub key: Vec<usize>,
}

/// The [`NewRow`] of `node`; `lists` is set where a value is a key of the row of `unwind`.
pub(super) fn new_node<'a>(
    typer: &Typer<'a>,
    mapping: &Mapping,
    node: &NewNode,
    insert: &Insert,
    unwind: &Option<String>,
    lists: &mut bool,
) -> Option<NewRow> {
    plain(insert, node)?;
    let source = &mapping.nodes[node.source];
    if mapping.may_have_trigger(std::iter::once(source.table.as_str())) {
        return None;
    }
    leftovers(mapping, source, insert)?;
    let mut columns = Vec::new();
    for ((property, value), written) in node.properties.iter().zip(&insert.columns) {
        let want = match source.properties[*property].value_type {
            ValueType::Integer => Want::Integer,
            ValueType::Float => Want::Float,
            ValueType::String => Want::Text,
            ValueType::Bytes => Want::Blob,
            ValueType::Any => Want::Any,
            _ => return None,
        };
        if !written
            .column
            .eq_ignore_ascii_case(&source.properties[*property].column)
        {
            return None;
        }
        let from = match value {
            Expr::Int(i) => Source::Int(*i),
            Expr::Float(f) if f.is_finite() => Source::Float(*f),
            Expr::Str(s) => Source::Str(s.clone()),
            Expr::Param(name, _) => Source::Param(name.clone()),
            other => {
                let entry = typer.entry(other)?;
                match (entry.list, unwind) {
                    (true, Some(list)) if entry.parameter == list => {
                        *lists = true;
                        Source::Field(entry.key.to_owned())
                    }
                    (false, _) => Source::Entry(entry.parameter.to_owned(), entry.key.to_owned()),
                    _ => return None,
                }
            }
        };
        let declared = mapping
            .tables
            .get(&source.table)
            .and_then(|f| {
                f.columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&written.column))
            })
            .map(|c| c.declared.as_str())?;
        columns.push(Column {
            affinity: Affinity::of(declared),
            want,
            source: from,
        });
    }
    // every column of the key has a value, so that the key is not generated
    let key: Vec<usize> = insert
        .key
        .iter()
        .map(|(k, _)| {
            insert
                .columns
                .iter()
                .position(|c| c.column.eq_ignore_ascii_case(k))
        })
        .collect::<Option<_>>()?;
    let names_of: Vec<String> = insert.columns.iter().map(|c| quote(&c.column)).collect();
    let marks: Vec<String> = (1..=columns.len()).map(|i| format!("?{i}")).collect();
    let typeofs: Vec<String> = names_of.iter().map(|c| format!("typeof({c})")).collect();
    let insert_sql = format!(
        "INSERT OR ABORT INTO main.{} ({}) VALUES ({})",
        quote(&insert.table),
        names_of.join(", "),
        marks.join(", ")
    );
    let checked = format!("{insert_sql} RETURNING {}", typeofs.join(", "));
    let referring = dangling_tables(mapping, source, &key_columns(&insert.key));
    if referring.len() > MOST_REFERRING {
        return None;
    }
    Some(NewRow {
        columns,
        insert: insert_sql,
        checked,
        referring,
        batch: batches(mapping, source, &key_columns(&insert.key)),
        key,
    })
}

/// A column that the statement leaves out must get what the steps' read-back expects: a literal
/// default (a default that reads the connection, as `last_insert_rowid()` does, sees another
/// state without the held table), no generated value, and no relationship from a default.
pub(super) fn leftovers(
    mapping: &Mapping,
    source: &crate::mapping::NodeSource,
    insert: &Insert,
) -> Option<()> {
    let facts = mapping.tables.get(&source.table)?;
    let related = relationship_columns(mapping, source);
    for c in &facts.columns {
        if insert
            .columns
            .iter()
            .any(|w| w.column.eq_ignore_ascii_case(&c.name))
        {
            continue;
        }
        let in_relationship = related.iter().any(|(r, _)| r.eq_ignore_ascii_case(&c.name));
        let ok = !c.generated
            && match &c.default {
                None => true,
                Some(d) => !in_relationship && literal(d),
            };
        if !ok {
            return None;
        }
    }
    Some(())
}

/// The check that no row of a referring table names any of a batch of new nodes (#575): the same
/// rows as [`dangling_tables`] finds for one key, found for a JSON list of the new keys in one
/// statement, over the index of the node table's key.
#[derive(Debug, Clone, PartialEq)]
pub struct Batch {
    /// `?1` is the JSON list of the keys; returns a row when a row of the table names one of them.
    pub sql: String,
    /// A query that returns a row when the referring table has any row.
    pub any: String,
    /// The referring table and the column that names the node: the check runs only where the
    /// column leads an index (or is the rowid) or the table is empty.
    pub holder: String,
    pub column: String,
    /// The comparison strips the column's affinity, so no plain index can answer it.
    pub empty_only: bool,
}

/// The batch check of every table that refers to `node`, for a key of one column and
/// references of one column; `None` for any other shape.
pub(super) fn batches(
    m: &Mapping,
    node: &crate::mapping::NodeSource,
    key: &[String],
) -> Option<Vec<Batch>> {
    use crate::mapping::RelationshipOrigin;
    let [key] = key else { return None };
    let mut out: Vec<Batch> = Vec::new();
    for (j, r) in m.relationships.iter().enumerate() {
        let (holder, foreign_key) = match &r.origin {
            RelationshipOrigin::Table { table, .. } => (table, false),
            RelationshipOrigin::ForeignKey { table } => (table, true),
        };
        for e in [&r.from, &r.to] {
            if !e.table.eq_ignore_ascii_case(&node.table)
                || (foreign_key
                    && holder.eq_ignore_ascii_case(&node.table)
                    && super::own_end(e, node))
            {
                continue;
            }
            let ([referenced], [column]) = (e.referenced.as_slice(), e.columns.as_slice()) else {
                return None;
            };
            let Some(on) = super::names_node(m, j, e, |c| format!("n.{}", quote(c)), "r") else {
                continue;
            };
            let sql = format!(
                "SELECT 1 FROM main.{} AS n JOIN main.{} AS r ON {on} \
                 WHERE n.{} IN (SELECT value FROM json_each(?1)) LIMIT 1",
                quote(&node.table),
                quote(holder),
                quote(key)
            );
            if out.iter().any(|b| b.sql == sql) {
                continue;
            }
            let empty_only = m.bare_reference((holder, column), (&e.table, referenced));
            // A self-reference cannot stay empty after this batch inserts its own rows.
            if empty_only && holder.eq_ignore_ascii_case(&node.table) {
                return None;
            }
            out.push(Batch {
                sql,
                any: format!("SELECT 1 FROM main.{} LIMIT 1", quote(holder)),
                holder: holder.clone(),
                column: column.clone(),
                empty_only,
            });
        }
    }
    Some(out)
}

pub(super) fn key_columns(key: &[(String, String)]) -> Vec<String> {
    key.iter().map(|(c, _)| c.clone()).collect()
}

/// Whether the insert is of a node of one table with nothing else to do: no relationship filled,
/// no label or JSON column, nothing before it.
pub(super) fn plain(insert: &Insert, _node: &NewNode) -> Option<()> {
    (insert.ends.is_none()
        && insert.fills.is_empty()
        && insert.relationships == 0
        && insert.kind.is_none()
        && insert.open.is_none()
        && insert.before.is_empty()
        && !insert.columns.is_empty())
    .then_some(())
}

/// Whether a column default, as the schema writes it, is a number or a string that no connection
/// state or clock changes.
pub(super) fn literal(default: &str) -> bool {
    let d = default.trim();
    let number = {
        let n = d.strip_prefix(['-', '+']).unwrap_or(d);
        !n.is_empty()
            && n.chars().all(|c| c.is_ascii_digit() || c == '.')
            && n.chars().filter(|c| *c == '.').count() <= 1
            && n.chars().any(|c| c.is_ascii_digit())
    };
    let string = d.len() >= 2
        && d.starts_with('\'')
        && d.ends_with('\'')
        && !d[1..d.len() - 1].replace("''", "").contains('\'');
    number || string
}
