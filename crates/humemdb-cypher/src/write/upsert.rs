//! The direct path of a `MERGE` of a node on its key, of a `MATCH` by key with `SET`, and of a
//! `MATCH` by key with `DELETE` (a node that nothing refers to) (#575):
//! `UNWIND $rows AS r MERGE (n:L {key: r.key}) SET n.a = r.a`, `MERGE (n:L {key: $k}) ON CREATE
//! SET ... ON MATCH SET ...`, and `MATCH (n:L {key: $k}) SET n.a = $v`, each also without the
//! `UNWIND`, are compiled to an [`Upsert`] plan. A runner that can take the plan checks every
//! value against what its column stores unchanged, finds the row of each key through one
//! prepared query, and inserts or updates through one prepared statement each, instead of holding
//! the rows in a temporary table and running a dozen statements for each of them.
//!
//! Like [`super::direct::Direct`], the plan never decides that something is allowed that the
//! program refuses: on any doubt (a value of another type, a null, a key that repeats in the
//! list, a row that the key finds only under the column's collation, a trigger, an error of
//! SQLite) the runner rolls back to the savepoint of the statement and runs the steps, which give
//! the rows or the error.

use super::direct::{
    Affinity, Batch, Column, MOST_REFERRING, Source, Want, batches, key_columns, leftovers, plain,
};
use super::merging::Made;
use super::{Mapping, Part, Typer, ValueType, dangling_tables, quote};
use crate::mapping::{NodeSource, Property, RelationshipOrigin};
use crate::resolve::{BinaryOp, Change, Clause, Expr, SetOp, VarKind};

/// One insert of a row that the key did not find.
#[derive(Debug, Clone, PartialEq)]
pub struct Creation {
    /// `INSERT OR ABORT ... VALUES (?1, ...)`.
    pub insert: String,
    /// The same with `RETURNING typeof(c1), ...`, for a row whose values a column might change.
    pub checked: String,
    /// The value (an index into [`Upsert::columns`]) of each placeholder, in order.
    pub values: Vec<usize>,
}

/// One update of the row that the key found, or of the row that was just made.
#[derive(Debug, Clone, PartialEq)]
pub struct Update {
    /// `UPDATE OR ABORT ... SET c = ?1, ... WHERE key = ?n, ...`: the values, then the key.
    pub sql: String,
    /// The same with `RETURNING typeof(c1), ...`.
    pub checked: String,
    /// The value of each placeholder before the key's.
    pub values: Vec<usize>,
}

/// The plan: see the module.
#[derive(Debug, Clone, PartialEq)]
pub struct Upsert {
    /// The parameter whose list the rows are, for an `UNWIND`.
    pub unwind: Option<String>,
    /// Every value of a row: the values of the insert, then those of the updates.
    pub columns: Vec<Column>,
    /// The values of the key, by which a row is found and updated (indexes into `columns`).
    pub key: Vec<usize>,
    /// The rows of the key, `?1`, `?2`, ...: its columns as the table holds them.
    pub find: String,
    /// What a `MERGE` makes where the key finds no row; `None` for a `MATCH`, which makes none.
    pub create: Option<Creation>,
    /// After a row was made: the items of the `SET` after the `MERGE`, one update each, in order
    /// (the steps run one update for each item, so a constraint over two columns sees the
    /// same states).
    pub on_created: Vec<Update>,
    /// Where the key found a row: the items of `ON MATCH SET`, then those of `SET`, one update each.
    pub on_found: Vec<Update>,
    /// A query that returns a row when a temporary table has the name of a mapped table, or a
    /// temporary trigger is on the table.
    pub shadow: String,
    /// A query that returns a row when the table holds a row whose key is null, which a write
    /// cannot address (the steps refuse); `None` where the column cannot hold one.
    pub null_key: Option<String>,
    /// For each table that refers to the new node, a query by the node's key (`?1`, ...).
    pub referring: Vec<String>,
    /// The check for a batch of new nodes (see [`super::direct::Batch`]).
    pub batch: Option<Vec<Batch>>,
    /// The values of the node's key, for `referring` (indexes into `columns`).
    pub node_key: Vec<usize>,
    /// The notices of a row that is made.
    pub notices: Vec<String>,
    /// For `MATCH (n:L {key: $k}) [DETACH] DELETE n`: `DELETE FROM ... WHERE key = ?1, ...`,
    /// which runs for a row that the key found, none of `referring` naming it.
    pub delete: Option<String>,
}

/// The values of one statement, in the order of [`Upsert::columns`].
pub(super) struct Values<'x, 'a> {
    pub typer: &'x Typer<'a>,
    pub mapping: &'x Mapping,
    /// The table of the next value that [`Values::add`] takes.
    pub table: &'x str,
    pub unwind: &'x Option<String>,
    pub columns: Vec<Column>,
    pub lists: bool,
}

impl<'a> Values<'_, 'a> {
    /// Add the value of one property, and say where it is.
    pub(super) fn add(&mut self, property: &Property, value: &'a Expr, key: bool) -> Option<usize> {
        let want = match property.value_type {
            ValueType::Integer => Want::Integer,
            ValueType::Float => Want::Float,
            ValueType::String => Want::Text,
            ValueType::Bytes => Want::Blob,
            // a key that is compared as any type could find a row that Cypher tells apart
            ValueType::Any if !key => Want::Any,
            _ => return None,
        };
        let source = match value {
            Expr::Int(i) => Source::Int(*i),
            Expr::Float(f) if f.is_finite() => Source::Float(*f),
            Expr::Str(s) => Source::Str(s.clone()),
            Expr::Param(name, _) => Source::Param(name.clone()),
            other => {
                let entry = self.typer.entry(other)?;
                match (entry.list, self.unwind) {
                    (true, Some(list)) if entry.parameter == list => {
                        self.lists = true;
                        Source::Field(entry.key.to_owned())
                    }
                    (false, _) => Source::Entry(entry.parameter.to_owned(), entry.key.to_owned()),
                    _ => return None,
                }
            }
        };
        let declared = self
            .mapping
            .tables
            .get(self.table)?
            .columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(&property.column))
            .map(|c| c.declared.as_str())?;
        self.columns.push(Column {
            affinity: Affinity::of(declared),
            want,
            source,
        });
        Some(self.columns.len() - 1)
    }
}

/// The properties that `SET` items write, each with its value, of the node `var`: `None` where
/// an item is not `n.property = value` on that node, or writes a property twice.
fn assignments<'a>(
    source: &'a NodeSource,
    var: usize,
    ops: &'a [SetOp],
) -> Option<Vec<(&'a Property, &'a Expr)>> {
    let mut out: Vec<(&Property, &Expr)> = Vec::new();
    for op in ops {
        let Change::Property { name, value } = &op.change else {
            return None;
        };
        if op.target != var {
            return None;
        }
        let property = source.properties.iter().find(|p| p.name == *name)?;
        if out
            .iter()
            .any(|(p, _)| p.column.eq_ignore_ascii_case(&property.column))
        {
            return None;
        }
        out.push((property, value));
    }
    Some(out)
}

fn typeofs(columns: &[String]) -> String {
    columns
        .iter()
        .map(|c| format!("typeof({c})"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The updates of the properties `set` (each an index into the plan's values, with its column) of
/// the row of `table` that `address` names, one for each property.
fn updates_of(table: &str, set: &[(usize, &str)], address: &[String]) -> Vec<Update> {
    set.iter()
        .map(|(value, column)| {
            let name = quote(column);
            let at: Vec<String> = address
                .iter()
                .enumerate()
                .map(|(i, c)| format!("{} = ?{}", quote(c), i + 2))
                .collect();
            let sql = format!(
                "UPDATE OR ABORT main.{} SET {name} = ?1 WHERE {}",
                quote(table),
                at.join(" AND ")
            );
            Update {
                checked: format!("{sql} RETURNING {}", typeofs(&[name])),
                sql,
                values: vec![*value],
            }
        })
        .collect()
}

fn find_of(table: &str, address: &[String]) -> String {
    let at: Vec<String> = address
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{} = ?{}", quote(c), i + 1))
        .collect();
    let columns: Vec<String> = address.iter().map(|c| quote(c)).collect();
    format!(
        "SELECT {} FROM main.{} WHERE {} LIMIT 2",
        columns.join(", "),
        quote(table),
        at.join(" AND ")
    )
}

pub(super) fn plan<'a>(
    typer: &Typer<'a>,
    clauses: &'a [Clause],
    mapping: &Mapping,
    parts: &[Part<'a>],
    names: &str,
    returning: bool,
) -> Option<Upsert> {
    if returning || !typer.b.open_labels.is_empty() {
        return None;
    }
    let (unwind, rest) = match clauses {
        [
            Clause::Unwind {
                list: Expr::Param(name, _),
                ..
            },
            rest @ ..,
        ] => (Some(name.clone()), rest),
        rest => (None, rest),
    };
    match (rest, parts) {
        ([Clause::Merge { .. }], [Part::Merge(_)]) => {
            merge(typer, rest, mapping, parts, names, unwind)
        }
        ([Clause::Merge { .. }, Clause::Set(_)], [Part::Merge(_), Part::Set(_)]) => {
            merge(typer, rest, mapping, parts, names, unwind)
        }
        ([Clause::Match { .. }, Clause::Set(_)], [Part::Set(_)]) => {
            matched(typer, rest, mapping, names, unwind)
        }
        ([Clause::Match { .. }, Clause::Delete { .. }], []) => {
            removed(typer, rest, mapping, names, unwind)
        }
        _ => None,
    }
}

/// What a plan checks before it runs, in a query of the temporary schema and one of the table.
pub(super) fn guards(
    mapping: &Mapping,
    source: &NodeSource,
    names: &str,
    pk: &str,
) -> (String, Option<String>) {
    let shadow = format!(
        "SELECT 1 FROM temp.sqlite_schema WHERE (type IN ('table', 'view') \
         AND name NOT IN ('humemdb_held', 'humemdb_gone', 'humemdb_carried') AND name COLLATE NOCASE IN ({names})) \
         OR (type = 'trigger' AND tbl_name COLLATE NOCASE = {}) LIMIT 1",
        super::text(&source.table)
    );
    let facts = mapping.tables.get(&source.table);
    let cannot_be_null = facts.is_some_and(|f| {
        f.rowid
            .as_deref()
            .is_some_and(|r| r.eq_ignore_ascii_case(pk))
            || f.columns
                .iter()
                .any(|c| c.name.eq_ignore_ascii_case(pk) && c.not_null)
    });
    let null_key = (!cannot_be_null).then(|| {
        format!(
            "SELECT 1 FROM main.{} WHERE {} IS NULL LIMIT 1",
            quote(&source.table),
            quote(pk)
        )
    });
    (shadow, null_key)
}

/// Whether the table of `source` is an ordinary one that the plan may write: no trigger the
/// mapping knows, no dynamic columns, not where the open graph keeps names nobody declared.
pub(super) fn ordinary(mapping: &Mapping, index: usize) -> bool {
    let source = &mapping.nodes[index];
    !mapping.may_have_trigger(std::iter::once(source.table.as_str()))
        && mapping.dynamic_of(index).is_none()
        && !mapping.is_open_table(&source.table)
}

fn merge<'a>(
    typer: &Typer<'a>,
    rest: &'a [Clause],
    mapping: &Mapping,
    parts: &[Part<'a>],
    names: &str,
    unwind: Option<String>,
) -> Option<Upsert> {
    let Clause::Merge {
        node,
        pattern,
        on_match,
        ..
    } = &rest[0]
    else {
        return None;
    };
    let Some(Part::Merge(merging)) = parts.first() else {
        return None;
    };
    let Made::Insert(insert) = &merging.step.made else {
        return None;
    };
    plain(insert, node)?;
    if node.pattern_open > 0 || !node.open.is_empty() || *pattern == 0 {
        return None;
    }
    let source = &mapping.nodes[node.source];
    if !ordinary(mapping, node.source) || source.key.len() != 1 {
        return None;
    }
    leftovers(mapping, source, insert)?;
    let set: &[SetOp] = match rest.get(1) {
        Some(Clause::Set(ops)) => ops,
        _ => &[],
    };
    let list = unwind.clone();
    let mut values = Values {
        typer,
        mapping,
        table: &source.table,
        unwind: &list,
        columns: Vec::new(),
        lists: false,
    };
    // the insert: the pattern's values, then those of ON CREATE SET
    let mut inserted: Vec<String> = Vec::new();
    let mut insert_values = Vec::new();
    if node.properties.len() != insert.columns.len() || node.properties.len() < *pattern {
        return None;
    }
    for (i, ((property, value), written)) in node.properties.iter().zip(&insert.columns).enumerate()
    {
        let property = &source.properties[*property];
        if !written.column.eq_ignore_ascii_case(&property.column) {
            return None;
        }
        insert_values.push(values.add(property, value, i < *pattern)?);
        inserted.push(written.column.clone());
    }
    let address: Vec<String> = inserted[..*pattern].to_vec();
    let key: Vec<usize> = insert_values[..*pattern].to_vec();
    // the node's own key is among the written columns, so that it is not generated
    let node_key: Vec<usize> = insert
        .key
        .iter()
        .map(|(k, _)| inserted.iter().position(|c| c.eq_ignore_ascii_case(k)))
        .collect::<Option<Vec<_>>>()?
        .into_iter()
        .map(|i| insert_values[i])
        .collect();
    // SET after the MERGE, and ON MATCH SET, write non-key columns that the insert does not write
    let after = assignments(source, node.var, set)?;
    let matching = assignments(source, node.var, on_match)?;
    let taken: Vec<&str> = inserted
        .iter()
        .map(String::as_str)
        .chain(insert.key.iter().map(|(k, _)| k.as_str()))
        .collect();
    let clash = |a: &(&Property, &Expr)| taken.iter().any(|c| c.eq_ignore_ascii_case(&a.0.column));
    // a column that a foreign key references: the steps refuse the SET, and no `ON UPDATE`
    // action may run from here
    let referenced = |a: &(&Property, &Expr)| mapping.may_be_referenced(&source.table, &a.0.column);
    if after.iter().any(referenced) || matching.iter().any(referenced) {
        return None;
    }
    // the steps run the whole MERGE before the SET, a row at a time here: a constraint over
    // rows (a unique column) may see the rows in another order, so a list takes the steps
    if unwind.is_some()
        && after.iter().any(|a| {
            mapping.tables.get(&source.table).is_none_or(|f| {
                f.unique
                    .iter()
                    .any(|u| u.iter().any(|c| c.eq_ignore_ascii_case(&a.0.column)))
            })
        })
    {
        return None;
    }
    if after.iter().any(clash)
        || matching.iter().any(clash)
        || after.iter().any(|a| {
            matching
                .iter()
                .any(|m| m.0.column.eq_ignore_ascii_case(&a.0.column))
        })
    {
        return None;
    }
    let mut after_set = Vec::new();
    for (p, v) in &after {
        after_set.push((values.add(p, v, false)?, p.column.as_str()));
    }
    let mut found_set = Vec::new();
    for (p, v) in &matching {
        found_set.push((values.add(p, v, false)?, p.column.as_str()));
    }
    for (p, v) in &after {
        found_set.push((values.add(p, v, false)?, p.column.as_str()));
    }
    if unwind.is_some() && !values.lists {
        return None;
    }
    let marks: Vec<String> = (1..=inserted.len()).map(|i| format!("?{i}")).collect();
    let names_of: Vec<String> = inserted.iter().map(|c| quote(c)).collect();
    let insert_sql = format!(
        "INSERT OR ABORT INTO main.{} ({}) VALUES ({})",
        quote(&insert.table),
        names_of.join(", "),
        marks.join(", ")
    );
    let referring = dangling_tables(mapping, source, &key_columns(&insert.key));
    if referring.len() > MOST_REFERRING {
        return None;
    }
    let (shadow, null_key) = guards(mapping, source, names, &source.key[0]);
    Some(Upsert {
        unwind,
        columns: values.columns,
        find: find_of(&source.table, &address),
        key,
        create: Some(Creation {
            checked: format!("{insert_sql} RETURNING {}", typeofs(&names_of)),
            insert: insert_sql,
            values: insert_values,
        }),
        on_created: updates_of(&source.table, &after_set, &address),
        on_found: updates_of(&source.table, &found_set, &address),
        shadow,
        null_key,
        referring,
        batch: batches(mapping, source, &key_columns(&insert.key)),
        node_key,
        notices: merging.step.notices.clone(),
        delete: None,
    })
}

/// The node that `MATCH (n:L {key: $k})` finds by its one key column.
struct Located<'m, 'a> {
    var: usize,
    source: &'m NodeSource,
    pk: &'m String,
    found: &'m Property,
    value: &'a Expr,
}

fn located<'m, 'a>(
    typer: &Typer<'a>,
    clause: &'a Clause,
    mapping: &'m Mapping,
) -> Option<Located<'m, 'a>> {
    let Clause::Match {
        optional: false,
        paths,
        filter: Some(Expr::Binary(BinaryOp::Eq, prop, value)),
    } = clause
    else {
        return None;
    };
    let [path] = paths.as_slice() else {
        return None;
    };
    let (Expr::Prop(var, name), true, None) = (&**prop, path.steps.is_empty(), &path.var) else {
        return None;
    };
    if *var != path.start {
        return None;
    }
    let VarKind::Node { labels } = &typer.b.vars[*var].kind else {
        return None;
    };
    let [index] = labels.as_slice() else {
        return None;
    };
    let source = &mapping.nodes[*index];
    let [pk] = source.key.as_slice() else {
        return None;
    };
    if !ordinary(mapping, *index) {
        return None;
    }
    let found = source.properties.iter().find(|p| p.name == *name)?;
    if !found.column.eq_ignore_ascii_case(pk) {
        return None;
    }
    Some(Located {
        var: *var,
        source,
        pk,
        found,
        value,
    })
}

fn matched<'a>(
    typer: &Typer<'a>,
    rest: &'a [Clause],
    mapping: &Mapping,
    names: &str,
    unwind: Option<String>,
) -> Option<Upsert> {
    let [first, Clause::Set(ops)] = rest else {
        return None;
    };
    let Located {
        var,
        source,
        pk,
        found,
        value,
    } = located(typer, first, mapping)?;
    // no unique-constraint rule here: the steps SET one held row at a time in list order, as this does
    let set = assignments(source, var, ops)?;
    if set.iter().any(|(p, _)| p.column.eq_ignore_ascii_case(pk)) {
        return None;
    }
    let list = unwind.clone();
    let mut values = Values {
        typer,
        mapping,
        table: &source.table,
        unwind: &list,
        columns: Vec::new(),
        lists: false,
    };
    if set
        .iter()
        .any(|(p, _)| mapping.may_be_referenced(&source.table, &p.column))
    {
        return None;
    }
    let key = values.add(found, value, true)?;
    let mut found_set = Vec::new();
    for (p, v) in &set {
        found_set.push((values.add(p, v, false)?, p.column.as_str()));
    }
    if unwind.is_some() && !values.lists {
        return None;
    }
    let address = [pk.clone()];
    let (shadow, null_key) = guards(mapping, source, names, pk);
    Some(Upsert {
        unwind,
        columns: values.columns,
        find: find_of(&source.table, &address),
        key: vec![key],
        create: None,
        on_created: Vec::new(),
        on_found: updates_of(&source.table, &found_set, &address),
        shadow,
        null_key,
        referring: Vec::new(),
        batch: None,
        node_key: Vec::new(),
        notices: Vec::new(),
        delete: None,
    })
}

/// `MATCH (n:L {key: $k}) DELETE n` (or `DETACH DELETE`), alone or under `UNWIND $rows AS r`: the
/// row is found by its key, and removed by it where no row of another table names it. A node
/// that has relationships (so that `DELETE` is refused, or `DETACH DELETE` removes them), a table
/// that holds a relationship of its own row, an `ON DELETE` action, and the open graph are the
/// steps' to run, so the plan never removes what the steps would not.
fn removed<'a>(
    typer: &Typer<'a>,
    rest: &'a [Clause],
    mapping: &Mapping,
    names: &str,
    unwind: Option<String>,
) -> Option<Upsert> {
    let [first, Clause::Delete { targets, .. }] = rest else {
        return None;
    };
    let Located {
        var,
        source,
        pk,
        found,
        value,
    } = located(typer, first, mapping)?;
    if !matches!(targets.as_slice(), [t] if t.var == var)
        || mapping.may_act_on_delete(&source.table)
    {
        return None;
    }
    // a relationship that the row holds itself (a foreign key from it) or that lives in the open
    // graph's edge table is found by the steps
    let table = |o: &RelationshipOrigin| {
        let (RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table }) =
            o;
        table.clone()
    };
    if mapping.relationships.iter().any(|r| {
        let touches = [&r.from, &r.to]
            .iter()
            .any(|e| e.table.eq_ignore_ascii_case(&source.table));
        let own = matches!(r.origin, RelationshipOrigin::ForeignKey { .. })
            && table(&r.origin).eq_ignore_ascii_case(&source.table)
            && [&r.from, &r.to].iter().any(|e| super::own_end(e, source));
        touches && (own || table(&r.origin) == crate::open_graph::EDGE_TABLE)
    }) {
        return None;
    }
    let list = unwind.clone();
    let mut values = Values {
        typer,
        mapping,
        table: &source.table,
        unwind: &list,
        columns: Vec::new(),
        lists: false,
    };
    let key = values.add(found, value, true)?;
    if unwind.is_some() && !values.lists {
        return None;
    }
    let referring = dangling_tables(mapping, source, std::slice::from_ref(pk));
    if referring.len() > MOST_REFERRING {
        return None;
    }
    let address = [pk.clone()];
    let (shadow, null_key) = guards(mapping, source, names, pk);
    Some(Upsert {
        unwind,
        columns: values.columns,
        find: find_of(&source.table, &address),
        key: vec![key],
        create: None,
        on_created: Vec::new(),
        on_found: Vec::new(),
        shadow,
        null_key,
        referring,
        batch: None,
        node_key: Vec::new(),
        notices: Vec::new(),
        delete: Some(format!(
            "DELETE FROM main.{} WHERE {} = ?1",
            quote(&source.table),
            quote(pk)
        )),
    })
}
