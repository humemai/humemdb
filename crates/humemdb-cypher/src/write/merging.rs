//! `MERGE` of a node (#48).
//!
//! The pattern names the values of exactly one primary key or unique constraint of the node's
//! table. For each held row, in order, the one row of the table that has those values is bound,
//! and `ON MATCH SET` changes it; else a row is inserted with the values of the pattern and of
//! `ON CREATE SET`. So a later held row sees what an earlier one created or changed. A value is
//! compared exactly, as Cypher compares it: where the constraint takes two values as one that
//! Cypher tells apart (a collation, another stored type), no row is inserted, and the statement
//! is refused. The statement holds the write lock from before it reads, so no other writer
//! adds the node between the search and the insert.

use std::collections::BTreeSet;

use super::{
    Compiled, Created, HELD_SQL, Host, Insert, Item, RowCheck, Stopped, Update, Writer, check_step,
    dangling, default_notice, exact, has, held_key, held_rows, insert_row, quote, refusal,
    same_key, text, update_row,
};
use crate::mapping::ValueType;
use crate::plan::Bind;
use crate::resolve::{MERGE_NODE, NewNode, Notice, VarId, VarKind, mentions};
use crate::temporal::{self, Form};
use crate::{Error, REFUSAL_PREFIX, Step};

/// The Neo4j code of a `MERGE` whose pattern holds a null.
const NULL: &str = "Neo.ClientError.Statement.SemanticError";

/// One `MERGE` of a node: for each held row, in order, the node is bound or created.
#[derive(Debug, Clone, PartialEq)]
pub struct Merge {
    /// The keys of the rows of the table that have the pattern's values on the held row `?1`.
    pub find: String,
    /// Keeps on the held row `?1` the key `?2` of the row that was found, and that it was.
    pub matched: String,
    /// What must hold of the held row `?1` before its node is inserted.
    pub before: Vec<RowCheck>,
    pub insert: Insert,
    /// What must hold of the held row `?1` once its node is inserted.
    pub after: Vec<RowCheck>,
    /// Keeps on the held row `?1` that its node was inserted.
    pub created: String,
    /// The notices of an inserted node.
    pub notices: Vec<String>,
    /// The items of `ON MATCH SET`.
    pub on_match: Vec<Update>,
}

/// Run one `MERGE`: for each held row, in order, find the node; update it with the items of
/// `ON MATCH SET`, or insert it and check what the table holds. `binds` gives the values of an
/// item's parameters.
pub fn merge<H: Host>(
    host: &mut H,
    merge: &Merge,
    mut binds: impl FnMut(&[Bind]) -> Vec<H::Value>,
) -> Result<Created, Stopped<H::Error>> {
    let count = held_rows(host)?;
    let mut done = Created::default();
    let insert = &merge.insert;
    for row in 1..=count {
        let row = [H::integer(row)];
        let found = host.rows(&merge.find, &row).map_err(Stopped::Failed)?;
        let refused = |why: String| Stopped::Refused {
            feature: MERGE_NODE,
            fix: format!(
                "{}:{}: MERGE {}: {why}",
                insert.line, insert.column, insert.node
            ),
        };
        match found.as_slice() {
            [] => {
                check(host, &merge.before, &row)?;
                insert_row(host, insert, &row, &mut done)?;
                check(host, &merge.after, &row)?;
                host.rows(&merge.created, &row).map_err(Stopped::Failed)?;
                for notice in &merge.notices {
                    if !done.notices.contains(notice) {
                        done.notices.push(notice.clone());
                    }
                }
            }
            [one] => {
                let Some(key) = one.first().filter(|k| !H::is_null(k)) else {
                    return Err(refused(format!(
                        "the matched row of the table {} has no key, so it cannot be addressed: give every row a key",
                        insert.table
                    )));
                };
                let mut values = row.to_vec();
                values.push(key.clone());
                host.rows(&merge.matched, &values)
                    .map_err(Stopped::Failed)?;
                for item in &merge.on_match {
                    update_row(host, item, &row, &mut binds, &mut done.counters)?;
                }
            }
            _ => {
                return Err(refused(format!(
                    "more than one row of the table {} has these values, so no constraint keeps them unique: create the constraint again",
                    insert.table
                )));
            }
        }
    }
    Ok(done)
}

fn check<H: Host>(
    host: &mut H,
    checks: &[RowCheck],
    row: &[H::Value],
) -> Result<(), Stopped<H::Error>> {
    for check in checks {
        if !host
            .rows(&check.sql, row)
            .map_err(Stopped::Failed)?
            .is_empty()
        {
            return Err(Stopped::Check {
                code: check.code.clone(),
                message: check.message.clone(),
            });
        }
    }
    Ok(())
}

/// One `MERGE` clause, compiled.
pub(super) struct Merging<'a> {
    pub var: VarId,
    /// The step, but for the items of `ON MATCH SET`, which the statement completes.
    pub step: Merge,
    pub items: Vec<Item<'a>>,
    /// The checks of its values and of the order of its rows, before it runs.
    pub checks: Vec<Step>,
    /// The held column that is set where the row inserted its node.
    pub inserted: String,
    /// The held column that is set where the row found its node.
    pub found: String,
}

/// `w.column = h.held` as Cypher compares the two values: the same value, byte for byte, of the
/// same type, an integer and a float being one type. The first comparison lets the column's
/// index find the row.
fn equals(column: &str, held: &str) -> String {
    let (c, h) = (quote(column), quote(held));
    format!(
        "w.{c} = h.{h} AND w.{c} = h.{h} COLLATE BINARY AND (typeof(w.{c}) = typeof(h.{h}) \
         OR (typeof(w.{c}) IN ('integer', 'real') AND typeof(h.{h}) IN ('integer', 'real')))"
    )
}

impl<'a> Writer<'a> {
    /// One `MERGE` of a node, the clause `s` of the statement. `pattern` of the node's
    /// properties are the pattern's.
    pub(super) fn merge(
        &mut self,
        node: &'a NewNode,
        pattern: usize,
        on_match: &'a [crate::resolve::SetOp],
        s: usize,
        created: &BTreeSet<VarId>,
    ) -> Result<Merging<'a>, Error> {
        let m = self.m;
        let source = &m.nodes[node.source];
        let table = &source.table;
        let var = node.var;
        // the notices of defaults belong to a node that is inserted, not to one that is found
        let notes = self.notices.len();
        let (compiled, _) = self.node(MERGE_NODE, node, &[], Vec::new(), created)?;
        let notices: Vec<String> = self
            .notices
            .split_off(notes)
            .into_iter()
            .filter_map(|n| match n {
                Notice::ColumnDefault {
                    table,
                    column,
                    default,
                } => Some(default_notice(&table, &column, &default)),
                _ => None,
            })
            .collect();
        let Compiled {
            insert,
            values,
            same,
            ..
        } = compiled;
        self.feature = MERGE_NODE;
        let facts = self.facts(table, &source.key, node.span)?;
        if source.key.len() != 1 {
            return Err(self.refuse(
                node.span,
                format!("MERGE binds a node by a key of one column, which {table} does not have: write the row in SQL"),
            ));
        }
        let keyed = &insert.columns[..pattern.min(insert.columns.len())];
        let properties: Vec<&str> = node
            .properties
            .iter()
            .take(pattern)
            .map(|(i, _)| source.properties[*i].name.as_str())
            .collect();
        let columns: Vec<String> = keyed.iter().map(|w| w.column.clone()).collect();
        let covers = |unique: &[String]| {
            unique.len() == columns.len() && unique.iter().all(|c| has(&columns, c))
        };
        // the constraints of exactly the pattern's columns, each with its collations
        let constraints: Vec<(&Vec<String>, &Vec<String>)> = facts
            .unique
            .iter()
            .zip(&facts.collations)
            .filter(|(unique, _)| covers(unique))
            .collect();
        if columns.is_empty() || constraints.is_empty() {
            let name = |column: &str| {
                source
                    .properties
                    .iter()
                    .find(|p| p.column.eq_ignore_ascii_case(column))
                    .map_or_else(|| column.to_owned(), |p| p.name.clone())
            };
            let narrower = facts
                .unique
                .iter()
                .find(|u| !u.is_empty() && u.iter().all(|c| has(&columns, c)));
            let fix = if let Some(narrower) = narrower {
                let key: Vec<String> = narrower.iter().map(|c| name(c)).collect();
                format!(
                    "the pattern has more properties than the unique key ({}): MERGE on the key alone, and SET the others in ON CREATE SET or after the MERGE",
                    key.join(", ")
                )
            } else if columns.is_empty() {
                format!(
                    "MERGE needs the properties of a primary key or a unique constraint of {table} in its pattern, as in MERGE (n:{} {{{}: $value}})",
                    source.labels.join(":"),
                    name(&source.key[0])
                )
            } else {
                let on: Vec<String> = properties.iter().map(|p| format!("n.{p}")).collect();
                let on = match on.as_slice() {
                    [one] => one.clone(),
                    more => format!("({})", more.join(", ")),
                };
                let label = source.labels.first().map_or("", String::as_str);
                format!(
                    "no primary key or unique constraint of {table} is exactly ({}), so MERGE could not keep the node single: run CREATE CONSTRAINT {label}_{} IF NOT EXISTS FOR (n:{label}) REQUIRE {on} IS UNIQUE",
                    properties.join(", "),
                    properties.join("_")
                )
            };
            return Err(self.refuse(node.span, fix));
        }
        let mut checks = Vec::new();
        // Neo4j raises on a null of the pattern
        for (w, name) in keyed.iter().zip(&properties) {
            checks.push(check_step(format!(
                "SELECT '{NULL}', {} FROM {HELD_SQL} AS h WHERE h.{} IS NULL LIMIT 1",
                text(&format!(
                    "Cannot merge the node because of a null property value for '{name}'"
                )),
                quote(&w.held)
            )));
        }
        for ((i, _), w) in node.properties.iter().zip(keyed) {
            let p = &source.properties[*i];
            let form = match p.value_type {
                ValueType::Date => Form::Date,
                ValueType::DateTime => Form::DateTime,
                ValueType::LocalDateTime => Form::LocalDateTime,
                ValueType::Json | ValueType::Point => {
                    return Err(self.refuse(
                        node.span,
                        format!("MERGE does not find a node by {}, whose equal values can be stored as different text: MERGE on a key of a simple type", p.name),
                    ));
                }
                _ => continue,
            };
            // a value that is not in the stored form would not be found
            checks.extend(
                temporal::checks(table, &w.column, form)
                    .into_iter()
                    .map(check_step),
            );
        }
        checks.extend(values);
        // `ON MATCH SET`, whose checks hold on every row: which rows match is known only as
        // they run
        let mut items = Vec::new();
        let found = format!("mm{var}");
        let inserted = format!("mc{var}");
        for (i, op) in on_match.iter().enumerate() {
            let mut item = self.item(op, s, i, true)?;
            item.update.when = Some(found.clone());
            checks.append(&mut item.values);
            items.push(item);
        }
        self.feature = MERGE_NODE;
        // what a value reads must not be what this MERGE changes, on a row before
        if !items.is_empty() {
            let own = |v: usize| {
                v != var
                    && matches!(&self.typer.b.vars[v].kind, VarKind::Node { labels }
                        if labels.iter().any(|&l| m.nodes[l].table.eq_ignore_ascii_case(table)))
            };
            let values = node.properties.iter().any(|(_, value)| {
                (0..self.typer.b.vars.len()).any(|v| own(v) && mentions(value, v))
            });
            let matches = items.iter().flat_map(|i| &i.reads).any(|(_, reads)| {
                reads
                    .entities
                    .iter()
                    .any(|(v, read, ..)| *v != var && read.eq_ignore_ascii_case(table))
            });
            if values || matches {
                return Err(self.refuse(
                    node.span,
                    format!("a MERGE with ON MATCH SET reads another node of {table}, which an earlier row may have changed, and Cypher fixes no order of the rows: bind the value with WITH before the writes"),
                ));
            }
        }
        // rows that merge one node: which of them inserts it, and which changes it last, is
        // not fixed, so their values must be the same
        let on_match_reads: Vec<String> = items
            .iter()
            .flat_map(|item| {
                let kept = item.keeps.iter().map(|(_, held)| exact(held));
                let read = item.reads.iter().flat_map(|(_, reads)| {
                    reads
                        .entities
                        .iter()
                        .filter(|(v, ..)| *v != var)
                        .map(|(_, _, key, _)| exact(key))
                        .chain(reads.values.iter().map(|(_, held)| exact(held)))
                });
                kept.chain(read).collect::<Vec<_>>()
            })
            .collect();
        let joined = |inputs: Vec<String>| {
            if inputs.is_empty() {
                "''".to_owned()
            } else {
                inputs.join(" || ',' || ")
            }
        };
        let groups: Vec<String> = (0..keyed.len()).map(|i| format!("g{i}")).collect();
        let selected: Vec<String> = keyed
            .iter()
            .zip(&groups)
            .map(|(w, g)| format!("h.{} AS {g}", quote(&w.held)))
            .collect();
        let find_where = keyed
            .iter()
            .map(|w| equals(&w.column, &w.held))
            .collect::<Vec<_>>()
            .join(" AND ");
        let on_create = joined(
            insert
                .columns
                .iter()
                .map(|w| exact(&w.held))
                .collect::<Vec<_>>(),
        );
        checks.push(check_step(refusal(
            MERGE_NODE,
            &format!("two rows of the statement merge one node of {table} with different values for ON CREATE SET or ON MATCH SET, and Cypher fixes no order of the rows: keep one row for each key, as with WITH and an aggregation"),
            &format!(
                "FROM (SELECT {}, {} AS m, {on_create} AS c, EXISTS (SELECT 1 FROM main.{} AS w WHERE {find_where}) AS f FROM {HELD_SQL} AS h) \
                 GROUP BY {} HAVING count(*) > 1 AND (count(DISTINCT m) > 1 OR (max(f) = 0 AND count(DISTINCT c) > 1))",
                selected.join(", "),
                joined(on_match_reads),
                quote(table),
                groups.join(", ")
            ),
        )));
        // a change of the pattern's own columns changes which rows the later ones find
        if items
            .iter()
            .flat_map(|i| &i.update.columns)
            .any(|c| has(&columns, &c.column))
        {
            checks.push(check_step(refusal(
                MERGE_NODE,
                "ON MATCH SET changes a property of the pattern, so what a later row finds would depend on the order of the rows: send a statement for each row",
                &format!("FROM {HELD_SQL} WHERE (SELECT count(*) FROM {HELD_SQL}) > 1"),
            )));
        }
        let key = &source.key[0];
        let find = format!(
            "SELECT w.{} FROM {HELD_SQL} AS h JOIN main.{} AS w ON {find_where} WHERE h.rowid = ?1",
            quote(key),
            quote(table)
        );
        let matched = format!(
            "UPDATE {HELD_SQL} SET {} = ?2, {} = 1 WHERE rowid = ?1",
            quote(&held_key(var, 0)),
            quote(&found)
        );
        let made = format!(
            "UPDATE {HELD_SQL} SET {} = 1 WHERE rowid = ?1",
            quote(&inserted)
        );
        let at = format!("{}:{}: MERGE {}", insert.line, insert.column, insert.node);
        let refuses = format!("{REFUSAL_PREFIX}{MERGE_NODE}");
        let mut before = Vec::new();
        // a row that the constraint takes for the same, and Cypher does not
        for (unique, collations) in &constraints {
            let near: Vec<String> = unique
                .iter()
                .zip(collations.iter())
                .filter_map(|(c, collation)| {
                    let w = keyed.iter().find(|w| w.column.eq_ignore_ascii_case(c))?;
                    Some(format!(
                        "w.{} = h.{} COLLATE {}",
                        quote(&w.column),
                        quote(&w.held),
                        quote(collation)
                    ))
                })
                .collect();
            before.push(RowCheck {
                sql: format!(
                    "SELECT 1 FROM {HELD_SQL} AS h JOIN main.{} AS w ON {} WHERE h.rowid = ?1",
                    quote(table),
                    near.join(" AND ")
                ),
                code: refuses.clone(),
                message: format!("{at}: the table {table} holds a row whose ({}) the unique constraint takes for this value, under the collation {} or as another type, but Cypher does not: Neo4j would create a second node, which the table cannot hold. Write the value as the row stores it, or declare the column COLLATE BINARY", unique.join(", "), collations.join(", ")),
            });
        }
        // a column that takes no null, where Neo4j creates the node without the property
        for c in &facts.columns {
            let rowid = facts.rowid.as_deref() == Some(c.name.as_str());
            if !c.not_null || c.generated || rowid || c.default.is_some() {
                continue;
            }
            let written = insert
                .columns
                .iter()
                .find(|w| w.column.eq_ignore_ascii_case(&c.name));
            let null = match written {
                Some(w) => format!(" AND h.{} IS NULL", quote(&w.held)),
                None => String::new(),
            };
            before.push(RowCheck {
                sql: format!("SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1{null}"),
                code: refuses.clone(),
                message: format!("{at}: the column {} of {table} is NOT NULL, and the new node has no value for it, where Neo4j would create the node without the property: give it a value in ON CREATE SET", c.name),
            });
        }
        // the new row holds what was written and no relationship, and no row names it already
        let mut after = vec![RowCheck {
            sql: format!(
                "SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND (SELECT count(*) FROM main.{} AS w WHERE {}) <> 1",
                quote(table),
                same.join(" AND ")
            ),
            code: refuses.clone(),
            message: format!(
                "{at}: the row that the statement inserted into {table} does not hold what was written: a trigger, a column's type, or another part of the schema changed or removed it; check the table's triggers and declared types"
            ),
        }];
        for (fix, rest) in dangling(m, source, &insert.key, &[], Some("h.rowid = ?1")) {
            after.push(RowCheck {
                sql: format!("SELECT 1 {rest}"),
                code: refuses.clone(),
                message: format!("{at}: {fix}"),
            });
        }
        Ok(Merging {
            var,
            step: Merge {
                find,
                matched,
                before,
                insert,
                after,
                created: made,
                notices,
                on_match: Vec::new(),
            },
            items,
            checks,
            inserted,
            found,
        })
    }
}
