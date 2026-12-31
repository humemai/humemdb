//! `MERGE` of a node, and of a relationship between two nodes that are bound (#48).
//!
//! The pattern of a node names the values of exactly one primary key or unique constraint of its
//! table. For each held row, in order, the one row that has those values is bound, and `ON MATCH
//! SET` changes it; else a row is inserted with the values of the pattern and of `ON CREATE
//! SET`. So a later held row sees what an earlier one created or changed. A relationship is
//! found between the two nodes of the row, with the values of its pattern, and made as `CREATE`
//! makes it where it is not there. A value is compared exactly, as Cypher compares it: where a
//! constraint takes two values as one that Cypher tells apart (a collation, another stored
//! type), no row is inserted, and the statement is refused. The statement holds the write lock
//! from before it reads, so no other writer adds the entity between the search and the insert.

use std::collections::BTreeSet;

use super::linking::{EndKey, Fill, Link, Linked};
use super::removal::joined;
use super::{
    Compiled, Created, Expr, HELD_SQL, Host, Insert, Item, RowCheck, Stopped, Update, Writer,
    Written, check_step, dangling, default_notice, exact, fill_row, has, held_key, held_rows,
    insert_row, quote, refusal, same_key, text, update_row,
};
use crate::mapping::{RelationshipOrigin, ValueType};
use crate::plan::Bind;
use crate::resolve::{
    ByCall, Guard, MERGE_NODE, MERGE_REL, NewNode, NewRel, Notice, Only, SetOp, VarId, VarKind,
    mentions,
};
use crate::syntax::Span;
use crate::temporal::{self, Form};
use crate::{Error, REFUSAL_PREFIX, Step};

/// The Neo4j code of a `MERGE` whose pattern holds a null.
const NULL: &str = "Neo.ClientError.Statement.SemanticError";

/// The item number of the map of `onCreateProps`, after any item of `ON MATCH SET`.
const CREATE_MAP: usize = usize::MAX;

/// One `MERGE`: for each held row, in order, the node or relationship is bound or created.
#[derive(Debug, Clone, PartialEq)]
pub struct Merge {
    /// The support matrix id of the clause.
    pub feature: &'static str,
    /// The clause as written, and where it is, for messages.
    pub at: String,
    pub table: String,
    /// The rows that have the pattern's values, for the held row `?1`: the `keys` columns of the
    /// key of each, or one column that says there is one where the entity has no key.
    pub find: String,
    pub keys: usize,
    /// Keeps on the held row `?1` the key `?2` and on of the row that was found, and that it was.
    pub matched: String,
    /// What must hold of the held row `?1` before its row is made.
    pub before: Vec<RowCheck>,
    pub made: Made,
    /// What must hold of the held row `?1` once its row is made.
    pub after: Vec<RowCheck>,
    /// Keeps on the held row `?1` that its row was made.
    pub created: String,
    /// The notices of a row that is made.
    pub notices: Vec<String>,
    /// The items of `ON MATCH SET`.
    pub on_match: Vec<Update>,
    /// Where the clause writes some held rows only: a row for the held row `?1` when it is one.
    pub when: Option<String>,
}

/// How a `MERGE` makes what it did not find.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)] // one value for each MERGE of a statement
pub enum Made {
    /// A new row: a node, or a relationship of an edge table.
    Insert(Insert),
    /// The columns of a foreign key relationship, filled.
    Fill(Fill),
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
    for row in 1..=count {
        let row = [H::integer(row)];
        if let Some(when) = &merge.when
            && host.rows(when, &row).map_err(Stopped::Failed)?.is_empty()
        {
            continue;
        }
        let found = host.rows(&merge.find, &row).map_err(Stopped::Failed)?;
        let refused = |why: String| Stopped::Refused {
            feature: merge.feature,
            fix: format!("{}: {why}", merge.at),
        };
        match found.as_slice() {
            [] => {
                check(host, &merge.before, &row)?;
                match &merge.made {
                    Made::Insert(insert) => insert_row(host, insert, &row, &mut done)?,
                    Made::Fill(fill) => fill_row(host, fill, &row, &mut done)?,
                }
                check(host, &merge.after, &row)?;
                // the keys that a map of the call put into the JSON column
                if let Made::Insert(insert) = &merge.made
                    && let Some(base) = insert.open.as_ref().and_then(|o| o.base.as_ref())
                {
                    let keys = host
                        .rows(
                            &format!("SELECT count(*) FROM {HELD_SQL} AS h, json_each(h.{}) AS e WHERE h.rowid = ?1 AND e.type <> 'null'", quote(base)),
                            &row,
                        )
                        .map_err(Stopped::Failed)?;
                    let keys = keys.first().and_then(|r| r.first()).and_then(H::as_integer);
                    done.counters.properties_set += u64::try_from(keys.unwrap_or(0)).unwrap_or(0);
                }
                host.rows(&merge.created, &row).map_err(Stopped::Failed)?;
                for notice in &merge.notices {
                    if !done.notices.contains(notice) {
                        done.notices.push(notice.clone());
                    }
                }
            }
            [one] => {
                let keys = &one[..merge.keys.min(one.len())];
                if keys.len() < merge.keys || keys.iter().any(H::is_null) {
                    return Err(refused(format!(
                        "the matched row of the table {} has no key, so it cannot be addressed: give every row a key",
                        merge.table
                    )));
                }
                for item in &merge.on_match {
                    check(host, &item.before, &row)?;
                }
                let mut values = row.to_vec();
                values.extend(keys.iter().cloned());
                host.rows(&merge.matched, &values)
                    .map_err(Stopped::Failed)?;
                for item in &merge.on_match {
                    update_row(host, item, &row, &mut binds, &mut done.counters)?;
                }
            }
            _ => {
                return Err(refused(format!(
                    "more than one row of the table {} has these values, and Neo4j would bind each of them, so rows that repeat them would multiply: keep the table's rows unique",
                    merge.table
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
    /// The map of `onCreateProps` of `apoc.merge.relationship`, whose values the insert writes.
    pub create: Option<Item<'a>>,
    /// The checks of its values and of the order of its rows, before it runs.
    pub checks: Vec<Step>,
    /// The held column that is set where the row made its node or relationship.
    pub inserted: String,
    /// The held column that is set where the row found its node or relationship.
    pub found: String,
    /// For a relationship, what the statement needs of how it is written.
    pub linked: Option<Linked<'a>>,
    pub last: Last,
}

/// What a `MERGE` still has to hold after all writes.
pub(super) enum Last {
    /// A node: the row that the statement inserted holds what it wrote.
    Node,
    /// A relationship of an edge table: the `FROM` of its row and of the two nodes at its ends,
    /// and their keys.
    Edge {
        from: String,
        start: EndKey,
        end: EndKey,
    },
    /// A relationship over a foreign key: the check of its [`Linked`].
    Column,
}

impl Merging<'_> {
    /// The held columns that keep the key of the node or relationship.
    pub fn keys(&self) -> Vec<&String> {
        match &self.step.made {
            Made::Insert(insert) => insert.key.iter().map(|(_, held)| held).collect(),
            Made::Fill(_) => Vec::new(),
        }
    }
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

/// What the checks on the rows of a `MERGE` need to know of the entity that it merges.
struct Order<'x> {
    feature: &'static str,
    var: VarId,
    span: Span,
    table: &'x str,
    /// "node" or "relationship".
    what: &'static str,
    /// The columns of the pattern.
    pattern: &'x [String],
    /// The values that the insert writes: the pattern's, then those of `ON CREATE SET`.
    values: &'x [(usize, Expr)],
    /// The held columns that tell one merged entity from another.
    group: Vec<String>,
    /// The held columns of every value that the insert writes.
    created: Vec<String>,
    /// A condition over the held row `h` that says the table has the entity.
    exists: String,
    /// The values of the properties that the mapping does not list, of the pattern and of
    /// `ON CREATE SET`: the dependency check reads all of them.
    extra: &'x [(String, Expr)],
    /// The JSON paths of those properties.
    paths: Vec<String>,
    /// Rows that merge one new entity with different values: the first makes it, as in
    /// `apoc.merge.relationship` of Neo4j.
    first_wins: bool,
}

/// The pattern's properties that are kept in a JSON column.
struct OpenPattern {
    checks: Vec<Step>,
    conditions: Vec<String>,
    held: Vec<String>,
    paths: Vec<String>,
}

/// How the rows `w` of a table are told to have the values of `entries` in its JSON column
/// `column`, with the checks of the values.
fn open_pattern(
    feature: &'static str,
    what: &str,
    column: &str,
    entries: &[super::OpenEntry],
) -> OpenPattern {
    let mut out = OpenPattern {
        checks: Vec::new(),
        conditions: Vec::new(),
        held: Vec::new(),
        paths: Vec::new(),
    };
    for e in entries {
        out.checks.push(check_step(format!(
            "SELECT '{NULL}', {} FROM {HELD_SQL} AS h WHERE h.{} IS NULL LIMIT 1",
            text(&format!(
                "Cannot merge the {what} because of a null property value for '{}'",
                e.key
            )),
            quote(&e.held)
        )));
        let path = format!("$.\"{}\"", e.key);
        let x = format!("json_extract(w.{}, {})", quote(column), text(&path));
        let r = &e.read;
        let jt = &e.json_type;
        let stored = format!("json_type(w.{}, {})", quote(column), text(&path));
        // equal values of one JSON type, where an integer and a float are one type
        let cond = format!(
            "{x} = {r} AND {x} = {r} COLLATE BINARY AND ({stored} = {jt} \
             OR ({stored} IN ('integer', 'real') AND {jt} IN ('integer', 'real')))"
        );
        // equal lists are not told by their text (1 and 1.0)
        out.checks.push(check_step(refusal(
            feature,
            &format!("MERGE does not find a {what} by {}, a list, whose equal values can be stored as different text: MERGE on a property of a simple type", e.key),
            &format!("FROM {HELD_SQL} AS h WHERE {jt} = 'array'"),
        )));
        out.conditions.push(cond);
        out.held.push(e.held.clone());
        out.paths.push(path);
    }
    out
}

/// The JSON column must be an object in the rows that a pattern reads.
fn object_check(feature: &str, table: &str, column: &str, of: &str) -> Step {
    let (t, c) = (quote(table), quote(column));
    check_step(refusal(
        feature,
        &format!(
            "the JSON column {column} of {table} holds text that is not a JSON object in a row that the pattern reads: correct it first, as in UPDATE {t} SET {c} = '{{}}' WHERE {c} IS NOT NULL AND (NOT json_valid({c}) OR json_type({c}) <> 'object')"
        ),
        &format!(
            "FROM main.{t} AS w WHERE w.{c} IS NOT NULL AND (NOT json_valid(w.{c}) OR json_type(w.{c}) <> 'object'){of}"
        ),
    ))
}

impl<'a> Writer<'a> {
    /// The items of `ON MATCH SET`, and the checks that hold the rows to what no order of them
    /// can change. The checks of the items hold on every row, since which rows match is known
    /// only as they run.
    fn merge_items(
        &mut self,
        o: &Order<'_>,
        on_match: &'a [SetOp],
        s: usize,
        found: &str,
    ) -> Result<(Vec<Item<'a>>, Vec<Step>), Error> {
        let m = self.m;
        let mut checks = Vec::new();
        let mut items = Vec::new();
        for (i, op) in on_match.iter().enumerate() {
            let mut item = self.item(op, s, i, true)?;
            item.update.when = Some(found.to_owned());
            checks.append(&mut item.values);
            items.push(item);
        }
        self.feature = o.feature;
        let (table, what) = (o.table, o.what);
        // what a value reads must not be what this MERGE changes, on a row before
        if !items.is_empty() {
            let same_table = |v: VarId| match &self.typer.b.vars[v].kind {
                VarKind::Node { labels } => labels
                    .iter()
                    .any(|&l| m.nodes[l].table.eq_ignore_ascii_case(table)),
                VarKind::Relationship { sources, .. } => sources.iter().any(|&r| {
                    let (RelationshipOrigin::Table { table: t, .. }
                    | RelationshipOrigin::ForeignKey { table: t }) = &m.relationships[r].origin;
                    t.eq_ignore_ascii_case(table)
                }),
                VarKind::Value(_) => false,
            };
            let values = o
                .values
                .iter()
                .map(|(_, value)| value)
                .chain(o.extra.iter().map(|(_, value)| value))
                .any(|value| {
                    (0..self.typer.b.vars.len())
                        .any(|v| v != o.var && same_table(v) && mentions(value, v))
                });
            let reads = items.iter().flat_map(|i| &i.reads).any(|(_, reads)| {
                reads
                    .entities
                    .iter()
                    .any(|(v, read, ..)| *v != o.var && read.eq_ignore_ascii_case(table))
            });
            if values || reads {
                return Err(self.refuse(
                    o.span,
                    format!("a MERGE with ON MATCH SET reads another {what} of {table}, which an earlier row may have changed, and Cypher fixes no order of the rows: bind the value with WITH before the writes"),
                ));
            }
        }
        // rows that merge one entity: which of them makes it, and which changes it last, is
        // not fixed, so their values must be the same
        let on_match_reads: Vec<String> = items
            .iter()
            .flat_map(|item| {
                let kept = item.keeps.iter().map(|(_, held)| exact(held));
                let read = item.reads.iter().flat_map(|(_, reads)| {
                    reads
                        .entities
                        .iter()
                        .filter(|(v, ..)| *v != o.var)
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
        let groups: Vec<String> = (0..o.group.len()).map(|i| format!("g{i}")).collect();
        let selected: Vec<String> = o
            .group
            .iter()
            .zip(&groups)
            .map(|(held, g)| format!("h.{} AS {g}", quote(held)))
            .collect();
        let created = joined(o.created.iter().map(|held| exact(held)).collect());
        let differ = if o.first_wins {
            "count(DISTINCT m) > 1"
        } else {
            "count(DISTINCT m) > 1 OR (max(f) = 0 AND count(DISTINCT c) > 1)"
        };
        checks.push(check_step(refusal(
            o.feature,
            &format!("two rows of the statement merge one {what} of {table} with different values for ON CREATE SET or ON MATCH SET, and Cypher fixes no order of the rows: keep one row for each {what}, as with WITH and an aggregation"),
            &format!(
                "FROM (SELECT {}, {} AS m, {created} AS c, {} AS f FROM {HELD_SQL} AS h) \
                 GROUP BY {} HAVING count(*) > 1 AND ({differ})",
                selected.join(", "),
                joined(on_match_reads),
                o.exists,
                groups.join(", ")
            ),
        )));
        // a change of the pattern's own columns changes which rows the later ones find
        if items
            .iter()
            .flat_map(|i| &i.update.columns)
            .any(|c| match &c.open {
                Some(open) => o.paths.contains(&open.path),
                None => has(o.pattern, &c.column),
            })
        {
            checks.push(check_step(refusal(
                o.feature,
                "ON MATCH SET changes a property of the pattern, so what a later row finds would depend on the order of the rows: send a statement for each row",
                &format!("FROM {HELD_SQL} WHERE (SELECT count(*) FROM {HELD_SQL}) > 1"),
            )));
        }
        Ok((items, checks))
    }

    /// The notices of defaults that the compile of a write pushed from `from` on: they belong
    /// to a row that is made, not to one that is found.
    fn made_notices(&mut self, from: usize) -> Vec<String> {
        self.notices
            .split_off(from)
            .into_iter()
            .filter_map(|n| match n {
                Notice::ColumnDefault {
                    table,
                    column,
                    default,
                } => Some(default_notice(&table, &column, &default)),
                _ => None,
            })
            .collect()
    }

    /// The checks of the pattern's values of an entity that the statement merges: Neo4j raises
    /// on a null, and what is not a simple value, or a date that is not in its stored form, is
    /// not found by an equal value. `pattern` of its values are the pattern's, `held` their
    /// held columns, and `mapped` the properties of its table.
    fn pattern_checks(
        &self,
        span: Span,
        what: &str,
        values: &[(usize, Expr)],
        held: &[String],
        (mapped, table): (&[crate::mapping::Property], &str),
    ) -> Result<Vec<Step>, Error> {
        let mut checks = Vec::new();
        for ((i, _), held) in values.iter().zip(held) {
            let p = &mapped[*i];
            checks.push(check_step(format!(
                "SELECT '{NULL}', {} FROM {HELD_SQL} AS h WHERE h.{} IS NULL LIMIT 1",
                text(&format!(
                    "Cannot merge the {what} because of a null property value for '{}'",
                    p.name
                )),
                quote(held)
            )));
        }
        for ((i, _), _) in values.iter().zip(held) {
            let p = &mapped[*i];
            let form = match p.value_type {
                ValueType::Date => Form::Date,
                ValueType::DateTime => Form::DateTime,
                ValueType::LocalDateTime => Form::LocalDateTime,
                ValueType::Json | ValueType::Point => {
                    return Err(self.refuse(
                        span,
                        format!("MERGE does not find a {what} by {}, whose equal values can be stored as different text: MERGE on a property of a simple type", p.name),
                    ));
                }
                _ => continue,
            };
            // a value that is not in the stored form would not be found
            checks.extend(
                temporal::checks(table, &p.column, form)
                    .into_iter()
                    .map(check_step),
            );
        }
        Ok(checks)
    }

    /// One `MERGE` of a node, the clause `s` of the statement. `pattern` of the node's
    /// properties are the pattern's.
    pub(super) fn merge_node(
        &mut self,
        node: &'a NewNode,
        pattern: usize,
        on_match: &'a [SetOp],
        s: usize,
        created: &BTreeSet<VarId>,
    ) -> Result<Merging<'a>, Error> {
        let m = self.m;
        let source = &m.nodes[node.source];
        let table = &source.table;
        let var = node.var;
        let notes = self.notices.len();
        let (compiled, _) = self.node(MERGE_NODE, node, &[], Vec::new(), created)?;
        let notices = self.made_notices(notes);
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
        // a pattern with a property of the JSON column is found by its values, and one
        // row of the table is what the run requires
        let open = &insert.open;
        if node.pattern_open > 0 {
            // nothing to say: the run refuses a pattern that more than one row has
        } else if columns.is_empty() || constraints.is_empty() {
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
        let mut held: Vec<String> = keyed.iter().map(|w| w.held.clone()).collect();
        let mut checks = self.pattern_checks(
            node.span,
            "node",
            &node.properties[..pattern],
            &held,
            (&source.properties, table),
        )?;
        let listed_where = keyed
            .iter()
            .map(|w| equals(&w.column, &w.held))
            .collect::<Vec<_>>()
            .join(" AND ");
        let mut key_where = listed_where.clone();
        let mut paths = Vec::new();
        if let Some(o) = open.as_ref().filter(|_| node.pattern_open > 0) {
            let p = open_pattern(
                MERGE_NODE,
                "node",
                &o.column,
                &o.entries[..node.pattern_open],
            );
            checks.extend(p.checks);
            for cond in p.conditions {
                key_where = if key_where.is_empty() {
                    cond
                } else {
                    format!("{key_where} AND {cond}")
                };
            }
            held.extend(p.held);
            paths = p.paths;
        }
        // the open graph's JSON column is HumemDB's own and always an object: no scan of the
        // label's rows to prove it, which would make a MERGE cost the rows of its label (#752)
        if let Some(o) = open
            .as_ref()
            .filter(|_| node.pattern_open > 0 && !table.starts_with(crate::open_graph::PREFIX))
        {
            let of_label = match &insert.kind {
                Some((k, l)) => format!(" AND w.{} = {} COLLATE BINARY", quote(k), text(l)),
                None => String::new(),
            };
            checks.push(object_check(MERGE_NODE, table, &o.column, &of_label));
        }
        checks.extend(values);
        let found = format!("mm{var}");
        let inserted = format!("mc{var}");
        // on a table with `DYNAMIC LABEL`, a label that the mapping does not list is the
        // value of the label column
        let find_where = match &insert.kind {
            Some((column, label)) => {
                format!(
                    "{key_where} AND w.{} = {} COLLATE BINARY",
                    quote(column),
                    text(label)
                )
            }
            None => key_where.clone(),
        };
        let exists = format!(
            "EXISTS (SELECT 1 FROM main.{} AS w WHERE {find_where})",
            quote(table)
        );
        let order = Order {
            feature: MERGE_NODE,
            var,
            span: node.span,
            table,
            what: "node",
            pattern: &columns,
            values: &node.properties,
            group: held,
            created: insert
                .columns
                .iter()
                .map(|w| w.held.clone())
                .chain(
                    open.iter()
                        .flat_map(|o| o.entries.iter().map(|e| e.held.clone())),
                )
                .collect(),
            exists,
            extra: &node.open,
            paths,
            first_wins: false,
        };
        let (items, more) = self.merge_items(&order, on_match, s, &found)?;
        checks.extend(more);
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
        // a row with the key of the pattern and another label: the table could not hold a
        // second node with the key
        if let (Some((column, label)), true) = (&insert.kind, node.pattern_open == 0) {
            before.push(RowCheck {
                sql: format!(
                    "SELECT 1 FROM {HELD_SQL} AS h JOIN main.{} AS w ON {listed_where} WHERE h.rowid = ?1",
                    quote(table)
                ),
                code: refuses.clone(),
                message: format!("{at}: the table {table} holds a row with these values of ({}) whose label column {column} is not {label}: Neo4j would create a second node, which the table cannot hold. MERGE with the label that row has, or give the new node other values", columns.join(", ")),
            });
        }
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
        before.extend(self.required(facts, &insert, &[], "node", &at, &refuses));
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
                feature: MERGE_NODE,
                at,
                table: table.clone(),
                find,
                keys: 1,
                matched,
                before,
                made: Made::Insert(insert),
                after,
                created: made,
                notices,
                on_match: Vec::new(),
                when: None,
            },
            items,
            create: None,
            checks,
            inserted,
            found,
            linked: None,
            last: Last::Node,
        })
    }

    /// The checks, before a row is inserted, that it has a value for each column that takes no
    /// null, where Neo4j creates the entity without the property. `ends` are the columns that
    /// the insert fills from the nodes at the ends of a relationship.
    fn required(
        &self,
        facts: &crate::mapping::TableFacts,
        insert: &Insert,
        ends: &[String],
        what: &str,
        at: &str,
        refuses: &str,
    ) -> Vec<RowCheck> {
        let table = &insert.table;
        let mut checks = Vec::new();
        for c in &facts.columns {
            let rowid = facts.rowid.as_deref() == Some(c.name.as_str());
            // the label and the JSON column of a table with dynamic columns are written
            let dynamic = insert
                .kind
                .iter()
                .map(|(k, _)| k)
                .chain(insert.open.iter().map(|o| &o.column))
                .any(|k| k.eq_ignore_ascii_case(&c.name));
            if !c.not_null
                || c.generated
                || rowid
                || c.default.is_some()
                || has(ends, &c.name)
                || dynamic
                || insert
                    .fills
                    .iter()
                    .any(|w| w.column.eq_ignore_ascii_case(&c.name))
            {
                continue;
            }
            let null = match insert
                .columns
                .iter()
                .find(|w| w.column.eq_ignore_ascii_case(&c.name))
            {
                Some(w) => format!(" AND h.{} IS NULL", quote(&w.held)),
                None => String::new(),
            };
            checks.push(RowCheck {
                sql: format!("SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1{null}"),
                code: refuses.to_owned(),
                message: format!("{at}: the column {} of {table} is NOT NULL, and the new {what} has no value for it, where Neo4j would create the {what} without the property: give it a value in ON CREATE SET", c.name),
            });
        }
        checks
    }

    /// One `MERGE` of a relationship, the clause `s` of the statement. `pattern` of its
    /// properties are the pattern's.
    pub(super) fn merge_link(
        &mut self,
        rel: &'a NewRel,
        pattern: usize,
        on_match: &'a [SetOp],
        call: Option<&'a ByCall>,
        s: usize,
        created: &BTreeSet<VarId>,
    ) -> Result<Merging<'a>, Error> {
        let m = self.m;
        let source = &m.relationships[rel.source];
        let var = rel.var;
        self.feature = MERGE_REL;
        let edge = self.writable_edge(rel.source, MERGE_REL, rel.span)?;
        // an end that the reading part or an earlier MERGE binds is addressed by its key
        for end in [rel.from, rel.to] {
            if !created.contains(&end) {
                self.entity(end, rel.span)?;
                self.keys.insert(end);
            }
        }
        let table = edge.table.to_owned();
        let notes = self.notices.len();
        let (link, mut linked) = self.link(MERGE_REL, rel, &edge, created)?;
        let notices = self.made_notices(notes);
        let start = self.end_key(rel.from, created, rel.span)?;
        let end = self.end_key(rel.to, created, rel.span)?;
        let (from, _) = joined(&edge);
        let ends = format!("{} AND {}", same_key("a", &start), same_key("b", &end));
        let found = format!("mm{var}");
        let inserted = format!("mc{var}");
        let refuses = format!("{REFUSAL_PREFIX}{MERGE_REL}");
        // the keys that `identProps` names, which the maps of the call may not
        let call_keys: Option<BTreeSet<String>> = call.map(|c| {
            rel.properties[..pattern]
                .iter()
                .map(|(i, _)| source.properties[*i].name.clone())
                .chain(rel.open.iter().take(c.pattern_open).map(|(k, _)| k.clone()))
                .collect()
        });
        // the type of a relationship of the open graph, where each row names it
        let kind_column = call
            .and_then(|c| c.only.as_ref())
            .filter(|o| o.kind.is_none())
            .and_then(|_| m.open_kind(rel.source));
        let mut checks: Vec<Step> = std::mem::take(&mut linked.schema);
        checks.append(&mut linked.values);
        let mut after = vec![RowCheck {
            sql: format!(
                "SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND ({})",
                linked.condition
            ),
            code: refuses.clone(),
            message: linked.fix.clone(),
        }];
        let made_mark = format!(
            "UPDATE {HELD_SQL} SET {} = 1 WHERE rowid = ?1",
            quote(&inserted)
        );
        let mut insert = match link {
            Link::Row(insert) => insert,
            // a foreign key holds no property: the relationship is there or it is made
            Link::Column(fill) => {
                let mut read_back = linked.read_back.clone();
                let when = self.only_rows(call, var, &mut checks, &mut read_back);
                linked.read_back = read_back;
                let at = format!("{}:{}: MERGE {}", fill.line, fill.column, fill.relationship);
                let find = format!(
                    "SELECT 1 FROM {HELD_SQL} AS h, {from} WHERE h.rowid = ?1 AND {}",
                    same_key("w", &start) + " AND " + &same_key("b", &end)
                );
                let matched = format!(
                    "UPDATE {HELD_SQL} SET {} = 1 WHERE rowid = ?1",
                    quote(&found)
                );
                return Ok(Merging {
                    var,
                    step: Merge {
                        feature: MERGE_REL,
                        at,
                        table,
                        find,
                        keys: 0,
                        matched,
                        before: Vec::new(),
                        made: Made::Fill(fill),
                        after,
                        created: made_mark,
                        notices,
                        on_match: Vec::new(),
                        when,
                    },
                    items: Vec::new(),
                    create: None,
                    checks,
                    inserted,
                    found,
                    linked: Some(linked),
                    last: Last::Column,
                });
            }
        };
        // the map of `onCreateProps`: its columns go into the insert
        let written = insert.columns.len();
        let mut create = None;
        let mut map_checks = Vec::new();
        if let Some(op) = call.and_then(|c| c.create_map.as_ref()) {
            self.call_keys.clone_from(&call_keys);
            let item = self.item(op, s, CREATE_MAP, true);
            self.call_keys = None;
            let mut item = item?;
            // what a row must hold for its map: only a row that makes a relationship takes it
            map_checks = std::mem::take(&mut item.update.before);
            let facts = self.facts(&table, &edge.key, rel.span)?;
            let ends: Vec<String> = insert
                .ends
                .iter()
                .flat_map(|e| e.columns.iter().map(|(c, _)| c.clone()))
                .collect();
            for c in &item.update.columns {
                if has(&ends, &c.column) {
                    checks.push(check_step(refusal(
                        MERGE_REL,
                        &format!("the column {} of {table} holds an end of the relationship: leave it out of onCreateProps", c.column),
                        &format!("FROM {HELD_SQL} AS h WHERE {}", c.named),
                    )));
                    continue;
                }
                insert.columns.push(Written {
                    column: c.column.clone(),
                    held: c.held.clone(),
                    default: facts
                        .columns
                        .iter()
                        .find(|f| f.name == c.column)
                        .and_then(|f| f.default.clone()),
                });
            }
            checks.append(&mut item.values);
            if let Some(patch) = &item.update.patch {
                insert
                    .open
                    .get_or_insert_with(|| super::Open {
                        column: patch.column.clone(),
                        entries: Vec::new(),
                        base: None,
                    })
                    .base = Some(patch.held.clone());
            }
            create = Some(item);
        }
        let mut kind_condition = None;
        if let Some(column) = kind_column {
            let held = super::held_type_of(var);
            insert.kind = None;
            // the type is no property, so it is filled and not counted
            insert.fills.push(Written {
                column: column.to_owned(),
                held: held.clone(),
                default: None,
            });
            kind_condition = Some(format!(
                "w.{} = h.{} COLLATE BINARY",
                quote(column),
                quote(&held)
            ));
        }
        // the read-back of the link was made before the call added its columns
        let added: Vec<String> = insert.columns[written..]
            .iter()
            .chain(&insert.fills)
            .map(Written::kept)
            .chain(
                insert
                    .open
                    .iter()
                    .filter(|o| o.base.is_some())
                    .flat_map(super::Open::kept),
            )
            .collect();
        if !added.is_empty() {
            after.push(RowCheck {
                sql: format!(
                    "SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND (SELECT count(*) FROM main.{} AS w WHERE {} AND {}) <> 1",
                    quote(&table),
                    same_key("w", &insert.key),
                    added.join(" AND ")
                ),
                code: refuses.clone(),
                message: linked.fix.clone(),
            });
        }
        let facts = self.facts(&table, &edge.key, rel.span)?;
        self.feature = MERGE_REL;
        let keyed = &insert.columns[..pattern.min(insert.columns.len())];
        let held: Vec<String> = keyed.iter().map(|w| w.held.clone()).collect();
        let columns: Vec<String> = keyed.iter().map(|w| w.column.clone()).collect();
        checks.extend(self.pattern_checks(
            rel.span,
            "relationship",
            &rel.properties[..pattern],
            &held,
            (&source.properties, &table),
        )?);
        let props = keyed
            .iter()
            .map(|w| equals(&w.column, &w.held))
            .collect::<Vec<_>>();
        let pattern_open = call.map_or(0, |c| c.pattern_open);
        let mut open_held = Vec::new();
        let mut paths = Vec::new();
        let mut open_conditions = Vec::new();
        if let Some(o) = insert.open.as_ref().filter(|_| pattern_open > 0) {
            let p = open_pattern(
                MERGE_REL,
                "relationship",
                &o.column,
                &o.entries[..pattern_open],
            );
            checks.extend(p.checks);
            open_conditions = p.conditions;
            open_held = p.held;
            paths = p.paths;
        }
        let find_where = std::iter::once(ends.clone())
            .chain(props)
            .chain(open_conditions)
            .chain(kind_condition.clone())
            .collect::<Vec<_>>()
            .join(" AND ");
        let exists = format!("EXISTS (SELECT 1 FROM {from} WHERE {find_where})");
        let group: Vec<String> = start
            .iter()
            .chain(&end)
            .map(|(_, held)| held.clone())
            .chain(held)
            .chain(open_held)
            .chain(kind_column.map(|_| super::held_type_of(var)))
            .collect();
        let order = Order {
            feature: MERGE_REL,
            var,
            span: rel.span,
            table: &table,
            what: "relationship",
            pattern: &columns,
            values: &rel.properties,
            group,
            created: insert.columns.iter().map(|w| w.held.clone()).collect(),
            exists,
            extra: &[],
            paths,
            first_wins: call.is_some(),
        };
        self.call_keys = call_keys;
        let merged = self.merge_items(&order, on_match, s, &found);
        self.call_keys = None;
        let (items, more) = merged?;
        checks.extend(more);
        let key_columns: Vec<String> = insert
            .key
            .iter()
            .map(|(c, _)| format!("w.{}", quote(c)))
            .collect();
        let find = format!(
            "SELECT {} FROM {HELD_SQL} AS h, {from} WHERE h.rowid = ?1 AND {find_where}",
            key_columns.join(", ")
        );
        let set_keys: Vec<String> = insert
            .key
            .iter()
            .enumerate()
            .map(|(i, (_, held))| format!("{} = ?{}", quote(held), i + 2))
            .collect();
        let matched = format!(
            "UPDATE {HELD_SQL} SET {}, {} = 1 WHERE rowid = ?1",
            set_keys.join(", "),
            quote(&found)
        );
        let at = format!("{}:{}: MERGE {}", insert.line, insert.column, insert.node);
        let end_columns: Vec<String> = insert
            .ends
            .iter()
            .flat_map(|e| e.columns.iter().map(|(c, _)| c.clone()))
            .collect();
        let mut before = map_checks;
        before.extend(self.required(facts, &insert, &end_columns, "relationship", &at, &refuses));
        let mut read_back = linked.read_back.clone();
        let when = self.only_rows(call, var, &mut checks, &mut read_back);
        linked.read_back = read_back;
        Ok(Merging {
            var,
            step: Merge {
                feature: MERGE_REL,
                at,
                table,
                find,
                keys: insert.key.len(),
                matched,
                before,
                made: Made::Insert(insert),
                after,
                created: made_mark,
                notices,
                on_match: Vec::new(),
                when,
            },
            items,
            create,
            checks,
            inserted,
            found,
            linked: Some(linked),
            last: Last::Edge { from, start, end },
        })
    }

    /// Where a clause of a call writes the rows of one type: the condition of those rows, with
    /// the checks of the clause held to them. The first clause of the call also refuses a row
    /// that no clause writes.
    fn only_rows(
        &self,
        call: Option<&ByCall>,
        var: VarId,
        checks: &mut [Step],
        read_back: &mut Step,
    ) -> Option<String> {
        let only = call?.only.as_ref()?;
        let ty = quote(&super::held_type_of(var));
        let list = |names: &[String]| names.iter().map(|n| text(n)).collect::<Vec<_>>().join(", ");
        let condition = match &only.kind {
            Some(kind) => format!("{ty} = {} COLLATE BINARY", text(kind)),
            None => format!(
                "typeof({ty}) = 'text' AND {ty} <> '' AND {ty} NOT IN ({})",
                list(&only.declared)
            ),
        };
        let rows = format!("(SELECT rowid AS rowid, * FROM {HELD_SQL} WHERE {condition})");
        for step in checks.iter_mut().chain([read_back]) {
            if let Step::Check { sql, .. } = step {
                *sql = sql.replace(HELD_SQL, &rows);
            }
        }
        Some(format!(
            "SELECT 1 FROM {HELD_SQL} WHERE rowid = ?1 AND {condition}"
        ))
    }
}

/// What refuses a row of a call of `apoc.merge.relationship` that no clause writes: a type that
/// is no string, or one that no table and not the open graph takes. `var` is the variable of the
/// first clause, `entry` whether the type is a key of a map, whose JSON type is held too, and
/// `dropped` the types that the writes refuse, each with why.
pub(super) fn guard_steps(
    var: VarId,
    only: &Only,
    guard: &Guard,
    entry: bool,
    dropped: &[(String, String)],
) -> Vec<Step> {
    let ty = quote(&super::held_type_of(var));
    let list = |names: &[String]| names.iter().map(|n| text(n)).collect::<Vec<_>>().join(", ");
    let not_text = if entry {
        format!(
            "coalesce({}, '') <> 'text'",
            quote(&super::held_json_type_of(var))
        )
    } else {
        format!("typeof({ty}) <> 'text'")
    };
    let mut out = vec![check_step(format!(
        "SELECT 'Neo.ClientError.Procedure.ProcedureCallFailed', {} FROM {HELD_SQL} \
         WHERE {not_text} OR {ty} = '' LIMIT 1",
        text("apoc.merge.relationship needs a type that is a non-empty string on every row")
    ))];
    let refused = text(&format!("{REFUSAL_PREFIX}{MERGE_REL}"));
    let blocked: Vec<&(String, String)> = guard.blocked.iter().chain(dropped).collect();
    for (name, why) in &blocked {
        out.push(check_step(format!(
            "SELECT {refused}, {} FROM {HELD_SQL} WHERE {ty} = {} COLLATE BINARY LIMIT 1",
            text(&format!(
                "apoc.merge.relationship of the type {name}: {why}"
            )),
            text(name)
        )));
    }
    let mut known = guard.written.clone();
    known.extend(blocked.iter().map(|(n, _)| n.clone()));
    // the type is the data's: quoted where it stands in the command to run
    let quoted = format!("'\"' || replace({ty}, '\"', '\"\"') || '\"'");
    let other = if guard.open {
        format!("{ty} IN ({})", list(&only.declared))
    } else {
        "1".to_owned()
    };
    let not_known = if known.is_empty() {
        String::new()
    } else {
        format!(" AND {ty} NOT IN ({})", list(&known))
    };
    let (from, to) = (&guard.ends.0, &guard.ends.1);
    let after = if guard.open {
        String::new()
    } else {
        format!(", or {}", crate::open_graph::SWITCH_ON)
    };
    out.push(check_step(format!(
        "SELECT {refused}, {} || {quoted} || {} || {quoted} || {} FROM {HELD_SQL} WHERE {other}{not_known} LIMIT 1",
        text(&format!("the mapping has no relationship from (:{from}) to (:{to}) of the type ")),
        text("; to create it, run CREATE REL TABLE "),
        text(&format!("(FROM {from} TO {to}){after}"))
    )));
    out
}
