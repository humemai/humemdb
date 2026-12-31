//! `CREATE` of a relationship (#48).
//!
//! A relationship of an edge table is a new row, which takes the columns that its ends refer to
//! from the rows of the two nodes. A relationship over a foreign key fills the columns of the
//! row at its start. Where that row is a node that the same statement creates, the columns go
//! into the node's insert, so that a `NOT NULL` column works; else they are set by an update of
//! the row, which has to hold no relationship there, since Cypher would add a second one. Every
//! created relationship is read back after the writes: it is one relationship, between the two
//! nodes that the statement named.

use std::collections::{BTreeMap, BTreeSet};

use super::removal::{Edge, joined};
use super::{
    Before, Ends, HELD_SQL, Insert, RowCheck, Writer, Written, check_step, has, held_key, quote,
    refusal, same_key, text, verb,
};
use crate::resolve::{CREATE_REL, NewNode, NewRel, Notice, VarId};
use crate::syntax::Span;
use crate::{Error, REFUSAL_PREFIX, Step};

/// The Neo4j code of a relationship whose end is null.
const ARGUMENT: &str = "Neo.ClientError.Statement.ArgumentError";

/// One relationship of a `CREATE` that is not written by a node's insert.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)] // one value for each insert of a statement
pub enum Link {
    /// A new row of an edge table.
    Row(Insert),
    /// The columns of a foreign key, filled in a row that is there.
    Column(Fill),
}

/// The update that fills the columns of a foreign key relationship.
#[derive(Debug, Clone, PartialEq)]
pub struct Fill {
    /// The support matrix id of the write.
    pub feature: &'static str,
    /// What runs, and what must hold, before the update of the held row `?1`.
    pub before: Vec<Before>,
    pub table: String,
    /// The update for the held row `?1`.
    pub update: String,
    /// The relationship as written, for messages, and where it is in the statement.
    pub relationship: String,
    pub line: usize,
    pub column: usize,
}

/// Where the relationships of one `CREATE` clause are written.
pub(super) struct Placed<'a> {
    /// Its nodes in the order of their inserts, each with the foreign key relationships whose
    /// columns the insert fills.
    pub nodes: Vec<(&'a NewNode, Vec<(&'a NewRel, Edge<'a>)>)>,
    /// The other relationships, in the order written.
    pub links: Vec<(&'a NewRel, Edge<'a>)>,
}

/// One relationship, compiled.
pub(super) struct Linked<'a> {
    pub rel: &'a NewRel,
    /// The table that is written.
    pub table: String,
    /// The key columns of the new row of an edge table, each with its held column; empty for
    /// a foreign key.
    pub key: Vec<(String, String)>,
    /// The held columns that the relationship needs.
    pub held: Vec<String>,
    /// Checks of the schema, before the first write.
    pub schema: Vec<Step>,
    /// Checks of the held values, before the first write.
    pub values: Vec<Step>,
    /// The read-back, after the writes.
    pub read_back: Step,
    /// What it says when it fails, and its condition over a held row `h`.
    pub fix: String,
    pub condition: String,
    /// What the result says of the write.
    pub notices: Vec<Step>,
}

/// The check that stops the statement where `condition` holds of a held row `h`.
pub(super) fn read_back(feature: &'static str, fix: &str, condition: &str) -> Step {
    check_step(refusal(
        feature,
        fix,
        &format!("FROM {HELD_SQL} AS h WHERE {condition}"),
    ))
}

/// The columns of the end node `v` that hold its key, each with its held column.
pub(super) type EndKey = Vec<(String, String)>;

/// A held column with a value of the column that a foreign key relationship refers to.
fn held_reference(v: VarId, i: usize) -> String {
    format!("f{v}_{i}")
}

impl<'a> Writer<'a> {
    /// Where each relationship of the `CREATE` clauses is written. A foreign key of a node
    /// that the statement creates goes into the node's insert where the node at the other end
    /// is there by then, and the nodes of a clause are ordered so that it is.
    pub(super) fn place(
        &mut self,
        clauses: &[(&'a [NewNode], &'a [NewRel])],
    ) -> Result<Vec<Placed<'a>>, Error> {
        let created: BTreeMap<VarId, usize> = clauses
            .iter()
            .enumerate()
            .flat_map(|(c, (nodes, _))| nodes.iter().map(move |n| (n.var, c)))
            .collect();
        // the folded relationships, each with its clause, its edge, and whether the columns
        // take no null
        let mut folded: Vec<(usize, &'a NewRel, Edge<'a>, bool)> = Vec::new();
        let mut links: Vec<(usize, &'a NewRel, Edge<'a>, bool)> = Vec::new();
        let mut taken: BTreeSet<(VarId, usize)> = BTreeSet::new();
        for (c, (_, rels)) in clauses.iter().enumerate() {
            for rel in *rels {
                let edge = self.writable_edge(rel.source, CREATE_REL, rel.span)?;
                for end in [rel.from, rel.to] {
                    if !created.contains_key(&end) {
                        self.feature = CREATE_REL;
                        self.entity(end, rel.span)?;
                        self.keys.insert(end);
                    }
                }
                if edge.holder.is_none() {
                    links.push((c, rel, edge, false));
                    continue;
                }
                let required = self.m.tables.get(edge.table).is_some_and(|facts| {
                    edge.source.to.columns.iter().any(|column| {
                        facts
                            .columns
                            .iter()
                            .any(|f| f.not_null && f.name.eq_ignore_ascii_case(column))
                    })
                });
                let fits = created.get(&rel.from).is_some_and(|&holder| {
                    rel.from != rel.to && created.get(&rel.to).is_none_or(|&at| at <= holder)
                });
                if fits && taken.insert((rel.from, rel.source)) {
                    folded.push((c, rel, edge, required));
                } else {
                    links.push((c, rel, edge, required));
                }
            }
        }
        let mut orders: Vec<Vec<&'a NewNode>> = Vec::new();
        for (c, (nodes, _)) in clauses.iter().enumerate() {
            let mut order: Vec<&'a NewNode> = Vec::new();
            let mut left: Vec<&'a NewNode> = nodes.iter().collect();
            while !left.is_empty() {
                // a node waits for the nodes of this clause that its columns refer to
                let waits = |n: &NewNode, left: &[&NewNode]| {
                    folded.iter().position(|(_, r, ..)| {
                        r.from == n.var && left.iter().any(|o| o.var == r.to)
                    })
                };
                if let Some(i) = left.iter().position(|n| waits(n, &left).is_none()) {
                    order.push(left.remove(i));
                    continue;
                }
                // a circle: one of its columns is filled by an update instead
                let among = |v: VarId| left.iter().any(|o| o.var == v);
                let Some(i) = folded.iter().position(|(_, r, _, required)| {
                    !required && created.get(&r.from) == Some(&c) && among(r.from) && among(r.to)
                }) else {
                    return Err(self.refuse_at(
                        CREATE_REL,
                        left[0].span,
                        "these new nodes require one another by NOT NULL foreign keys, so neither can be inserted first: insert the rows in SQL".to_owned(),
                    ));
                };
                links.push(folded.remove(i));
            }
            orders.push(order);
        }
        for (_, rel, edge, required) in &links {
            if *required && created.contains_key(&rel.from) {
                return Err(self.refuse_at(
                    CREATE_REL,
                    rel.span,
                    format!("the column of the relationship {} is NOT NULL, so it has to be filled when the row of {} is inserted: create the node at its other end first, in the same pattern or an earlier CREATE, and give each new node one such relationship", edge.source.rel_type, edge.table),
                ));
            }
        }
        // links in the order written: the variables of a statement are numbered in it
        links.sort_by_key(|(c, rel, ..)| (*c, rel.var));
        let mut out = Vec::new();
        for (c, order) in orders.into_iter().enumerate() {
            let nodes = order
                .into_iter()
                .map(|n| {
                    let mine: Vec<(&'a NewRel, Edge<'a>)> = folded
                        .iter()
                        .filter(|(_, r, ..)| r.from == n.var)
                        .map(|(_, r, e, _)| (*r, e.clone()))
                        .collect();
                    (n, mine)
                })
                .collect();
            let links = links
                .iter()
                .filter(|(at, ..)| *at == c)
                .map(|(_, r, e, _)| (*r, e.clone()))
                .collect();
            out.push(Placed { nodes, links });
        }
        Ok(out)
    }

    pub(super) fn refuse_at(&mut self, feature: &'static str, span: Span, fix: String) -> Error {
        self.feature = feature;
        self.refuse(span, fix)
    }

    /// The key of the end node `v`: all of it for a node that the statement creates, else the
    /// one column that the reading part holds.
    pub(super) fn end_key(
        &self,
        v: VarId,
        created: &BTreeSet<VarId>,
        span: Span,
    ) -> Result<EndKey, Error> {
        if created.contains(&v) {
            let crate::resolve::VarKind::Node { labels } = &self.typer.b.vars[v].kind else {
                return Ok(Vec::new());
            };
            return Ok(labels
                .first()
                .map(|&n| {
                    self.m.nodes[n]
                        .key
                        .iter()
                        .enumerate()
                        .map(|(i, k)| (k.clone(), held_key(v, i)))
                        .collect()
                })
                .unwrap_or_default());
        }
        let entity = self.entity(v, span)?;
        Ok(vec![(entity.key, held_key(v, 0))])
    }

    /// The check that the end `v`, which the reading part binds, is not null on the held row.
    fn end_there(v: VarId, key: &EndKey, created: &BTreeSet<VarId>, item: &str) -> Option<Before> {
        if created.contains(&v) {
            return None;
        }
        let null: Vec<String> = key
            .iter()
            .map(|(_, held)| format!("h.{} IS NULL", quote(held)))
            .collect();
        Some(Before::Check(RowCheck {
            sql: format!(
                "SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND ({})",
                null.join(" OR ")
            ),
            code: ARGUMENT.to_owned(),
            message: format!("{item}: failed to create the relationship, a node of it is missing"),
        }))
    }

    /// The relationship as written, with where it is.
    fn written_at(&self, span: Span) -> (String, usize, usize) {
        let written = self
            .text
            .get(span.start..span.end)
            .unwrap_or("CREATE")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let (line, column) = span.line_column(self.text);
        (written, line, column)
    }

    /// The columns of a foreign key relationship that the statement fills: what computes the
    /// values to write from the node at its end, with what must hold, and the columns.
    pub(super) fn references(
        &mut self,
        feature: &'static str,
        rel: &'a NewRel,
        edge: &Edge<'a>,
        created: &BTreeSet<VarId>,
    ) -> Result<(Vec<Before>, Vec<Written>), Error> {
        self.feature = feature;
        let (item, line, column) = self.written_at(rel.span);
        let at = format!("{line}:{column}: {} {item}", verb(feature));
        let key = self.end_key(rel.to, created, rel.span)?;
        let mut before = Vec::new();
        before.extend(Self::end_there(rel.to, &key, created, &at));
        let to = &edge.source.to;
        let mut columns = Vec::new();
        for (i, (c, referenced)) in to.columns.iter().zip(&to.referenced).enumerate() {
            let held = held_reference(rel.var, i);
            before.push(Before::Run(format!(
                "UPDATE {HELD_SQL} AS h SET {} = (SELECT n.{} FROM main.{} AS n WHERE {}) WHERE h.rowid = ?1",
                quote(&held),
                quote(referenced),
                quote(&to.table),
                same_key("n", &key)
            )));
            before.push(Before::Check(RowCheck {
                sql: format!(
                    "SELECT 1 FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND h.{} IS NULL",
                    quote(&held)
                ),
                code: format!("{REFUSAL_PREFIX}{feature}"),
                message: format!("{at}: the node of the table {} has no value in the column {referenced}, which the relationship refers to, or the node is gone: give the column a value", to.table),
            }));
            columns.push(Written {
                column: c.clone(),
                held,
                default: None,
            });
        }
        Ok((before, columns))
    }

    /// The read-back of a foreign key relationship: the row at its start holds one
    /// relationship there, to the node at its end.
    fn column_read_back(
        &mut self,
        feature: &'static str,
        rel: &'a NewRel,
        edge: &Edge<'a>,
        created: &BTreeSet<VarId>,
    ) -> Result<(String, String), Error> {
        let start = self.end_key(rel.from, created, rel.span)?;
        let end = self.end_key(rel.to, created, rel.span)?;
        let (from, _) = joined(edge);
        let (item, line, column) = self.written_at(rel.span);
        let row = same_key("w", &start);
        Ok((
            format!(
                "{line}:{column}: {} {item}: the table {} does not hold the relationship that the statement created, as one relationship between its two nodes: a trigger or a column that is not unique changed it",
                verb(feature),
                edge.table
            ),
            format!(
                "(SELECT count(*) FROM {from} WHERE {row}) <> 1 \
                 OR (SELECT count(*) FROM {from} WHERE {row} AND {}) <> 1",
                same_key("b", &end)
            ),
        ))
    }

    /// A foreign key relationship that a node's insert writes.
    pub(super) fn folded(
        &mut self,
        feature: &'static str,
        rel: &'a NewRel,
        edge: &Edge<'a>,
        columns: &[Written],
        created: &BTreeSet<VarId>,
    ) -> Result<Linked<'a>, Error> {
        // a column of the foreign key that is also a property of its row
        let notices = edge
            .holder
            .iter()
            .flat_map(|&n| &self.m.nodes[n].properties)
            .filter(|p| has(&edge.source.to.columns, &p.column))
            .map(|p| {
                let message = format!(
                    "the column {} of the table {}, which holds the relationship {}, is also the property {} of the node: the relationship sets it",
                    p.column, edge.table, edge.source.rel_type, p.name
                );
                Step::Notice {
                    sql: format!("SELECT {}", text(&message)),
                }
            })
            .collect();
        let (fix, condition) = self.column_read_back(feature, rel, edge, created)?;
        Ok(Linked {
            rel,
            table: edge.table.to_owned(),
            key: Vec::new(),
            held: columns.iter().map(|c| c.held.clone()).collect(),
            schema: Vec::new(),
            values: Vec::new(),
            read_back: read_back(feature, &fix, &condition),
            fix,
            condition,
            notices,
        })
    }

    /// A relationship that is written after the nodes of its clause.
    pub(super) fn link(
        &mut self,
        feature: &'static str,
        rel: &'a NewRel,
        edge: &Edge<'a>,
        created: &BTreeSet<VarId>,
    ) -> Result<(Link, Linked<'a>), Error> {
        if edge.holder.is_some() {
            self.column_link(feature, rel, edge, created)
        } else {
            self.row_link(feature, rel, edge, created)
        }
    }

    fn column_link(
        &mut self,
        feature: &'static str,
        rel: &'a NewRel,
        edge: &Edge<'a>,
        created: &BTreeSet<VarId>,
    ) -> Result<(Link, Linked<'a>), Error> {
        let (mut before, columns) = self.references(feature, rel, edge, created)?;
        let (item, line, column) = self.written_at(rel.span);
        let at = format!("{line}:{column}: {} {item}", verb(feature));
        let start = self.end_key(rel.from, created, rel.span)?;
        if let Some(check) = Self::end_there(rel.from, &start, created, &at) {
            before.insert(0, check);
        }
        let filled: Vec<String> = columns
            .iter()
            .map(|c| format!("w.{} IS NOT NULL", quote(&c.column)))
            .collect();
        before.push(Before::Check(RowCheck {
            sql: format!(
                "SELECT 1 FROM {HELD_SQL} AS h JOIN main.{} AS w ON {} WHERE h.rowid = ?1 AND ({})",
                quote(edge.table),
                same_key("w", &start),
                filled.join(" OR ")
            ),
            code: format!("{REFUSAL_PREFIX}{feature}"),
            message: format!("{at}: a row of the table {} already holds a {} relationship in its foreign key, and Cypher would add a second one: delete the old relationship first, in a statement of its own, or hold the relationship in an edge table", edge.table, edge.source.rel_type),
        }));
        let set: Vec<String> = columns
            .iter()
            .map(|c| format!("{} = h.{}", quote(&c.column), quote(&c.held)))
            .collect();
        let update = format!(
            "UPDATE OR ABORT main.{} AS w SET {} FROM {HELD_SQL} AS h WHERE h.rowid = ?1 AND {}",
            quote(edge.table),
            set.join(", "),
            same_key("w", &start)
        );
        // no `ON UPDATE` action runs
        let schema = columns
            .iter()
            .filter(|c| self.m.may_be_referenced(edge.table, &c.column))
            .map(|c| {
                let (t, c_text) = (text(edge.table), text(&c.column));
                check_step(refusal(
                    feature,
                    &format!("{at}: a foreign key references the column {} of {}, which holds a relationship and so is not updated: change the row in SQL", c.column, edge.table),
                    &format!(
                        "FROM pragma_table_list AS t, pragma_foreign_key_list(t.name, t.schema) AS f \
                         WHERE t.schema = 'main' AND f.\"table\" = {t} COLLATE NOCASE AND (f.\"to\" = {c_text} COLLATE NOCASE \
                         OR (f.\"to\" IS NULL AND EXISTS (SELECT 1 FROM pragma_table_xinfo({t}, 'main') AS x WHERE x.pk > 0 AND x.name = {c_text} COLLATE NOCASE)))"
                    ),
                ))
            })
            .collect();
        let mut linked = self.folded(feature, rel, edge, &columns, created)?;
        linked.schema = schema;
        Ok((
            Link::Column(Fill {
                feature,
                before,
                table: edge.table.to_owned(),
                update,
                relationship: item,
                line,
                column,
            }),
            linked,
        ))
    }

    fn row_link(
        &mut self,
        feature: &'static str,
        rel: &'a NewRel,
        edge: &Edge<'a>,
        created: &BTreeSet<VarId>,
    ) -> Result<(Link, Linked<'a>), Error> {
        self.feature = feature;
        let source = edge.source;
        let table = edge.table;
        let facts = self.facts(table, &edge.key, rel.span)?;
        let (item, line, column) = self.written_at(rel.span);
        let at = format!("{line}:{column}: {} {item}", verb(feature));
        let start = self.end_key(rel.from, created, rel.span)?;
        let end = self.end_key(rel.to, created, rel.span)?;
        let end_columns: Vec<String> = source
            .from
            .columns
            .iter()
            .chain(&source.to.columns)
            .cloned()
            .collect();
        let repeated = end_columns
            .iter()
            .enumerate()
            .any(|(i, c)| has(&end_columns[..i], c));
        if repeated
            || end_columns.iter().any(|c| {
                !facts
                    .columns
                    .iter()
                    .any(|f| !f.generated && f.name.eq_ignore_ascii_case(c))
            })
        {
            return Err(self.refuse(
                rel.span,
                format!("the columns of {table} that hold the ends of the relationship {} are missing, generated, or shared: correct the mapping, or insert the row in SQL", source.rel_type),
            ));
        }
        let (columns, values) = self.written(
            rel.var,
            table,
            facts,
            &source.properties,
            &rel.properties,
            rel.span,
            &|c| {
                has(&end_columns, c).then(|| {
                    format!("the column {c} of {table} holds an end of the relationship, so it is not written as a property: leave it out")
                })
            },
        )?;
        let mut values = values;
        // an edge table of the open graph holds the type in a column, and the properties the
        // mapping does not list in a JSON column
        let dynamic = self.m.dynamic.get(table);
        let mut kind = None;
        if let Some(name) = self.m.open_kind(rel.source) {
            match facts
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(name))
            {
                Some(c) if !c.generated => kind = Some((c.name.clone(), source.rel_type.clone())),
                _ => {
                    return Err(self.refuse(
                        rel.span,
                        format!("the type column {name} of {table} is missing or generated: correct the mapping, or insert the row in SQL"),
                    ));
                }
            }
        }
        let mut open = None;
        if !rel.open.is_empty() {
            let Some(name) = dynamic.and_then(|d| d.properties.as_ref()) else {
                return Err(self.refuse(rel.span, format!("the table {table} has no JSON column for properties: list them in the mapping")));
            };
            let Some(c) = facts
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(name) && !c.generated)
            else {
                return Err(self.refuse(
                    rel.span,
                    format!("the JSON column {name} of {table} is missing or generated: correct the mapping, or insert the row in SQL"),
                ));
            };
            let (entries, checks) =
                self.open_entries(rel.var, rel.properties.len(), &rel.open, rel.span)?;
            values.extend(checks);
            open = Some(super::Open {
                column: c.name.clone(),
                entries,
                base: None,
            });
        }
        // the columns of the ends, each with the value of the node's row that it takes
        let mut ends: Vec<(String, String)> = Vec::new();
        let mut missing = Vec::new();
        // an end that is a row of a table of the user's is named by its registry row
        let mut registry: Vec<Before> = Vec::new();
        let mut registry_ddl: Vec<Step> = Vec::new();
        let open_edge = self.m.open_kind(rel.source).is_some();
        for (side, alias) in [(&source.from, "x"), (&source.to, "y")] {
            for (c, referenced) in side.columns.iter().zip(&side.referenced) {
                let value = format!("{alias}.{}", quote(referenced));
                missing.push(format!("{value} IS NULL"));
                if open_edge && self.m.is_proxy_end(side) {
                    let (from, on) = (
                        format!(
                            "{HELD_SQL} AS h, main.{} AS x, main.{} AS y",
                            quote(&source.from.table),
                            quote(&source.to.table)
                        ),
                        format!("{} AND {}", same_key("x", &start), same_key("y", &end)),
                    );
                    let lookup = crate::open_graph::proxy_of(&side.table, &value);
                    // the registry row, made when the first relationship needs it
                    registry.push(Before::Run(format!(
                        "INSERT INTO main.{node} (kind, props) SELECT NULL, NULL FROM {from} \
                         WHERE h.rowid = ?1 AND {on} AND {value} IS NOT NULL AND {lookup} IS NULL",
                        node = crate::open_graph::NODE_TABLE
                    )));
                    registry.push(Before::Run(format!(
                        "INSERT INTO main.{reg} (nid, tbl, key) SELECT last_insert_rowid(), {tl}, {value} FROM {from} \
                         WHERE h.rowid = ?1 AND {on} AND {value} IS NOT NULL AND {lookup} IS NULL AND changes() = 1",
                        reg = crate::open_graph::PROXY_TABLE,
                        tl = crate::open_graph::literal(&side.table)
                    )));
                    if !self
                        .m
                        .open
                        .as_ref()
                        .is_some_and(|o| o.proxied.contains(&side.table))
                    {
                        registry_ddl.extend(
                            crate::open_graph::proxy_ddl(&side.table, referenced)
                                .into_iter()
                                .map(|sql| Step::Execute {
                                    sql,
                                    binds: Vec::new(),
                                }),
                        );
                    }
                    ends.push((c.clone(), lookup));
                } else {
                    ends.push((c.clone(), value));
                }
            }
        }
        let tables = format!(
            ", main.{} AS x, main.{} AS y",
            quote(&source.from.table),
            quote(&source.to.table)
        );
        let on = format!("{} AND {}", same_key("x", &start), same_key("y", &end));
        let mut before = Vec::new();
        before.extend(Self::end_there(rel.from, &start, created, &at));
        before.extend(Self::end_there(rel.to, &end, created, &at));
        before.extend(registry);
        before.push(Before::Check(RowCheck {
            sql: format!(
                "SELECT 1 FROM {HELD_SQL} AS h{tables} WHERE h.rowid = ?1 AND {on} AND ({})",
                missing.join(" OR ")
            ),
            code: format!("{REFUSAL_PREFIX}{feature}"),
            message: format!("{at}: a node has no value in a column that the relationship refers to: give the column a value"),
        }));
        // a table that holds one relationship for each pair, or each node, takes no second
        // one where Neo4j would
        for unique in &facts.unique {
            if !unique.iter().any(|c| has(&end_columns, c)) {
                continue;
            }
            let same: Option<Vec<String>> = unique
                .iter()
                .map(|u| {
                    let value = ends
                        .iter()
                        .find(|(c, _)| c.eq_ignore_ascii_case(u))
                        .map(|(_, value)| value.clone())
                        .or_else(|| {
                            columns
                                .iter()
                                .find(|w| w.column.eq_ignore_ascii_case(u))
                                .map(|w| format!("h.{}", quote(&w.held)))
                        })?;
                    Some(format!("w.{} = {value}", quote(u)))
                })
                .collect();
            let Some(same) = same else { continue };
            before.push(Before::Check(RowCheck {
                sql: format!(
                    "SELECT 1 FROM {HELD_SQL} AS h{tables}, main.{} AS w WHERE h.rowid = ?1 AND {on} AND {}",
                    quote(table),
                    same.join(" AND ")
                ),
                code: format!("{REFUSAL_PREFIX}{feature}"),
                message: format!("{at}: the table {table} holds one relationship for each value of ({}), and one is there, so Cypher would add a second one: give the table a key of its own without that constraint, or SET the relationship that is there", unique.join(", ")),
            }));
        }
        for k in &edge.key {
            let Some(c) = facts
                .columns
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(k))
            else {
                return Err(self.refuse(
                    rel.span,
                    format!("the table {table} has no column {k}: correct the key in the mapping"),
                ));
            };
            let rowid = facts.rowid.as_deref() == Some(c.name.as_str());
            let given =
                has(&end_columns, k) || columns.iter().any(|w| w.column.eq_ignore_ascii_case(k));
            if !given && !rowid && c.default.is_none() {
                return Err(self.refuse(
                    rel.span,
                    format!(
                        "the key column {} of {table} is not generated: give it in the pattern",
                        c.name
                    ),
                ));
            }
        }
        for c in &facts.columns {
            if has(&end_columns, &c.name) || columns.iter().any(|w| w.column == c.name) {
                continue;
            }
            let rowid = facts.rowid.as_deref() == Some(c.name.as_str());
            let default = match &c.default {
                _ if c.generated => Some("(it is a generated column)"),
                Some(default) if !rowid => Some(default.as_str()),
                _ => None,
            };
            let mapped = source
                .properties
                .iter()
                .any(|p| p.column.eq_ignore_ascii_case(&c.name));
            if let Some(default) = default
                && mapped
            {
                self.notices.push(Notice::ColumnDefault {
                    table: table.to_owned(),
                    column: c.name.clone(),
                    default: default.to_owned(),
                });
            }
        }
        let key: Vec<(String, String)> = edge
            .key
            .iter()
            .enumerate()
            .map(|(i, k)| (k.clone(), held_key(rel.var, i)))
            .collect();
        // the row is there once with what was written, and is one relationship, between the
        // two nodes
        let mut holds = vec![same_key("w", &key)];
        holds.extend(columns.iter().map(Written::kept));
        holds.extend(open.iter().flat_map(|o| o.kept()));
        let (from, _) = joined(edge);
        let row = holds.join(" AND ");
        let fix = format!(
            "{at}: the table {table} does not hold the relationship that the statement created, with what was written, as one relationship between its two nodes: a trigger, a column's type, or a column that is not unique changed it"
        );
        let condition = format!(
            "(SELECT count(*) FROM {from} WHERE {}) <> 1 \
             OR (SELECT count(*) FROM {from} WHERE {row} AND {} AND {}) <> 1",
            same_key("w", &key),
            same_key("a", &start),
            same_key("b", &end)
        );
        let read_back = read_back(feature, &fix, &condition);
        let held = key.iter().map(|(_, h)| h.clone()).collect();
        let insert = Insert {
            feature,
            table: table.to_owned(),
            columns,
            key: key.clone(),
            node: item,
            line,
            column,
            before,
            ends: Some(Ends {
                columns: ends,
                tables,
                on,
            }),
            fills: Vec::new(),
            relationships: 0,
            kind,
            open,
            sql: Default::default(),
        };
        Ok((
            Link::Row(insert),
            Linked {
                rel,
                table: table.to_owned(),
                key,
                held,
                schema: registry_ddl,
                values,
                read_back,
                fix,
                condition,
                notices: Vec::new(),
            },
        ))
    }
}
