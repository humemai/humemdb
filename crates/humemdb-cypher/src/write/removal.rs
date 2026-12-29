//! `DELETE` and `DETACH DELETE` (#48).
//!
//! The `DELETE` clauses of a statement are its last writing clauses, so they remove one set. The
//! program puts that set in the temporary table [`GONE`]: the nodes and relationships that the
//! clauses name, and for `DETACH DELETE` every relationship of its nodes. Then it checks, as
//! Neo4j does at the commit, that no relationship of a removed node is left out of the set
//! ([`Step::Guard`]). A first [`Step::Delete`] removes the relationships (a row of an edge
//! table, or the columns of a foreign key, which become null), a check holds that no row still
//! refers to a node of the set, and a second one removes the nodes. Every change must change
//! exactly the rows of the set, and after all writes they are checked again.
//!
//! A change that the schema would add to this is refused before anything runs: an `ON DELETE`
//! action that reaches a table of the graph that the statement does not clear itself.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    HELD_SQL, Host, Stopped, Writer, check_step, execute_step, has, names_node, own_end, refusal,
    text,
};
use crate::mapping::{End, NodeSource, RelationshipOrigin, RelationshipSource, TableFacts};
use crate::render::quote;
use crate::resolve::{DELETE, DETACH_DELETE, DeleteTarget, VarId, VarKind};
use crate::syntax::Span;
use crate::{Error, Step};

/// The temporary table of the rows that the `DELETE`s of a statement remove. The program
/// creates it and drops it again, as it does [`HELD`](super::HELD).
pub const GONE: &str = "humemdb_gone";

const GONE_SQL: &str = "temp.\"humemdb_gone\"";

/// The Neo4j code of a delete that leaves relationships behind.
const CONSTRAINT: &str = "Neo.ClientError.Schema.ConstraintValidationFailed";

/// Changes of one [`Step::Delete`], in the order to run them.
#[derive(Debug, Clone, PartialEq)]
pub struct Delete {
    /// A query of one row: how many nodes and how many relationships the statement deletes,
    /// where this step counts them.
    pub counted: Option<String>,
    pub removals: Vec<Removal>,
}

/// One statement that removes rows of a table, or empties the columns of a foreign key.
#[derive(Debug, Clone, PartialEq)]
pub struct Removal {
    /// A query of one row: how many rows the statement must change.
    pub expected: String,
    pub sql: String,
    /// A query that returns a row when one of those rows is still there.
    pub left: String,
    pub table: String,
    /// The support matrix id of the clause, and the clause as written with where it is, for
    /// messages.
    pub feature: &'static str,
    pub clause: String,
    pub line: usize,
    pub column: usize,
}

/// Run the changes of one [`Step::Delete`], each as one statement that must change the rows it
/// counted before and leave none of them. Returns what the step counts.
pub fn delete<H: Host>(
    host: &mut H,
    delete: &Delete,
) -> Result<super::Counters, Stopped<H::Error>> {
    let mut counters = super::Counters::default();
    if let Some(sql) = &delete.counted {
        let rows = host.rows(sql, &[]).map_err(Stopped::Failed)?;
        let count = |i: usize| {
            rows.first()
                .and_then(|r| r.get(i))
                .and_then(H::as_integer)
                .and_then(|n| u64::try_from(n).ok())
                .unwrap_or(0)
        };
        counters.nodes_deleted = count(0);
        counters.relationships_deleted = count(1);
    }
    for r in &delete.removals {
        let refused = |why: String| Stopped::Refused {
            feature: r.feature,
            fix: format!("{}:{}: {}: {why}", r.line, r.column, r.clause),
        };
        let expected = host
            .rows(&r.expected, &[])
            .map_err(Stopped::Failed)?
            .first()
            .and_then(|row| row.first())
            .and_then(H::as_integer)
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| refused("the rows to delete could not be counted".to_owned()))?;
        if expected == 0 {
            continue;
        }
        host.rows(&r.sql, &[]).map_err(|error| Stopped::Write {
            error,
            clause: r.clause.clone(),
            line: r.line,
            column: r.column,
        })?;
        let changed = host.changes();
        if changed != expected {
            return Err(refused(format!(
                "the statement changed {changed} rows of the table {} where it must change {expected}: a trigger may have skipped or removed one; check the table's triggers",
                r.table
            )));
        }
        if !host.rows(&r.left, &[]).map_err(Stopped::Failed)?.is_empty() {
            return Err(refused(format!(
                "a row of the table {} that the statement deleted is still there: check the table's triggers",
                r.table
            )));
        }
    }
    Ok(counters)
}

/// The `DELETE`s of a statement, compiled.
#[derive(Debug, Default)]
pub(super) struct Compiled {
    /// Checks of the schema, before the first write.
    pub before: Vec<Step>,
    /// What runs after the other writes.
    pub steps: Vec<Step>,
    /// Checks after all writes: what the statement removed is gone.
    pub after: Vec<Step>,
    pub notices: Vec<Step>,
    /// What empties [`GONE`] again, after the notices.
    pub end: Vec<Step>,
    /// The tables that the statement changes.
    pub tables: BTreeSet<String>,
}

/// One `DELETE` clause as the resolver gives it.
pub(super) struct Clause<'a> {
    pub detach: bool,
    pub targets: &'a [DeleteTarget],
    pub span: Span,
}

/// The held column with the id of a variable that a `DELETE` names.
pub(super) fn held_id(v: VarId) -> String {
    format!("d{v}")
}

/// Where a statement names a table of the graph.
#[derive(Debug, Clone)]
struct At {
    feature: &'static str,
    clause: String,
    span: Span,
}

/// A relationship source with the table that holds it and the columns that tell its rows apart:
/// the key of an edge table, or the key of the node table of a foreign key.
#[derive(Clone)]
pub(super) struct Edge<'a> {
    mapping: &'a crate::mapping::Mapping,
    pub index: usize,
    pub source: &'a RelationshipSource,
    pub table: &'a str,
    pub key: Vec<String>,
    /// The node source of the table, for a foreign key.
    pub holder: Option<usize>,
}

impl<'a> Edge<'a> {
    /// Its number in [`GONE`]; a node source has its own index, which is 0 or more.
    fn code(&self) -> i64 {
        -(self.index as i64) - 1
    }

    /// The columns by which the id of a relationship names its row, in the id's order.
    fn id_columns(&self) -> &'a [String] {
        match &self.source.origin {
            RelationshipOrigin::Table { key, .. } => key,
            RelationshipOrigin::ForeignKey { .. } => &self.source.from.columns,
        }
    }
}

fn columns(alias: &str, names: &[String]) -> String {
    names
        .iter()
        .map(|c| format!("{alias}.{}", quote(c)))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The columns `k0` and on of [`GONE`] that a key of `n` columns fills.
fn slots(n: usize) -> String {
    (0..n)
        .map(|i| format!("\"k{i}\""))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Compare an edge with a key after its node has gone. The temporary key
/// column has no declared type or collation. Restore the parent's comparison
/// for mixed types without converting blobs or non-numeric text to numbers.
fn references_gone(
    m: &crate::mapping::Mapping,
    child: (&str, &str),
    parent: (&str, &str),
    slot: usize,
) -> String {
    use crate::mapping::Affinity::*;
    let key = format!("g.\"k{slot}\"");
    let reference = super::reference_sql(m, child, parent, "w");
    let by = crate::render::collation_name(&m.collation(parent.0, parent.1));
    // Keep the temporary primary key indexable. Normalize the reference
    // alone. A numeric cast by itself would also turn '1x' into 1.
    let value = match (m.affinity(parent), m.affinity(child)) {
        (Some(Text), Some(Blob | Integer | Numeric | Real)) => format!(
            "CASE WHEN typeof({reference}) IN ('integer','real') THEN CAST({reference} AS TEXT) ELSE {reference} END"
        ),
        (Some(Integer | Real | Numeric), Some(Text | Blob)) => {
            format!(
                "CASE WHEN typeof({reference}) = 'text' AND CAST({reference} AS NUMERIC) = +{reference} THEN CAST({reference} AS NUMERIC) ELSE {reference} END"
            )
        }
        _ => reference,
    };
    format!("{key} COLLATE {by} = {value}")
}

/// The row `alias` of a table is the entry `g` of [`GONE`], by the key columns `key`.
fn is_entry(g: &str, alias: &str, key: &[String]) -> String {
    key.iter()
        .enumerate()
        .map(|(i, c)| {
            let c = quote(c);
            format!("{alias}.{c} = {g}.\"k{i}\" AND {alias}.{c} = {g}.\"k{i}\" COLLATE BINARY")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// The entry `g` of [`GONE`] with the code `code` is the row `alias`, found by the index of
/// [`GONE`].
fn entry_of(g: &str, code: i64, alias: &str, key: &[String]) -> String {
    let same: Vec<String> = key
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{g}.\"k{i}\" = {alias}.{}", quote(c)))
        .collect();
    format!("{g}.\"s\" = {code} AND {}", same.join(" AND "))
}

/// The tables and conditions of the relationships of `edge`: the row `w` that holds one, and
/// the nodes `a` and `b` at its ends, joined as a `MATCH` joins them. For a foreign key the
/// holder is the node at the start. Returns the `FROM`, and the aliases of the two ends.
pub(super) fn joined(edge: &Edge<'_>) -> (String, [&'static str; 2]) {
    let foreign_key = edge.holder.is_some();
    let start = if foreign_key { "w" } else { "a" };
    let on = |end: &End, alias: &str| -> Vec<String> {
        // an end of the open graph's edge table that is a row of a table of the user's: named by
        // its registry row, which the key of the row is read from and found by
        if edge.table == crate::open_graph::EDGE_TABLE && end.table != crate::open_graph::NODE_TABLE
        {
            let (c, r) = (quote(&end.columns[0]), quote(&end.referenced[0]));
            return vec![
                format!(
                    "{alias}.{r} = (SELECT key FROM {} WHERE nid = w.{c})",
                    crate::open_graph::PROXY_TABLE
                ),
                format!(
                    "w.{c} = {}",
                    crate::open_graph::proxy_of(&end.table, &format!("{alias}.{r}"))
                ),
            ];
        }
        end.columns
            .iter()
            .zip(&end.referenced)
            .filter(|(c, r)| !(alias == "w" && c == r))
            .map(|(c, r)| {
                let reference =
                    super::reference_sql(edge.mapping, (edge.table, c), (&end.table, r), "w");
                format!("{alias}.{} = {reference}", quote(r))
            })
            .collect()
    };
    let mut from = format!("main.{} AS w", quote(edge.table));
    let s = edge.source;
    if !foreign_key {
        from.push_str(&format!(
            " JOIN main.{} AS a ON {}",
            quote(&s.from.table),
            on(&s.from, "a").join(" AND ")
        ));
    }
    let mut on_b = on(&s.to, "b");
    // the open graph's edge table holds every type: a row is of this one only when its kind says so
    if edge.table == crate::open_graph::EDGE_TABLE && !s.rel_type.is_empty() {
        on_b.push(format!(
            "w.{} = '{}'",
            quote(crate::open_graph::KIND),
            s.rel_type.replace('\'', "''")
        ));
    }
    from.push_str(&format!(
        " JOIN main.{} AS b ON {}",
        quote(&s.to.table),
        on_b.join(" AND ")
    ));
    (from, [start, "b"])
}

impl<'a> Writer<'a> {
    fn gone_refusal(&self, at: &At, why: &str, rest: &str) -> Step {
        let (line, column) = at.span.line_column(self.text);
        check_step(refusal(
            at.feature,
            &format!("{line}:{column}: {}: {why}", at.clause),
            rest,
        ))
    }

    fn at(&self, feature: &'static str, span: Span) -> At {
        let clause = self
            .text
            .get(span.start..span.end)
            .unwrap_or("DELETE")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        At {
            feature,
            clause,
            span,
        }
    }

    /// The node table of node source `n`, which a `DELETE` removes rows of: an ordinary table
    /// of its own, with a key that something keeps unique.
    fn doomed_node(
        &mut self,
        n: usize,
        at: &At,
    ) -> Result<(&'a NodeSource, &'a TableFacts), Error> {
        let m = self.m;
        let node = &m.nodes[n];
        self.feature = at.feature;
        let facts = self.facts(&node.table, &node.key, at.span)?;
        let twice = m
            .nodes
            .iter()
            .enumerate()
            .any(|(i, o)| i != n && o.table.eq_ignore_ascii_case(&node.table));
        let edge = m.relationships.iter().any(|r| {
            matches!(&r.origin, RelationshipOrigin::Table { table, .. } if table.eq_ignore_ascii_case(&node.table))
        });
        if twice || edge {
            return Err(self.refuse(
                at.span,
                format!("the table {} holds more than nodes of one kind in the mapping, so a deleted row would remove something that the statement does not name: delete it in SQL", node.table),
            ));
        }
        if let Some(missing) = node
            .key
            .iter()
            .find(|k| !facts.columns.iter().any(|c| c.name.eq_ignore_ascii_case(k)))
        {
            return Err(self.refuse(
                at.span,
                format!(
                    "the table {} has no column {missing}: correct the key in the mapping",
                    node.table
                ),
            ));
        }
        Ok((node, facts))
    }

    /// The relationship source `j` as the table that holds it.
    fn edge(&self, j: usize, feature: &'static str, span: Span) -> Result<Edge<'a>, Error> {
        let m = self.m;
        let source = &m.relationships[j];
        match &source.origin {
            RelationshipOrigin::Table { table, key } => Ok(Edge {
                mapping: m,
                index: j,
                source,
                table,
                key: key.clone(),
                holder: None,
            }),
            RelationshipOrigin::ForeignKey { table } => {
                let holder = m
                    .node_of(table)
                    .filter(|&n| own_end(&source.from, &m.nodes[n]));
                let Some(n) = holder else {
                    return Err(crate::syntax::refuse_with(
                        self.text,
                        feature,
                        span,
                        format!(
                            "the foreign key relationship {} of {table} does not start at its own row by the key of {table}: change the row in SQL",
                            source.rel_type
                        ),
                    )
                    .into());
                };
                Ok(Edge {
                    mapping: m,
                    index: j,
                    source,
                    table,
                    key: m.nodes[n].key.clone(),
                    holder: Some(n),
                })
            }
        }
    }

    /// The relationship source `j`, whose relationships a statement writes: its rows or its
    /// columns are its own, so that writing it changes nothing else of the graph.
    pub(super) fn writable_edge(
        &mut self,
        j: usize,
        feature: &'static str,
        span: Span,
    ) -> Result<Edge<'a>, Error> {
        let m = self.m;
        let edge = self.edge(j, feature, span)?;
        self.feature = feature;
        let facts = self.facts(edge.table, &edge.key, span)?;
        let rel_type = &edge.source.rel_type;
        let table = edge.table;
        let Some(holder) = edge.holder else {
            // the sources of the open graph's edge table are one type each, and a row is of one
            let shared = m.open_kind(j).is_none()
                && m.relationships.iter().enumerate().any(|(i, r)| {
                    let (RelationshipOrigin::Table { table: t, .. }
                    | RelationshipOrigin::ForeignKey { table: t }) = &r.origin;
                    i != j && t.eq_ignore_ascii_case(table)
                });
            if shared || m.node_of(table).is_some() {
                return Err(self.refuse(
                    span,
                    format!("a row of the table {table} is more than one relationship of the type {rel_type} in the mapping, so writing it would change something that the statement does not name: write the row in SQL"),
                ));
            }
            return Ok(edge);
        };
        let node = &m.nodes[holder];
        for c in &edge.source.to.columns {
            let Some(column) = facts
                .columns
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(c))
            else {
                return Err(self.refuse(
                    span,
                    format!("the table {table} has no column {c}: correct the mapping"),
                ));
            };
            let shared = m.relationships.iter().enumerate().any(|(i, r)| {
                let (RelationshipOrigin::Table { table: t, .. }
                | RelationshipOrigin::ForeignKey { table: t }) = &r.origin;
                if i == j || !t.eq_ignore_ascii_case(table) {
                    return false;
                }
                let own = |e: &End| own_end(e, node);
                [&r.from, &r.to]
                    .into_iter()
                    .any(|e| !own(e) && has(&e.columns, c))
            });
            // a relationship that refers to the column would go with its value
            let referred = m
                .relationships
                .iter()
                .flat_map(|r| [&r.from, &r.to])
                .any(|e| e.table.eq_ignore_ascii_case(table) && has(&e.referenced, c));
            if has(&node.key, c) || shared || referred || column.generated {
                return Err(self.refuse(
                    span,
                    format!("the column {c} of {table} holds the relationship {rel_type} and is also a key, a generated column, or part of another relationship, so it is not written: change the row in SQL"),
                ));
            }
        }
        Ok(edge)
    }

    /// Compile the `DELETE` clauses of a statement.
    pub(super) fn deletes(&mut self, clauses: &[Clause<'_>]) -> Result<Compiled, Error> {
        let m = self.m;
        let b = self.typer.b;
        let mut out = Compiled::default();
        let Some(first) = clauses.first() else {
            return Ok(out);
        };
        let feature = |detach: bool| if detach { DETACH_DELETE } else { DELETE };
        let whole = self.at(feature(first.detach), first.span);
        // the node sources that are named, with whether a `DETACH DELETE` names them and where
        let mut nodes: BTreeMap<usize, (bool, bool, At)> = BTreeMap::new();
        // the relationship sources that lose relationships
        let mut edges: BTreeMap<usize, At> = BTreeMap::new();
        let mut targets: Vec<(&DeleteTarget, bool, At)> = Vec::new();
        for c in clauses {
            let at = self.at(feature(c.detach), c.span);
            for t in c.targets {
                match &b.vars[t.var].kind {
                    VarKind::Node { labels } => {
                        for &n in labels {
                            let e = nodes.entry(n).or_insert((false, false, at.clone()));
                            if c.detach {
                                e.0 = true;
                            } else {
                                e.1 = true;
                            }
                        }
                    }
                    VarKind::Relationship { sources, .. } => {
                        for &j in sources {
                            edges.entry(j).or_insert_with(|| at.clone());
                        }
                        // the id of a relationship over several sources names its type and
                        // table only
                        // (but for the sources of the open graph's edge table, where the key
                        // says which row it is)
                        for (i, &a) in sources.iter().enumerate() {
                            let name = |j: usize| {
                                let r = &m.relationships[j];
                                let (RelationshipOrigin::Table { table, .. }
                                | RelationshipOrigin::ForeignKey { table }) = &r.origin;
                                (r.rel_type.as_str(), table.to_ascii_lowercase())
                            };
                            if sources[i + 1..].iter().any(|&b| {
                                name(a) == name(b)
                                    && (m.open_kind(a).is_none() || m.open_kind(b).is_none())
                            }) {
                                self.feature = at.feature;
                                return Err(self.refuse(
                                    t.span,
                                    "two relationships of one type are held by one table, which a DELETE cannot tell apart: name the labels at both ends".to_owned(),
                                ));
                            }
                        }
                    }
                    VarKind::Value(_) => {}
                }
                targets.push((t, c.detach, at.clone()));
            }
        }
        // every relationship of a node that `DETACH DELETE` names
        for (j, r) in m.relationships.iter().enumerate() {
            for (&n, (detach, _, at)) in &nodes {
                let table = &m.nodes[n].table;
                if *detach
                    && [&r.from, &r.to]
                        .iter()
                        .any(|e| e.table.eq_ignore_ascii_case(table))
                {
                    edges.entry(j).or_insert_with(|| at.clone());
                }
            }
        }
        let mut doomed_nodes: BTreeMap<usize, (&'a NodeSource, At)> = BTreeMap::new();
        for (&n, (_, _, at)) in &nodes {
            let (node, _) = self.doomed_node(n, at)?;
            doomed_nodes.insert(n, (node, at.clone()));
        }
        let mut doomed: BTreeMap<usize, (Edge<'a>, At)> = BTreeMap::new();
        for (&j, at) in &edges {
            doomed.insert(j, (self.writable_edge(j, at.feature, at.span)?, at.clone()));
        }
        let width = doomed_nodes
            .values()
            .map(|(n, _)| n.key.len())
            .chain(doomed.values().map(|(e, _)| e.key.len()))
            .max()
            .unwrap_or(1)
            .max(1);

        self.schema_checks(&doomed_nodes, &doomed, &whole, &mut out);

        // a type that the statement also creates has sources for tables that no relationship
        // has joined yet: the queries below read the registry, which may not be there
        let reads_registry = (0..m.relationships.len()).any(|j| {
            let r = &m.relationships[j];
            m.open_kind(j).is_some() && [&r.from, &r.to].iter().any(|e| m.is_proxy_end(e))
        });
        if reads_registry && m.open.as_ref().is_some_and(|o| !o.registry) {
            out.before
                .push(execute_step(crate::open_graph::registry_ddl()));
        }

        // rows whose key is null would read as no target
        let mut keyed: BTreeMap<&str, (&[String], At)> = BTreeMap::new();
        for (node, at) in doomed_nodes.values() {
            keyed.insert(&node.table, (&node.key, at.clone()));
        }
        for (edge, at) in doomed.values() {
            keyed.insert(edge.table, (edge.id_columns(), at.clone()));
        }
        for (table, (key, at)) in &keyed {
            let null: Vec<String> = key
                .iter()
                .map(|k| format!("{} IS NULL", quote(k)))
                .collect();
            out.before.push(self.gone_refusal(
                at,
                &format!("the table {table} holds a row whose key is null, which a write cannot address: give every row a key"),
                &format!("FROM main.{} WHERE {}", quote(table), null.join(" OR ")),
            ));
        }

        let names: Vec<String> = (0..width).map(|i| format!("\"k{i}\"")).collect();
        out.steps.push(Step::Gone {
            columns: format!(
                "\"s\", {}, \"d\", PRIMARY KEY (\"s\", {})",
                names.join(", "),
                names.join(", ")
            ),
        });
        // `INSERT` into the set the rows of the columns `key` that `rest` gives
        let insert = |code: i64, alias: &str, key: &[String], detach: bool, rest: &str| {
            let mut values = vec![code.to_string()];
            values.extend(key.iter().map(|k| format!("{alias}.{}", quote(k))));
            values.extend((key.len()..width).map(|_| "0".to_owned()));
            values.push(i64::from(detach).to_string());
            execute_step(format!(
                "INSERT OR IGNORE INTO {GONE_SQL} (\"s\", {}, \"d\") SELECT {} {rest}",
                slots(width),
                values.join(", ")
            ))
        };
        // what the clauses name; `DETACH DELETE` first, since a row keeps its first entry
        targets.sort_by_key(|(_, detach, _)| !detach);
        for (t, detach, at) in &targets {
            let held = format!("h.{}", quote(&held_id(t.var)));
            let mut sources: Vec<Candidate> = Vec::new();
            match &b.vars[t.var].kind {
                VarKind::Node { labels } => {
                    for &n in labels {
                        let node = &m.nodes[n];
                        let tag = if labels.len() > 1 {
                            Some(vec![node.table.clone()])
                        } else if node.key.len() > 1 {
                            Some(Vec::new())
                        } else {
                            None
                        };
                        sources.push(Candidate {
                            table: node.table.clone(),
                            id: node.key.clone(),
                            key: node.key.clone(),
                            code: n as i64,
                            tag,
                        });
                    }
                }
                VarKind::Relationship {
                    sources: choices, ..
                } => {
                    for &j in choices {
                        let Some((edge, _)) = doomed.get(&j) else {
                            continue;
                        };
                        // the id of a foreign key relationship holds the columns of its start
                        let id = edge.id_columns().to_vec();
                        let plain = choices.len() == 1 && edge.holder.is_none() && id.len() == 1;
                        let tag = (!plain)
                            .then(|| vec![edge.source.rel_type.clone(), edge.table.to_owned()]);
                        sources.push(Candidate {
                            table: edge.table.to_owned(),
                            id,
                            key: edge.key.clone(),
                            code: edge.code(),
                            tag,
                        });
                    }
                }
                VarKind::Value(_) => continue,
            }
            let mut missing = vec![format!("{held} IS NOT NULL")];
            for Candidate {
                table,
                id,
                key,
                code,
                tag,
            } in &sources
            {
                let same = match tag {
                    None => format!(
                        "w.{c} = {held} AND w.{c} = {held} COLLATE BINARY",
                        c = quote(&id[0])
                    ),
                    Some(tag) => {
                        let part = |i: usize| format!("json_extract({held}, '$[{i}]')");
                        // the open graph's source with no type has no type to compare: the
                        // held id has the row's own, and the table and the key find the row
                        let mut same: Vec<String> = tag
                            .iter()
                            .enumerate()
                            .filter(|(_, t)| !t.is_empty())
                            .map(|(i, t)| format!("{} = {}", part(i), text(t)))
                            .collect();
                        for (i, c) in id.iter().enumerate() {
                            let (i, c) = (i + tag.len(), quote(c));
                            same.push(format!(
                                "json_type({held}, '$[{i}]') IN ('integer', 'text', 'object') AND w.{c} = {v} AND w.{c} = {v} COLLATE BINARY",
                                v = crate::render::key_part(&held, i)
                            ));
                        }
                        same.join(" AND ")
                    }
                };
                let table = format!("main.{}", quote(table));
                out.steps.push(insert(
                    *code,
                    "w",
                    key,
                    *detach && *code >= 0,
                    &format!("FROM {HELD_SQL} AS h JOIN {table} AS w ON {same}"),
                ));
                missing.push(format!(
                    "NOT EXISTS (SELECT 1 FROM {table} AS w WHERE {same})"
                ));
            }
            out.steps.push(self.gone_refusal(
                at,
                "a node or relationship that the statement matched cannot be found by its key: check the table's triggers and key columns, or delete it in SQL",
                &format!("FROM {HELD_SQL} AS h WHERE {}", missing.join(" AND ")),
            ));
        }
        // the relationships of the nodes of `DETACH DELETE`
        for (edge, _) in doomed.values() {
            let (from, ends) = joined(edge);
            // the source of the open graph with no type reaches every row that touches a node
            // of the open graph, a relationship to a row of a declared table included, so the
            // sources that join such a row are not asked for it again
            let touches_proxy = m.open.is_some()
                && edge.table == crate::open_graph::EDGE_TABLE
                && [&edge.source.from, &edge.source.to]
                    .iter()
                    .any(|e| e.table != crate::open_graph::NODE_TABLE);
            for (end, alias) in [&edge.source.from, &edge.source.to].into_iter().zip(ends) {
                for (&n, (node, _)) in &doomed_nodes {
                    if !nodes[&n].0 || !end.table.eq_ignore_ascii_case(&node.table) {
                        continue;
                    }
                    if touches_proxy && end.table == crate::open_graph::NODE_TABLE {
                        continue;
                    }
                    out.steps.push(insert(
                        edge.code(),
                        "w",
                        &edge.key,
                        false,
                        &format!(
                            "FROM {from} JOIN {GONE_SQL} AS g ON g.\"s\" = {n} AND g.\"d\" = 1 AND {}",
                            is_entry("g", alias, &node.key)
                        ),
                    ));
                }
            }
        }
        // one row is one relationship, or removing it would remove more
        for (edge, at) in doomed.values() {
            let (from, _) = joined(edge);
            out.steps.push(self.gone_refusal(
                at,
                &format!("a row of the table {} is more than one relationship, since a column it refers to is not unique: make that column unique, or delete the row in SQL", edge.table),
                &format!(
                    "FROM {from} JOIN {GONE_SQL} AS g ON {} GROUP BY {} HAVING count(*) > 1",
                    entry_of("g", edge.code(), "w", &edge.key),
                    columns("w", &edge.key)
                ),
            ));
        }
        // the codes of the sources of the open graph's edge table: they share its rows, so a row
        // that one of them lists is deleted whichever of them finds it
        let open_codes: Vec<i64> = doomed
            .values()
            .filter(|(e, _)| e.holder.is_none() && e.table == crate::open_graph::EDGE_TABLE)
            .map(|(e, _)| e.code())
            .collect();
        // Neo4j's check at the commit: no relationship of a removed node is left
        for (&n, (node, at)) in &doomed_nodes {
            if !nodes[&n].1 {
                continue;
            }
            for (j, r) in m.relationships.iter().enumerate() {
                for (i, end) in [&r.from, &r.to].into_iter().enumerate() {
                    if !end.table.eq_ignore_ascii_case(&node.table) {
                        continue;
                    }
                    let edge = self.edge(j, at.feature, at.span)?;
                    let (from, ends) = joined(&edge);
                    let mut rest = format!(
                        "FROM {from} JOIN {GONE_SQL} AS g ON g.\"s\" = {n} AND g.\"d\" = 0 AND {}",
                        is_entry("g", ends[i], &node.key)
                    );
                    let listed = if m.open_kind(j).is_some() {
                        open_codes.clone()
                    } else if doomed.contains_key(&j) {
                        vec![edge.code()]
                    } else {
                        Vec::new()
                    };
                    for (n, &code) in listed.iter().enumerate() {
                        rest.push_str(&format!(
                            " {} NOT EXISTS (SELECT 1 FROM {GONE_SQL} AS r WHERE {})",
                            if n == 0 { "WHERE" } else { "AND" },
                            entry_of("r", code, "w", &edge.key)
                        ));
                    }
                    // the open graph's source with no type stands for any
                    let of_type = if r.rel_type.is_empty() {
                        String::new()
                    } else {
                        format!(" of the type {}", r.rel_type)
                    };
                    let message = format!(
                        "cannot delete a node of the table {}, because it still has relationships{of_type}: delete them in the statement, or use DETACH DELETE",
                        node.table
                    );
                    out.steps.push(Step::Guard {
                        sql: format!(
                            "SELECT {}, {} {rest} LIMIT 1",
                            text(CONSTRAINT),
                            text(&message)
                        ),
                        feature: at.feature,
                        fix: format!(
                            "{message}. Neo4j checks this at the commit, so in a block it would let a later statement delete them; HumemDB checks at the end of each statement"
                        ),
                    });
                }
            }
        }
        self.required_checks(&doomed, &mut out);
        let order = self.order(&doomed_nodes, &doomed, &whole)?;
        let rows = |code: i64, key: &[String]| {
            format!(
                "SELECT {} FROM {GONE_SQL} WHERE \"s\" = {code}",
                slots(key.len())
            )
        };
        // the rows of the set that are still there
        let still = |code: i64, table: &str, key: &[String], and: &str| {
            format!(
                "SELECT 1 FROM {GONE_SQL} AS g JOIN main.{} AS w ON {} WHERE g.\"s\" = {code}{and} LIMIT 1",
                quote(table),
                is_entry("g", "w", key)
            )
        };
        let removal = |at: &At, table: &str, expected: &str, sql: String, left: String| {
            let (line, column) = at.span.line_column(self.text);
            Removal {
                expected: format!("SELECT count(*) FROM ({expected})"),
                sql,
                left,
                table: table.to_owned(),
                feature: at.feature,
                clause: at.clause.clone(),
                line,
                column,
            }
        };
        let mut relationships = Vec::new();
        // edge tables first, then the columns of foreign keys
        // the sources of the open graph's edge table share its rows (one row may be found by
        // several, as the relationship between two declared rows is by each of their ends), so
        // they are removed together and a row is counted once
        let mut open_done = false;
        for (edge, at) in doomed.values().filter(|(e, _)| e.holder.is_none()) {
            let (in_set, left) = if open_codes.len() > 1
                && edge.table == crate::open_graph::EDGE_TABLE
            {
                if std::mem::replace(&mut open_done, true) {
                    continue;
                }
                let list = open_codes
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                (
                    format!(
                        "SELECT DISTINCT {} FROM {GONE_SQL} WHERE \"s\" IN ({list})",
                        slots(edge.key.len())
                    ),
                    format!(
                        "SELECT 1 FROM {GONE_SQL} AS g JOIN main.{} AS w ON {} WHERE g.\"s\" IN ({list}) LIMIT 1",
                        quote(edge.table),
                        is_entry("g", "w", &edge.key)
                    ),
                )
            } else {
                (
                    rows(edge.code(), &edge.key),
                    still(edge.code(), edge.table, &edge.key, ""),
                )
            };
            relationships.push(removal(
                at,
                edge.table,
                &in_set,
                format!(
                    "DELETE FROM main.{} WHERE ({}) IN ({in_set})",
                    quote(edge.table),
                    columns_bare(&edge.key)
                ),
                left,
            ));
        }
        for (edge, at) in doomed.values() {
            let Some(holder) = edge.holder else { continue };
            // a row that goes anyway keeps its columns, where the tables can be removed in
            // an order that its reference allows
            let skip = order.skipped.contains(&edge.index);
            let mut in_set = rows(edge.code(), &edge.key);
            let mut and = String::new();
            if skip {
                in_set.push_str(&format!(" EXCEPT {}", rows(holder as i64, &edge.key)));
                and = format!(
                    " AND NOT EXISTS (SELECT 1 FROM {GONE_SQL} AS n WHERE {})",
                    entry_of("n", holder as i64, "w", &edge.key)
                );
            }
            let to = &edge.source.to.columns;
            let empty: Vec<String> = to.iter().map(|c| format!("{} = NULL", quote(c))).collect();
            let filled: Vec<String> = to
                .iter()
                .map(|c| format!("w.{} IS NOT NULL", quote(c)))
                .collect();
            and.push_str(&format!(" AND ({})", filled.join(" OR ")));
            relationships.push(removal(
                at,
                edge.table,
                &in_set,
                format!(
                    "UPDATE OR ABORT main.{} SET {} WHERE ({}) IN ({in_set})",
                    quote(edge.table),
                    empty.join(", "),
                    columns_bare(&edge.key)
                ),
                still(edge.code(), edge.table, &edge.key, &and),
            ));
        }
        let mut removed = Vec::new();
        for n in &order.nodes {
            let (node, at) = &doomed_nodes[n];
            let in_set = rows(*n as i64, &node.key);
            removed.push(removal(
                at,
                &node.table,
                &in_set,
                format!(
                    "DELETE FROM main.{} WHERE ({}) IN ({in_set})",
                    quote(&node.table),
                    columns_bare(&node.key)
                ),
                still(*n as i64, &node.table, &node.key, ""),
            ));
        }
        // what is gone stays gone to the end of the statement
        for r in relationships.iter().chain(&removed) {
            out.after.push(check_step(refusal(
                r.feature,
                &format!("{}:{}: {}: a row of the table {} that the statement deleted is there again: check the table's triggers", r.line, r.column, r.clause, r.table),
                &format!("FROM ({})", r.left),
            )));
        }
        out.steps.push(Step::Delete(Delete {
            counted: Some(if open_codes.len() > 1 {
                // a row of the open graph's edge table that several sources found is one
                // relationship (its key is one column)
                let list = open_codes
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "SELECT count(*) FILTER (WHERE \"s\" >= 0), count(*) FILTER (WHERE \"s\" < 0 AND \"s\" NOT IN ({list})) + count(DISTINCT \"k0\") FILTER (WHERE \"s\" IN ({list})) FROM {GONE_SQL}"
                )
            } else {
                format!(
                    "SELECT count(*) FILTER (WHERE \"s\" >= 0), count(*) FILTER (WHERE \"s\" < 0) FROM {GONE_SQL}"
                )
            }),
            removals: relationships,
        }));
        // no row refers to a node that goes: the database's actions would change it, or it
        // would be left dangling
        for (&n, (node, at)) in &doomed_nodes {
            for (j, r) in m.relationships.iter().enumerate() {
                for (i, end) in [&r.from, &r.to].into_iter().enumerate() {
                    let foreign_key = matches!(r.origin, RelationshipOrigin::ForeignKey { .. });
                    if !end.table.eq_ignore_ascii_case(&node.table) || (foreign_key && i == 0) {
                        continue;
                    }
                    let edge = self.edge(j, at.feature, at.span)?;
                    let Some(on) = names_node(m, j, end, |c| format!("x.{}", quote(c)), "w") else {
                        continue;
                    };
                    let mut rest = format!(
                        "FROM {GONE_SQL} AS g JOIN main.{} AS x ON {} JOIN main.{} AS w ON {} WHERE g.\"s\" = {n}",
                        quote(&node.table),
                        is_entry("g", "x", &node.key),
                        quote(edge.table),
                        on
                    );
                    // a row that goes with the nodes may still refer to one of them
                    if let Some(holder) = edge.holder.filter(|h| doomed_nodes.contains_key(h)) {
                        rest.push_str(&format!(
                            " AND NOT EXISTS (SELECT 1 FROM {GONE_SQL} AS d WHERE {})",
                            entry_of("d", holder as i64, "w", &edge.key)
                        ));
                    }
                    let check = self.gone_refusal(
                        at,
                        &format!("a row of the table {} still refers to a node of the table {} that the statement deletes, though it is no relationship that the statement can delete (its other end names no node): delete or correct that row first", edge.table, node.table),
                        &rest,
                    );
                    // the open graph has a source for each type, all over its one edge table
                    if out.steps.contains(&check) {
                        continue;
                    }
                    out.steps.push(check);
                    // and after all writes, by the key that is gone. Not for a row of a table of
                    // the user's in the open graph: its registry row went with it
                    let registered = m.open_kind(j).is_some() && m.is_proxy_end(end);
                    if !registered
                        && end.referenced.len() == node.key.len()
                        && node.key.iter().all(|k| has(&end.referenced, k))
                    {
                        let by_key: Vec<String> = node
                            .key
                            .iter()
                            .enumerate()
                            .filter_map(|(slot, k)| {
                                let i = end
                                    .referenced
                                    .iter()
                                    .position(|r| r.eq_ignore_ascii_case(k))?;
                                Some(references_gone(
                                    m,
                                    (edge.table, &end.columns[i]),
                                    (&node.table, k),
                                    slot,
                                ))
                            })
                            .collect();
                        out.after.push(self.gone_refusal(
                            at,
                            &format!("a row of the table {} refers to a node that the statement deleted: check the table's triggers", edge.table),
                            &format!(
                                "FROM {GONE_SQL} AS g JOIN main.{} AS w ON {} WHERE g.\"s\" = {n}",
                                quote(edge.table),
                                by_key.join(" AND ")
                            ),
                        ));
                    }
                }
            }
        }
        out.steps.push(Step::Delete(Delete {
            counted: None,
            removals: removed,
        }));
        // emptied, not dropped: a schema change would make every statement prepare again
        out.end
            .push(execute_step(format!("DELETE FROM {GONE_SQL}")));
        for (node, _) in doomed_nodes.values() {
            out.tables.insert(node.table.clone());
        }
        for (edge, _) in doomed.values() {
            out.tables.insert(edge.table.to_owned());
            // a column of a foreign key that is also a property of its row
            let Some(holder) = edge.holder else { continue };
            for p in &m.nodes[holder].properties {
                if has(&edge.source.to.columns, &p.column) {
                    let message = format!(
                        "the column {} of the table {}, which held the relationship {}, is also the property {} of the node: it is null where the relationship was deleted",
                        p.column, edge.table, edge.source.rel_type, p.name
                    );
                    out.notices.push(Step::Notice {
                        sql: format!(
                            "SELECT {} WHERE EXISTS (SELECT 1 FROM {GONE_SQL} WHERE \"s\" = {})",
                            text(&message),
                            edge.code()
                        ),
                    });
                }
            }
        }
        Ok(out)
    }

    /// The order in which the node tables lose their rows, so that no reference between them is
    /// broken on the way, and the foreign keys whose columns a removed row keeps.
    fn order(
        &mut self,
        nodes: &BTreeMap<usize, (&'a NodeSource, At)>,
        edges: &BTreeMap<usize, (Edge<'a>, At)>,
        whole: &At,
    ) -> Result<Order, Error> {
        let m = self.m;
        let mut between: Vec<(usize, usize, usize, bool)> = Vec::new();
        let mut skipped = BTreeSet::new();
        for (&j, (edge, at)) in edges {
            let Some(holder) = edge.holder else { continue };
            self.feature = at.feature;
            let facts = self.facts(edge.table, &edge.key, at.span)?;
            let required = edge.source.to.columns.iter().any(|c| {
                facts
                    .columns
                    .iter()
                    .any(|f| f.not_null && f.name.eq_ignore_ascii_case(c))
            });
            let target = m.node_of(&edge.source.to.table);
            if nodes.contains_key(&holder)
                && let Some(target) = target
                && nodes.contains_key(&target)
                && target != holder
            {
                between.push((j, holder, target, required));
            } else if required || (nodes.contains_key(&holder) && target != Some(holder)) {
                skipped.insert(j);
            }
        }
        let sort = |edges: &[(usize, usize)]| -> Option<Vec<usize>> {
            let mut left: BTreeSet<usize> = nodes.keys().copied().collect();
            let mut out = Vec::new();
            while !left.is_empty() {
                // a table goes once no table that refers to it is left
                let next = *left.iter().find(|&&n| {
                    !edges
                        .iter()
                        .any(|&(from, to)| to == n && left.contains(&from))
                })?;
                left.remove(&next);
                out.push(next);
            }
            Some(out)
        };
        let all: Vec<(usize, usize)> = between.iter().map(|&(_, a, b, _)| (a, b)).collect();
        if let Some(order) = sort(&all) {
            skipped.extend(between.iter().map(|&(j, ..)| j));
            return Ok(Order {
                nodes: order,
                skipped,
            });
        }
        let required: Vec<(usize, usize)> = between
            .iter()
            .filter(|(.., required)| *required)
            .map(|&(_, a, b, _)| (a, b))
            .collect();
        let Some(order) = sort(&required) else {
            self.feature = whole.feature;
            return Err(self.refuse(
                whole.span,
                "the tables of these nodes require one another by NOT NULL foreign keys, so neither can go first: delete the rows in SQL".to_owned(),
            ));
        };
        skipped.extend(
            between
                .iter()
                .filter(|(.., required)| *required)
                .map(|&(j, ..)| j),
        );
        Ok(Order {
            nodes: order,
            skipped,
        })
    }

    /// The checks of the schema before the first write: a column that a `DELETE` empties is
    /// referenced by no foreign key, a `NOT NULL` one is emptied on no row that stays, and no
    /// `ON DELETE` action changes a table of the graph that the statement does not clear. The
    /// actions that reach other tables are named in the notices.
    fn schema_checks(
        &self,
        nodes: &BTreeMap<usize, (&'a NodeSource, At)>,
        edges: &BTreeMap<usize, (Edge<'a>, At)>,
        whole: &At,
        out: &mut Compiled,
    ) {
        let m = self.m;
        for (edge, at) in edges.values() {
            if edge.holder.is_none() {
                continue;
            }
            for c in &edge.source.to.columns {
                if !m.may_be_referenced(edge.table, c) {
                    continue;
                }
                let (t, c_text) = (text(edge.table), text(c));
                out.before.push(self.gone_refusal(
                    at,
                    &format!("a foreign key references the column {c} of {}, which holds a relationship and so cannot be emptied: change the rows in SQL", edge.table),
                    &format!(
                        "FROM pragma_table_list AS t, pragma_foreign_key_list(t.name, t.schema) AS f \
                         WHERE t.schema = 'main' AND f.\"table\" = {t} COLLATE NOCASE AND (f.\"to\" = {c_text} COLLATE NOCASE \
                         OR (f.\"to\" IS NULL AND EXISTS (SELECT 1 FROM pragma_table_xinfo({t}, 'main') AS x WHERE x.pk > 0 AND x.name = {c_text} COLLATE NOCASE)))"
                    ),
                ));
            }
        }
        // the tables that lose rows, and the references to them that the statement clears
        let deleted: BTreeSet<&str> = nodes
            .values()
            .map(|(n, _)| n.table.as_str())
            .chain(
                edges
                    .values()
                    .filter(|(e, _)| e.holder.is_none())
                    .map(|(e, _)| e.table),
            )
            .collect();
        // no foreign key to these tables has an `ON DELETE` action: the three statements below
        // start from such a key, so they would find nothing
        if deleted.is_empty() || !deleted.iter().any(|t| m.may_act_on_delete(t)) {
            return;
        }
        let mut mapped: BTreeSet<&str> = m.nodes.iter().map(|n| n.table.as_str()).collect();
        let mut cleared = Vec::new();
        for r in &m.relationships {
            let (RelationshipOrigin::Table { table, .. }
            | RelationshipOrigin::ForeignKey { table }) = &r.origin;
            mapped.insert(table);
            let foreign_key = matches!(r.origin, RelationshipOrigin::ForeignKey { .. });
            for (i, end) in [&r.from, &r.to].into_iter().enumerate() {
                if foreign_key && i == 0 {
                    continue;
                }
                if !nodes
                    .values()
                    .any(|(n, _)| n.table.eq_ignore_ascii_case(&end.table))
                {
                    continue;
                }
                for (c, referenced) in end.columns.iter().zip(&end.referenced) {
                    cleared.push(format!(
                        "(f.parent = {} COLLATE NOCASE AND f.child = {} COLLATE NOCASE AND f.col = {} COLLATE NOCASE AND f.ref = {} COLLATE NOCASE)",
                        text(&end.table),
                        text(table),
                        text(c),
                        text(referenced)
                    ));
                }
            }
        }
        let list =
            |names: &BTreeSet<&str>| names.iter().map(|t| text(t)).collect::<Vec<_>>().join(", ");
        let (deleted, mapped) = (list(&deleted), list(&mapped));
        let keys = "f(child, parent, col, ref, od, ou) AS (SELECT t.name, f.\"table\", f.\"from\", \
             coalesce(f.\"to\", (SELECT x.name FROM pragma_table_xinfo(f.\"table\", 'main') AS x WHERE x.pk = f.seq + 1)), \
             f.on_delete, f.on_update FROM pragma_table_list AS t, pragma_foreign_key_list(t.name, t.schema) AS f \
             WHERE t.schema = 'main')";
        let acts = "NOT IN ('NO ACTION', 'RESTRICT')";
        let direct = format!("f.parent COLLATE NOCASE IN ({deleted}) AND f.od {acts}");
        let cleared = if cleared.is_empty() {
            "0".to_owned()
        } else {
            cleared.join(" OR ")
        };
        let (line, column) = whole.span.line_column(self.text);
        let at = format!("{line}:{column}: {}: ", whole.clause).replace('\'', "''");
        let code = text(&format!("{}{}", crate::REFUSAL_PREFIX, whole.feature));
        out.before.push(check_step(format!(
            "WITH {keys} SELECT {code}, '{at}the foreign key of the table ' || f.child || ' (' || f.col || ') has ON DELETE ' || f.od || \
             ', which would change a table of the graph that the statement does not name: declare the foreign key as a relationship in the mapping, or change the foreign key' \
             FROM f WHERE {direct} AND f.child COLLATE NOCASE IN ({mapped}) AND NOT ({cleared}) LIMIT 1"
        )));
        // an action on another table, and what follows from it
        out.before.push(check_step(format!(
            "WITH RECURSIVE {keys}, reach(t) AS (SELECT f.child FROM f WHERE {direct} AND f.child COLLATE NOCASE NOT IN ({mapped}) \
             UNION SELECT f.child FROM f JOIN reach ON f.parent = reach.t COLLATE NOCASE WHERE f.od {acts} OR f.ou {acts}) \
             SELECT {code}, '{at}a foreign key action that this delete starts reaches the table ' || reach.t || \
             ' of the graph through another table: change that foreign key, or delete the rows in SQL' \
             FROM reach WHERE reach.t COLLATE NOCASE IN ({mapped}) LIMIT 1"
        )));
        out.notices.push(Step::Notice {
            sql: format!(
                "WITH {keys} SELECT DISTINCT 'the foreign key of the table ' || f.child || ' (' || f.col || ') has ON DELETE ' || f.od || \
                 ', which may run with this write: its work is not part of the statement' \
                 FROM f WHERE {direct} AND f.child COLLATE NOCASE NOT IN ({mapped}) ORDER BY 1"
            ),
        });
    }

    /// A `NOT NULL` column of a foreign key is not emptied on a row that stays: checked once the
    /// set is known.
    fn required_checks(&self, edges: &BTreeMap<usize, (Edge<'a>, At)>, out: &mut Compiled) {
        for (edge, at) in edges.values() {
            let Some(holder) = edge.holder else { continue };
            let required = self.m.tables.get(edge.table).is_some_and(|facts| {
                edge.source.to.columns.iter().any(|c| {
                    facts
                        .columns
                        .iter()
                        .any(|f| f.not_null && f.name.eq_ignore_ascii_case(c))
                })
            });
            if !required {
                continue;
            }
            let same: Vec<String> = (0..edge.key.len())
                .map(|i| format!("n.\"k{i}\" = r.\"k{i}\""))
                .collect();
            out.steps.push(self.gone_refusal(
                at,
                &format!("the foreign key of the relationship {} is NOT NULL in the table {}, so the relationship cannot be deleted from a row that stays: delete that row too", edge.source.rel_type, edge.table),
                &format!(
                    "FROM {GONE_SQL} AS r WHERE r.\"s\" = {} AND NOT EXISTS (SELECT 1 FROM {GONE_SQL} AS n WHERE n.\"s\" = {holder} AND {})",
                    edge.code(),
                    same.join(" AND ")
                ),
            ));
        }
    }
}

/// A table that a target variable of a `DELETE` may be on.
struct Candidate {
    table: String,
    /// The columns that the variable's id names, in its order.
    id: Vec<String>,
    /// The columns of its entry in [`GONE`].
    key: Vec<String>,
    /// Its number in [`GONE`].
    code: i64,
    /// Where the id is a JSON array, the texts before the columns; `None` where the id is the
    /// value of one column.
    tag: Option<Vec<String>>,
}

/// See [`Writer::order`].
struct Order {
    nodes: Vec<usize>,
    skipped: BTreeSet<usize>,
}

fn columns_bare(names: &[String]) -> String {
    names
        .iter()
        .map(|c| quote(c))
        .collect::<Vec<_>>()
        .join(", ")
}
