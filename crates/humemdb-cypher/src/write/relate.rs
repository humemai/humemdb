//! The direct path of adding one relationship of an edge table between two nodes that are found
//! by their keys (#942): `MATCH (a:L {key: $i}), (b:M {key: $j}) CREATE (a)-[:R {p: $x}]->(b)`
//! and the same with `MERGE`, each also under `UNWIND $rows AS r`. A runner that can take the
//! [`Relate`] plan checks every value against what its column stores unchanged, and writes each
//! row with one `INSERT ... SELECT` over the two nodes (with `MERGE`, after one query for the
//! relationship), instead of holding the rows in a temporary table and running several statements
//! for each of them. A node that is not there gives no row to insert, as the `MATCH` of the steps
//! gives none.
//!
//! A `CREATE` can also make one or both of the two nodes (#987), as in `MATCH (t:M {key: $j})
//! CREATE (:L {key: $i})-[:R]->(t)`: each new node is one insert, as in [`super::direct`], before
//! the relationship's. A matched node that is not there leaves nothing, so the runner rolls back.
//!
//! Like [`super::direct::Direct`], the plan never decides that something is allowed that the
//! program refuses: on any doubt (a value of another type, a null, a trigger, two rows that the
//! pattern finds, an error of SQLite) the runner rolls back to the savepoint of the statement and
//! runs the steps, which give the rows or the error.

use super::direct::{Affinity, Column, MOST_REFERRING, NewRow, literal, new_node};
use super::merging::{Last, Made};
use super::upsert::{Values, guards, ordinary};
use super::{Compiled, Insert, Link, Mapping, Part, TableFacts, Typer, quote};
use crate::mapping::{Collation, End, NodeSource, RelationshipOrigin};
use crate::resolve::{BinaryOp, Clause, Expr, NewNode, NewRel, VarId, VarKind};

/// The plan: see the module.
#[derive(Debug, Clone, PartialEq)]
pub struct Relate {
    /// The parameter whose list the rows are, for an `UNWIND`.
    pub unwind: Option<String>,
    /// Every value of a row: the key of the node at the `from` end, the key of the node at the
    /// `to` end, then the written properties.
    pub columns: Vec<Column>,
    /// For a `MERGE`: the keys of the relationships that the row's pattern finds, `?1`, `?2`,
    /// and the pattern's properties after them.
    pub find: Option<String>,
    /// `INSERT OR ABORT ... SELECT` from the two nodes with the keys `?1` and `?2`, the
    /// properties from `?3` on. It inserts no row where a node is not there.
    pub insert: String,
    /// The same with `RETURNING typeof(c1), ...` of the properties, for a row whose values a
    /// column might change; `None` with no property.
    pub checked: Option<String>,
    /// For a `MERGE`: how many of the first values name one relationship, and whether it has an
    /// `ON CREATE SET`. The steps tell whether two rows of a list that name one relationship
    /// agree, so they run such a list where `ON CREATE SET` gives it values, or where one row
    /// has 1 and the other 1.0, which `find` takes as one value and the steps tell apart.
    pub once: Option<(usize, bool)>,
    /// Queries that return a row when the steps must run: a temporary table with the name of a
    /// mapped table or a temporary trigger on the edge table, and a table that holds a row
    /// whose key is null, where it can: the node tables, and for a `MERGE` the edge table.
    pub doubts: Vec<String>,
    /// The notices of a relationship that a `MERGE` makes.
    pub notices: Vec<String>,
    /// The new nodes of a `CREATE` that makes one or both ends with the relationship (#987), in
    /// the order of the pattern. Their values are those of `columns` after the relationship's.
    pub nodes: Vec<NewRow>,
    /// How many of the values of a row are the relationship's: the two keys and its properties.
    pub width: usize,
    /// For a matched node in a table that also gets a new node: a query that returns a row when
    /// the node is there, `?1` its key, and which of the two keys that is. It is asked for every
    /// row before anything is written, as the `MATCH` reads before the `CREATE` writes.
    pub present: Vec<(usize, String)>,
}

/// Whether the column `key` of a table holds no value twice.
fn unique(facts: &TableFacts, key: &[String]) -> bool {
    let among = |c: &String| key.iter().any(|k| k.eq_ignore_ascii_case(c));
    facts
        .rowid
        .as_ref()
        .is_some_and(|r| key.len() == 1 && among(r))
        || facts.unique.iter().any(|u| u.iter().all(among))
}

/// Whether every unique index of `table` compares its columns as the columns do. Where one does
/// not, what the index keeps apart and what the read-back of the steps takes as one row differ.
fn collated_as_declared(mapping: &Mapping, table: &str, facts: &TableFacts) -> bool {
    facts.unique.iter().zip(&facts.collations).all(|(u, by)| {
        u.iter()
            .zip(by)
            .all(|(column, name)| mapping.collation(table, column) == Collation::named(name))
    })
}

/// The conjuncts of a condition.
fn conjuncts<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::Binary(BinaryOp::And, a, b) = e {
        conjuncts(a, out);
        conjuncts(b, out);
    } else {
        out.push(e);
    }
}

/// The node at one end of the relationship, found by its key.
struct Found<'m, 'a> {
    source: &'m NodeSource,
    /// The key column.
    key: &'m str,
    property: &'m crate::mapping::Property,
    value: &'a Expr,
}

/// What the `MATCH` clauses bind: each of `vars` found by an equality on the key of its one
/// table, and nothing else. An end that is not in `vars` is `None`.
fn matched<'m, 'a>(
    typer: &Typer<'a>,
    clauses: &'a [Clause],
    mapping: &'m Mapping,
    ends: [VarId; 2],
    vars: &[VarId],
) -> Option<[Option<Found<'m, 'a>>; 2]> {
    let mut paths = Vec::new();
    let mut filters = Vec::new();
    for c in clauses {
        let Clause::Match {
            optional: false,
            paths: p,
            filter,
        } = c
        else {
            return None;
        };
        for path in p {
            if !path.steps.is_empty() || path.var.is_some() {
                return None;
            }
            paths.push(path.start);
        }
        if let Some(f) = filter {
            conjuncts(f, &mut filters);
        }
    }
    if ends[0] == ends[1]
        || paths.len() != vars.len()
        || filters.len() != vars.len()
        || vars.iter().any(|v| !paths.contains(v))
    {
        return None;
    }
    let end = |var: VarId| -> Option<Found<'m, 'a>> {
        let VarKind::Node { labels } = &typer.b.vars[var].kind else {
            return None;
        };
        let [index] = labels.as_slice() else {
            return None;
        };
        let source = &mapping.nodes[*index];
        let [key] = source.key.as_slice() else {
            return None;
        };
        let facts = mapping.tables.get(&source.table)?;
        if !ordinary(mapping, *index)
            || !unique(facts, &source.key)
            || !collated_as_declared(mapping, &source.table, facts)
        {
            return None;
        }
        let (name, value) = filters.iter().find_map(|f| match f {
            Expr::Binary(BinaryOp::Eq, prop, value) => match &**prop {
                Expr::Prop(v, name) if *v == var => Some((name, &**value)),
                _ => None,
            },
            _ => None,
        })?;
        let property = source.properties.iter().find(|p| p.name == *name)?;
        property.column.eq_ignore_ascii_case(key).then_some(Found {
            source,
            key,
            property,
            value,
        })
    };
    let [a, b] = ends.map(|v| {
        if vars.contains(&v) {
            end(v).map(Some)
        } else {
            Some(None)
        }
    });
    Some([a?, b?])
}

/// A new node at one end of the relationship, found by the key value that it is written with.
fn made<'m, 'a>(mapping: &'m Mapping, node: &'a NewNode) -> Option<Found<'m, 'a>> {
    let source = &mapping.nodes[node.source];
    let [key] = source.key.as_slice() else {
        return None;
    };
    let facts = mapping.tables.get(&source.table)?;
    if !ordinary(mapping, node.source)
        || !node.open.is_empty()
        || node.pattern_open > 0
        || !unique(facts, &source.key)
        || !collated_as_declared(mapping, &source.table, facts)
    {
        return None;
    }
    let (property, value) = node.properties.iter().find_map(|(p, value)| {
        let property = &source.properties[*p];
        property
            .column
            .eq_ignore_ascii_case(key)
            .then_some((property, value))
    })?;
    Some(Found {
        source,
        key,
        property,
        value,
    })
}

pub(super) fn plan<'a>(
    typer: &Typer<'a>,
    clauses: &'a [Clause],
    mapping: &Mapping,
    parts: &[Part<'a>],
    names: &str,
    returning: bool,
) -> Option<Relate> {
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
    let (write, reading) = rest.split_last()?;
    // the relationship, its insert, how many of its properties the pattern of a MERGE has, and
    // the nodes that a CREATE makes with it
    let none: &[(&NewNode, Compiled)] = &[];
    let (rel, insert, merge, new): (&NewRel, &Insert, _, _) = match (write, parts) {
        (
            Clause::Create {
                nodes,
                relationships,
            },
            [
                Part::Create {
                    nodes: compiled,
                    links,
                    relationships: linked,
                },
            ],
        ) => match (
            relationships.as_slice(),
            links.as_slice(),
            linked.as_slice(),
        ) {
            ([rel], [Link::Row(insert)], [linked])
                if nodes.len() == compiled.len()
                    && compiled
                        .iter()
                        .all(|(n, _)| n.var == rel.from || n.var == rel.to)
                    && linked.notices.is_empty() =>
            {
                (rel, insert, None, compiled.as_slice())
            }
            _ => return None,
        },
        (
            Clause::MergeRelationship {
                rel,
                pattern,
                on_match,
                call: None,
                ..
            },
            [Part::Merge(merging)],
        ) if on_match.is_empty() => {
            let (Made::Insert(insert), Last::Edge { from, .. }) =
                (&merging.step.made, &merging.last)
            else {
                return None;
            };
            (
                rel,
                insert,
                Some((*pattern, from, &merging.step.notices)),
                none,
            )
        }
        _ => return None,
    };
    if !rel.open.is_empty()
        || insert.kind.is_some()
        || insert.open.is_some()
        || !insert.fills.is_empty()
        || rel.properties.len() != insert.columns.len()
    {
        return None;
    }
    let source = &mapping.relationships[rel.source];
    let RelationshipOrigin::Table { table, .. } = &source.origin else {
        return None;
    };
    let facts = mapping.tables.get(table)?;
    if mapping.may_have_trigger(std::iter::once(table.as_str()))
        || mapping.dynamic.contains_key(table.as_str())
        || mapping.is_open_table(table)
        || mapping.node_of(table).is_some()
        || !collated_as_declared(mapping, table, facts)
    {
        return None;
    }
    let vars: Vec<VarId> = [rel.from, rel.to]
        .into_iter()
        .filter(|v| new.iter().all(|(n, _)| n.var != *v))
        .collect();
    let [from, to] = matched(typer, reading, mapping, [rel.from, rel.to], &vars)?;
    let fresh = [from.is_none(), to.is_none()];
    let made_of = |var: VarId| made(mapping, new.iter().find(|(n, _)| n.var == var)?.0);
    let from = match from {
        Some(found) => found,
        None => made_of(rel.from)?,
    };
    let to = match to {
        Some(found) => found,
        None => made_of(rel.to)?,
    };
    let list = unwind.clone();
    let mut values = Values {
        typer,
        mapping,
        table: &from.source.table,
        unwind: &list,
        columns: Vec::new(),
        lists: false,
    };
    // each end: the one column of the edge table that takes the node's key, and keeps it as it is
    let mut ends: Vec<&str> = Vec::new();
    for (end, node) in [(&source.from, &from), (&source.to, &to)] {
        let End {
            table: of,
            columns,
            referenced,
        } = end;
        let ([column], [referenced]) = (columns.as_slice(), referenced.as_slice()) else {
            return None;
        };
        if !of.eq_ignore_ascii_case(&node.source.table)
            || !referenced.eq_ignore_ascii_case(node.key)
        {
            return None;
        }
        values.table = &node.source.table;
        let at = values.add(node.property, node.value, true)?;
        let class = match values.columns[at].want {
            super::Want::Integer => 0,
            super::Want::Text => 2,
            _ => return None,
        };
        let declared = facts
            .columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(column))
            .map(|c| c.declared.as_str())?;
        if !Affinity::of(declared).keeps(class) {
            return None;
        }
        ends.push(column);
    }
    values.table = table;
    let pattern = merge.map_or(0, |(pattern, ..)| pattern);
    let mut written: Vec<String> = Vec::new();
    for ((property, value), column) in rel.properties.iter().zip(&insert.columns) {
        let property = &source.properties[*property];
        if !column.column.eq_ignore_ascii_case(&property.column) {
            return None;
        }
        values.add(property, value, false)?;
        written.push(quote(&column.column));
    }
    let width = values.columns.len();
    // the new nodes: their values follow the relationship's
    let (mut columns, mut lists) = (values.columns, values.lists);
    let mut nodes = Vec::new();
    for (node, compiled) in new {
        let row = new_node(typer, mapping, node, &compiled.insert, &unwind, &mut lists)?;
        columns.extend(row.columns.iter().cloned());
        nodes.push(row);
    }
    // the lookups of all the new nodes are kept prepared together
    let lookups: usize = nodes.iter().map(|n: &NewRow| n.referring.len()).sum();
    if lookups > MOST_REFERRING || (unwind.is_some() && !lists) {
        return None;
    }
    // a column that the statement leaves out gets a literal default or none
    let given = |name: &str| {
        ends.iter().any(|c| c.eq_ignore_ascii_case(name))
            || insert
                .columns
                .iter()
                .any(|w| w.column.eq_ignore_ascii_case(name))
    };
    if facts.columns.iter().any(|c| {
        !given(&c.name) && (c.generated || c.default.as_ref().is_some_and(|d| !literal(d)))
    }) {
        return None;
    }
    // the new row has a key, and the key names one row
    let key: Vec<String> = insert.key.iter().map(|(c, _)| c.clone()).collect();
    let rowid = |c: &String| {
        facts
            .rowid
            .as_ref()
            .is_some_and(|r| r.eq_ignore_ascii_case(c))
    };
    if !unique(facts, &key) || !key.iter().all(|c| given(c) || rowid(c)) {
        return None;
    }
    let exact = |alias: &str, column: &str, n: usize| {
        let c = quote(column);
        format!("{alias}.{c} = ?{n} AND {alias}.{c} = ?{n} COLLATE BINARY")
    };
    let at = format!("{} AND {}", exact("a", from.key, 1), exact("b", to.key, 2));
    let into: Vec<String> = ends
        .iter()
        .map(|c| quote(c))
        .chain(written.iter().cloned())
        .collect();
    let take: Vec<String> = [
        format!("a.{}", quote(&source.from.referenced[0])),
        format!("b.{}", quote(&source.to.referenced[0])),
    ]
    .into_iter()
    .chain((0..written.len()).map(|i| format!("?{}", i + 3)))
    .collect();
    let sql = format!(
        "INSERT OR ABORT INTO main.{} ({}) SELECT {} FROM main.{} AS a, main.{} AS b WHERE {at}",
        quote(table),
        into.join(", "),
        take.join(", "),
        quote(&from.source.table),
        quote(&to.source.table)
    );
    let typeofs: Vec<String> = written.iter().map(|c| format!("typeof({c})")).collect();
    let checked = (!written.is_empty()).then(|| format!("{sql} RETURNING {}", typeofs.join(", ")));
    // the relationships that the pattern finds: a value is compared as Cypher compares it
    let find = merge.map(|(pattern, joined, _)| {
        let mut found = vec![at.clone()];
        for (i, c) in written.iter().take(pattern).enumerate() {
            let n = i + 3;
            found.push(format!(
                "w.{c} = ?{n} AND w.{c} = ?{n} COLLATE BINARY AND (typeof(w.{c}) = typeof(?{n}) \
                 OR (typeof(w.{c}) IN ('integer', 'real') AND typeof(?{n}) IN ('integer', 'real')))"
            ));
        }
        let columns: Vec<String> = key.iter().map(|c| format!("w.{}", quote(c))).collect();
        format!(
            "SELECT {} FROM {joined} WHERE {} LIMIT 2",
            columns.join(", "),
            found.join(" AND ")
        )
    });
    let (shadow, from_null) = guards(mapping, from.source, names, from.key);
    // the shadow query names the table whose triggers it finds: each end that is made has one
    let (to_shadow, to_null) = guards(mapping, to.source, names, to.key);
    let present = [&from, &to]
        .into_iter()
        .enumerate()
        .filter(|(i, end)| {
            !fresh[*i]
                && new.iter().any(|(n, _)| {
                    mapping.nodes[n.source]
                        .table
                        .eq_ignore_ascii_case(&end.source.table)
                })
        })
        .map(|(i, end)| {
            let c = quote(end.key);
            let sql = format!(
                "SELECT 1 FROM main.{} WHERE {c} = ?1 AND {c} = ?1 COLLATE BINARY",
                quote(&end.source.table)
            );
            (i, sql)
        })
        .collect();
    let trigger = format!(
        "SELECT 1 FROM temp.sqlite_schema WHERE type = 'trigger' AND tbl_name COLLATE NOCASE = {} LIMIT 1",
        super::text(table)
    );
    // the steps of a MERGE refuse a row without a key anywhere in an edge table keyed by one column
    let edge_null = match key.as_slice() {
        [column]
            if merge.is_some()
                && !rowid(column)
                && !facts
                    .columns
                    .iter()
                    .any(|f| f.not_null && f.name.eq_ignore_ascii_case(column)) =>
        {
            Some(format!(
                "SELECT 1 FROM main.{} WHERE {} IS NULL LIMIT 1",
                quote(table),
                quote(column)
            ))
        }
        _ => None,
    };
    let to_shadow = fresh[1].then_some(to_shadow);
    let asked = [
        Some(shadow),
        to_shadow,
        Some(trigger),
        from_null,
        to_null,
        edge_null,
    ];
    // two ends of one table ask the same question
    let mut doubts: Vec<String> = Vec::new();
    for query in asked.into_iter().flatten() {
        if !doubts.contains(&query) {
            doubts.push(query);
        }
    }
    Some(Relate {
        unwind,
        columns,
        width,
        nodes,
        present,
        find,
        insert: sql,
        checked,
        // the two keys alone have one type each: only a property can differ between such rows
        once: (merge.is_some() && !written.is_empty())
            .then_some((pattern + 2, written.len() > pattern)),
        doubts,
        notices: merge.map_or_else(Vec::new, |(.., notices)| notices.clone()),
    })
}
