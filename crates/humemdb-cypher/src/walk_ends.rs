//! A walk that is read to its end is listed once and then searched by its two ends (#1093).
//!
//! The recursive table of a path without an upper bound is joined to the rows of its two ends.
//! An end is compared as `key = +"s1"`, so that the column of the row decides how the two
//! compare, and the `+` also keeps SQLite from an index of the walk's ends: it then reads the
//! whole walk again for each row beside it. Where both sides are columns of one affinity they
//! compare the same without the `+`, and SQLite can build the index.
//!
//! Both ends lose the `+`, or neither does. With the start alone, an order that reads the other
//! end before the walk still reads every path of a start for each row of that end, and SQLite
//! rates such an order so high that it may list the walk first, even where a filter on that end
//! leaves no row. With both, an order that has an end before the walk is rated as before, so
//! what could show that the walk is not needed is still read before it.
//!
//! The ratings of two orders can still change places, and then the walk is listed before a filter
//! that leaves no row. That costs one listing. It is only accepted where the schema keeps the
//! listing small: each node has at most one relationship to go on by ([`one_way`]), so a node has
//! no more paths in that direction than the longest line has nodes. Over other relationships the
//! number of paths can be exponential, and one such walk keeps the `+` on every walk of the
//! statement: a new order for one of them could list the other.
//!
//! The index is built from the whole walk before its first row is read. So a walk keeps the `+`
//! where the statement may stop before its end: under a `LIMIT` that no aggregation comes before,
//! and in an `EXISTS` or another subquery of an expression. It also keeps it in a pattern joined
//! to the rows of earlier clauses: SQLite may then list the walk first and find that there are no
//! such rows, where it read nothing of the walk before.

use crate::mapping::{Affinity, Collation, End, Mapping, RelationshipOrigin, RelationshipSource};
use crate::plan::{Plan, SExpr, SqlAgg, SqlOp, WalkPlan};
use crate::prune::{each_plan, parts, subexprs};
use crate::seed::{conjuncts, tables, walk_mut, walks};

/// Lets SQLite search each walk of `p` by its ends. `to_end` says whether every row of `p` is
/// read.
pub(crate) fn search_by_ends(p: &mut Plan, to_end: bool, m: &Mapping) {
    match p {
        // an ORDER BY between the two changes nothing: SQLite leaves it out where the rows come
        // in its order, as when the key has one value
        Plan::Limit {
            input,
            limit: Some(_),
            ..
        } => search_by_ends(input, false, m),
        Plan::Aggregate {
            input,
            items,
            group_by,
            ..
        } => {
            let first_only = group_by.is_empty() && one_least_or_greatest(items);
            search_by_ends(input, !first_only, m);
        }
        Plan::With { rows, body } => {
            // each is a table that is filled before it is read
            for (_, r) in rows {
                search_by_ends(r, true, m);
            }
            search_by_ends(body, to_end, m);
        }
        Plan::Join { left, right, .. } => {
            let first = matches!(**left, Plan::Unit);
            search_by_ends(left, to_end, m);
            search_by_ends(right, to_end && first, m);
        }
        Plan::Filter { input, predicate } => {
            if to_end {
                index_ends(input, predicate, m);
            }
            search_by_ends(input, to_end, m);
        }
        p => {
            for child in parts(p).1 {
                search_by_ends(child, to_end, m);
            }
        }
    }
}

/// Whether the only aggregate of `items` is a `min()` or `max()`: SQLite may then read one row of
/// an ordered input. It counts equal aggregates once. An aggregate inside a subquery belongs to
/// the `SELECT` of that subquery, and does not count here.
fn one_least_or_greatest(items: &[(SExpr, String)]) -> bool {
    fn collect(e: &mut SExpr, found: &mut Vec<SExpr>) {
        if matches!(e, SExpr::Agg { .. }) && !found.contains(e) {
            found.push(e.clone());
        }
        for x in subexprs(e) {
            collect(x, found);
        }
    }
    let mut found = Vec::new();
    for (e, _) in items {
        collect(&mut e.clone(), &mut found);
    }
    matches!(
        found[..],
        [SExpr::Agg {
            func: SqlAgg::Min | SqlAgg::Max,
            ..
        }]
    )
}

/// Takes the `+` off the ends of the walks that the `SELECT` of `input` joins, where all the key
/// columns of both ends allow it.
fn index_ends(input: &mut Plan, predicate: &mut SExpr, m: &Mapping) {
    let names: Vec<String> = walks(input).into_iter().map(str::to_owned).collect();
    for name in names {
        let mut terms = Vec::new();
        conjuncts(predicate, &mut terms);
        let ends: Vec<(Option<Affinity>, String)> = terms
            .into_iter()
            .filter_map(|t| {
                let (key, end) = end_term(t, &name)?;
                Some((affinity(input, key, m), end.to_owned()))
            })
            .collect();
        let both = ['s', 'k']
            .iter()
            .all(|side| ends.iter().any(|(_, end)| end.starts_with(*side)));
        let Some(walk) = walk_mut(input, &name) else {
            continue;
        };
        if !both || !ends.iter().all(|(own, end)| same(walk, *own, end, m)) {
            continue;
        }
        walk.by_ends = true;
        bare_ends(predicate, &name);
    }
}

/// Whether every walk of the statement is over relationships that are [`one_way`].
pub(crate) fn all_one_way(plan: &mut Plan) -> bool {
    let mut all = true;
    each_plan(plan, &mut |p| {
        if let Plan::Walk { walk, .. } = p {
            all &= walk.one_way;
        }
    });
    all
}

/// Whether a node has at most one relationship of `sources` to go on by, in one direction or the
/// other, because the columns that refer to it are unique, as `parent` of a table of comments
/// is for each comment. The two directions list the same paths.
pub(crate) fn one_way(sources: &[usize], m: &Mapping) -> bool {
    type Ends = fn(&RelationshipSource) -> (&End, &End);
    let directions: [Ends; 2] = [|r| (&r.from, &r.to), |r| (&r.to, &r.from)];
    let rels = || sources.iter().map(|&s| &m.relationships[s]);
    directions.iter().any(|ends| {
        let goes_on = |table: &str| rels().any(|r| ends(r).0.table == table);
        rels().all(|r| {
            let (at, to) = ends(r);
            let others = rels().filter(|o| {
                let (other, next) = ends(o);
                other.table == at.table && goes_on(&next.table)
            });
            unique(r, &at.columns, m)
                && [at, to].iter().all(|end| exact(r, end, m))
                && others.count() <= 1
        })
    })
}

/// The table that holds the columns of the relationship.
fn holder(r: &RelationshipSource) -> &str {
    match &r.origin {
        RelationshipOrigin::Table { table, .. } | RelationshipOrigin::ForeignKey { table } => table,
    }
}

/// Whether the database keeps `columns` unique in the table that holds the relationship.
fn unique(r: &RelationshipSource, columns: &[String], m: &Mapping) -> bool {
    m.tables.get(holder(r)).is_some_and(|f| {
        let held = |u: &Vec<String>| !u.is_empty() && u.iter().all(|c| columns.contains(c));
        f.unique.iter().any(held)
    })
}

/// Whether two values that differ for a unique index also differ for the join of `end` to its
/// node. They need not over two affinities, where the texts '1' and '01' both equal the integer
/// 1, or under another collation than `BINARY`.
fn exact(r: &RelationshipSource, end: &End, m: &Mapping) -> bool {
    let of = |t: &str, c: &String| {
        let affinity = m.affinities.get(&(t.to_owned(), c.clone()));
        affinity.filter(|_| m.collation(t, c) == Collation::Binary)
    };
    end.columns.iter().zip(&end.referenced).all(|(c, key)| {
        let own = of(holder(r), c);
        own.is_some() && own == of(&end.table, key)
    })
}

/// Whether the column `end` of the walk has the affinity `own`, an integer or text one, in its
/// seed and after every step. A step keeps the start as it is.
fn same(walk: &WalkPlan, own: Option<Affinity>, end: &str, m: &Mapping) -> bool {
    let steps = if end.starts_with('s') {
        &[]
    } else {
        &walk.steps[..]
    };
    matches!(own, Some(Affinity::Integer | Affinity::Text))
        && std::iter::once(&walk.seed).chain(steps).all(|p| {
            let Plan::Project { items, .. } = p else {
                return false;
            };
            let item = items.iter().find(|(_, n)| n == end);
            item.is_some_and(|(e, _)| affinity(p, e, m) == own)
        })
}

/// The affinity of `key`, when it is a column of a table that `p` joins.
fn affinity(p: &Plan, key: &SExpr, m: &Mapping) -> Option<Affinity> {
    let SExpr::Column { alias, name } = key else {
        return None;
    };
    let (table, _) = tables(p).into_iter().find(|(_, a)| a == alias)?;
    m.affinities.get(&(table.to_owned(), name.clone())).copied()
}

/// The key and the column of the walk, when the term joins an end of `walk` as `key = +"s1"`.
fn end_term<'t>(term: &'t SExpr, walk: &str) -> Option<(&'t SExpr, &'t str)> {
    let SExpr::Binary(SqlOp::Eq, key, end) = term else {
        return None;
    };
    let SExpr::Unindexed(column) = end.as_ref() else {
        return None;
    };
    match column.as_ref() {
        SExpr::Column { alias, name } if alias == walk && name.starts_with(['s', 'k']) => {
            Some((key, name))
        }
        _ => None,
    }
}

/// Takes the `+` off each end of the walk `walk` in the terms of `e`.
fn bare_ends(e: &mut SExpr, walk: &str) {
    if end_term(e, walk).is_some() {
        if let SExpr::Binary(_, _, end) = e
            && let SExpr::Unindexed(column) = end.as_mut()
        {
            let column = std::mem::replace(column.as_mut(), SExpr::Null);
            **end = column;
        }
    } else if let SExpr::Binary(SqlOp::And, a, b) = e {
        bare_ends(a, walk);
        bare_ends(b, walk);
    }
}
