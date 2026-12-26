//! A walk that is read to its end is listed once and then searched by its start node (#1093).
//!
//! The recursive table of a path without an upper bound is joined to the rows of its two ends.
//! Its start is compared as `key = +"s1"`, so that the column of the row decides how the two
//! compare, and the `+` also keeps SQLite from an index of the starts: it then reads the whole
//! walk again for each row beside it. Where both sides are columns of one affinity they compare
//! the same without the `+`, and SQLite can build the index.
//!
//! The index is built from the whole walk before its first row is read. So a walk keeps the `+`
//! where the statement may stop before its end: under a `LIMIT` that no aggregation comes before,
//! and in an `EXISTS` or another subquery of an expression. It also keeps it in a pattern joined
//! to the rows of earlier clauses: SQLite may then list the walk first and find that there are no
//! such rows, where it read nothing of the walk before.

use crate::mapping::{Affinity, Mapping};
use crate::plan::{Plan, SExpr, SqlAgg, SqlOp};
use crate::prune::parts;
use crate::seed::{conjuncts, seed_column, tables, walk_mut, walks};

/// Lets SQLite search each walk of `p` by its start. `to_end` says whether every row of `p` is
/// read.
pub(crate) fn search_by_start(p: &mut Plan, to_end: bool, m: &Mapping) {
    match p {
        // an ORDER BY between the two changes nothing: SQLite leaves it out where the rows come
        // in its order, as when the key has one value
        Plan::Limit {
            input,
            limit: Some(_),
            ..
        } => search_by_start(input, false, m),
        Plan::Aggregate {
            input,
            items,
            group_by,
            ..
        } => {
            let first_only = group_by.is_empty() && one_least_or_greatest(items);
            search_by_start(input, !first_only, m);
        }
        Plan::With { rows, body } => {
            // each is a table that is filled before it is read
            for (_, r) in rows {
                search_by_start(r, true, m);
            }
            search_by_start(body, to_end, m);
        }
        Plan::Join { left, right, .. } => {
            let first = matches!(**left, Plan::Unit);
            search_by_start(left, to_end, m);
            search_by_start(right, to_end && first, m);
        }
        Plan::Filter { input, predicate } => {
            if to_end {
                index_starts(input, predicate, m);
            }
            search_by_start(input, to_end, m);
        }
        p => {
            for child in parts(p).1 {
                search_by_start(child, to_end, m);
            }
        }
    }
}

/// Whether the only aggregate of `items` is a `min()` or `max()`: SQLite may then read one row of
/// an ordered input. It counts equal aggregates once.
fn one_least_or_greatest(items: &[(SExpr, String)]) -> bool {
    let mut found = Vec::new();
    for (e, _) in items {
        crate::prune::expr_each(&mut e.clone(), &mut |x| {
            if matches!(x, SExpr::Agg { .. }) && !found.contains(x) {
                found.push(x.clone());
            }
        });
    }
    matches!(
        found[..],
        [SExpr::Agg {
            func: SqlAgg::Min | SqlAgg::Max,
            ..
        }]
    )
}

/// Takes the `+` off the starts of the walks that the `SELECT` of `input` joins, where all the
/// key columns of the start allow it.
fn index_starts(input: &mut Plan, predicate: &mut SExpr, m: &Mapping) {
    let names: Vec<String> = walks(input).into_iter().map(str::to_owned).collect();
    for name in names {
        let mut terms = Vec::new();
        conjuncts(predicate, &mut terms);
        let starts: Vec<(SExpr, String)> = terms
            .into_iter()
            .filter_map(|t| {
                let SExpr::Binary(SqlOp::Eq, key, _) = t else {
                    return None;
                };
                Some(((**key).clone(), seed_column(t, key, &name)?.to_owned()))
            })
            .collect();
        let affinity = |p: &Plan, key: &SExpr| {
            let SExpr::Column { alias, name } = key else {
                return None;
            };
            let (table, _) = tables(p).into_iter().find(|(_, a)| a == alias)?;
            m.affinities.get(&(table.to_owned(), name.clone())).copied()
        };
        let own: Vec<Option<Affinity>> = starts.iter().map(|(k, _)| affinity(input, k)).collect();
        let Some(walk) = walk_mut(input, &name) else {
            continue;
        };
        let Plan::Project { items, .. } = &walk.seed else {
            continue;
        };
        let same = starts.iter().zip(own).all(|((_, start), own)| {
            let seed = items.iter().find(|(_, n)| n == start);
            matches!(own, Some(Affinity::Integer | Affinity::Text))
                && seed.is_some_and(|(k, _)| affinity(&walk.seed, k) == own)
        });
        if starts.is_empty() || !same {
            continue;
        }
        walk.by_start = true;
        bare_starts(predicate, &name);
    }
}

/// Takes the `+` off each start column of the walk `walk` in the terms of `e`.
fn bare_starts(e: &mut SExpr, walk: &str) {
    match e {
        SExpr::Binary(SqlOp::And, a, b) => {
            bare_starts(a, walk);
            bare_starts(b, walk);
        }
        SExpr::Binary(SqlOp::Eq, key, start) => {
            let column = match start.as_ref() {
                SExpr::Unindexed(c) => match c.as_ref() {
                    SExpr::Column { alias, name } if alias == walk && name.starts_with('s') => {
                        Some((**c).clone())
                    }
                    _ => None,
                },
                _ => None,
            };
            if let (SExpr::Column { .. }, Some(column)) = (key.as_ref(), column) {
                **start = column;
            }
        }
        _ => {}
    }
}
