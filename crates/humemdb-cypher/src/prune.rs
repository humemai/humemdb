//! Two rewrites of a finished plan that keep its answers and make its SQL cheaper (#115).
//!
//! The planner gives every variable of a pattern all of its columns, in every `UNION ALL`
//! branch, and joins every node table on the path. When SQLite cannot flatten the derived
//! table (under `DISTINCT`, in a `UNION ALL` below `ORDER BY ... LIMIT`, on the right of a
//! `LEFT JOIN`), each row computes and carries those columns. [`columns`] keeps in a derived
//! table only the columns read from it, and [`joins`] drops the join to a node table when all
//! that is read of it is a key that a relationship row already holds under a reference the
//! database enforces.

use std::collections::{BTreeMap, BTreeSet};

use crate::plan::{Plan, SExpr, SearchPlan, SqlOp};

/// The columns read, by table alias.
type Refs = BTreeMap<String, BTreeSet<String>>;

/// For a node alias, the columns of its key and what may stand in for each: the column of a
/// relationship row that references it, under a reference the database enforces.
pub(crate) type StandIns = BTreeMap<String, Vec<(String, SExpr)>>;

/// The expressions of one plan node and its child plans.
fn parts(p: &mut Plan) -> (Vec<&mut SExpr>, Vec<&mut Plan>) {
    match p {
        Plan::Unit | Plan::Scan { .. } => (Vec::new(), Vec::new()),
        Plan::Expand { input, on, .. } => (vec![on], vec![input.as_mut()]),
        Plan::Join {
            left, right, on, ..
        } => (vec![on], vec![left.as_mut(), right.as_mut()]),
        Plan::Unwind { input, list, .. } => (vec![list], vec![input.as_mut()]),
        Plan::Filter { input, predicate } => (vec![predicate], vec![input.as_mut()]),
        Plan::Project { input, items, .. } => (
            items.iter_mut().map(|(e, _)| e).collect(),
            vec![input.as_mut()],
        ),
        Plan::Aggregate {
            input,
            items,
            group_by,
            ..
        } => (
            items
                .iter_mut()
                .map(|(e, _)| e)
                .chain(group_by.iter_mut())
                .collect(),
            vec![input.as_mut()],
        ),
        Plan::Sort { input, keys } => (
            keys.iter_mut().map(|(e, _)| e).collect(),
            vec![input.as_mut()],
        ),
        Plan::Limit { input, skip, limit } => (
            skip.iter_mut().chain(limit.iter_mut()).collect(),
            vec![input.as_mut()],
        ),
        Plan::Union { inputs } => (Vec::new(), inputs.iter_mut().collect()),
        Plan::Derived { input, .. } => (Vec::new(), vec![input.as_mut()]),
        Plan::Search { search, .. } => (
            match search {
                SearchPlan::FullText { query, limit, .. } => {
                    std::iter::once(query).chain(limit.iter_mut()).collect()
                }
                SearchPlan::Vector { query, k, .. } => vec![query, k],
            },
            Vec::new(),
        ),
    }
}

/// The direct subexpressions of an expression (not the plan of an `EXISTS`).
fn subexprs(e: &mut SExpr) -> Vec<&mut SExpr> {
    match e {
        SExpr::Column { .. }
        | SExpr::Out(_)
        | SExpr::Null
        | SExpr::Int(_)
        | SExpr::Float(_)
        | SExpr::Str(_)
        | SExpr::Bool(_)
        | SExpr::Param(_)
        | SExpr::Exists(_) => Vec::new(),
        SExpr::Not(x) | SExpr::Neg(x) | SExpr::IsNull(_, x) => vec![x.as_mut()],
        SExpr::Binary(_, a, b) | SExpr::InList(a, b) => vec![a.as_mut(), b.as_mut()],
        SExpr::Call(_, args) => args.iter_mut().collect(),
        SExpr::Agg { arg, filter, .. } => arg
            .iter_mut()
            .chain(filter.iter_mut())
            .map(|b| b.as_mut())
            .collect(),
        SExpr::Case {
            subject,
            branches,
            otherwise,
        } => subject
            .iter_mut()
            .map(|b| b.as_mut())
            .chain(branches.iter_mut().flat_map(|(w, t)| [w, t]))
            .chain(otherwise.iter_mut().map(|b| b.as_mut()))
            .collect(),
        SExpr::InValues(x, items) => std::iter::once(x.as_mut())
            .chain(items.iter_mut())
            .collect(),
    }
}

/// Calls `f` on every expression of the plan, inside `EXISTS` too, the inner ones first.
fn each_expr(p: &mut Plan, f: &mut dyn FnMut(&mut SExpr)) {
    let (es, ps) = parts(p);
    for e in es {
        expr_each(e, f);
    }
    for c in ps {
        each_expr(c, f);
    }
}

fn expr_each(e: &mut SExpr, f: &mut dyn FnMut(&mut SExpr)) {
    if let SExpr::Exists(p) = e {
        each_expr(p, f);
    }
    for x in subexprs(e) {
        expr_each(x, f);
    }
    f(e);
}

/// Calls `f` on every plan node, inside `EXISTS` too, the outer ones first.
fn each_plan(p: &mut Plan, f: &mut dyn FnMut(&mut Plan)) {
    f(p);
    let (es, ps) = parts(p);
    for e in es {
        exists_each(e, f);
    }
    for c in ps {
        each_plan(c, f);
    }
}

fn exists_each(e: &mut SExpr, f: &mut dyn FnMut(&mut Plan)) {
    if let SExpr::Exists(p) = e {
        each_plan(p, f);
    }
    for x in subexprs(e) {
        exists_each(x, f);
    }
}

/// The columns the plan reads, by alias. Aliases are unique in a plan, so this is per table.
fn refs(p: &mut Plan) -> Refs {
    let mut r = Refs::new();
    each_expr(p, &mut |e| {
        if let SExpr::Column { alias, name } = e {
            r.entry(alias.clone()).or_default().insert(name.clone());
        }
    });
    r
}

/// The output columns of the same projection that a sort key reads.
fn outs(e: &mut SExpr, out: &mut BTreeSet<String>) {
    expr_each(e, &mut |x| {
        if let SExpr::Out(n) = x {
            out.insert(n.clone());
        }
    });
}

/// Keeps in the projections at the top of a derived table the columns in `keep` and those its
/// own sort keys read. A `DISTINCT` projection keeps all of them, since they decide its rows,
/// and so does an aggregation, whose grouping is apart from its columns and costs the same.
fn prune_top(p: &mut Plan, keep: Option<&BTreeSet<String>>, sorted: &BTreeSet<String>) -> bool {
    match p {
        Plan::Limit { input, .. } => prune_top(input, keep, sorted),
        Plan::Sort { input, keys } => {
            let mut s = sorted.clone();
            for (k, _) in keys.iter_mut() {
                outs(k, &mut s);
            }
            prune_top(input, keep, &s)
        }
        Plan::Union { inputs } => {
            // every branch, so no short circuit
            let mut changed = false;
            for i in inputs.iter_mut() {
                changed |= prune_top(i, keep, sorted);
            }
            changed
        }
        Plan::Project {
            items,
            distinct: false,
            ..
        } => {
            let n = items.len();
            items.retain(|(_, name)| {
                keep.is_some_and(|k| k.contains(name)) || sorted.contains(name)
            });
            items.len() != n
        }
        _ => false,
    }
}

/// Drops the columns of derived tables that nothing reads, until none is left to drop (a
/// column dropped outside may leave one inside unread).
pub(crate) fn columns(plan: &mut Plan) {
    loop {
        let r = refs(plan);
        let mut changed = false;
        each_plan(plan, &mut |p| {
            if let Plan::Derived { input, alias } = p {
                changed |= prune_top(input, r.get(alias.as_str()), &BTreeSet::new());
            }
        });
        if !changed {
            break;
        }
    }
}

/// Takes the table `alias` out of a chain of tables joined without conditions of their own
/// (the conditions are in a filter above), and says whether it did. When it starts the chain,
/// the table after it starts it instead; a table alone is left where it is.
fn take_out(p: &mut Plan, alias: &str) -> bool {
    let mut done = false;
    each_plan(p, &mut |q| {
        let next = match q {
            Plan::Expand {
                input,
                alias: a,
                on: SExpr::Bool(true),
                ..
            } if a == alias => Some(std::mem::replace(input.as_mut(), Plan::Unit)),
            Plan::Expand {
                input,
                table,
                alias: a,
                on: SExpr::Bool(true),
            } if matches!(input.as_ref(), Plan::Scan { alias: s, .. } if s == alias) => {
                Some(Plan::Scan {
                    table: std::mem::take(table),
                    alias: std::mem::take(a),
                })
            }
            _ => None,
        };
        if let Some(n) = next {
            *q = n;
            done = true;
        }
    });
    done
}

/// `x = x` as a condition of a filter holds exactly when `x` is not null.
fn not_null(e: &mut SExpr) {
    match e {
        SExpr::Binary(SqlOp::And, a, b) => {
            not_null(a);
            not_null(b);
        }
        SExpr::Binary(SqlOp::Eq, a, b) if a == b && matches!(a.as_ref(), SExpr::Column { .. }) => {
            *e = SExpr::IsNull(true, a.clone());
        }
        _ => {}
    }
}

/// Drops the join to a node table when every column read of it is a key column that a
/// relationship row in the same branch references under an enforced reference: that row's
/// column stands in for it, and the reference, as the planner joined on it, becomes a test
/// that the column is not null. The database guarantees that exactly one node row matches, so
/// the rows are the same. (A reference column declared with another type than the key it
/// references would return its own stored value; the mapping assumes the same type.)
pub(crate) fn joins(plan: &mut Plan, mut stand_ins: StandIns) {
    let aliases: Vec<String> = stand_ins.keys().cloned().collect();
    for alias in aliases {
        let Some(cands) = stand_ins.remove(&alias) else {
            continue;
        };
        let mut by: BTreeMap<String, SExpr> = BTreeMap::new();
        for (c, e) in cands {
            by.entry(c).or_insert(e);
        }
        let r = refs(plan);
        let read = r.get(&alias);
        if !read.is_some_and(|cs| cs.iter().all(|c| by.contains_key(c))) || !take_out(plan, &alias)
        {
            continue;
        }
        let mut subst = |e: &mut SExpr| {
            if let SExpr::Column { alias: a, name } = e
                && *a == alias
                && let Some(s) = by.get(name)
            {
                *e = s.clone();
            }
        };
        each_expr(plan, &mut subst);
        for other in stand_ins.values_mut() {
            for (_, e) in other.iter_mut() {
                expr_each(e, &mut subst);
            }
        }
        each_plan(plan, &mut |p| {
            if let Plan::Filter { predicate, .. } = p {
                not_null(predicate);
            }
        });
    }
}
