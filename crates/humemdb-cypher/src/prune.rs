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

use crate::mapping::Collation;
use crate::plan::{Plan, SExpr, SearchPlan, SqlFn, SqlOp};

/// The columns read, by table alias.
type Refs = BTreeMap<String, BTreeSet<String>>;

/// For a node alias, the columns of its key and what may stand in for each: the column of a
/// relationship row that references it, under a reference the database enforces.
pub(crate) type StandIns = BTreeMap<String, Vec<(String, SExpr)>>;

/// The expressions of one plan node and its child plans.
pub(crate) fn parts(p: &mut Plan) -> (Vec<&mut SExpr>, Vec<&mut Plan>) {
    match p {
        Plan::Unit | Plan::Scan { .. } => (Vec::new(), Vec::new()),
        Plan::Expand { input, on, .. } => (vec![on], vec![input.as_mut()]),
        Plan::Join {
            left, right, on, ..
        } => (vec![on], vec![left.as_mut(), right.as_mut()]),
        Plan::Unwind { input, list, .. } => (vec![list], vec![input.as_mut()]),
        Plan::Cheapest { input, args, .. } => (args.iter_mut().collect(), vec![input.as_mut()]),
        Plan::Graph { input, .. } => (Vec::new(), vec![input.as_mut()]),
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
        Plan::Union { inputs, .. } => (Vec::new(), inputs.iter_mut().collect()),
        Plan::Derived { input, .. } => (Vec::new(), vec![input.as_mut()]),
        Plan::With { rows, body } => (
            Vec::new(),
            rows.iter_mut()
                .map(|(_, p)| p)
                .chain(std::iter::once(body.as_mut()))
                .collect(),
        ),
        Plan::Reach { reach, .. } => (
            reach
                .stop
                .iter_mut()
                .chain(reach.edges.iter_mut().filter_map(|e| e.test.as_mut()))
                .collect(),
            vec![reach.seed.as_mut()],
        ),
        Plan::Walk { walk, .. } => (
            Vec::new(),
            std::iter::once(&mut walk.seed)
                .chain(walk.steps.iter_mut())
                .collect(),
        ),
        Plan::Search { search, .. } => (
            match search {
                SearchPlan::FullText { query, limit, .. } => {
                    std::iter::once(query).chain(limit.iter_mut()).collect()
                }
                SearchPlan::Vector {
                    query,
                    k,
                    selection,
                    ..
                } => std::iter::once(query)
                    .chain(std::iter::once(k))
                    .chain(selection.iter_mut().map(|s| &mut s.filter))
                    .collect(),
            },
            Vec::new(),
        ),
    }
}

/// Keep SQLite from flattening a `UNION ALL` of a statement that has a [`Plan::Graph`] into the
/// statement, be it the node tables of the call or the labels of another pattern: each of its
/// parts would then have the table function to itself, and compute the whole graph again. A
/// `LIMIT` inside a join is what it does not flatten.
pub(crate) fn compute_graphs_once(plan: &mut Plan) {
    fn has_graph(p: &mut Plan) -> bool {
        matches!(p, Plan::Graph { .. }) || parts(p).1.into_iter().any(has_graph)
    }
    fn limit_unions(p: &mut Plan) {
        if let Plan::Derived { input, .. } = p
            && matches!(**input, Plan::Union { distinct: None, .. })
        {
            let union = std::mem::replace(input.as_mut(), Plan::Unit);
            **input = Plan::Limit {
                input: Box::new(union),
                skip: None,
                limit: Some(SExpr::Int(-1)),
            };
        }
        parts(p).1.into_iter().for_each(limit_unions);
    }
    if has_graph(plan) {
        limit_unions(plan);
    }
}

/// The direct subexpressions of an expression (not the plan of an `EXISTS`).
pub(crate) fn subexprs(e: &mut SExpr) -> Vec<&mut SExpr> {
    match e {
        SExpr::Column { .. }
        | SExpr::Out(_)
        | SExpr::Null
        | SExpr::Int(_)
        | SExpr::Float(_)
        | SExpr::Str(_)
        | SExpr::Bool(_)
        | SExpr::Param(_)
        | SExpr::Exists(_)
        | SExpr::Scalar(_) => Vec::new(),
        SExpr::Not(x)
        | SExpr::Neg(x)
        | SExpr::Unindexed(x)
        | SExpr::IsNull(_, x)
        | SExpr::InRows(x, _)
        | SExpr::Exact(x, _)
        | SExpr::Collate(x, _) => vec![x.as_mut()],
        SExpr::Binary(_, a, b) | SExpr::InList(a, b, _) | SExpr::NumberGuard(a, b) => {
            vec![a.as_mut(), b.as_mut()]
        }
        SExpr::Quant { list, pred, .. } => vec![list.as_mut(), pred.as_mut()],
        SExpr::Comprehension {
            list, pred, item, ..
        } => [Some(list), pred.as_mut(), Some(item)]
            .into_iter()
            .flatten()
            .map(|x| x.as_mut())
            .collect(),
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

/// Calls `f` on every expression of the plan, inside `EXISTS` and `COUNT` too, the inner ones first.
pub(crate) fn each_expr(p: &mut Plan, f: &mut dyn FnMut(&mut SExpr)) {
    let (es, ps) = parts(p);
    for e in es {
        expr_each(e, f);
    }
    for c in ps {
        each_expr(c, f);
    }
}

pub(crate) fn expr_each(e: &mut SExpr, f: &mut dyn FnMut(&mut SExpr)) {
    if let SExpr::Exists(p) | SExpr::Scalar(p) | SExpr::InRows(_, p) = e {
        each_expr(p, f);
    }
    for x in subexprs(e) {
        expr_each(x, f);
    }
    f(e);
}

/// Calls `f` on every plan node, inside `EXISTS` and `COUNT` too, the outer ones first.
pub(crate) fn each_plan(p: &mut Plan, f: &mut dyn FnMut(&mut Plan)) {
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
    if let SExpr::Exists(p) | SExpr::Scalar(p) | SExpr::InRows(_, p) = e {
        each_plan(p, f);
    }
    for x in subexprs(e) {
        exists_each(x, f);
    }
}

/// The columns the plan reads, by alias. Aliases are unique in a plan, so this is per table.
pub(crate) fn refs(p: &mut Plan) -> Refs {
    refs_and_exists(p).0
}

fn refs_and_exists(p: &mut Plan) -> (Refs, bool) {
    let mut r = Refs::new();
    let mut exists = false;
    each_expr(p, &mut |e| match e {
        SExpr::Column { alias, name } => {
            r.entry(alias.clone()).or_default().insert(name.clone());
        }
        SExpr::Exists(_) => exists = true,
        _ => {}
    });
    (r, exists)
}

/// The output columns of the same projection that a sort key reads.
fn outs(e: &mut SExpr, out: &mut BTreeSet<String>) {
    expr_each(e, &mut |x| {
        if let SExpr::Out(n) = x {
            out.insert(n.clone());
        }
    });
}

/// The most tables that one `SELECT` of the plan joins.
pub(crate) fn widest_join(plan: &mut Plan) -> usize {
    fn width(p: &Plan) -> usize {
        match p {
            Plan::Unit => 0,
            Plan::Scan { .. } => 1,
            Plan::Expand { input, .. }
            | Plan::Unwind { input, .. }
            | Plan::Cheapest { input, .. }
            | Plan::Graph { input, .. } => width(input) + 1,
            // a right side with conditions of its own is rendered as one derived table
            Plan::Join { left, right, .. } => {
                width(left)
                    + match right.as_ref() {
                        Plan::Filter { .. } => 1,
                        other => width(other),
                    }
            }
            Plan::Filter { input, .. } => width(input),
            _ => 1,
        }
    }
    let mut widest = 0;
    each_plan(plan, &mut |p| widest = widest.max(width(p)));
    widest
}

/// The derived table columns that pass on a column under `NOCASE` or `RTRIM`, by alias.
type Passed = BTreeMap<(String, String), Collation>;

/// Marks the operand of an equality or of `IN` that reads a derived table's column over a
/// column under `NOCASE` or `RTRIM`, as the column itself is marked, so that it is also tested
/// under that collation: SQLite moves the test into the derived table, where an index of the
/// column then serves it (#235).
pub(crate) fn passed_collations(plan: &mut Plan) {
    let mut found = Passed::new();
    // until a column passed on through several derived tables is found in each
    loop {
        let before = found.len();
        each_plan(plan, &mut |p| {
            if let Plan::Derived { input, alias } = p {
                projected(input, alias, &mut found);
            }
        });
        if found.len() == before {
            break;
        }
    }
    if found.is_empty() {
        return;
    }
    each_expr(plan, &mut |e| match e {
        SExpr::Binary(SqlOp::Eq, a, b) => {
            mark(a, &found);
            mark(b, &found);
        }
        SExpr::InList(x, ..) | SExpr::InValues(x, _) => mark(x, &found),
        _ => {}
    });
}

fn projected(p: &Plan, alias: &str, found: &mut Passed) {
    match p {
        Plan::Project { items, .. } => {
            for (e, name) in items {
                let own = match e {
                    SExpr::Exact(_, own @ (Collation::NoCase | Collation::RTrim)) => {
                        Some(own.clone())
                    }
                    SExpr::Column { alias, name } => {
                        found.get(&(alias.clone(), name.clone())).cloned()
                    }
                    _ => None,
                };
                if let Some(own) = own {
                    found.entry((alias.to_owned(), name.clone())).or_insert(own);
                }
            }
        }
        Plan::Union { inputs, .. } => {
            for i in inputs {
                projected(i, alias, found);
            }
        }
        _ => {}
    }
}

fn mark(e: &mut SExpr, found: &Passed) {
    let own = match e {
        SExpr::Column { alias, name } => found.get(&(alias.clone(), name.clone())),
        _ => None,
    };
    if let Some(own) = own {
        *e = SExpr::Exact(Box::new(e.clone()), own.clone());
    }
}

/// A field of a text column is read from the column as it is. A derived table passes a column
/// under `NOCASE` or `RTRIM` on as `COLLATE BINARY`, which `json_extract` would keep and no index
/// of the column then matches, so it passes the column on a second time for this read. The value
/// of a field takes no collation from the column.
pub(crate) fn raw_json_columns(plan: &mut Plan) {
    let mut collated = BTreeMap::new();
    each_plan(plan, &mut |p| {
        if let Plan::Derived { input, alias } = p
            && let Plan::Project {
                items,
                distinct: false,
                ..
            } = &**input
        {
            for (e, name) in items {
                if let SExpr::Exact(column, _) = e {
                    collated.insert((alias.clone(), name.clone()), (**column).clone());
                }
            }
        }
    });
    let mut read = BTreeSet::new();
    each_expr(plan, &mut |e| {
        if let SExpr::Call(SqlFn::JsonObjectText, args) = e
            && let Some(SExpr::Column { alias, name }) = args.first_mut()
            && collated.contains_key(&(alias.clone(), name.clone()))
        {
            read.insert((alias.clone(), name.clone()));
            name.push('r');
        }
    });
    each_plan(plan, &mut |p| {
        if let Plan::Derived { input, alias } = p
            && let Plan::Project { items, .. } = &mut **input
        {
            for key in read.iter().filter(|(a, _)| a == alias) {
                items.push((collated[key].clone(), format!("{}r", key.1)));
            }
        }
    });
}

/// Keeps in the projections at the top of a derived table the columns in `keep` and those its
/// own sort keys read. A `DISTINCT` projection keeps all of them, since they decide its rows.
/// An aggregation keeps its grouping keys and what it computes, which cost the same. A grouped
/// one drops the other plain columns that nothing reads: those of the outer rows of a CALL.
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
        // Even a column the caller drops can distinguish two rows of a UNION.
        Plan::Union {
            distinct: Some(_), ..
        } => false,
        Plan::Union { inputs, .. } => {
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
        Plan::Aggregate {
            items,
            group_by,
            distinct: false,
            ..
        } if !group_by.is_empty() => {
            let n = items.len();
            items.retain(|(e, name)| {
                !matches!(e, SExpr::Column { .. })
                    || group_by.contains(e)
                    || keep.is_some_and(|k| k.contains(name))
                    || sorted.contains(name)
            });
            items.len() != n
        }
        _ => false,
    }
}

/// The names of the columns at the top of a projection, through its sort and limit.
pub(crate) fn top_names(p: &Plan) -> Option<Vec<&str>> {
    match p {
        Plan::Limit { input, .. } | Plan::Sort { input, .. } => top_names(input),
        Plan::Project { items, .. } | Plan::Aggregate { items, .. } => {
            Some(items.iter().map(|(_, n)| n.as_str()).collect())
        }
        _ => None,
    }
}

/// When the last projection returns the columns of the one below it, in the same order (it
/// returns values, no node or relationship), the one below is the statement. As its own
/// level, SQLite runs it as a co-routine and cannot merge a `UNION ALL` under `ORDER BY ...
/// LIMIT` (`labels.top10`). Results are read by position, so the names do not matter.
fn last(plan: &mut Plan) -> bool {
    let Plan::Project {
        input,
        items,
        distinct: false,
    } = plan
    else {
        return false;
    };
    let Plan::Derived {
        input: inner,
        alias,
    } = input.as_mut()
    else {
        return false;
    };
    let same = top_names(inner).is_some_and(|names| {
        names.len() == items.len()
            && items.iter().zip(&names).all(|((e, _), n)| {
                matches!(e, SExpr::Column { alias: a, name } if a == alias && name == n)
            })
    });
    if same {
        *plan = std::mem::replace(inner.as_mut(), Plan::Unit);
    }
    same
}

/// Drops the columns that nothing reads from the tables of the rows before each CALL, but for
/// the first, which numbers the rows. The later table first, since it may read an earlier one.
pub(crate) fn rows_before_calls(plan: &mut Plan) {
    let Plan::With { rows, .. } = plan else {
        return;
    };
    let names: Vec<String> = rows.iter().map(|(n, _)| n.clone()).collect();
    for name in names.iter().rev() {
        let mut aliases = BTreeSet::new();
        each_plan(plan, &mut |p| {
            if let Plan::Scan { table, alias } = p
                && table == name
            {
                aliases.insert(alias.clone());
            }
        });
        let read: BTreeSet<String> = refs(plan)
            .into_iter()
            .filter(|(alias, _)| aliases.contains(alias))
            .flat_map(|(_, columns)| columns)
            .collect();
        let Plan::With { rows, .. } = plan else {
            return;
        };
        if let Some((_, Plan::Project { items, .. })) = rows.iter_mut().find(|(n, _)| n == name) {
            let mut first = true;
            items.retain(|(_, column)| std::mem::take(&mut first) || read.contains(column));
            columns(plan);
        }
    }
}

/// Drops the columns of derived tables that nothing reads, until none is left to drop (a
/// column dropped outside may leave one inside unread). Returns whether the remaining
/// plan contains an `EXISTS` that might need the same-row rewrite.
pub(crate) fn columns(plan: &mut Plan) -> bool {
    // Drop an exact pass-through before collecting references to all its columns.
    // Otherwise an unused precision flag may hide the match until pruning finishes.
    let collapsed = last(plan);
    let has_exists = loop {
        let (r, exists) = refs_and_exists(plan);
        let mut changed = false;
        each_plan(plan, &mut |p| {
            if let Plan::Derived { input, alias } = p {
                changed |= prune_top(input, r.get(alias.as_str()), &BTreeSet::new());
            }
        });
        if !changed {
            break exists;
        }
    };
    if !collapsed {
        last(plan);
    }
    has_exists
}

#[cfg(test)]
#[test]
fn drop_the_last_projection_before_or_after_pruning_a_precision_flag() {
    let value = (SExpr::Int(7), "value".to_string());
    let project = |items| Plan::Project {
        input: Box::new(Plan::Unit),
        items,
        distinct: false,
    };
    let result = project(vec![value.clone()]);
    for inner in [
        result.clone(),
        project(vec![value.clone(), (SExpr::Bool(true), "half".into())]),
    ] {
        let mut plan = Plan::Project {
            input: Box::new(Plan::Derived {
                alias: "g".into(),
                input: Box::new(inner.clone()),
            }),
            items: vec![(
                SExpr::Column {
                    alias: "g".into(),
                    name: "value".into(),
                },
                "v".into(),
            )],
            distinct: false,
        };
        assert_eq!(last(&mut plan.clone()), inner == result);
        assert!(!columns(&mut plan));
        assert_eq!(plan, result);
    }
}

#[test]
fn find_exists_in_a_nested_expression_during_pruning() {
    let mut plan = Plan::Filter {
        input: Box::new(Plan::Unit),
        predicate: SExpr::IsNull(false, Box::new(SExpr::Exists(Box::new(Plan::Unit)))),
    };
    assert!(columns(&mut plan));
}

/// Takes the tables in `gone` out of chains of tables joined without conditions of their own
/// (the conditions are in a filter above), and says how many it took out. When one starts its
/// chain, the table after it starts it instead; a table alone is left where it is.
fn take_out<V>(p: &mut Plan, gone: &BTreeMap<String, V>) -> usize {
    // a pass runs outer tables first, so a table that comes to start its chain is taken out by
    // the next pass
    let mut total = 0;
    loop {
        let n = take_out_once(p, gone);
        total += n;
        if n == 0 {
            return total;
        }
    }
}

fn take_out_once<V>(p: &mut Plan, gone: &BTreeMap<String, V>) -> usize {
    let mut n = 0;
    each_plan(p, &mut |q| {
        loop {
            let next = match q {
                Plan::Expand {
                    input,
                    alias,
                    on: SExpr::Bool(true),
                    ..
                } if gone.contains_key(alias.as_str()) => {
                    std::mem::replace(input.as_mut(), Plan::Unit)
                }
                Plan::Expand {
                    input,
                    table,
                    alias,
                    on: SExpr::Bool(true),
                } if matches!(input.as_ref(), Plan::Scan { alias: s, .. } if gone.contains_key(s.as_str())) => {
                    Plan::Scan {
                        table: std::mem::take(table),
                        alias: std::mem::take(alias),
                    }
                }
                _ => break,
            };
            *q = next;
            n += 1;
        }
    });
    n
}

/// The columns an expression reads.
pub(crate) fn read_by(e: &SExpr) -> Vec<(String, String)> {
    let mut out = Vec::new();
    expr_each(&mut e.clone(), &mut |x| {
        if let SExpr::Column { alias, name } = x {
            out.push((alias.clone(), name.clone()));
        }
    });
    out
}

/// Replaces a column of a dropped table by what stands in for it.
fn stand_in(e: &mut SExpr, alias: &str, by: &BTreeMap<String, SExpr>) {
    if let SExpr::Column { alias: a, name } = e
        && a == alias
        && let Some(s) = by.get(name)
    {
        *e = s.clone();
    }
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
///
/// The tables to drop are decided first, on the columns read, kept up to date as each one
/// goes; then the plan is rewritten once, so the cost stays linear in the size of the plan.
pub(crate) fn joins(plan: &mut Plan, mut stand_ins: StandIns) {
    if stand_ins.is_empty() {
        return;
    }
    let mut read = refs(plan);
    // each dropped table, with what stands in for its columns, in terms of the tables kept
    let mut gone: BTreeMap<String, BTreeMap<String, SExpr>> = BTreeMap::new();
    let aliases: Vec<String> = stand_ins.keys().cloned().collect();
    // the tables that a stand-in reads: a dropped table that none of them reads has nothing to
    // rewrite in the others, so a long path does not walk every stand-in once per dropped table.
    // What a stand-in is rewritten to is made of the columns of other stand-ins, so the set
    // stays whole.
    let standing_on: BTreeSet<String> = stand_ins
        .values()
        .flatten()
        .flat_map(|(_, e)| read_by(e))
        .map(|(a, _)| a)
        .collect();
    for alias in aliases {
        let Some(cands) = stand_ins.remove(&alias) else {
            continue;
        };
        let mut by: BTreeMap<String, SExpr> = BTreeMap::new();
        for (c, e) in cands {
            by.entry(c).or_insert(e);
        }
        let Some(cols) = read.get(&alias) else {
            continue;
        };
        let covered = cols.iter().all(|c| {
            by.get(c)
                .is_some_and(|e| read_by(e).iter().all(|(a, _)| *a != alias))
        });
        if !covered {
            continue;
        }
        let mut now = Vec::new();
        for c in cols {
            now.extend(read_by(&by[c]));
        }
        read.remove(&alias);
        for (a, n) in now {
            read.entry(a).or_default().insert(n);
        }
        if standing_on.contains(&alias) {
            for e in stand_ins
                .values_mut()
                .flat_map(|v| v.iter_mut().map(|(_, e)| e))
                .chain(gone.values_mut().flat_map(|m| m.values_mut()))
            {
                expr_each(e, &mut |x| stand_in(x, &alias, &by));
            }
        }
        gone.insert(alias, by);
    }
    if gone.is_empty() {
        return;
    }
    let before = plan.clone();
    // A guard on a fallible projection can repeat the same EXISTS subplan.
    // Count every occurrence, even when the copies share an alias.
    let mut expected = 0;
    each_plan(plan, &mut |p| {
        if let Plan::Scan { alias, .. } | Plan::Expand { alias, .. } = p
            && gone.contains_key(alias)
        {
            expected += 1;
        }
    });
    if expected < gone.len() || take_out(plan, &gone) != expected {
        // A table alone in its chain cannot be removed. Keep the joins.
        *plan = before;
        return;
    }
    each_expr(plan, &mut |e| {
        let dropped = match e {
            SExpr::Column { alias, .. } => gone.get_key_value(alias.as_str()),
            _ => None,
        };
        if let Some((a, by)) = dropped {
            let a = a.clone();
            stand_in(e, &a, by);
        }
    });
    each_plan(plan, &mut |p| {
        if let Plan::Filter { predicate, .. } = p {
            not_null(predicate);
        }
    });
}

/// A pattern predicate that asks for a row of the outer node's own table, matched on that
/// table's key, as a test on the outer row (item 3 of #115). `NOT (f)-[:R]->()` over a foreign
/// key `R` of `f`'s table, the end node dropped by [`joins`], is `NOT EXISTS (SELECT ... FROM t
/// WHERE key = f.key AND r IS NOT NULL)`; the key is unique, so that row is `f`'s own and the
/// test reads `f`'s column `r` without a correlated subquery. Only when the inner filter is
/// made of null tests, which are never null themselves, so the test is true or false as
/// `EXISTS` is; and the test keeps that the outer key is not null, as the equality does.
/// `keys` holds each table with a key of one column, as `(table, column)`.
pub(crate) fn same_row(plan: &mut Plan, keys: &BTreeSet<(String, String)>) {
    if keys.is_empty() {
        return;
    }
    each_plan(plan, &mut |p| {
        if let Plan::Filter { input, predicate } = p {
            expr_each(predicate, &mut |e| {
                if let Some(t) = same_row_test(e, input, keys) {
                    *e = t;
                }
            });
        }
    });
}

fn same_row_test(e: &SExpr, outer: &mut Plan, keys: &BTreeSet<(String, String)>) -> Option<SExpr> {
    let SExpr::Exists(sub) = e else {
        return None;
    };
    let Plan::Filter { input, predicate } = sub.as_ref() else {
        return None;
    };
    let Plan::Derived {
        input: inner,
        alias: mi,
    } = input.as_ref()
    else {
        return None;
    };
    let Plan::Project {
        input: q,
        items,
        distinct: false,
    } = inner.as_ref()
    else {
        return None;
    };
    let [(SExpr::Column { alias: t, name: k }, ci)] = items.as_slice() else {
        return None;
    };
    let SExpr::Binary(SqlOp::Eq, a, b) = predicate else {
        return None;
    };
    let (mo, co) = match (a.as_ref(), b.as_ref()) {
        (SExpr::Column { alias: x, name: n }, SExpr::Column { alias: y, name: o })
        | (SExpr::Column { alias: y, name: o }, SExpr::Column { alias: x, name: n })
            if y == mi && o == ci && x != mi =>
        {
            (x.clone(), n.clone())
        }
        _ => return None,
    };
    // the inner rows: one table, filtered by null tests of its own columns
    let mut tests: Vec<&SExpr> = Vec::new();
    let mut at = q.as_ref();
    let table = loop {
        match at {
            Plan::Filter { input, predicate } => {
                tests.push(predicate);
                at = input;
            }
            Plan::Scan { table, alias } if alias == t => break table,
            _ => return None,
        }
    };
    if !keys.contains(&(table.clone(), k.clone())) {
        return None;
    }
    let mut read = BTreeSet::new();
    let mut stack = tests.clone();
    while let Some(x) = stack.pop() {
        match x {
            SExpr::Binary(SqlOp::And, a, b) => stack.extend([a.as_ref(), b.as_ref()]),
            SExpr::IsNull(_, c) => match c.as_ref() {
                SExpr::Column { alias, name } if alias == t => {
                    read.insert(name.clone());
                }
                _ => return None,
            },
            _ => return None,
        }
    }
    // the outer row: the same table under the same key, in a derived table of the input
    let Some(Plan::Derived { input: dp, .. }) = find_derived(outer, &mo) else {
        return None;
    };
    let Plan::Project {
        input: from,
        items: outs,
        distinct: false,
    } = dp.as_mut()
    else {
        return None;
    };
    let s = match outs.iter().find(|(_, n)| *n == co) {
        Some((SExpr::Column { alias, name }, _)) if name == k => alias.clone(),
        _ => return None,
    };
    if table_of(from, &s) != Some(table.as_str()) {
        return None;
    }
    let mut by = BTreeMap::new();
    for c in &read {
        let own = SExpr::Column {
            alias: s.clone(),
            name: c.clone(),
        };
        let name = match outs.iter().find(|(e, _)| *e == own) {
            Some((_, n)) => n.clone(),
            None => {
                let n = format!("{co}_{c}");
                outs.push((own, n.clone()));
                n
            }
        };
        by.insert(
            c.clone(),
            SExpr::Column {
                alias: mo.clone(),
                name,
            },
        );
    }
    let mut test = SExpr::IsNull(
        true,
        Box::new(SExpr::Column {
            alias: mo.clone(),
            name: co.clone(),
        }),
    );
    for x in tests {
        let mut x = x.clone();
        expr_each(&mut x, &mut |y| stand_in(y, t, &by));
        test = SExpr::Binary(SqlOp::And, Box::new(test), Box::new(x));
    }
    Some(test)
}

/// The derived table `alias` in the `FROM` part of a relation.
fn find_derived<'a>(p: &'a mut Plan, alias: &str) -> Option<&'a mut Plan> {
    if matches!(p, Plan::Derived { alias: a, .. } if a == alias) {
        return Some(p);
    }
    match p {
        Plan::Expand { input, .. } | Plan::Filter { input, .. } | Plan::Unwind { input, .. } => {
            find_derived(input, alias)
        }
        Plan::Join { left, right, .. } => match find_derived(left, alias) {
            Some(x) => Some(x),
            None => find_derived(right, alias),
        },
        _ => None,
    }
}

/// The table under `alias` in the `FROM` part of a relation.
fn table_of<'a>(p: &'a Plan, alias: &str) -> Option<&'a str> {
    match p {
        Plan::Scan { table, alias: a }
        | Plan::Expand {
            table, alias: a, ..
        } if a == alias => Some(table),
        Plan::Expand { input, .. } | Plan::Filter { input, .. } | Plan::Unwind { input, .. } => {
            table_of(input, alias)
        }
        Plan::Join { left, right, .. } => table_of(left, alias).or_else(|| table_of(right, alias)),
        _ => None,
    }
}
