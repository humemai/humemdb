//! A later pattern of a read starts from the rows that the earlier clauses gave (#1037).
//!
//! Each `MATCH` is a relation of its own, joined to the earlier rows. SQLite has no `LATERAL`,
//! and it does not take a join term into a `UNION ALL`, or into a join of several tables on the
//! right of a `LEFT JOIN`: it builds such a relation over the whole graph first. So where the two
//! share a node or relationship, the earlier rows become a `MATERIALIZED` table, computed once,
//! and each way to match the pattern keeps only the keys that table holds. The filter is an `IN`,
//! which drops rows the join would drop and repeats none, so the join stays as it was.

use std::collections::{BTreeMap, BTreeSet};

use crate::mapping::{Affinity, Collation, Mapping};
use crate::plan::{Plan, SExpr, SqlFn, SqlOp};
use crate::prune::{each_expr, each_plan, expr_each, parts, read_by, refs, top_names};

/// The name of a table of earlier rows, before its number.
pub(crate) const ROWS: &str = "humemdb_rows";

/// SQLite expands a table of rows wherever it is named, though it computes it once: each branch
/// that filters by it names it again, and so does the table after it. A chain of patterns
/// multiplies these, up to SQLite's "too many CTEs", so a pattern is restricted only while the
/// statement names tables of rows this many times at most.
const MAX_NAMED: usize = 256;

/// The most columns of a table of rows: SQLite refuses a `SELECT` of more than 2000.
const MAX_COLUMNS: usize = 1000;

/// The columns, by table alias, that hold the identity of a variable that a later pattern shares
/// with the rows before it: what the join of the two compares.
pub(crate) type Shared = BTreeSet<(String, String)>;

/// Restricts each later pattern of `plan` that SQLite would build whole, and puts the earlier
/// rows it starts from in front of the statement.
pub(crate) fn later_patterns(plan: &mut Plan, shared: &Shared, m: &Mapping) {
    let mut rows = Vec::new();
    walk(plan, false, shared, m, &mut rows);
    if rows.is_empty() {
        return;
    }
    project(plan, &mut rows);
    let body = Box::new(std::mem::replace(plan, Plan::Unit));
    *plan = Plan::With { rows, body };
}

/// Innermost first, since the rows before a pattern may hold an earlier one that is restricted.
/// Each entry of `rows` is still the relation as it was: [`project`] makes it a table.
///
/// `grouped`: a `SELECT` over `p` is an aggregate or `DISTINCT`, which is where SQLite cannot merge
/// a `UNION ALL` into an inner join and builds it whole.
fn walk(p: &mut Plan, grouped: bool, shared: &Shared, m: &Mapping, rows: &mut Vec<(String, Plan)>) {
    let grouped = match p {
        Plan::Aggregate { .. } | Plan::Project { distinct: true, .. } => true,
        // a subquery with a LIMIT stays one of its own, whatever is over it
        Plan::Limit { .. } => false,
        _ => grouped,
    };
    // the `WHERE` of an inner join sits right above it
    if let Plan::Filter { input, predicate } = p
        && matches!(**input, Plan::Join { .. })
    {
        for child in parts(input).1 {
            walk(child, grouped, shared, m, rows);
        }
        let mut terms = Vec::new();
        split(predicate.clone(), &mut terms);
        let all = terms.len();
        restrict_join(input, &mut terms, grouped, shared, m, rows);
        if terms.len() == all {
            return;
        }
        match terms.into_iter().reduce(and) {
            Some(rest) => *predicate = rest,
            None => *p = std::mem::replace(input.as_mut(), Plan::Unit),
        }
        return;
    }
    for child in parts(p).1 {
        walk(child, grouped, shared, m, rows);
    }
    restrict_join(p, &mut Vec::new(), grouped, shared, m, rows);
}

/// Restricts the right side of `p`, when it is a join that SQLite would build whole. `above` holds
/// the terms of the `WHERE` over an inner join: those that read the earlier rows only go with them
/// into their table.
fn restrict_join(
    p: &mut Plan,
    above: &mut Vec<SExpr>,
    grouped: bool,
    shared: &Shared,
    m: &Mapping,
    rows: &mut Vec<(String, Plan)>,
) {
    let Plan::Join {
        left,
        right,
        outer,
        on,
    } = p
    else {
        return;
    };
    let Plan::Derived { input, alias } = right.as_mut() else {
        return;
    };
    if matches!(**left, Plan::Unit) {
        return;
    }
    let mut branches: Vec<&mut Plan> = match input.as_mut() {
        // SQLite merges a UNION ALL into an inner join, and then searches from the earlier rows,
        // unless the rows are grouped
        Plan::Union { inputs, .. } if *outer || grouped => inputs.iter_mut().collect(),
        // SQLite merges one SELECT of one table into the join, and one of several tables too
        // where the join is inner
        one @ Plan::Project { .. } if *outer && tables(one).len() > 1 => vec![one],
        _ => return,
    };
    let mut aliases = BTreeSet::new();
    named(left, &inside(rows), &mut aliases);
    let earlier_only = |e: &SExpr| {
        let read = read_by(e);
        !*outer && !read.is_empty() && read.iter().all(|(a, _)| aliases.contains(a))
    };
    if !bounded(left) && !above.iter().any(|t| earlier_only(t) && finds(t)) {
        return;
    }
    // a pattern that looks a value up starts from it, which may be far less than the earlier rows
    let mut own = Vec::new();
    conjuncts(on, &mut own);
    own.extend(above.iter());
    if own.into_iter().any(|t| looks_up(t, alias)) {
        return;
    }
    let mut equal = Vec::new();
    conjuncts(on, &mut equal);
    let keys: Vec<(SExpr, &str)> = equal
        .into_iter()
        .filter_map(|e| match e {
            SExpr::Binary(SqlOp::Eq, earlier, later) => match later.as_ref() {
                SExpr::Column { alias: a, name }
                    if a == alias && shared.contains(&(a.clone(), name.clone())) =>
                {
                    Some(((**earlier).clone(), name.as_str()))
                }
                _ => None,
            },
            _ => None,
        })
        .collect();
    // rows in the order of an ORDER BY or of a search stay where they are: in a table of their
    // own, SQLite may read a UNION ALL among them branch by branch, and lose the order
    if ordered(left) {
        return;
    }
    let (named_once, width) = size(left, rows);
    if (branches.len() + 1) * named_once > MAX_NAMED || width > MAX_COLUMNS {
        return;
    }
    let name = format!("{ROWS}{}", rows.len() + 1);
    for (earlier, column) in &keys {
        let filters: Option<Vec<SExpr>> = branches
            .iter()
            .map(|b| filter(b, column, earlier, &name, m))
            .collect();
        let Some(filters) = filters else {
            continue;
        };
        for (b, f) in branches.iter_mut().zip(filters) {
            restrict(b, f);
        }
        let scan = Plan::Scan {
            table: name.clone(),
            alias: name.clone(),
        };
        let mut earlier_rows = std::mem::replace(left.as_mut(), scan);
        let (moved, kept): (Vec<SExpr>, Vec<SExpr>) =
            std::mem::take(above).into_iter().partition(earlier_only);
        *above = kept;
        if let Some(predicate) = moved.into_iter().reduce(and) {
            earlier_rows = Plan::Filter {
                input: Box::new(earlier_rows),
                predicate,
            };
        }
        rows.push((name, earlier_rows));
        return;
    }
}

/// Whether the rows of `p` are few however large the graph is: a `LIMIT`, a search, earlier rows
/// that already were, or a value looked up. A range, or no filter at all, is not: the rows may be
/// most of a table, and then reading the pattern once costs no more than searching from each.
fn bounded(p: &mut Plan) -> bool {
    match p {
        Plan::Limit { .. } | Plan::Search { .. } | Plan::Reach { .. } => true,
        Plan::Scan { table, .. } => table.starts_with(ROWS),
        // the filters inside the relation of a MATCH only join its tables
        Plan::Derived { alias, .. } if alias.starts_with('m') => false,
        Plan::Filter { input, predicate } => {
            let mut terms = Vec::new();
            conjuncts(predicate, &mut terms);
            terms.into_iter().any(finds) || bounded(input)
        }
        _ => parts(p).1.into_iter().any(bounded),
    }
}

fn ordered(p: &mut Plan) -> bool {
    matches!(p, Plan::Sort { .. } | Plan::Search { .. }) || parts(p).1.into_iter().any(ordered)
}

/// Whether `t` looks a value up: a column equal to a constant, a parameter, or an element of an
/// `UNWIND`, or to one of a list of them.
fn finds(t: &SExpr) -> bool {
    let given = |e: &SExpr| {
        let read = read_by(e);
        read.iter().all(|(a, _)| a.starts_with('u')) && (!read.is_empty() || has_constant(e))
    };
    let column = |e: &SExpr| !given(e) && !read_by(e).is_empty();
    match t {
        SExpr::Binary(SqlOp::Eq, a, b) => (column(a) && given(b)) || (column(b) && given(a)),
        SExpr::InList(x, list, _) => column(x) && given(list),
        SExpr::InValues(x, items) => column(x) && items.iter().all(given),
        _ => false,
    }
}

fn has_constant(e: &SExpr) -> bool {
    let mut found = false;
    expr_each(&mut e.clone(), &mut |x| {
        found |= matches!(
            x,
            SExpr::Param(_) | SExpr::Int(_) | SExpr::Float(_) | SExpr::Str(_)
        );
    });
    found
}

/// Whether `t` holds a column of the pattern `alias` equal to a constant or a parameter, or to one
/// of a list of them.
fn looks_up(t: &SExpr, alias: &str) -> bool {
    let of_pattern = |e: &SExpr| read_by(e).iter().any(|(a, _)| a == alias);
    let given = |e: &SExpr| read_by(e).is_empty() && has_constant(e);
    match t {
        SExpr::Binary(SqlOp::Eq, a, b) => {
            (of_pattern(a) && given(b)) || (of_pattern(b) && given(a))
        }
        SExpr::InList(x, list, _) => of_pattern(x) && given(list),
        SExpr::InValues(x, items) => of_pattern(x) && items.iter().all(given),
        _ => false,
    }
}

fn and(a: SExpr, b: SExpr) -> SExpr {
    SExpr::Binary(SqlOp::And, Box::new(a), Box::new(b))
}

fn split(e: SExpr, out: &mut Vec<SExpr>) {
    match e {
        SExpr::Binary(SqlOp::And, a, b) => {
            split(*a, out);
            split(*b, out);
        }
        e => out.push(e),
    }
}

fn conjuncts<'e>(e: &'e SExpr, out: &mut Vec<&'e SExpr>) {
    match e {
        SExpr::Binary(SqlOp::And, a, b) => {
            conjuncts(a, out);
            conjuncts(b, out);
        }
        e => out.push(e),
    }
}

/// The tables of one branch of a pattern, each with its alias.
fn tables(branch: &Plan) -> Vec<(&str, &str)> {
    match branch {
        Plan::Scan { table, alias } => vec![(table, alias)],
        Plan::Expand {
            input,
            table,
            alias,
            ..
        } => {
            let mut t = tables(input);
            t.push((table, alias));
            t
        }
        Plan::Project { input, .. } | Plan::Filter { input, .. } => tables(input),
        _ => Vec::new(),
    }
}

/// The term that keeps in `branch` only the keys, in its column `column`, that the rows `name`
/// hold in `earlier`. `None` when the column does not compare as the join does, so that the term
/// could drop a row that the join keeps.
fn filter(branch: &Plan, column: &str, earlier: &SExpr, name: &str, m: &Mapping) -> Option<SExpr> {
    let Plan::Project { input, items, .. } = branch else {
        return None;
    };
    let tables = tables(input);
    // a column of a table of the branch, compared as the join compares it
    let key = |e: &SExpr| match e {
        SExpr::Column { alias, name } => {
            let (table, _) = tables.iter().find(|(_, a)| a == alias)?;
            (m.collation(table, name) == Collation::Binary)
                .then(|| (e.clone(), (table.to_string(), name.clone())))
        }
        _ => None,
    };
    let rows = |value: SExpr, tests: Vec<SExpr>| {
        let mut from = Plan::Scan {
            table: name.to_owned(),
            alias: name.to_owned(),
        };
        if let Some(predicate) = tests.into_iter().reduce(and) {
            from = Plan::Filter {
                input: Box::new(from),
                predicate,
            };
        }
        Box::new(Plan::Project {
            input: Box::new(from),
            items: vec![(value, "k".to_owned())],
            distinct: false,
        })
    };
    let (item, _) = items.iter().find(|(_, n)| n == column)?;
    match item {
        // an id over several tables, or of several columns, is a JSON array: the names that
        // tell the table, then the key. Its first key column is enough for the index.
        SExpr::Call(SqlFn::JsonArray, args) => {
            let part = |i: usize| {
                SExpr::Call(
                    SqlFn::JsonGet,
                    vec![earlier.clone(), SExpr::Str(format!("$[{i}]"))],
                )
            };
            let at = args.iter().position(|a| !matches!(a, SExpr::Str(_)))?;
            let (own, of) = key(&args[at])?;
            // JSON text holds an integer and a text as they are, and rounds a real
            if !matches!(
                m.affinities.get(&of),
                Some(Affinity::Integer | Affinity::Text)
            ) {
                return None;
            }
            let tests = args[..at]
                .iter()
                .enumerate()
                .map(|(i, tag)| SExpr::Binary(SqlOp::Eq, Box::new(part(i)), Box::new(tag.clone())))
                .collect();
            Some(SExpr::InRows(Box::new(own), rows(part(at), tests)))
        }
        e => Some(SExpr::InRows(
            Box::new(key(e)?.0),
            rows(earlier.clone(), Vec::new()),
        )),
    }
}

fn restrict(branch: &mut Plan, term: SExpr) {
    let Plan::Project { input, .. } = branch else {
        return;
    };
    match input.as_mut() {
        Plan::Filter { predicate, .. } => {
            let first = std::mem::replace(predicate, SExpr::Null);
            *predicate = and(first, term);
        }
        from => {
            let under = std::mem::replace(from, Plan::Unit);
            *from = Plan::Filter {
                input: Box::new(under),
                predicate: term,
            };
        }
    }
}

/// The aliases that the `FROM` of `p` names, with those of the earlier tables of rows it reads.
fn named(p: &Plan, before: &BTreeMap<String, BTreeSet<String>>, out: &mut BTreeSet<String>) {
    match p {
        Plan::Scan { alias, .. } => match before.get(alias) {
            Some(inside) => out.extend(inside.iter().cloned()),
            None => {
                out.insert(alias.clone());
            }
        },
        Plan::Expand { input, alias, .. } | Plan::Unwind { input, alias, .. } => {
            out.insert(alias.clone());
            named(input, before, out);
        }
        Plan::Derived { alias, .. } | Plan::Search { alias, .. } | Plan::Reach { alias, .. } => {
            out.insert(alias.clone());
        }
        Plan::Join { left, right, .. } => {
            named(left, before, out);
            named(right, before, out);
        }
        Plan::Filter { input, .. } => named(input, before, out),
        _ => {}
    }
}

/// What a table of the rows of `p` would cost: the tables of rows that SQLite expands where it is
/// named once, and no fewer columns than it would have.
fn size(p: &mut Plan, rows: &[(String, Plan)]) -> (usize, usize) {
    let mut before: Vec<(usize, usize)> = Vec::new();
    for (_, relation) in rows {
        let next = measure(&mut relation.clone(), rows, &before);
        before.push(next);
    }
    measure(p, rows, &before)
}

fn measure(p: &mut Plan, rows: &[(String, Plan)], before: &[(usize, usize)]) -> (usize, usize) {
    let (mut named, mut width) = (1usize, 0usize);
    each_plan(p, &mut |q| {
        if let Plan::Scan { table, .. } = q
            && let Some(i) = rows.iter().position(|(n, _)| n == table)
        {
            named = named.saturating_add(before[i].0);
            width = width.max(before[i].1);
        }
    });
    (named, width.saturating_add(columns(p)))
}

/// The columns of the relations that the `FROM` of `p` names, but for tables of rows.
fn columns(p: &mut Plan) -> usize {
    match p {
        Plan::Derived { input, .. } => top_names(input).map_or(0, |n| n.len()),
        _ => parts(p).1.into_iter().map(columns).sum(),
    }
}

/// The aliases inside each table of earlier rows.
fn inside(rows: &[(String, Plan)]) -> BTreeMap<String, BTreeSet<String>> {
    let mut inside = BTreeMap::new();
    for (name, relation) in rows {
        let mut aliases = BTreeSet::new();
        named(relation, &inside, &mut aliases);
        inside.insert(name.clone(), aliases);
    }
    inside
}

/// Makes each relation of `rows` a table of the columns that the rest of the statement reads of
/// it, and reads them from there.
fn project(body: &mut Plan, rows: &mut [(String, Plan)]) {
    let inside = inside(rows);
    // the last first: its table passes on the columns of the earlier ones, which are then read
    // from their tables in turn
    for i in (0..rows.len()).rev() {
        let (upto, later) = rows.split_at_mut(i + 1);
        let (name, relation) = &mut upto[i];
        let aliases = &inside[name.as_str()];
        let mut read = refs(body);
        for (_, r) in later.iter_mut() {
            for (a, columns) in refs(r) {
                read.entry(a).or_default().extend(columns);
            }
        }
        let mut items = Vec::new();
        for (a, columns) in &read {
            if !aliases.contains(a) {
                continue;
            }
            for c in columns {
                let column = SExpr::Column {
                    alias: a.clone(),
                    name: c.clone(),
                };
                items.push((column, format!("{a}_{c}")));
            }
        }
        let mut rename = |e: &mut SExpr| {
            if let SExpr::Column { alias, name: c } = e
                && aliases.contains(alias)
            {
                *c = format!("{alias}_{c}");
                *alias = name.clone();
            }
        };
        each_expr(body, &mut rename);
        for (_, r) in later.iter_mut() {
            each_expr(r, &mut rename);
        }
        let under = std::mem::replace(relation, Plan::Unit);
        *relation = Plan::Project {
            input: Box::new(under),
            items,
            distinct: false,
        };
    }
}
