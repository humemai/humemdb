//! A later pattern of a read starts from the rows that the earlier clauses gave (#1037).
//!
//! Each `MATCH` is a relation of its own, joined to the earlier rows. SQLite has no `LATERAL`,
//! and it does not take a join term into a `UNION ALL`, or into a join of several tables on the
//! right of a `LEFT JOIN`: it builds such a relation over the whole graph first. So where the two
//! share a node or relationship, the earlier rows become a `MATERIALIZED` table, computed once,
//! and each way to match the pattern keeps only the keys that table holds. The filter is an `IN`,
//! which drops rows the join would drop and repeats none, so the join stays as it was.
//!
//! A path without an upper bound is such a relation wherever it stands: its recursive table starts
//! from every node of a table. Where it starts at a node the two share, its seed keeps only the
//! keys the earlier rows hold, where those rows are few.

use std::collections::{BTreeMap, BTreeSet};

use crate::mapping::{Affinity, Collation, Mapping, RelationshipOrigin};
use crate::plan::{Plan, SExpr, SqlFn, SqlOp, WalkPlan};
use crate::prune::{each_expr, each_plan, expr_each, parts, read_by, refs, top_names};

/// The name of a table of earlier rows, before its number.
pub(crate) const ROWS: &str = "humemdb_rows";

/// SQLite expands a table of rows wherever it is named, though it computes it once: each branch
/// that filters by it names it again, and so does the table after it. A chain of patterns
/// multiplies these, up to SQLite's "too many CTEs", so a pattern is restricted only while the
/// statement names tables of rows this many times at most.
const MAX_NAMED: usize = 256;

/// Whether SQLite, which expands a table of rows wherever it is named, would expand the tables
/// of rows before each CALL of `plan` more often than [`MAX_NAMED`] times.
pub(crate) fn names_too_often(plan: &mut Plan) -> bool {
    let Plan::With { rows, body } = plan else {
        return false;
    };
    size(body, rows).0 > MAX_NAMED
}

/// The most columns of a table of rows: SQLite refuses a `SELECT` of more than 2000.
const MAX_COLUMNS: usize = 1000;

/// The columns, by table alias, that hold the identity of a variable that a later pattern shares
/// with the rows before it: what the join of the two compares.
pub(crate) type Shared = BTreeSet<(String, String)>;

/// Restricts each later pattern of `plan` that SQLite would build whole, and puts the earlier
/// rows it starts from in front of the statement.
pub(crate) fn later_patterns(plan: &mut Plan, shared: &Shared, m: &Mapping) {
    let mut rows = Vec::new();
    let mut calls = Calls::default();
    if let Plan::With { rows, .. } = plan {
        calls.before = rows.clone();
    }
    // A materialized input counts as few in all subsequent joins. Check the
    // whole statement before letting an estimate create one upstream of a walk.
    let mut estimates = true;
    each_plan(plan, &mut |p| {
        if matches!(p, Plan::Walk { .. } | Plan::Reach { .. }) {
            estimates = false;
        }
    });
    match plan {
        // one table of rows before a CALL after the other: what restricts one adds to what
        // the next ones name
        Plan::With { rows: own, body } => {
            for (name, relation) in own {
                walk(relation, shared, m, &calls, &mut rows, estimates);
                calls.now.push((name.clone(), relation.clone()));
            }
            walk(body, shared, m, &calls, &mut rows, estimates);
        }
        _ => walk(plan, shared, m, &calls, &mut rows, estimates),
    }
    if rows.is_empty() {
        return;
    }
    project(plan, &mut rows);
    let body = match std::mem::replace(plan, Plan::Unit) {
        // the rows before each CALL: in one WITH, so that both kinds of table can read the other
        Plan::With { rows: own, body } => {
            rows.extend(own);
            body
        }
        body => Box::new(body),
    };
    *plan = Plan::With { rows, body };
}

/// The tables of rows before each CALL.
#[derive(Default)]
struct Calls {
    /// As they were planned: what tells whether they hold few rows.
    before: Vec<(String, Plan)>,
    /// With their patterns restricted, up to the one being walked: what SQLite expands.
    now: Vec<(String, Plan)>,
}

/// Innermost first, since the rows before a pattern may hold an earlier one that is restricted.
/// Each entry of `rows` is still the relation as it was: [`project`] makes it a table.
fn walk(
    p: &mut Plan,
    shared: &Shared,
    m: &Mapping,
    calls: &Calls,
    rows: &mut Vec<(String, Plan)>,
    estimates: bool,
) {
    // the `WHERE` of an inner join sits right above it
    if let Plan::Filter { input, predicate } = p
        && matches!(**input, Plan::Join { .. })
    {
        for child in parts(input).1 {
            walk(child, shared, m, calls, rows, estimates);
        }
        let mut above = Vec::new();
        conjuncts(predicate, &mut above);
        restrict_join(input, &above, shared, m, calls, rows, estimates);
        return;
    }
    for child in parts(p).1 {
        walk(child, shared, m, calls, rows, estimates);
    }
    restrict_join(p, &[], shared, m, calls, rows, estimates);
}

/// Restricts the right side of `p`, when it is a join that SQLite would build whole. `above` holds
/// the terms of the `WHERE` over an inner join.
fn restrict_join(
    p: &mut Plan,
    above: &[&SExpr],
    shared: &Shared,
    m: &Mapping,
    calls: &Calls,
    rows: &mut Vec<(String, Plan)>,
    estimates: bool,
) {
    let Plan::Join {
        left,
        right,
        outer,
        on,
        in_order,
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
        Plan::Union { inputs, .. } => inputs.iter_mut().collect(),
        // SQLite merges one SELECT of one table into the join, and one of several tables too
        // where the join is inner
        one @ Plan::Project { .. }
            if !walks(one).is_empty() || (*outer && tables(one).len() > 1) =>
        {
            vec![one]
        }
        _ => return,
    };
    // earlier rows that may be most of a table: searching from each costs more than one pass,
    // and SQLite may read the whole of a walk again for each
    if !few(left, m, &calls.before, estimates) {
        return;
    }
    let keys = shared_keys(on, alias, shared);
    // every way to match a pattern walks the same steps
    if branches.iter().any(|b| !walks(b).is_empty()) {
        if restrict_walks(left, &mut branches, &keys, m, calls, rows) {
            *in_order = !*outer;
        }
        return;
    }
    // a pattern that looks a value up starts from it, which may be far less than the earlier rows
    let mut own = Vec::new();
    conjuncts(on, &mut own);
    own.extend(above);
    if own.into_iter().any(|t| looks_up(t, alias)) {
        return;
    }
    // rows in the order of an ORDER BY or of a search stay where they are: in a table of their
    // own, SQLite may read a UNION ALL among them branch by branch, and lose the order
    if ordered(left, rows) {
        return;
    }
    let (named_once, width) = size(left, &[&calls.now[..], rows].concat());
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
        keep_shared_union(left);
        let earlier_rows = std::mem::replace(left.as_mut(), scan);
        rows.push((name, earlier_rows));
        return;
    }
}

/// Keep the first union together when several later unions join to the same tagged key.
/// Otherwise SQLite can flatten the prefix into a join per branch combination, repeating
/// the scans. OFFSET 0 prevents flattening without dropping rows (#1095).
fn keep_shared_union(mut p: &mut Plan) {
    let mut keys = BTreeMap::new();
    let mut filtered = BTreeSet::new();
    let mut joined = BTreeSet::new();
    loop {
        match p {
            Plan::Join {
                left,
                right,
                on,
                outer: false,
                ..
            } => {
                let columns = read_by(on);
                joined.extend(columns.iter().cloned());
                if crate::plan::over_union(right) {
                    for key in columns {
                        *keys.entry(key).or_insert(0) += 1;
                    }
                }
                p = left;
            }
            Plan::Filter { input, predicate } => {
                filtered.extend(read_by(predicate).into_iter().map(|(alias, _)| alias));
                p = input;
            }
            _ => break,
        }
    }
    let Plan::Derived { input, alias } = p else {
        return;
    };
    let Plan::Union { inputs, .. } = input.as_ref() else {
        return;
    };
    // OFFSET also blocks SQLite from pushing a filter into the union, even a range.
    if filtered.contains(alias) {
        return;
    }
    let Some(Plan::Project { items, .. }) = inputs.first() else {
        return;
    };
    let repeated = items.iter().any(|(item, column)| {
        matches!(item, SExpr::Call(SqlFn::KeyArray, args) if matches!(args.first(), Some(SExpr::Str(_))))
            && keys.get(&(alias.clone(), column.clone())).is_some_and(|n| *n >= 2)
    });
    // A join on a plain key can still use an index inside a branch.
    let plain = items.iter().any(|(item, column)| {
        !matches!(item, SExpr::Call(SqlFn::KeyArray, args) if matches!(args.first(), Some(SExpr::Str(_))))
            && joined.contains(&(alias.clone(), column.clone()))
    });
    // A multi-hop pattern could expand every path before a later lookup narrows it.
    let nodes = inputs.iter().all(|branch| {
        matches!(branch, Plan::Project { input, .. } if matches!(**input, Plan::Scan { .. }))
    });
    if !repeated || plain || !nodes {
        return;
    }
    let inner = format!("{alias}_shared");
    let items = items
        .iter()
        .map(|(_, name)| {
            let column = SExpr::Column {
                alias: inner.clone(),
                name: name.clone(),
            };
            (column, name.clone())
        })
        .collect();
    let union = std::mem::replace(input.as_mut(), Plan::Unit);
    let source = Plan::Derived {
        input: Box::new(union),
        alias: inner,
    };
    **input = Plan::Limit {
        input: Box::new(Plan::Project {
            input: Box::new(source),
            items,
            distinct: false,
        }),
        skip: Some(SExpr::Int(0)),
        limit: None,
    };
}

/// What the join `on` compares of the earlier rows with the columns of the pattern `alias` that
/// hold a variable the two share.
fn shared_keys<'a>(on: &'a SExpr, alias: &str, shared: &Shared) -> Vec<(SExpr, &'a str)> {
    let mut equal = Vec::new();
    conjuncts(on, &mut equal);
    equal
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
        .collect()
}

/// Seeds each walk of `branches` that starts at a node of the earlier rows with the keys those
/// rows hold, and makes the rows a table. Returns whether the rows are in an order that the join
/// now has to keep.
fn restrict_walks(
    left: &mut Plan,
    branches: &mut [&mut Plan],
    keys: &[(SExpr, &str)],
    m: &Mapping,
    calls: &Calls,
    rows: &mut Vec<(String, Plan)>,
) -> bool {
    // in a table of their own, ordered rows keep their order when the join reads them first; where
    // the order comes from deeper inside them, they stay as they are
    let ordered = ordered(left, rows);
    if (ordered && !in_order(left, rows)) || from_a_walk(left, rows) {
        return false;
    }
    let name = format!("{ROWS}{}", rows.len() + 1);
    // the branch, the walk, the column of its seed, and the keys to keep there
    let mut found = Vec::new();
    for (i, branch) in branches.iter().enumerate() {
        let mut terms = Vec::new();
        if let Plan::Project { input, .. } = &**branch
            && let Plan::Filter { predicate, .. } = input.as_ref()
        {
            conjuncts(predicate, &mut terms);
        }
        for walk in walks(branch) {
            let seeded = keys.iter().find_map(|(earlier, column)| {
                let SExpr::InRows(own, held) = filter(branch, column, earlier, &name, m)? else {
                    return None;
                };
                let start = terms.iter().find_map(|t| seed_column(t, &own, walk))?;
                Some((start.to_owned(), held))
            });
            if let Some((start, held)) = seeded {
                found.push((i, walk.to_owned(), start, held));
            }
        }
    }
    let (named_once, width) = size(left, &[&calls.now[..], rows].concat());
    if found.is_empty()
        || (found.len() + 1).saturating_mul(named_once) > MAX_NAMED
        || width > MAX_COLUMNS
    {
        return false;
    }
    for (i, walk, start, held) in found {
        let Some(walk) = walk_mut(branches[i], &walk) else {
            continue;
        };
        let Plan::Project { items, .. } = &walk.seed else {
            continue;
        };
        if let Some((key, _)) = items.iter().find(|(_, n)| *n == start) {
            let term = SExpr::InRows(Box::new(key.clone()), held);
            restrict(&mut walk.seed, term);
        }
    }
    let scan = Plan::Scan {
        table: name.clone(),
        alias: name.clone(),
    };
    let earlier_rows = std::mem::replace(left, scan);
    rows.push((name, earlier_rows));
    ordered
}

/// The walks that one branch of a pattern joins, by their alias.
pub(crate) fn walks(branch: &Plan) -> Vec<&str> {
    match branch {
        Plan::Project { input, .. } | Plan::Filter { input, .. } => walks(input),
        Plan::Join { left, right, .. } => {
            let mut out = walks(left);
            if let Plan::Walk { alias, .. } = right.as_ref() {
                out.push(alias);
            }
            out
        }
        _ => Vec::new(),
    }
}

pub(crate) fn walk_mut<'p>(p: &'p mut Plan, name: &str) -> Option<&'p mut WalkPlan> {
    match p {
        Plan::Walk { walk, alias } => (alias == name).then(|| walk.as_mut()),
        p => parts(p).1.into_iter().find_map(|c| walk_mut(c, name)),
    }
}

/// The column of the walk `walk` that the term joins to `key`, when it is one of its start.
fn seed_column<'t>(term: &'t SExpr, key: &SExpr, walk: &str) -> Option<&'t str> {
    let SExpr::Binary(SqlOp::Eq, a, b) = term else {
        return None;
    };
    match b.as_ref() {
        SExpr::Unindexed(column) if a.as_ref() == key => match column.as_ref() {
            SExpr::Column { alias, name } if alias == walk && name.starts_with('s') => Some(name),
            _ => None,
        },
        _ => None,
    }
}

/// The largest literal `LIMIT` that makes the rows before it few.
const MAX_FEW: i64 = 100;

/// A later join can also start from a selective equality after ANALYZE.
/// Keep recursive walks on the existing key and literal LIMIT rules.
fn few(p: &Plan, m: &Mapping, calls: &[(String, Plan)], estimates: bool) -> bool {
    // the rows before a CALL are as few as what they were made of: each table once, the
    // earlier first, since a chain of CALLs reads each one several times
    let mut small = BTreeSet::new();
    for (name, relation) in calls {
        let mut graph = Joined::new(&small);
        if graph.body(relation, m, &mut Vec::new()) && graph.all_found(m, estimates) {
            small.insert(name.clone());
        }
    }
    let mut graph = Joined::new(&small);
    graph.read(p, m) && graph.all_found(m, estimates)
}

/// Whether a walk that starts at a node of the rows `p` gets its seed limited to them (see
/// [`restrict_walks`]): the planner weighs such an end only then.
pub(crate) fn seeds_walks(p: &Plan, m: &Mapping, calls: &[(String, Plan)]) -> bool {
    few(p, m, calls, false)
        && !from_a_walk(&mut p.clone(), &[])
        && (!ordered(&mut p.clone(), &[]) || in_order(p, &[]))
}

/// Whether the keys of the node table `label` can limit a seed, however a node's id holds them
/// (see [`filter`]).
pub(crate) fn seeds_by(m: &Mapping, label: usize) -> bool {
    let n = &m.nodes[label];
    n.key.first().is_some_and(|k| {
        m.collation(&n.table, k) == Collation::Binary
            && matches!(
                m.affinities.get(&(n.table.clone(), k.clone())),
                Some(Affinity::Integer | Affinity::Text)
            )
    })
}

/// Whether rows of `p` come out of a walk or a search with no `LIMIT` of at most [`MAX_FEW`]
/// after it: they are reached from a looked up node, and may still be most of a table.
fn from_a_walk(p: &mut Plan, rows: &[(String, Plan)]) -> bool {
    match p {
        Plan::Walk { .. } | Plan::Reach { .. } => true,
        Plan::Limit {
            limit: Some(SExpr::Int(n)),
            ..
        } if *n <= MAX_FEW => false,
        Plan::Scan { table, .. } => rows
            .iter()
            .any(|(n, r)| n == table && from_a_walk(&mut r.clone(), rows)),
        p => parts(p).1.into_iter().any(|c| from_a_walk(c, rows)),
    }
}

/// The tables that the earlier rows read and the terms that join them.
struct Joined<'p> {
    /// The tables of rows before a CALL that hold few rows, by name.
    calls: &'p BTreeSet<String>,
    /// Each alias that reads rows, with its table where it is one of the database.
    sources: BTreeMap<&'p str, Option<&'p str>>,
    /// The columns of each relation that another one is made of.
    relations: BTreeMap<&'p str, Vec<&'p [(SExpr, String)]>>,
    terms: Vec<&'p SExpr>,
    /// The aliases whose rows are few by themselves.
    few: BTreeSet<&'p str>,
}

impl<'p> Joined<'p> {
    fn new(calls: &'p BTreeSet<String>) -> Self {
        Joined {
            calls,
            sources: BTreeMap::new(),
            relations: BTreeMap::new(),
            terms: Vec::new(),
            few: BTreeSet::new(),
        }
    }

    /// Collects `p`; `false` for a part that may give any number of rows.
    fn read(&mut self, p: &'p Plan, m: &Mapping) -> bool {
        match p {
            Plan::Unit => true,
            Plan::Scan { table, alias } => {
                if table.starts_with(ROWS) {
                    self.few.insert(ROWS);
                    self.sources.insert(ROWS, None);
                } else if self.calls.contains(table) {
                    self.few.insert(alias);
                    self.sources.insert(alias, None);
                } else {
                    self.sources.insert(alias, Some(table));
                }
                true
            }
            Plan::Expand {
                input,
                table,
                alias,
                on,
            } => {
                self.sources.insert(alias, Some(table));
                conjuncts(on, &mut self.terms);
                self.read(input, m)
            }
            Plan::Join {
                left,
                right,
                outer,
                on,
                ..
            } => {
                // a lookup in an OPTIONAL MATCH drops none of the rows before it: they are few
                // by themselves, or not at all
                let before = if *outer {
                    let mut own = Joined::new(self.calls);
                    if !(own.read(left, m) && own.all_found(m, false)) {
                        return false;
                    }
                    self.few.extend(own.sources.keys());
                    self.sources.append(&mut own.sources);
                    self.relations.append(&mut own.relations);
                    self.terms.append(&mut own.terms);
                    true
                } else {
                    self.read(left, m)
                };
                conjuncts(on, &mut self.terms);
                before && self.read(right, m)
            }
            Plan::Filter { input, predicate } => {
                conjuncts(predicate, &mut self.terms);
                self.read(input, m)
            }
            Plan::Derived { input, alias } => {
                if let Plan::Limit {
                    limit: Some(SExpr::Int(n)),
                    ..
                } = input.as_ref()
                    && *n <= MAX_FEW
                {
                    self.sources.insert(alias, None);
                    self.few.insert(alias);
                    return true;
                }
                // A CALL UNION projects each independently planned branch from its
                // own derived table. A join to the union must not link the sources
                // of different branches. Only a bound on every branch counts.
                if let Plan::Union { inputs, .. } = input.as_ref()
                    && inputs.iter().all(|branch| {
                        matches!(branch, Plan::Project { input, .. } if matches!(**input, Plan::Derived { .. }))
                    })
                {
                    for branch in inputs {
                        let mut own = Joined::new(self.calls);
                        if !own.body(branch, m, &mut Vec::new()) || !own.all_found(m, false) {
                            return false;
                        }
                    }
                    self.sources.insert(alias, None);
                    self.few.insert(alias);
                    return true;
                }
                let mut columns = Vec::new();
                let read = self.body(input, m, &mut columns);
                self.relations.insert(alias, columns);
                read
            }
            Plan::Walk { alias, .. } | Plan::Reach { alias, .. } => {
                self.sources.insert(alias, None);
                true
            }
            _ => false,
        }
    }

    /// The `SELECT`s of a relation, with the columns that each gives.
    fn body(&mut self, p: &'p Plan, m: &Mapping, columns: &mut Vec<&'p [(SExpr, String)]>) -> bool {
        match p {
            Plan::Project { input, items, .. } | Plan::Aggregate { input, items, .. } => {
                columns.push(items);
                self.read(input, m)
            }
            Plan::Sort { input, .. } | Plan::Limit { input, .. } => self.body(input, m, columns),
            Plan::Filter { input, predicate } => {
                conjuncts(predicate, &mut self.terms);
                self.body(input, m, columns)
            }
            Plan::Union { inputs, .. } => inputs.iter().all(|i| self.body(i, m, columns)),
            _ => false,
        }
    }

    /// The columns of the sources that `e` reads, through the relations between; `plain` passes
    /// only those that a relation gives as they are.
    fn columns(&self, e: &SExpr, plain: bool, out: &mut Vec<(&'p str, String)>) {
        for (alias, name) in read_by(e) {
            if let Some((&source, _)) = self.sources.get_key_value(alias.as_str()) {
                out.push((source, name));
            } else if let Some(selects) = self.relations.get(alias.as_str()) {
                for items in selects {
                    for (item, _) in items.iter().filter(|(_, n)| *n == name) {
                        if !plain || matches!(item, SExpr::Column { .. }) {
                            self.columns(item, plain, out);
                        }
                    }
                }
            } else if let Some((&rows, _)) = self.sources.get_key_value(ROWS) {
                out.push((rows, name));
            }
        }
    }

    /// Whether every source is few, or joined to one that is.
    fn all_found(&self, m: &Mapping, estimates: bool) -> bool {
        // An equality above a UNION refers to every branch. A selective
        // index in just one of them cannot bound the whole relation.
        let estimates = estimates && self.relations.values().all(|arms| arms.len() == 1);
        let mut links = Vec::new();
        let mut held: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
        for term in &self.terms {
            let mut read = Vec::new();
            if let SExpr::Binary(SqlOp::Eq, a, b) = term {
                for (column, value) in [(a, b), (b, a)] {
                    if matches!(**value, SExpr::Param(_) | SExpr::Int(_) | SExpr::Str(_)) {
                        // a column as it is, of each way that a relation is matched
                        let mut at = Vec::new();
                        if matches!(**column, SExpr::Column { .. }) {
                            self.columns(column, true, &mut at);
                        }
                        for (alias, name) in at {
                            held.entry(alias).or_default().insert(name);
                        }
                    }
                }
            }
            self.columns(term, false, &mut read);
            links.push(read.into_iter().map(|(a, _)| a).collect::<Vec<_>>());
        }
        let mut found = self.few.clone();
        for (alias, columns) in held {
            if let Some(Some(table)) = self.sources.get(alias)
                && (whole_key(m, table, &columns)
                    || (estimates && selective_lookup(m, table, &columns)))
            {
                found.extend(self.sources.get_key_value(alias).map(|(a, _)| *a));
            }
        }
        loop {
            let before = found.len();
            for link in &links {
                if link.iter().any(|a| found.contains(a)) {
                    found.extend(link.iter().copied());
                }
            }
            if found.len() == before {
                break;
            }
        }
        self.sources.keys().all(|a| found.contains(a))
    }
}

/// A bounded average alone would include a lookup of nearly every row of a
/// small table. Also require an average of at most one percent of its rows.
fn selective_lookup(m: &Mapping, table: &str, columns: &BTreeSet<String>) -> bool {
    // Only physical node properties, never an implicit label or edge type.
    let Some(node) = m.node_of(table).map(|i| &m.nodes[i]) else {
        return false;
    };
    m.tables.get(table).is_some_and(|facts| {
        columns.iter().any(|column| {
            node.properties.iter().any(|p| p.column == *column)
                && facts.lookup_sizes.get(column).is_some_and(|&(n, avg)| {
                    avg <= MAX_FEW
                        && avg <= n / 100
                        && m.collation(table, column) == Collation::Binary
                })
        })
    })
}

/// Whether these columns include a node key or a unique index of its table.
pub(crate) fn unique_key(m: &Mapping, table: &str, columns: &BTreeSet<String>) -> bool {
    let held = |key: &[String]| !key.is_empty() && key.iter().all(|c| columns.contains(c));
    let unique = m.tables.get(table).map(|f| f.unique.as_slice());
    m.nodes
        .iter()
        .filter(|n| n.table == table)
        .any(|n| held(&n.key) || unique.unwrap_or_default().iter().any(|u| held(u)))
}

/// A reference to a node also counts when limiting a later pattern by earlier rows.
fn whole_key(m: &Mapping, table: &str, columns: &BTreeSet<String>) -> bool {
    let held = |key: &[String]| !key.is_empty() && key.iter().all(|c| columns.contains(c));
    unique_key(m, table, columns)
        || m.relationships.iter().any(|r| {
            let (RelationshipOrigin::Table { table: holder, .. }
            | RelationshipOrigin::ForeignKey { table: holder }) = &r.origin;
            holder == table && (held(&r.from.columns) || held(&r.to.columns))
        })
}

/// Whether an `ORDER BY` or a search set an order somewhere in `p`.
fn ordered(p: &mut Plan, rows: &[(String, Plan)]) -> bool {
    match p {
        Plan::Sort { .. } | Plan::Search { .. } => true,
        Plan::Scan { table, .. } => rows
            .iter()
            .any(|(n, r)| n == table && ordered(&mut r.clone(), rows)),
        p => parts(p).1.into_iter().any(|c| ordered(c, rows)),
    }
}

/// Whether the order of the rows of `p` is that of an `ORDER BY` with nothing but projections,
/// limits, filters, and joins that keep it above it.
fn in_order(p: &Plan, rows: &[(String, Plan)]) -> bool {
    match p {
        Plan::Sort { .. } => true,
        Plan::Derived { input, .. }
        | Plan::Project { input, .. }
        | Plan::Limit { input, .. }
        | Plan::Filter { input, .. } => in_order(input, rows),
        Plan::Join {
            left,
            outer,
            in_order: kept,
            ..
        } => (*kept || *outer) && in_order(left, rows),
        Plan::Scan { table, .. } => rows.iter().any(|(n, r)| n == table && in_order(r, rows)),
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

pub(crate) fn conjuncts<'e>(e: &'e SExpr, out: &mut Vec<&'e SExpr>) {
    match e {
        SExpr::Binary(SqlOp::And, a, b) => {
            conjuncts(a, out);
            conjuncts(b, out);
        }
        e => out.push(e),
    }
}

/// The tables of one branch of a pattern, each with its alias.
pub(crate) fn tables(branch: &Plan) -> Vec<(&str, &str)> {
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
        Plan::Join { left, right, .. } if matches!(**right, Plan::Walk { .. }) => tables(left),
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
        SExpr::Call(SqlFn::KeyArray, args) => {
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
                .map(|(i, tag)| {
                    let name = SExpr::Call(
                        SqlFn::JsonGet,
                        vec![earlier.clone(), SExpr::Str(format!("$[{i}]"))],
                    );
                    SExpr::Binary(SqlOp::Eq, Box::new(name), Box::new(tag.clone()))
                })
                .collect();
            let value = SExpr::Call(SqlFn::KeyPart(at), vec![earlier.clone()]);
            Some(SExpr::InRows(Box::new(own), rows(value, tests)))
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
        Plan::Expand { input, alias, .. }
        | Plan::Unwind { input, alias, .. }
        | Plan::Cheapest { input, alias, .. }
        | Plan::Graph { input, alias, .. } => {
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
    measure(p, rows, &mut BTreeMap::new())
}

/// [`size`], with what the tables read so far cost, by name.
fn measure(
    p: &mut Plan,
    rows: &[(String, Plan)],
    known: &mut BTreeMap<String, (usize, usize)>,
) -> (usize, usize) {
    let mut scans = Vec::new();
    each_plan(p, &mut |q| {
        if let Plan::Scan { table, .. } = q {
            scans.push(table.clone());
        }
    });
    let (mut named, mut width) = (1usize, 0usize);
    for table in scans {
        let Some((_, relation)) = rows.iter().find(|(n, _)| *n == table) else {
            continue;
        };
        let cost = match known.get(&table) {
            Some(cost) => *cost,
            None => {
                let cost = measure(&mut relation.clone(), rows, known);
                known.insert(table, cost);
                cost
            }
        };
        named = named.saturating_add(cost.0);
        width = width.max(cost.1);
    }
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
