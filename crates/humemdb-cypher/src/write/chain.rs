//! A statement that goes on after it writes (`... WITH a MATCH ... MERGE ...`, #939). It is cut
//! after each `WITH` that follows a write, and each part is compiled like a write of its own; the
//! parts run one after the other in one transaction. The rows of a `WITH` wait in [`CARRIED`] for
//! the next part, which starts from them: it so reads what every earlier part wrote, on every row,
//! as in Neo4j.

use std::collections::BTreeSet;

use super::compile_part;
use crate::mapping::Mapping;
use crate::resolve::{self, Bound, Change, Clause, Expr, Projection, SetOp, Type, VarId, VarKind};
use crate::syntax::{self, Span};
use crate::{Dialect, Error, ParameterCheck, Program, Step};

/// The temporary table with the rows that one part of a statement passes to the next. Like
/// [`super::HELD`], a connection keeps it between calls.
pub const CARRIED: &str = "humemdb_carried";

/// What every refusal of such a statement says to do instead.
pub(super) const SPLIT: &str = "split it into statements in one transaction block";

/// The column of [`CARRIED`] with the variable `v`.
pub(crate) fn column(v: VarId) -> String {
    format!("c{v}")
}

/// Where a part stands in such a statement.
pub(super) struct Link {
    /// The variables that the part starts from, and their columns of [`CARRIED`]: `None` for the
    /// first part.
    pub seed: Option<Vec<(VarId, String)>>,
    /// The nodes and relationships that earlier parts made, under every name they have now.
    pub made: BTreeSet<VarId>,
}

/// Add to `made` what the clauses make, and the names that a `WITH` gives to what is in it.
fn note_made(made: &mut BTreeSet<VarId>, clauses: &[Clause]) {
    for c in clauses {
        match c {
            Clause::Create {
                nodes,
                relationships,
            } => {
                made.extend(nodes.iter().map(|n| n.var));
                made.extend(relationships.iter().map(|r| r.var));
            }
            Clause::Merge { node, .. } => {
                made.insert(node.var);
            }
            Clause::MergeRelationship { rel, .. } => {
                made.insert(rel.var);
            }
            Clause::Project(p) => {
                for item in &p.items {
                    if matches!(item.expr, Expr::Var(v) if made.contains(&v)) {
                        made.insert(item.var);
                    }
                }
            }
            _ => {}
        }
    }
}

pub(super) fn refuse(text: &str, what: &str) -> Error {
    syntax::refuse_with(
        text,
        "write.multipart",
        Span::default(),
        format!("{what}: {SPLIT}"),
    )
    .into()
}

fn writes(c: &Clause) -> bool {
    matches!(
        c,
        Clause::Create { .. }
            | Clause::Merge { .. }
            | Clause::MergeRelationship { .. }
            | Clause::Set(_)
            | Clause::Delete { .. }
    )
}

/// Where each part but the last one ends: at the first `WITH` after a write.
fn cuts(clauses: &[Clause]) -> Vec<usize> {
    let mut written = false;
    let mut out = Vec::new();
    for (i, c) in clauses.iter().enumerate() {
        match c {
            Clause::Project(p) if written && !p.last => {
                out.push(i);
                written = false;
            }
            c => written |= writes(c),
        }
    }
    out
}

/// The program of a statement that goes on after it writes; `None` for any other write.
pub(super) fn compile(
    text: &str,
    bound: &Bound,
    mapping: &Mapping,
    dialect: Dialect,
) -> Result<Option<Program>, Error> {
    let cuts = cuts(&bound.clauses);
    if cuts.is_empty() {
        return Ok(None);
    }
    // nothing comes after the last part, so it may delete; an earlier one may not, since the
    // rows that pass on would name what is gone
    let last = cuts.last().map_or(0, |&i| i + 1);
    if bound.clauses[..last]
        .iter()
        .any(|c| matches!(c, Clause::Delete { .. }))
    {
        return Err(refuse(
            text,
            "DELETE before a WITH, in a statement that goes on after that WITH, is not built yet",
        ));
    }
    let mut program: Option<Program> = None;
    let mut seed: Option<Vec<(VarId, String)>> = None;
    let mut start = 0;
    let mut made = BTreeSet::new();
    let ends = cuts.iter().map(|&i| i + 1).chain([bound.clauses.len()]);
    for end in ends {
        let mut part = bound.clone();
        part.clauses = bound.clauses[start..end].to_vec();
        let later = &bound.clauses[end..];
        let mut next = None;
        if !later.is_empty()
            && let Some(Clause::Project(with)) = part.clauses.last_mut()
        {
            next = Some(passed_on(text, bound, with, later)?);
        }
        let compiled = compile_part(
            text,
            bound,
            &part,
            mapping,
            dialect,
            Some(&Link {
                seed: seed.take(),
                made: made.clone(),
            }),
        )?;
        note_made(&mut made, &part.clauses);
        program = Some(match program {
            None => compiled,
            Some(first) => join(first, compiled),
        });
        seed = next;
        start = end;
    }
    Ok(program.map(|mut p| {
        one_schema(&mut p.steps);
        p.steps.push(Step::Execute {
            sql: format!("DELETE FROM temp.\"{CARRIED}\""),
            binds: Vec::new(),
        });
        p
    }))
}

/// Keep, of the items of a `WITH` that ends a part, those that a later clause reads, and give the
/// columns that hold them; refuse what cannot be carried as it is.
fn passed_on(
    text: &str,
    bound: &Bound,
    with: &mut Projection,
    later: &[Clause],
) -> Result<Vec<(VarId, String)>, Error> {
    if with.distinct
        || with.aggregating
        || !with.order_by.is_empty()
        || with.skip.is_some()
        || with.limit.is_some()
        || with.filter.is_some()
    {
        return Err(refuse(
            text,
            "a WITH after a write passes rows on as they are, with no aggregate, DISTINCT, ORDER BY, SKIP, LIMIT, or WHERE",
        ));
    }
    let read = |v: VarId| later.iter().any(|c| reads(c, v));
    // the ends of a carried relationship, which `startNode()` and `endNode()` read without
    // naming it, are not carried with it, under this name or a later one
    for item in &with.items {
        if !matches!(bound.vars[item.var].kind, VarKind::Relationship { .. }) {
            continue;
        }
        let names = names_of(bound, item.var, later);
        let ends_read = names.iter().any(|&name| {
            matches!(&bound.vars[name].kind, VarKind::Relationship { start, end, .. }
                if [*start, *end].into_iter().flatten().any(read))
        });
        if ends_read
            || later
                .iter()
                .any(|c| names.iter().any(|&name| in_pattern(c, name)))
        {
            return Err(refuse(
                text,
                "a later part reads the properties of a relationship that a WITH passes on, not its ends or its pattern",
            ));
        }
    }
    with.items.retain(|i| read(i.var));
    // only what the next part reads as this one did is passed on
    for item in &with.items {
        let var = &bound.vars[item.var];
        let VarKind::Value(t) = &var.kind else {
            if matches!(item.expr, Expr::Var(_)) {
                continue;
            }
            return Err(refuse(text, ALLOWED));
        };
        // `row` itself, as UNWIND takes it from a parameter: it holds no value of a date
        let row = matches!(t, Type::Any | Type::Map | Type::Json)
            && matches!(item.expr, Expr::Var(_))
            && from_parameter(bound, &item.expr);
        if var.vector.is_some() || var.path || var.open_key || !(plain(t) || row) {
            return Err(refuse(
                text,
                if matches!(t, Type::Any | Type::Json) {
                    "a WITH after a write does not pass on a value whose type is not known: pass on `row`, the node, or the relationship itself, and read the value after the WITH"
                } else {
                    ALLOWED
                },
            ));
        }
    }
    Ok(with.items.iter().map(|i| (i.var, column(i.var))).collect())
}

/// What a `WITH` after a write may pass on.
const ALLOWED: &str = "a WITH after a write passes on a node, a relationship, `row` itself, and booleans, numbers, strings, bytes, and lists of them, not a date, a vector, a path, or a map that the statement built";

/// Whether a value of this type is carried as it is.
fn plain(t: &Type) -> bool {
    match t {
        Type::Null | Type::Boolean | Type::Integer | Type::Float | Type::String | Type::Bytes => {
            true
        }
        // as `RETURN` after a write reads them: a list in a list is not one
        Type::List(x) => !matches!(**x, Type::List(_)) && plain(x),
        _ => false,
    }
}

/// The variable `v` and every name that a later `WITH` gives it.
fn names_of(bound: &Bound, v: VarId, later: &[Clause]) -> Vec<VarId> {
    let mut names = vec![v];
    for c in later {
        if let Clause::Project(p) = c {
            for item in &p.items {
                if matches!(item.expr, Expr::Var(x) if names.contains(&x))
                    && matches!(bound.vars[item.var].kind, VarKind::Relationship { .. })
                {
                    names.push(item.var);
                }
            }
        }
    }
    names
}

/// Whether the value of `e` comes from a parameter alone: the parameter, a row that `UNWIND`
/// takes from it, or a key of one.
fn from_parameter(bound: &Bound, e: &Expr) -> bool {
    match e {
        Expr::Param(..) => true,
        Expr::Field(base, _) | Expr::Index(base, _) => from_parameter(bound, base),
        Expr::Var(v) => bound.clauses.iter().any(|c| match c {
            Clause::Unwind { list, var } => var == v && from_parameter(bound, list),
            Clause::Project(p) => p
                .items
                .iter()
                .any(|i| i.var == *v && from_parameter(bound, &i.expr)),
            _ => false,
        }),
        _ => false,
    }
}

/// Whether the variable `v` is part of a pattern that the clause matches.
fn in_pattern(c: &Clause, v: VarId) -> bool {
    matches!(c, Clause::Match { paths, .. }
        if paths.iter().any(|p| p.steps.iter().any(|s| s.rel == v)))
}

/// Whether the clause reads or writes the variable `v`.
fn reads(c: &Clause, v: VarId) -> bool {
    let m = |e: &Expr| resolve::mentions(e, v);
    let set = |ops: &[SetOp]| {
        ops.iter().any(|op| {
            op.target == v
                || match &op.change {
                    Change::Property { value, .. } | Change::Map { value, .. } => m(value),
                }
        })
    };
    match c {
        Clause::Match { paths, filter, .. } => {
            filter.as_ref().is_some_and(m)
                || paths
                    .iter()
                    .any(|p| p.start == v || p.steps.iter().any(|s| s.rel == v || s.node == v))
        }
        Clause::Unwind { list, .. } => m(list),
        Clause::Project(p) => {
            p.items.iter().any(|i| m(&i.expr))
                || p.order_by.iter().any(|(e, _)| m(e))
                || [&p.skip, &p.limit, &p.filter].into_iter().flatten().any(m)
        }
        Clause::Search(s) => {
            s.node == v
                || m(&s.query)
                || [&s.limit, &s.filter, &s.prefilter]
                    .into_iter()
                    .flatten()
                    .any(m)
        }
        Clause::Delete { targets, .. } => targets.iter().any(|t| t.var == v),
        Clause::Create {
            nodes,
            relationships,
        } => {
            nodes.iter().any(|n| {
                n.var == v
                    || n.properties.iter().any(|(_, e)| m(e))
                    || n.open.iter().any(|(_, e)| m(e))
            }) || relationships.iter().any(|r| {
                r.from == v
                    || r.to == v
                    || r.properties.iter().any(|(_, e)| m(e))
                    || r.open.iter().any(|(_, e)| m(e))
            })
        }
        Clause::Merge { node, on_match, .. } => {
            node.var == v
                || node.properties.iter().any(|(_, e)| m(e))
                || node.open.iter().any(|(_, e)| m(e))
                || set(on_match)
        }
        Clause::MergeRelationship { rel, on_match, .. } => {
            rel.from == v
                || rel.to == v
                || rel.properties.iter().any(|(_, e)| m(e))
                || rel.open.iter().any(|(_, e)| m(e))
                || set(on_match)
        }
        Clause::Set(ops) => set(ops),
        // a write has no UNION
        Clause::Union { .. } => false,
    }
}

/// Add to what one part asks of the maps of a parameter what another asks. A key is in `bytes`
/// where bytes are written under it, and in `vectors` where a vector is; a key with bytes and
/// anything else is in both, and so takes null alone.
fn union_entries(
    (keys, bytes, vectors): (&mut Vec<String>, &mut Vec<String>, &mut Vec<String>),
    (more, more_bytes, more_vectors): (Vec<String>, Vec<String>, Vec<String>),
) {
    for k in more {
        if !keys.contains(&k) {
            keys.push(k);
            if more_bytes.contains(keys.last().expect("just pushed")) {
                bytes.extend(keys.last().cloned());
            }
            if more_vectors.contains(keys.last().expect("just pushed")) {
                vectors.extend(keys.last().cloned());
            }
            continue;
        }
        // whether bytes, a vector, and anything else come under the key, in either part
        let uses = |bytes: &[String], vectors: &[String]| {
            let (b, v) = (bytes.contains(&k), vectors.contains(&k));
            (b, v && !b, (b && v) || (!b && !v))
        };
        let (a, b) = (uses(bytes, vectors), uses(&more_bytes, &more_vectors));
        let (byte, vector, other) = (a.0 || b.0, a.1 || b.1, a.2 || b.2);
        if byte && !bytes.contains(&k) {
            bytes.push(k.clone());
        }
        let in_vectors = (byte && (vector || other)) || (vector && !other);
        vectors.retain(|x| *x != k);
        if in_vectors {
            vectors.push(k);
        }
    }
}

/// Give the temporary tables one set of columns for all the parts: a table is made again when a
/// step asks for other columns, which changes the schema of the connection, and then SQLite
/// prepares every statement again (#490).
fn one_schema(steps: &mut [Step]) {
    fn columns(step: &mut Step, carried: bool) -> Option<&mut String> {
        match step {
            Step::Hold { columns } if !carried => Some(columns),
            Step::Carry { columns } if carried => Some(columns),
            _ => None,
        }
    }
    for carried in [false, true] {
        let mut all: Vec<String> = Vec::new();
        for list in steps.iter_mut().filter_map(|s| columns(s, carried)) {
            for name in list.split(", ") {
                if !all.iter().any(|a| a == name) {
                    all.push(name.to_owned());
                }
            }
        }
        for list in steps.iter_mut().filter_map(|s| columns(s, carried)) {
            *list = all.join(", ");
        }
    }
}

/// Two programs run one after the other in one transaction: the steps in order, the parameters
/// of both, and the columns and access of the second.
fn join(first: Program, second: Program) -> Program {
    let mut parameters = first.parameters;
    for p in second.parameters {
        match parameters.iter_mut().find(|q| q.name == p.name) {
            Some(q) => {
                q.json |= p.json;
                match (&mut q.check, p.check) {
                    (
                        Some(ParameterCheck::MapEntries {
                            keys,
                            bytes,
                            vectors,
                            ..
                        }),
                        Some(ParameterCheck::MapEntries {
                            keys: more,
                            bytes: more_bytes,
                            vectors: more_vectors,
                            ..
                        }),
                    ) => union_entries((keys, bytes, vectors), (more, more_bytes, more_vectors)),
                    (check @ None, more) => *check = more,
                    _ => {}
                }
            }
            None => parameters.push(p),
        }
    }
    let mut steps = first.steps;
    let seen: BTreeSet<String> = steps
        .iter()
        .filter_map(|s| match s {
            Step::Notice { sql } => Some(sql.clone()),
            _ => None,
        })
        .collect();
    steps.extend(
        second
            .steps
            .into_iter()
            .filter(|s| !matches!(s, Step::Notice { sql } if seen.contains(sql))),
    );
    let mut notes = first.notes;
    for n in second.notes {
        if !notes.contains(&n) {
            notes.push(n);
        }
    }
    Program::new(steps, parameters, second.columns, second.access, notes)
}
