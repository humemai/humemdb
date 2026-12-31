//! What a statement reads of its parameters. JSON text, which carries a list or a map to SQLite,
//! has no bytes: they arrive as a list of numbers, so a statement that reads or compares them
//! would answer wrongly with no error (#954). Such a value may only be written, as the value of a
//! property; the runner refuses one under a path of [`crate::Parameter::reads`].

use std::collections::{BTreeMap, BTreeSet};

use crate::Read;
use crate::resolve::{
    self, Agg, Apoc, Bound, Change, Clause, Expr, Func, Projection, SetOp, VarId,
};

/// A parameter and the path into it, as [`Read::path`].
type Source = (String, Vec<Option<String>>);

#[derive(Default)]
struct Reads {
    /// The variables that stand for a value of a parameter: an element of it
    /// (`UNWIND $rows AS row`), or what `WITH row AS x` carries on.
    elements: BTreeMap<VarId, Source>,
    /// For each map parameter that the writes mark keys of as vectors: whether it is a list of
    /// maps, and those keys.
    vectors: Vectors,
    found: BTreeMap<String, BTreeSet<Read>>,
}

impl Reads {
    /// `e` as a parameter and literal keys into it, when it is no more than that.
    fn source(&self, e: &Expr) -> Option<Source> {
        let step = |(name, mut path): Source, step: Option<&str>| {
            path.push(step.map(str::to_owned));
            (name, path)
        };
        let under = |source: Source, key: &str| step(source, Some(key));
        match e {
            Expr::Param(name, _) => Some((name.clone(), Vec::new())),
            Expr::Var(v) => self.elements.get(v).cloned(),
            Expr::Prop(v, key) => Some(under(self.elements.get(v).cloned()?, key)),
            Expr::Field(base, key) => Some(under(self.source(base)?, key)),
            Expr::Index(base, index) => match &**index {
                Expr::Str(key) => Some(under(self.source(base)?, key)),
                Expr::Int(_) => Some(step(self.source(base)?, None)),
                _ => None,
            },
            _ => None,
        }
    }

    fn found(&mut self, (name, path): Source, deep: bool) {
        let read = Read { path, deep };
        self.found.entry(name).or_default().insert(read);
    }

    /// `e` is read: compared, returned, carried on, or given to a function. Where it is not
    /// known which key is read (a dynamic key, the whole row), the whole value is.
    fn read(&mut self, e: &Expr) {
        if let Some(source) = self.source(e) {
            self.found(source, true);
            return;
        }
        match e {
            // whether there is a value, and how many there are, say nothing of what they hold
            Expr::IsNull(_, x) | Expr::Agg(Agg::Count, false, Some(x))
                if self.source(x).is_some() => {}
            Expr::Call(Func::Size, args) if args.len() == 1 => self.size(&args[0]),
            Expr::Quant(_, var, list, predicate) => {
                self.element(*var, list);
                self.read(predicate);
            }
            Expr::Comprehension(var, list, predicate, item) => {
                self.element(*var, list);
                predicate.iter().for_each(|p| self.read(p));
                self.read(item);
            }
            Expr::MapProjection(v, ..) => {
                self.read(&Expr::Var(*v));
                resolve::children(e).into_iter().for_each(|x| self.read(x));
            }
            e => resolve::children(e).into_iter().for_each(|x| self.read(x)),
        }
    }

    /// The length of a list is read, not its elements; the length of bytes reads the bytes.
    fn size(&mut self, e: &Expr) {
        match (self.source(e), e) {
            // a parameter of its own is bound as it is
            (Some((_, path)), _) if path.is_empty() => {}
            (Some(source), _) => self.found(source, false),
            (None, Expr::List(items)) => {
                for x in items {
                    if self.source(x).is_none() {
                        self.read(x);
                    }
                }
            }
            (None, e) => self.read(e),
        }
    }

    /// `var` stands for each element of `list`: reading the list is reading what `var` gives.
    /// Bytes have no elements, so bytes that are unwound are read.
    fn element(&mut self, var: VarId, list: &Expr) {
        match self.source(list) {
            Some((name, mut path)) => {
                self.found((name.clone(), path.clone()), false);
                path.push(None);
                self.elements.insert(var, (name, path));
            }
            None => self.read(list),
        }
    }

    /// `WITH row` and `WITH row AS x` compare nothing: what is read through the new name decides.
    /// Any other item is read, as is every item that `DISTINCT` or a grouping compares.
    fn project(&mut self, p: &Projection) {
        for item in &p.items {
            let alias = !(p.last || p.distinct || p.aggregating)
                && matches!(item.expr, Expr::Var(_) | Expr::Param(..));
            match self.source(&item.expr) {
                Some(source) if alias => {
                    self.elements.insert(item.var, source);
                }
                _ => self.read(&item.expr),
            }
        }
        p.order_by.iter().for_each(|(e, _)| self.read(e));
        [&p.skip, &p.limit, &p.filter]
            .into_iter()
            .flatten()
            .for_each(|e| self.read(e));
    }

    /// `e` is a key that the check of the statement's writes holds to a vector, so that a runner
    /// gives its float32 array to SQL as the floats it holds: a key of a map parameter, or of the
    /// maps of a list of them. The marks of the writes are the only ones that count.
    fn marked(&self, e: &Expr) -> bool {
        let Some((name, path)) = self.source(e) else {
            return false;
        };
        let Some((list, keys)) = self.vectors.get(&name) else {
            return false;
        };
        match (list, path.as_slice()) {
            (false, [Some(key)]) | (true, [None, Some(key)]) => keys.contains(key),
            _ => false,
        }
    }

    /// `e` is the value of a property that is written. Only a value under a key goes to SQLite as
    /// the bytes it is: an element of a list (`h` of `UNWIND $hashes AS h`, or `$hashes[0]`) and
    /// a whole list or map would arrive as numbers, so they count as read.
    fn write(&mut self, e: &Expr) {
        let keyed = match e {
            Expr::Prop(..) | Expr::Field(..) => true,
            Expr::Index(_, index) => matches!(**index, Expr::Str(_)),
            _ => false,
        };
        if keyed && self.source(e).is_some() {
            return;
        }
        match e {
            // `vector(row.v, n, FLOAT32)` writes the floats of its value, whose check takes a
            // float32 array
            Expr::Call(Func::Vector, args) if self.marked(&args[0]) => {}
            Expr::Map(entries) => entries.iter().for_each(|(_, x)| self.write(x)),
            e => self.read(e),
        }
    }

    fn set(&mut self, ops: &[SetOp]) {
        for op in ops {
            match &op.change {
                Change::Property { value, .. } => self.write(value),
                // `+= apoc.map.removeKeys(row, [..])` writes what it leaves of the map as the map
                // is written, and drops the rest unread
                Change::Map {
                    value: Expr::Call(Func::Apoc(Apoc::RemoveKeys), args),
                    ..
                } if self.source(&args[0]).is_some() => {}
                // the whole of a row or of a map parameter, each of its values under its key
                Change::Map { value, .. } if self.source(value).is_some() => {}
                Change::Map { value, .. } => self.write(value),
            }
        }
    }

    /// The properties of a new node or relationship: the first `pattern` are of the pattern of a
    /// `MERGE`, which compares them. The JSON column of the other properties holds no bytes.
    fn created(&mut self, properties: &[(usize, Expr)], pattern: usize, open: &[(String, Expr)]) {
        for (i, (_, value)) in properties.iter().enumerate() {
            if i < pattern {
                self.read(value);
            } else {
                self.write(value);
            }
        }
        open.iter().for_each(|(_, value)| self.read(value));
    }

    fn clause(&mut self, clause: &Clause) {
        match clause {
            Clause::Match { filter, .. } => filter.iter().for_each(|e| self.read(e)),
            Clause::Unwind { list, var } => self.element(*var, list),
            Clause::Project(p) => self.project(p),
            Clause::Dijkstra(d) => d.filter.iter().for_each(|e| self.read(e)),
            Clause::MetaData(d) => d.filter.iter().for_each(|e| self.read(e)),
            Clause::Search(s) => {
                self.read(&s.query);
                [&s.limit, &s.filter, &s.prefilter]
                    .into_iter()
                    .flatten()
                    .for_each(|e| self.read(e));
            }
            Clause::Create {
                nodes,
                relationships,
            } => {
                nodes
                    .iter()
                    .for_each(|n| self.created(&n.properties, 0, &n.open));
                relationships
                    .iter()
                    .for_each(|r| self.created(&r.properties, 0, &r.open));
            }
            Clause::Merge {
                node,
                pattern,
                on_match,
                ..
            } => {
                self.created(&node.properties, *pattern, &node.open);
                self.set(on_match);
            }
            Clause::MergeRelationship {
                rel,
                pattern,
                on_match,
                call,
                ..
            } => {
                if let Some(call) = call {
                    if let Some(only) = &call.only {
                        self.read(&only.value);
                    }
                    if let Some(op) = &call.create_map {
                        self.set(std::slice::from_ref(op));
                    }
                }
                self.created(&rel.properties, *pattern, &rel.open);
                self.set(on_match);
            }
            Clause::Set(ops) => self.set(ops),
            Clause::Subquery { clauses, .. } => clauses.iter().for_each(|c| self.clause(c)),
            Clause::Delete { .. } | Clause::Union { .. } => {}
        }
    }
}

/// The vector keys of each map parameter, as the program's checks have them: whether it is a list
/// of maps, and the keys.
pub(crate) type Vectors = BTreeMap<String, (bool, Vec<String>)>;

/// The paths of each parameter that the statement reads.
pub(crate) fn of(bound: &Bound, vectors: Vectors) -> BTreeMap<String, Vec<Read>> {
    let mut reads = Reads {
        vectors,
        ..Reads::default()
    };
    bound.clauses.iter().for_each(|c| reads.clause(c));
    reads
        .found
        .into_iter()
        .map(|(name, paths)| (name, paths.into_iter().collect()))
        .collect()
}
