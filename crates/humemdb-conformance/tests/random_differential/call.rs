//! Random `CALL { }` reads that run once for each row before them (#939).
//!
//! A statement is a list of clauses. It is written as Cypher for the compiler, and the evaluator
//! runs the same list the plain way: each clause turns the rows before it into the rows after it,
//! and a `CALL` runs its body once for each row, from the variables that the row imports, then
//! puts each row of the result beside that row. Nothing here is planned: no numbering of rows,
//! no partitions.
//!
//! Every `SKIP` and `LIMIT` stands after an `ORDER BY` of every column of its projection, so the
//! rows that it keeps are fixed. A list is compared as a bag, since the order of `collect()` is
//! not fixed. So no statement groups by a list, where two orders of the same values are two groups.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::{Ctx, Graph, NO_ID, Person, Pred, Query, Rng};

/// The most rows that a statement may make on the way, else another one is made.
const MAX_ROWS: usize = 400;

const COLUMNS: [&str; 8] = ["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"];

/// A graph small enough for every walk without an upper bound, and for CALLs in a row.
pub fn small_graph(rng: &mut Rng) -> Graph {
    let mut g = Graph::random(rng);
    g.people.truncate(rng.int(3, 5) as usize);
    let n = g.people.len() as i64;
    g.knows.truncate(rng.int(0, 8) as usize);
    for k in &mut g.knows {
        k.a = 1 + (k.a - 1) % n;
        k.b = 1 + (k.b - 1) % n;
    }
    g
}

/// The type of a variable; a value of any of them may be null.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum T {
    Int,
    Str,
    Bool,
    Person,
    City,
    Rel,
    Ints,
    Strs,
}

impl T {
    fn is_list(self) -> bool {
        matches!(self, T::Ints | T::Strs)
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum V {
    Null,
    Bool(bool),
    Int(i64),
    Str(String),
    Person(i64),
    City(i64),
    Rel(i64),
    List(Vec<V>),
}

type Row = BTreeMap<String, V>;
type Vars = Vec<(String, T)>;

#[derive(Clone)]
enum Expr {
    Var(String),
    Prop(String, &'static str),
    Int(i64),
    Null,
    List(Vec<Expr>),
    Plus(Box<Expr>, Box<Expr>),
    Coalesce(Box<Expr>, i64),
    Size(Box<Expr>),
    /// `COUNT { pattern WHERE .. }`.
    Count(Box<Path>, Option<Box<Cond>>),
    Exists(Box<Path>, Option<Box<Cond>>),
    /// `startNode(k)` or `endNode(k)`.
    End(&'static str, String),
}

#[derive(Clone)]
enum Cond {
    Person(String, Pred),
    Cmp(Expr, &'static str, Expr),
    IsNull(Expr, bool),
    Holds(Expr),
    Not(Box<Cond>),
    And(Box<Cond>, Box<Cond>),
    Or(Box<Cond>, Box<Cond>),
}

#[derive(Clone, Copy)]
enum Kind {
    CountRows,
    Count,
    Sum,
    Min,
    Max,
    Collect,
}

#[derive(Clone)]
enum Item {
    Plain(Expr),
    Agg(Kind, bool, Expr),
}

#[derive(Clone, Default)]
struct Proj {
    distinct: bool,
    items: Vec<(Item, String)>,
    /// Keys over the columns of the projection, and whether each is descending.
    order: Vec<(Expr, bool)>,
    skip: Option<i64>,
    limit: Option<i64>,
    filter: Option<Cond>,
}

#[derive(Clone)]
struct Node {
    var: Option<String>,
    label: Option<&'static str>,
    id: Option<Expr>,
}

#[derive(Clone)]
struct Step {
    rel: Option<String>,
    lives: bool,
    /// 0 along the arrow, 1 against it, 2 either way.
    dir: usize,
    /// A walk of `lo..hi` relationships, with no upper bound where `hi` is none.
    walk: Option<(i64, Option<i64>)>,
    node: Node,
}

#[derive(Clone)]
struct Path {
    start: Node,
    steps: Vec<Step>,
}

#[derive(Clone)]
enum Clause {
    Match(bool, Vec<Path>, Option<Cond>),
    Unwind(Expr, String),
    With(Proj),
    Call(Box<Call>),
    Return(Proj),
}

#[derive(Clone)]
enum Imports {
    /// `CALL (a, b)`, and `CALL ()`.
    Scope(Vec<String>),
    /// `CALL (*)`.
    Star,
    /// `CALL { WITH a, b ... }`: what each part imports.
    With(Vec<Vec<String>>),
    /// `CALL { WITH * ... }`, in every part.
    WithStar,
}

#[derive(Clone)]
struct Call {
    imports: Imports,
    parts: Vec<Vec<Clause>>,
    all: bool,
}

// ------------------------------------------------------------------ text

struct Writer<'a> {
    ctx: Ctx,
    rng: &'a mut Rng,
}

impl Writer<'_> {
    fn expr(&mut self, e: &Expr) -> String {
        match e {
            Expr::Var(v) => v.clone(),
            Expr::Prop(v, p) => format!("{v}.{p}"),
            Expr::Int(n) => self.ctx.lit(self.rng, json!(n)),
            Expr::Null => "null".to_owned(),
            Expr::List(xs) => {
                let xs: Vec<String> = xs.iter().map(|x| self.expr(x)).collect();
                format!("[{}]", xs.join(", "))
            }
            Expr::Plus(a, b) => format!("{} + {}", self.expr(a), self.expr(b)),
            Expr::Coalesce(a, n) => format!("coalesce({}, {n})", self.expr(a)),
            Expr::Size(a) => format!("size({})", self.expr(a)),
            Expr::Count(p, w) => format!("COUNT {{ {} }}", self.inside(p, w.as_deref())),
            Expr::Exists(p, w) => format!("EXISTS {{ {} }}", self.inside(p, w.as_deref())),
            Expr::End(f, k) => format!("{f}({k})"),
        }
    }

    fn inside(&mut self, p: &Path, w: Option<&Cond>) -> String {
        let p = self.path(p);
        match w {
            Some(c) => format!("{p} WHERE {}", self.cond(c)),
            None => p,
        }
    }

    fn cond(&mut self, c: &Cond) -> String {
        match c {
            Cond::Person(v, p) => p.text(v, &mut self.ctx, self.rng),
            Cond::Cmp(a, op, b) => format!("{} {op} {}", self.expr(a), self.expr(b)),
            Cond::IsNull(e, true) => format!("{} IS NULL", self.expr(e)),
            Cond::IsNull(e, false) => format!("{} IS NOT NULL", self.expr(e)),
            Cond::Holds(e) => self.expr(e),
            Cond::Not(a) => format!("NOT ({})", self.cond(a)),
            Cond::And(a, b) => format!("({}) AND ({})", self.cond(a), self.cond(b)),
            Cond::Or(a, b) => format!("({}) OR ({})", self.cond(a), self.cond(b)),
        }
    }

    fn node(&mut self, n: &Node) -> String {
        let mut s = n.var.clone().unwrap_or_default();
        if let Some(l) = n.label {
            s = format!("{s}:{l}");
        }
        if let Some(id) = &n.id {
            s = format!("{s} {{id: {}}}", self.expr(id));
        }
        format!("({s})")
    }

    fn path(&mut self, p: &Path) -> String {
        let mut s = self.node(&p.start);
        for step in &p.steps {
            let var = step.rel.clone().unwrap_or_default();
            let ty = if step.lives { "LIVES_IN" } else { "KNOWS" };
            let walk = match step.walk {
                None => String::new(),
                Some((1, None)) => "*".to_owned(),
                Some((lo, None)) => format!("*{lo}.."),
                Some((lo, Some(hi))) => format!("*{lo}..{hi}"),
            };
            let (left, right) = [("-", "->"), ("<-", "-"), ("-", "-")][step.dir];
            s += &format!("{left}[{var}:{ty}{walk}]{right}{}", self.node(&step.node));
        }
        s
    }

    fn proj(&mut self, word: &str, p: &Proj) -> String {
        let items: Vec<String> = p
            .items
            .iter()
            .map(|(item, alias)| {
                let text = match item {
                    Item::Plain(e) => self.expr(e),
                    Item::Agg(kind, distinct, e) => {
                        let d = if *distinct { "DISTINCT " } else { "" };
                        match kind {
                            Kind::CountRows => "count(*)".to_owned(),
                            Kind::Count => format!("count({d}{})", self.expr(e)),
                            Kind::Sum => format!("sum({d}{})", self.expr(e)),
                            Kind::Min => format!("min({})", self.expr(e)),
                            Kind::Max => format!("max({})", self.expr(e)),
                            Kind::Collect => format!("collect({d}{})", self.expr(e)),
                        }
                    }
                };
                if text == *alias {
                    text
                } else {
                    format!("{text} AS {alias}")
                }
            })
            .collect();
        let distinct = if p.distinct { "DISTINCT " } else { "" };
        let mut s = format!("{word} {distinct}{}", items.join(", "));
        if !p.order.is_empty() {
            let keys: Vec<String> = p
                .order
                .iter()
                .map(|(e, desc)| format!("{}{}", self.expr(e), if *desc { " DESC" } else { "" }))
                .collect();
            s += &format!(" ORDER BY {}", keys.join(", "));
        }
        if let Some(n) = p.skip {
            s += &format!(" SKIP {}", self.ctx.lit(self.rng, json!(n)));
        }
        if let Some(n) = p.limit {
            s += &format!(" LIMIT {}", self.ctx.lit(self.rng, json!(n)));
        }
        if let Some(c) = &p.filter {
            s += &format!(" WHERE {}", self.cond(c));
        }
        s
    }

    fn clauses(&mut self, cs: &[Clause]) -> String {
        let text: Vec<String> = cs.iter().map(|c| self.clause(c)).collect();
        text.join(" ")
    }

    fn clause(&mut self, c: &Clause) -> String {
        match c {
            Clause::Match(optional, paths, w) => {
                let word = if *optional { "OPTIONAL MATCH" } else { "MATCH" };
                let paths: Vec<String> = paths.iter().map(|p| self.path(p)).collect();
                let mut s = format!("{word} {}", paths.join(", "));
                if let Some(w) = w {
                    s += &format!(" WHERE {}", self.cond(w));
                }
                s
            }
            Clause::Unwind(e, v) => format!("UNWIND {} AS {v}", self.expr(e)),
            Clause::With(p) => self.proj("WITH", p),
            Clause::Return(p) => self.proj("RETURN", p),
            Clause::Call(call) => {
                let parts: Vec<String> = call
                    .parts
                    .iter()
                    .enumerate()
                    .map(|(i, part)| {
                        let body = self.clauses(part);
                        match &call.imports {
                            Imports::With(names) if !names[i].is_empty() => {
                                format!("WITH {} {body}", names[i].join(", "))
                            }
                            Imports::WithStar => format!("WITH * {body}"),
                            _ => body,
                        }
                    })
                    .collect();
                let body = parts.join(if call.all { " UNION ALL " } else { " UNION " });
                let head = match &call.imports {
                    Imports::Scope(names) => format!("CALL ({}) ", names.join(", ")),
                    Imports::Star => "CALL (*) ".to_owned(),
                    Imports::With(_) | Imports::WithStar => "CALL ".to_owned(),
                };
                format!("{head}{{ {body} }}")
            }
        }
    }
}

// ------------------------------------------------------------- evaluator

/// The evaluator made more than [`MAX_ROWS`] rows.
struct TooBig;

struct Eval<'g> {
    g: &'g Graph,
}

/// A relationship: its type and its key. `LIVES_IN` has the key of its person.
type Edge = (bool, i64);

impl Eval<'_> {
    fn city(&self, id: i64) -> &super::City {
        self.g.cities.iter().find(|c| c.id == id).expect("a city")
    }

    fn knows(&self, id: i64) -> &super::Knows {
        self.g.knows.iter().find(|k| k.id == id).expect("knows")
    }

    fn expr(&self, e: &Expr, row: &Row) -> V {
        match e {
            Expr::Var(v) => row[v].clone(),
            Expr::Prop(v, prop) => {
                let int = |x: Option<i64>| x.map_or(V::Null, V::Int);
                let text = |x: &Option<String>| x.clone().map_or(V::Null, V::Str);
                match row[v] {
                    V::Person(id) => {
                        let p = self.g.person(id);
                        match *prop {
                            "id" => V::Int(p.id),
                            "age" => int(p.age),
                            "name" => text(&p.name),
                            _ => p.active.map_or(V::Null, V::Bool),
                        }
                    }
                    V::City(id) => match *prop {
                        "id" => V::Int(id),
                        _ => V::Str(self.city(id).name.clone()),
                    },
                    V::Rel(id) => match *prop {
                        "id" => V::Int(id),
                        _ => int(self.knows(id).since),
                    },
                    V::Null => V::Null,
                    ref other => panic!("a property of {other:?}"),
                }
            }
            Expr::Int(n) => V::Int(*n),
            Expr::Null => V::Null,
            Expr::List(xs) => V::List(xs.iter().map(|x| self.expr(x, row)).collect()),
            Expr::Plus(a, b) => match (self.expr(a, row), self.expr(b, row)) {
                (V::Int(a), V::Int(b)) => V::Int(a + b),
                _ => V::Null,
            },
            Expr::Coalesce(a, n) => match self.expr(a, row) {
                V::Null => V::Int(*n),
                v => v,
            },
            Expr::Size(a) => match self.expr(a, row) {
                V::List(xs) => V::Int(xs.len() as i64),
                _ => V::Null,
            },
            Expr::Count(p, w) => V::Int(self.inside(p, w.as_deref(), row) as i64),
            Expr::Exists(p, w) => V::Bool(self.inside(p, w.as_deref(), row) > 0),
            Expr::End(f, k) => match row[k] {
                V::Rel(id) => {
                    let k = self.knows(id);
                    V::Person(if *f == "startNode" { k.a } else { k.b })
                }
                _ => V::Null,
            },
        }
    }

    fn inside(&self, p: &Path, w: Option<&Cond>, row: &Row) -> usize {
        let mut found = Vec::new();
        self.path(p, 0, row.clone(), &mut BTreeSet::new(), &mut |r, _| {
            if w.is_none_or(|c| self.cond(c, &r) == Some(true)) {
                found.push(());
            }
        });
        found.len()
    }

    fn cond(&self, c: &Cond, row: &Row) -> Option<bool> {
        match c {
            Cond::Person(v, p) => match row[v] {
                V::Person(id) => p.eval(self.g.person(id)),
                _ => p.eval(&Person {
                    id: NO_ID,
                    name: None,
                    age: None,
                    active: None,
                    city: None,
                }),
            },
            Cond::Cmp(a, op, b) => {
                let (a, b) = (self.expr(a, row), self.expr(b, row));
                if a == V::Null || b == V::Null {
                    return None;
                }
                Some(super::cmp(op, a, b))
            }
            Cond::IsNull(e, is_null) => Some((self.expr(e, row) == V::Null) == *is_null),
            Cond::Holds(e) => match self.expr(e, row) {
                V::Bool(b) => Some(b),
                _ => None,
            },
            Cond::Not(a) => self.cond(a, row).map(|x| !x),
            Cond::And(a, b) => match (self.cond(a, row), self.cond(b, row)) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
            Cond::Or(a, b) => match (self.cond(a, row), self.cond(b, row)) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
        }
    }

    /// Binds `node` to the value `at`, if the pattern and the row allow it.
    fn bind(&self, node: &Node, at: &V, row: &mut Row) -> bool {
        let fits = match node.label {
            Some("Person") => matches!(at, V::Person(_)),
            Some("City") => matches!(at, V::City(_)),
            _ => true,
        };
        if !fits {
            return false;
        }
        if let Some(id) = &node.id {
            let (V::Person(have) | V::City(have)) = at else {
                return false;
            };
            if self.expr(id, row) != V::Int(*have) {
                return false;
            }
        }
        match &node.var {
            Some(v) => match row.get(v) {
                Some(bound) => bound == at,
                None => {
                    row.insert(v.clone(), at.clone());
                    true
                }
            },
            None => true,
        }
    }

    /// Every way to match the path from its step `from`, with no relationship of `used`.
    fn path(
        &self,
        p: &Path,
        from: usize,
        row: Row,
        used: &mut BTreeSet<Edge>,
        out: &mut dyn FnMut(Row, &mut BTreeSet<Edge>),
    ) {
        let bound = p.start.var.as_ref().and_then(|v| row.get(v)).cloned();
        let starts = match bound {
            Some(v) => vec![v],
            None if p.start.label == Some("City") => {
                self.g.cities.iter().map(|c| V::City(c.id)).collect()
            }
            None => self.g.people.iter().map(|p| V::Person(p.id)).collect(),
        };
        for at in starts {
            let mut row = row.clone();
            if at != V::Null && self.bind(&p.start, &at, &mut row) {
                self.steps(p, from, at, row, used, out);
            }
        }
    }

    /// The relationships that leave `at` in a step's direction, with the node at the other end.
    fn edges(&self, step: &Step, at: &V) -> Vec<(Edge, V)> {
        let mut out = Vec::new();
        if step.lives {
            for p in &self.g.people {
                let Some(c) = p.city else { continue };
                if step.dir != 1 && *at == V::Person(p.id) {
                    out.push(((true, p.id), V::City(c)));
                }
                if step.dir != 0 && *at == V::City(c) {
                    out.push(((true, p.id), V::Person(p.id)));
                }
            }
        } else {
            for k in &self.g.knows {
                if step.dir != 1 && *at == V::Person(k.a) {
                    out.push(((false, k.id), V::Person(k.b)));
                }
                // a self loop matches once either way
                if step.dir != 0 && *at == V::Person(k.b) && !(step.dir == 2 && k.a == k.b) {
                    out.push(((false, k.id), V::Person(k.a)));
                }
            }
        }
        out
    }

    fn steps(
        &self,
        p: &Path,
        i: usize,
        at: V,
        row: Row,
        used: &mut BTreeSet<Edge>,
        out: &mut dyn FnMut(Row, &mut BTreeSet<Edge>),
    ) {
        let Some(step) = p.steps.get(i) else {
            out(row, used);
            return;
        };
        if let Some((lo, hi)) = step.walk {
            self.walk(p, i, (lo, hi), 0, at, row, used, out);
            return;
        }
        for (edge, next) in self.edges(step, &at) {
            if used.contains(&edge) {
                continue;
            }
            let mut row = row.clone();
            if let Some(v) = &step.rel {
                row.insert(v.clone(), V::Rel(edge.1));
            }
            if self.bind(&step.node, &next, &mut row) {
                used.insert(edge);
                self.steps(p, i + 1, next, row, used, out);
                used.remove(&edge);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn walk(
        &self,
        p: &Path,
        i: usize,
        range: (i64, Option<i64>),
        len: i64,
        at: V,
        row: Row,
        used: &mut BTreeSet<Edge>,
        out: &mut dyn FnMut(Row, &mut BTreeSet<Edge>),
    ) {
        let step = &p.steps[i];
        if len >= range.0 {
            let mut here = row.clone();
            if self.bind(&step.node, &at, &mut here) {
                self.steps(p, i + 1, at.clone(), here, used, out);
            }
        }
        if range.1 == Some(len) {
            return;
        }
        for (edge, next) in self.edges(step, &at) {
            if used.insert(edge) {
                self.walk(p, i, range, len + 1, next, row.clone(), used, out);
                used.remove(&edge);
            }
        }
    }

    fn matches(
        &self,
        paths: &[Path],
        row: Row,
        used: &mut BTreeSet<Edge>,
        out: &mut Vec<Row>,
    ) -> Result<(), TooBig> {
        let Some((first, rest)) = paths.split_first() else {
            out.push(row);
            return if out.len() > MAX_ROWS {
                Err(TooBig)
            } else {
                Ok(())
            };
        };
        let mut result = Ok(());
        self.path(first, 0, row, used, &mut |r, used| {
            if result.is_ok() {
                result = self.matches(rest, r, used, out);
            }
        });
        result
    }

    /// The names that a clause of paths declares.
    fn declared(paths: &[Path]) -> impl Iterator<Item = &String> {
        paths.iter().flat_map(|p| {
            std::iter::once(&p.start.var)
                .chain(p.steps.iter().flat_map(|s| [&s.rel, &s.node.var]))
                .flatten()
        })
    }

    /// The rows after the clauses, from `rows`. `kept` holds what a scope clause imports: it
    /// stays in sight after each `WITH`.
    fn run(&self, clauses: &[Clause], mut rows: Vec<Row>, kept: &Row) -> Result<Vec<Row>, TooBig> {
        for clause in clauses {
            rows = match clause {
                Clause::Match(optional, paths, w) => {
                    let mut out = Vec::new();
                    for row in rows {
                        let mut found = Vec::new();
                        self.matches(paths, row.clone(), &mut BTreeSet::new(), &mut found)?;
                        if let Some(w) = w {
                            found.retain(|r| self.cond(w, r) == Some(true));
                        }
                        if *optional && found.is_empty() {
                            let mut row = row;
                            for v in Self::declared(paths) {
                                row.entry(v.clone()).or_insert(V::Null);
                            }
                            found.push(row);
                        }
                        out.extend(found);
                    }
                    out
                }
                Clause::Unwind(e, v) => {
                    let mut out = Vec::new();
                    for row in rows {
                        if let V::List(xs) = self.expr(e, &row) {
                            for x in xs {
                                let mut row = row.clone();
                                row.insert(v.clone(), x);
                                out.push(row);
                            }
                        }
                    }
                    out
                }
                Clause::With(p) => self.project(p, rows, kept)?,
                Clause::Return(p) => self.project(p, rows, &Row::new())?,
                Clause::Call(call) => {
                    let mut out = Vec::new();
                    for row in rows {
                        for result in self.call(call, &row)? {
                            let mut joined = row.clone();
                            joined.extend(result);
                            out.push(joined);
                        }
                        if out.len() > MAX_ROWS {
                            return Err(TooBig);
                        }
                    }
                    out
                }
            };
            if rows.len() > MAX_ROWS {
                return Err(TooBig);
            }
        }
        Ok(rows)
    }

    /// The body of a `CALL` for one row.
    fn call(&self, call: &Call, row: &Row) -> Result<Vec<Row>, TooBig> {
        let mut out = Vec::new();
        for (i, part) in call.parts.iter().enumerate() {
            let take = |names: &[String]| -> Row {
                names.iter().map(|n| (n.clone(), row[n].clone())).collect()
            };
            let (start, kept) = match &call.imports {
                Imports::Scope(names) => (take(names), take(names)),
                Imports::Star => (row.clone(), row.clone()),
                Imports::With(names) => (take(&names[i]), Row::new()),
                Imports::WithStar => (row.clone(), Row::new()),
            };
            out.extend(self.run(part, vec![start], &kept)?);
        }
        if !call.all && call.parts.len() > 1 {
            let mut seen = BTreeSet::new();
            out.retain(|r| seen.insert(r.clone()));
        }
        Ok(out)
    }

    fn aggregate(&self, kind: Kind, distinct: bool, e: &Expr, rows: &[Row]) -> V {
        if let Kind::CountRows = kind {
            return V::Int(rows.len() as i64);
        }
        let mut xs: Vec<V> = rows
            .iter()
            .map(|r| self.expr(e, r))
            .filter(|v| *v != V::Null)
            .collect();
        if distinct {
            let mut seen = BTreeSet::new();
            xs.retain(|x| seen.insert(x.clone()));
        }
        match kind {
            Kind::CountRows => unreachable!(),
            Kind::Count => V::Int(xs.len() as i64),
            Kind::Sum => V::Int(
                xs.iter()
                    .map(|x| match x {
                        V::Int(i) => *i,
                        other => panic!("a sum of {other:?}"),
                    })
                    .sum(),
            ),
            Kind::Min => xs.into_iter().min().unwrap_or(V::Null),
            Kind::Max => xs.into_iter().max().unwrap_or(V::Null),
            Kind::Collect => V::List(xs),
        }
    }

    fn project(&self, p: &Proj, rows: Vec<Row>, kept: &Row) -> Result<Vec<Row>, TooBig> {
        let aggregates = p.items.iter().any(|(i, _)| matches!(i, Item::Agg(..)));
        let plain = |row: &Row| -> Vec<V> {
            p.items
                .iter()
                .filter_map(|(i, _)| match i {
                    Item::Plain(e) => Some(self.expr(e, row)),
                    Item::Agg(..) => None,
                })
                .collect()
        };
        let mut out: Vec<Row> = Vec::new();
        if aggregates {
            let mut groups: Vec<(Vec<V>, Vec<Row>)> = Vec::new();
            // with no grouping key there is one group, also over no rows
            if p.items.iter().all(|(i, _)| matches!(i, Item::Agg(..))) {
                groups.push((Vec::new(), Vec::new()));
            }
            for row in rows {
                let key = plain(&row);
                match groups.iter_mut().find(|(k, _)| *k == key) {
                    Some((_, g)) => g.push(row),
                    None => groups.push((key, vec![row])),
                }
            }
            for (key, group) in groups {
                let mut key = key.into_iter();
                let mut row = kept.clone();
                for (item, alias) in &p.items {
                    let v = match item {
                        Item::Plain(_) => key.next().expect("a key"),
                        Item::Agg(kind, distinct, e) => self.aggregate(*kind, *distinct, e, &group),
                    };
                    row.insert(alias.clone(), v);
                }
                out.push(row);
            }
        } else {
            for old in rows {
                let mut row = kept.clone();
                for ((_, alias), v) in p.items.iter().zip(plain(&old)) {
                    row.insert(alias.clone(), v);
                }
                out.push(row);
            }
        }
        if p.distinct {
            let mut seen = BTreeSet::new();
            out.retain(|r| {
                let key: Vec<V> = p.items.iter().map(|(_, a)| r[a].clone()).collect();
                seen.insert(key)
            });
        }
        if !p.order.is_empty() {
            out.sort_by(|a, b| {
                for (e, desc) in &p.order {
                    let (x, y) = (self.expr(e, a), self.expr(e, b));
                    // null is the last in an ascending order
                    let order = match (&x, &y) {
                        (V::Null, V::Null) => Ordering::Equal,
                        (V::Null, _) => Ordering::Greater,
                        (_, V::Null) => Ordering::Less,
                        _ => x.cmp(&y),
                    };
                    let order = if *desc { order.reverse() } else { order };
                    if order != Ordering::Equal {
                        return order;
                    }
                }
                Ordering::Equal
            });
        }
        let skip = p.skip.unwrap_or(0) as usize;
        let limit = p.limit.map_or(usize::MAX, |n| n as usize);
        let mut out: Vec<Row> = out.into_iter().skip(skip).take(limit).collect();
        if let Some(c) = &p.filter {
            out.retain(|r| self.cond(c, r) == Some(true));
        }
        Ok(out)
    }
}

// ------------------------------------------------------------- generator

struct Gen<'a> {
    rng: &'a mut Rng,
    names: usize,
    /// The outer names that the body in work does not import: its patterns may use them for
    /// variables of their own.
    hidden: Vars,
}

fn of(vars: &Vars, t: T) -> Vec<String> {
    vars.iter()
        .filter(|(_, x)| *x == t)
        .map(|(n, _)| n.clone())
        .collect()
}

fn node(var: Option<String>, label: Option<&'static str>) -> Node {
    Node {
        var,
        label,
        id: None,
    }
}

impl Gen<'_> {
    fn fresh(&mut self, t: T) -> String {
        self.names += 1;
        let c = match t {
            T::Int => 'i',
            T::Str => 's',
            T::Bool => 'b',
            T::Person => 'p',
            T::City => 'c',
            T::Rel => 'k',
            T::Ints => 'l',
            T::Strs => 'm',
        };
        format!("{c}{}", self.names)
    }

    /// Declares a variable of a pattern.
    fn declare(&mut self, t: T, vars: &mut Vars) -> String {
        let free: Vec<String> = of(&self.hidden, t)
            .into_iter()
            .filter(|n| vars.iter().all(|(v, _)| v != n))
            .collect();
        let v = match self.some(&free).filter(|_| self.rng.chance(20)) {
            Some(v) => v,
            None => self.fresh(t),
        };
        vars.push((v.clone(), t));
        v
    }

    fn some<T: Clone>(&mut self, xs: &[T]) -> Option<T> {
        (!xs.is_empty()).then(|| self.rng.pick(xs).clone())
    }

    fn int_expr(&mut self, vars: &Vars) -> Expr {
        let mut choices: Vec<Expr> = Vec::new();
        for (v, t) in vars {
            match t {
                T::Int => choices.extend([Expr::Var(v.clone()), Expr::Var(v.clone())]),
                T::Person => choices.extend([
                    Expr::Prop(v.clone(), "age"),
                    Expr::Prop(v.clone(), "id"),
                    Expr::Count(Box::new(self.from(v)), None),
                ]),
                T::City => choices.push(Expr::Prop(v.clone(), "id")),
                T::Rel => choices.push(Expr::Prop(v.clone(), "since")),
                T::Ints | T::Strs => choices.push(Expr::Size(Box::new(Expr::Var(v.clone())))),
                T::Str | T::Bool => {}
            }
        }
        let e = self.some(&choices).unwrap_or(Expr::Int(self.rng.int(0, 3)));
        match self.rng.below(12) {
            0 => Expr::Coalesce(Box::new(e), self.rng.int(-1, 2)),
            1 => Expr::Plus(Box::new(e), Box::new(Expr::Int(self.rng.int(-1, 2)))),
            _ => e,
        }
    }

    /// An expression of type `t`, if the variables can make one.
    fn expr(&mut self, t: T, vars: &Vars) -> Option<Expr> {
        let mut choices: Vec<Expr> = of(vars, t).into_iter().map(Expr::Var).collect();
        match t {
            T::Int => return Some(self.int_expr(vars)),
            T::Str => {
                for (v, x) in vars {
                    if matches!(x, T::Person | T::City) {
                        choices.push(Expr::Prop(v.clone(), "name"));
                    }
                }
            }
            T::Bool => {
                for p in of(vars, T::Person) {
                    choices.push(Expr::Prop(p.clone(), "active"));
                    choices.push(Expr::Exists(Box::new(self.from(&p)), None));
                }
            }
            T::Person => {
                if self.rng.chance(15) {
                    for k in of(vars, T::Rel) {
                        let f = *self.rng.pick(&["startNode", "endNode"]);
                        choices.push(Expr::End(f, k));
                    }
                }
            }
            T::City | T::Rel | T::Ints | T::Strs => {}
        }
        self.some(&choices)
    }

    /// A pattern of one step from a bound person, for `EXISTS` and `COUNT`.
    fn from(&mut self, v: &str) -> Path {
        let lives = self.rng.chance(20);
        Path {
            start: node(Some(v.to_owned()), None),
            steps: vec![Step {
                rel: None,
                lives,
                dir: if lives { 0 } else { self.rng.below(3) },
                walk: None,
                node: node(None, Some(if lives { "City" } else { "Person" })),
            }],
        }
    }

    fn cond(&mut self, vars: &Vars, depth: usize) -> Cond {
        if depth > 0 && self.rng.chance(25) {
            let a = Box::new(self.cond(vars, depth - 1));
            return match self.rng.below(3) {
                0 => Cond::Not(a),
                1 => Cond::And(a, Box::new(self.cond(vars, depth - 1))),
                _ => Cond::Or(a, Box::new(self.cond(vars, depth - 1))),
            };
        }
        let people = of(vars, T::Person);
        let entities: Vec<String> = vars
            .iter()
            .filter(|(_, t)| matches!(t, T::Person | T::City | T::Rel))
            .map(|(v, _)| v.clone())
            .collect();
        match self.rng.below(8) {
            0 | 1 if !people.is_empty() => {
                let p = self.some(&people).expect("a person");
                Cond::Person(p, Pred::random(self.rng, 1))
            }
            2 if !people.is_empty() => {
                let a = Expr::Var(self.some(&people).expect("a person"));
                let b = Expr::Var(self.some(&people).expect("a person"));
                Cond::Cmp(a, self.rng.pick(&["=", "<>"]), b)
            }
            3 if !entities.is_empty() => {
                let e = self.some(&entities).expect("an entity");
                Cond::IsNull(Expr::Var(e), self.rng.chance(40))
            }
            4 if !people.is_empty() => {
                let p = self.some(&people).expect("a person");
                let mut path = self.from(&p);
                let mut inside = None;
                if !path.steps[0].lives {
                    if let Some(end) = self.some(&people).filter(|_| self.rng.chance(30)) {
                        path.steps[0].node = node(Some(end), None);
                    } else if self.rng.chance(30) {
                        let q = self.fresh(T::Person);
                        path.steps[0].node.var = Some(q.clone());
                        inside = Some(Box::new(Cond::Person(q, Pred::random(self.rng, 0))));
                    }
                }
                let e = Cond::Holds(Expr::Exists(Box::new(path), inside));
                if self.rng.chance(30) {
                    Cond::Not(Box::new(e))
                } else {
                    e
                }
            }
            _ => {
                let a = self.int_expr(vars);
                let b = if self.rng.chance(50) {
                    self.int_expr(vars)
                } else {
                    Expr::Int(self.rng.int(-2, 4))
                };
                Cond::Cmp(a, self.rng.pick(&super::CMP), b)
            }
        }
    }

    /// The end of a step: a bound node, a new one, or an anonymous one.
    fn end(&mut self, t: T, vars: &mut Vars) -> Node {
        let label = Some(if t == T::City { "City" } else { "Person" });
        let bound = of(vars, t);
        match self.rng.below(10) {
            0 | 1 if !bound.is_empty() => node(self.some(&bound), None),
            2 => node(None, label),
            _ => node(Some(self.declare(t, vars)), label),
        }
    }

    /// One path; `vars` gets what it declares.
    fn path(&mut self, vars: &mut Vars, walks: &mut bool) -> Path {
        let people = of(vars, T::Person);
        let cities = of(vars, T::City);
        let (start, mut at) = if !people.is_empty() && self.rng.chance(70) {
            (node(self.some(&people), None), T::Person)
        } else if !cities.is_empty() && self.rng.chance(20) {
            (node(self.some(&cities), None), T::City)
        } else {
            let ints = of(vars, T::Int);
            let v = self.declare(T::Person, vars);
            let mut n = node(Some(v), Some("Person"));
            if self.rng.chance(30) {
                n.id = self.some(&ints).map(Expr::Var);
            }
            (n, T::Person)
        };
        let bound_start = people.len() + cities.len() > 0;
        let count = if bound_start {
            1 + usize::from(self.rng.chance(20))
        } else {
            self.rng.below(2)
        };
        let mut steps = Vec::new();
        for _ in 0..count {
            let lives = at == T::City || self.rng.chance(15);
            let step = if lives {
                let dir = usize::from(at == T::City);
                at = if at == T::City { T::Person } else { T::City };
                Step {
                    rel: None,
                    lives,
                    dir,
                    walk: None,
                    node: self.end(at, vars),
                }
            } else {
                let dir = self.rng.below(3);
                let walk = (!*walks && self.rng.chance(25)).then(|| {
                    *walks = true;
                    *self.rng.pick(&[
                        (1, Some(2)),
                        (0, Some(2)),
                        (2, Some(3)),
                        (1, None),
                        (0, None),
                        (2, None),
                    ])
                });
                let rel =
                    (walk.is_none() && self.rng.chance(30)).then(|| self.declare(T::Rel, vars));
                Step {
                    rel,
                    lives,
                    dir,
                    walk,
                    node: self.end(T::Person, vars),
                }
            };
            steps.push(step);
        }
        Path { start, steps }
    }

    fn match_clause(&mut self, vars: &mut Vars) -> Clause {
        let optional = self.rng.chance(25);
        let mut walks = false;
        let mut paths = vec![self.path(vars, &mut walks)];
        if self.rng.chance(10) {
            paths.push(self.path(vars, &mut walks));
        }
        let filter = self.rng.chance(30).then(|| self.cond(vars, 1));
        Clause::Match(optional, paths, filter)
    }

    fn unwind(&mut self, vars: &mut Vars) -> Clause {
        let lists: Vec<(String, T)> = vars.iter().filter(|(_, t)| t.is_list()).cloned().collect();
        if let Some((l, t)) = self.some(&lists).filter(|_| self.rng.chance(60)) {
            let t = if t == T::Ints { T::Int } else { T::Str };
            let v = self.fresh(t);
            vars.push((v.clone(), t));
            return Clause::Unwind(Expr::Var(l), v);
        }
        let mut items: Vec<Expr> = Vec::new();
        for _ in 0..self.rng.int(1, 3) {
            let item = match self.rng.below(6) {
                0 => Expr::Null,
                1 => Expr::Int(self.rng.int(1, 3)),
                2 if !items.is_empty() => items[0].clone(),
                3 => Expr::Int(1),
                _ => self.int_expr(vars),
            };
            items.push(item);
        }
        // a list of nulls alone has no type
        if items.iter().all(|e| matches!(e, Expr::Null)) {
            items.push(Expr::Int(2));
        }
        let v = self.fresh(T::Int);
        vars.push((v.clone(), T::Int));
        Clause::Unwind(Expr::List(items), v)
    }

    fn scalar(&mut self, vars: &Vars) -> (Expr, T) {
        for _ in 0..8 {
            let t = *self.rng.pick(&[T::Int, T::Int, T::Str, T::Bool]);
            if let Some(e) = self.expr(t, vars) {
                return (e, t);
            }
        }
        (self.int_expr(vars), T::Int)
    }

    fn aggregate(&mut self, vars: &Vars) -> (Item, T) {
        let entities: Vec<String> = vars
            .iter()
            .filter(|(_, t)| matches!(t, T::Person | T::City | T::Rel))
            .map(|(v, _)| v.clone())
            .collect();
        match self.rng.below(7) {
            0 => (Item::Agg(Kind::CountRows, false, Expr::Null), T::Int),
            1 => {
                let e = match self.some(&entities) {
                    Some(v) => Expr::Var(v),
                    None => self.scalar(vars).0,
                };
                (Item::Agg(Kind::Count, self.rng.chance(40), e), T::Int)
            }
            2 => {
                let e = self.int_expr(vars);
                (Item::Agg(Kind::Sum, self.rng.chance(20), e), T::Int)
            }
            3 | 4 => {
                let kind = if self.rng.chance(50) {
                    Kind::Min
                } else {
                    Kind::Max
                };
                let (mut e, mut t) = self.scalar(vars);
                if t == T::Bool {
                    (e, t) = (self.int_expr(vars), T::Int);
                }
                (Item::Agg(kind, false, e), t)
            }
            _ => {
                let (mut e, mut t) = self.scalar(vars);
                if t == T::Bool {
                    (e, t) = (self.int_expr(vars), T::Int);
                }
                let list = if t == T::Int { T::Ints } else { T::Strs };
                (Item::Agg(Kind::Collect, self.rng.chance(20), e), list)
            }
        }
    }

    /// `DISTINCT`, `ORDER BY`, `SKIP`, and `LIMIT` for a projection of the columns `out`.
    fn modifiers(&mut self, p: &mut Proj, out: &Vars, order: u64) {
        let lists = out.iter().any(|(_, t)| t.is_list());
        if !lists && self.rng.chance(15) {
            p.distinct = true;
        }
        if !self.rng.chance(order) {
            return;
        }
        // every column, in a random order, so that rows that tie are equal
        let mut keys: Vec<(String, T)> =
            out.iter().filter(|(_, t)| !t.is_list()).cloned().collect();
        let mut order = Vec::new();
        while !keys.is_empty() {
            let (v, t) = keys.remove(self.rng.below(keys.len()));
            let desc = self.rng.chance(40);
            match t {
                T::Person | T::City | T::Rel => {
                    if t == T::Person && self.rng.chance(40) {
                        order.push((Expr::Prop(v.clone(), "age"), self.rng.chance(50)));
                    }
                    order.push((Expr::Prop(v, "id"), desc));
                }
                _ => order.push((Expr::Var(v), desc)),
            }
        }
        p.order = order;
        if !lists && !p.order.is_empty() {
            p.skip = self.rng.chance(30).then(|| self.rng.int(0, 2));
            p.limit = self.rng.chance(60).then(|| {
                if self.rng.chance(5) {
                    0
                } else {
                    self.rng.int(1, 3)
                }
            });
        }
    }

    /// `WITH`: some variables pass, with aggregates or new values. `kept` stays in sight.
    fn with(&mut self, vars: &mut Vars, kept: &Vars) -> Clause {
        let mut p = Proj::default();
        let mut out: Vars = Vec::new();
        let aggregates = self.rng.chance(35);
        let pass = if aggregates {
            usize::from(self.rng.chance(40))
        } else {
            1 + self.rng.below(3)
        };
        let mut rest: Vars = vars.iter().filter(|v| !kept.contains(v)).cloned().collect();
        rest.retain(|(_, t)| !(aggregates && t.is_list()));
        for _ in 0..pass {
            if rest.is_empty() {
                break;
            }
            let (v, t) = rest.remove(self.rng.below(rest.len()));
            p.items.push((Item::Plain(Expr::Var(v.clone())), v.clone()));
            out.push((v, t));
        }
        if aggregates {
            for _ in 0..self.rng.int(1, 2) {
                let (item, t) = self.aggregate(vars);
                let v = self.fresh(t);
                p.items.push((item, v.clone()));
                out.push((v, t));
            }
        } else if out.is_empty() || self.rng.chance(30) {
            let (e, t) = self.scalar(vars);
            let v = self.fresh(t);
            p.items.push((Item::Plain(e), v.clone()));
            out.push((v, t));
        }
        self.modifiers(&mut p, &out, 25);
        let mut after = kept.clone();
        after.extend(out);
        if self.rng.chance(30) {
            p.filter = Some(self.cond(&after, 1));
        }
        *vars = after;
        Clause::With(p)
    }

    fn clause(&mut self, vars: &mut Vars, kept: &Vars) -> Clause {
        match self.rng.below(10) {
            0..=4 => self.match_clause(vars),
            5 => self.unwind(vars),
            _ => self.with(vars, kept),
        }
    }

    /// The `RETURN` of a body: new names, of the types of `want` where a `UNION` has a part
    /// already. A `UNION` returns no list and no relationship (docs/cypher.md), so its parts
    /// rarely try to.
    fn body_return(
        &mut self,
        part: &mut Vec<Clause>,
        vars: &mut Vars,
        want: Option<&Vars>,
        union: bool,
    ) -> Vars {
        let mut p = Proj::default();
        let mut out: Vars = Vec::new();
        if let Some(want) = want {
            // a node that no clause bound yet
            for (_, t) in want {
                if matches!(t, T::Person | T::City | T::Rel) && of(vars, *t).is_empty() {
                    let v = self.fresh(*t);
                    let mut start = node(None, Some("Person"));
                    let mut steps = Vec::new();
                    match t {
                        T::Person => start.var = Some(v.clone()),
                        T::City => steps.push(Step {
                            rel: None,
                            lives: true,
                            dir: 0,
                            walk: None,
                            node: node(Some(v.clone()), Some("City")),
                        }),
                        _ => steps.push(Step {
                            rel: Some(v.clone()),
                            lives: false,
                            dir: 0,
                            walk: None,
                            node: node(None, Some("Person")),
                        }),
                    }
                    part.push(Clause::Match(false, vec![Path { start, steps }], None));
                    vars.push((v, *t));
                }
            }
            let counted = want.iter().any(|(_, t)| *t == T::Int) && self.rng.chance(30);
            let mut aggregated = false;
            for (name, t) in want {
                let item = if counted && *t == T::Int && !aggregated {
                    aggregated = true;
                    Item::Agg(Kind::CountRows, false, Expr::Null)
                } else if t.is_list() {
                    let element = if *t == T::Ints { T::Int } else { T::Str };
                    let e = self.expr(element, vars);
                    Item::Agg(Kind::Collect, false, e.unwrap_or(Expr::Null))
                } else {
                    Item::Plain(self.expr(*t, vars).unwrap_or(Expr::Null))
                };
                p.items.push((item, name.clone()));
                out.push((name.clone(), *t));
            }
        } else {
            let aggregates = self.rng.chance(45);
            let keys = if aggregates {
                usize::from(self.rng.chance(35))
            } else {
                1 + self.rng.below(2)
            };
            for _ in 0..keys {
                let nodes: Vars = vars
                    .iter()
                    .filter(|(_, t)| matches!(t, T::Person | T::City) || (*t == T::Rel && !union))
                    .cloned()
                    .collect();
                let (e, t) = match self.some(&nodes).filter(|_| self.rng.chance(30)) {
                    Some((v, t)) => (Expr::Var(v), t),
                    None => self.scalar(vars),
                };
                let v = self.fresh(t);
                p.items.push((Item::Plain(e), v.clone()));
                out.push((v, t));
            }
            if aggregates {
                for _ in 0..self.rng.int(1, 2) {
                    let (mut item, mut t) = self.aggregate(vars);
                    if union && t.is_list() && self.rng.chance(90) {
                        (item, t) = (Item::Agg(Kind::CountRows, false, Expr::Null), T::Int);
                    }
                    let v = self.fresh(t);
                    p.items.push((item, v.clone()));
                    out.push((v, t));
                }
            }
        }
        self.modifiers(&mut p, &out, 35);
        part.push(Clause::Return(p));
        out
    }

    /// A `CALL` after rows with the variables `vars`, which gets the returned ones.
    fn call(&mut self, vars: &mut Vars) -> Clause {
        let parts = if self.rng.chance(20) {
            2 + usize::from(self.rng.chance(15))
        } else {
            1
        };
        let mut left = vars.clone();
        let mut some = Vec::new();
        for _ in 0..self.rng.below(4) {
            if left.is_empty() {
                break;
            }
            some.push(left.remove(self.rng.below(left.len())));
        }
        let form = self.rng.below(10);
        let mut with = Vec::new();
        let mut want: Option<Vars> = None;
        let mut bodies = Vec::new();
        for _ in 0..parts {
            let (mut inner, kept) = match form {
                0..=4 => (some.clone(), some.clone()),
                5 | 6 => (vars.clone(), vars.clone()),
                // `WITH *` needs a variable to import
                7 if !vars.is_empty() => (vars.clone(), Vec::new()),
                _ => {
                    // the older form: each part names its own
                    let own: Vars = some
                        .iter()
                        .filter(|_| parts == 1 || self.rng.chance(80))
                        .cloned()
                        .collect();
                    with.push(own.iter().map(|(v, _)| v.clone()).collect::<Vec<_>>());
                    (own, Vec::new())
                }
            };
            self.hidden = vars.clone();
            self.hidden.retain(|v| !inner.contains(v));
            let mut part = Vec::new();
            for _ in 0..self.rng.below(4) {
                let c = self.clause(&mut inner, &kept);
                part.push(c);
            }
            let out = self.body_return(&mut part, &mut inner, want.as_ref(), parts > 1);
            want = Some(out);
            bodies.push(part);
        }
        self.hidden.clear();
        let imports = match form {
            0..=4 => Imports::Scope(some.into_iter().map(|(v, _)| v).collect()),
            5 | 6 => Imports::Star,
            7 if !vars.is_empty() => Imports::WithStar,
            _ => Imports::With(with),
        };
        vars.extend(want.expect("a part"));
        Clause::Call(Box::new(Call {
            imports,
            parts: bodies,
            all: self.rng.chance(50),
        }))
    }

    /// The clauses before the first `CALL`: nodes, relationships, and scalars, with nulls and
    /// repeated rows.
    fn prefix(&mut self, vars: &mut Vars) -> Vec<Clause> {
        let mut out = Vec::new();
        for _ in 0..*self.rng.pick(&[0, 1, 1, 1, 2, 2, 3]) {
            let c = match self.rng.below(10) {
                0..=2 => {
                    let p = self.fresh(T::Person);
                    vars.push((p.clone(), T::Person));
                    let path = Path {
                        start: node(Some(p), Some("Person")),
                        steps: Vec::new(),
                    };
                    let filter = self.rng.chance(20).then(|| self.cond(vars, 1));
                    Clause::Match(false, vec![path], filter)
                }
                3..=5 => self.match_clause(vars),
                6 | 7 => self.unwind(vars),
                _ => self.with(vars, &Vec::new()),
            };
            out.push(c);
        }
        out
    }

    fn statement(&mut self) -> (Vec<Clause>, Proj, Vars) {
        let mut vars = Vars::new();
        let mut clauses = self.prefix(&mut vars);
        for _ in 0..*self.rng.pick(&[1, 1, 1, 2, 2, 3]) {
            let c = self.call(&mut vars);
            clauses.push(c);
            if self.rng.chance(30) {
                let c = self.clause(&mut vars, &Vec::new());
                clauses.push(c);
            }
        }
        // the last RETURN: keys, ids and names of what is in sight, or aggregates of it
        let mut p = Proj::default();
        let mut out = Vars::new();
        let aggregates = self.rng.chance(20);
        let mut rest = vars.clone();
        rest.retain(|(_, t)| !(aggregates && t.is_list()));
        let count = if aggregates {
            self.rng.below(2)
        } else {
            rest.len().min(6)
        };
        for _ in 0..count {
            if rest.is_empty() {
                break;
            }
            // the newest names are what the CALLs returned
            let i = if self.rng.chance(50) {
                rest.len() - 1
            } else {
                self.rng.below(rest.len())
            };
            let (v, t) = rest.remove(i);
            let (e, t) = match t {
                T::Person | T::City | T::Rel => (Expr::Prop(v, "id"), T::Int),
                _ => (Expr::Var(v), t),
            };
            let alias = COLUMNS[p.items.len()].to_owned();
            p.items.push((Item::Plain(e), alias.clone()));
            out.push((alias, t));
        }
        if aggregates || p.items.is_empty() {
            for _ in 0..self.rng.int(1, 2) {
                let (item, t) = self.aggregate(&vars);
                let alias = COLUMNS[p.items.len()].to_owned();
                p.items.push((item, alias.clone()));
                out.push((alias, t));
            }
        }
        // an ORDER BY of the last RETURN fixes the order of the answer only with no list in it
        if out.iter().all(|(_, t)| !t.is_list()) {
            self.modifiers(&mut p, &out, 30);
        }
        (clauses, p, out)
    }
}

fn answer(v: &V) -> Value {
    match v {
        V::Null => Value::Null,
        V::Bool(b) => json!(b),
        V::Int(i) | V::Person(i) | V::City(i) | V::Rel(i) => json!(i),
        V::Str(s) => json!(s),
        V::List(xs) => Value::Array(xs.iter().map(answer).collect()),
    }
}

/// One statement with its answer.
pub fn query(g: &Graph, rng: &mut Rng) -> Query {
    loop {
        let (mut clauses, last, _) = Gen {
            rng,
            names: 0,
            hidden: Vars::new(),
        }
        .statement();
        let ordered = !last.order.is_empty();
        let columns = COLUMNS[..last.items.len()].to_vec();
        clauses.push(Clause::Return(last));
        let Ok(rows) = (Eval { g }).run(&clauses, vec![Row::new()], &Row::new()) else {
            continue;
        };
        // an empty answer tells little apart, so most are made again
        if rows.is_empty() && rng.chance(75) {
            continue;
        }
        let rows = rows
            .iter()
            .map(|r| columns.iter().map(|c| answer(&r[*c])).collect())
            .collect();
        let mut w = Writer {
            ctx: Ctx {
                params: serde_json::Map::new(),
            },
            rng,
        };
        let text = w.clauses(&clauses);
        return Query {
            family: "call",
            text,
            params: Value::Object(w.ctx.params),
            columns,
            rows,
            ordered,
        };
    }
}
