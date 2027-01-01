//! Random statements by grammar (#651): random schemas whose table, view, column, and alias names collide on
//! purpose (among them words that DuckDB reads in its own way), and random reads over them: names in every
//! clause, correlated and nested subqueries, derived tables beside other sources, every join, result names used
//! as column names, signed constants as sort and group columns, integers near the overflow limit, tables of
//! `WITH` whose names are those of tables and aliases, and compound selects.
//!
//! Every statement runs on SQLite and, when the router's check allows it, on the copy. The rows are compared in
//! order when the statement fixes it: a statement with `ORDER BY` or `LIMIT` is also sorted by all of its result
//! columns, so that no engine may choose. On a difference the statement, then the rows, the columns, and the
//! tables are shrunk while it still differs.

use humemdb::{Database, Engine, Value};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03)
    }
    fn next(&mut self, n: usize) -> usize {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
    fn chance(&mut self, percent: usize) -> bool {
        self.next(100) < percent
    }
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.next(xs.len())]
    }
}

// ---------------------------------------------------------------------------------------------
// names, schemas, and rows
// ---------------------------------------------------------------------------------------------

/// Ordinary names, and words that SQLite takes as names and DuckDB reads as values when bare.
const COLUMNS: [&str; 8] = ["id", "x", "k", "g", "i", "n", "s", "name"];
const WORDS: [&str; 6] = [
    "user",
    "current_user",
    "current_catalog",
    "current_schema",
    "session_user",
    "zz",
];
const TABLES: [&str; 7] = ["t", "u", "o", "a", "b", "e", "v"];
/// Views and tables of DuckDB itself.
const SYSTEM: [&str; 6] = [
    "pg_type",
    "pg_tables",
    "pg_views",
    "duckdb_schemas",
    "duckdb_tables",
    "pg_class",
];
const ALIASES: [&str; 6] = ["a", "b", "o", "t", "u", "d"];

fn column_name(g: &mut Rng) -> String {
    if g.chance(14) {
        g.pick(&WORDS).to_string()
    } else {
        g.pick(&COLUMNS).to_string()
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Ty {
    Int,
    Text,
    Real,
}

fn some_type(g: &mut Rng) -> Ty {
    match g.next(20) {
        0..=12 => Ty::Int,
        13..=17 => Ty::Text,
        _ => Ty::Real,
    }
}

#[derive(Clone)]
pub struct Table {
    name: String,
    cols: Vec<(String, Ty)>,
    /// The first column is the `INTEGER PRIMARY KEY`.
    key: bool,
    /// For a view: the table it reads (with the same column names).
    view_of: Option<String>,
    rows: Vec<Vec<Value>>,
}

#[derive(Clone)]
pub struct Schema {
    tables: Vec<Table>,
}

const HUGE: [i64; 6] = [
    i64::MAX,
    i64::MAX,
    i64::MAX - 1,
    i64::MIN,
    4_611_686_018_427_387_904,
    9_007_199_254_740_993,
];
const TEXTS: [&str; 14] = [
    "a", "b", "1", "05", "5", " 5", "1e3", "", "main", "user", "duckdb", "true", "0", "A",
];
const REALS: [f64; 10] = [
    0.0,
    -0.0,
    0.5,
    1.0,
    2.0,
    1e300,
    9_007_199_254_740_992.0,
    f64::INFINITY,
    f64::NEG_INFINITY,
    f64::MAX,
];

fn small(g: &mut Rng) -> i64 {
    match g.next(10) {
        0 => -1,
        1 => 0,
        2..=4 => 1,
        5 | 6 => 2,
        7 => 3,
        8 => 5,
        _ => 7,
    }
}

fn value(g: &mut Rng, ty: Ty, hot: bool) -> Value {
    if g.chance(8) {
        return Value::Null;
    }
    match ty {
        Ty::Int if hot && g.chance(85) => Value::Integer(*g.pick(&HUGE)),
        Ty::Int => Value::Integer(small(g)),
        Ty::Text => Value::from(*g.pick(&TEXTS)),
        Ty::Real if g.chance(40) => Value::Real(*g.pick(&REALS)),
        Ty::Real => Value::Real(g.next(16) as f64 / 4.0 - 1.0),
    }
}

impl Schema {
    pub fn random(g: &mut Rng) -> Schema {
        let mut tables: Vec<Table> = Vec::new();
        let n = 3 + g.next(3);
        while tables.len() < n {
            let name = if g.chance(5) {
                g.pick(&SYSTEM).to_string()
            } else {
                g.pick(&TABLES).to_string()
            };
            if tables.iter().any(|t| t.name == name) {
                continue;
            }
            let key = g.chance(60);
            let mut cols: Vec<(String, Ty)> = Vec::new();
            if key {
                cols.push(("id".into(), Ty::Int));
            }
            let width = cols.len() + 1 + g.next(3);
            while cols.len() < width {
                let c = column_name(g);
                if !cols.iter().any(|(n, _)| *n == c) {
                    // a name keeps one type in most places, so that the collisions type-check
                    let ty = if g.chance(75) {
                        usual_type(&c)
                    } else {
                        some_type(g)
                    };
                    cols.push((c, ty));
                }
            }
            let hot: Vec<bool> = cols.iter().map(|_| g.chance(18)).collect();
            // a sum overflows only with two large values
            let count = if g.chance(8) {
                0
            } else if hot.contains(&true) {
                2 + g.next(4)
            } else {
                1 + g.next(5)
            };
            let rows = (0..count)
                .map(|r| {
                    cols.iter()
                        .enumerate()
                        .map(|(i, (_, ty))| {
                            if key && i == 0 {
                                Value::Integer(r as i64 + 1)
                            } else {
                                value(g, *ty, hot[i])
                            }
                        })
                        .collect()
                })
                .collect();
            tables.push(Table {
                name,
                cols,
                key,
                view_of: None,
                rows,
            });
        }
        // views: over one table, often with a name that DuckDB has too
        for _ in 0..g.next(3) {
            let base = tables[g.next(n)].clone();
            let name = if g.chance(45) {
                g.pick(&SYSTEM).to_string()
            } else {
                g.pick(&TABLES).to_string()
            };
            if base.view_of.is_some() || tables.iter().any(|t| t.name == name) {
                continue;
            }
            tables.push(Table {
                name,
                cols: base.cols,
                key: false,
                view_of: Some(base.name),
                rows: Vec::new(),
            });
        }
        Schema { tables }
    }

    fn create(t: &Table) -> String {
        if let Some(base) = &t.view_of {
            let cols: Vec<String> = t.cols.iter().map(|(c, _)| format!("\"{c}\"")).collect();
            return format!(
                "CREATE VIEW \"{}\" AS SELECT {} FROM \"{base}\";",
                t.name,
                cols.join(", ")
            );
        }
        let cols: Vec<String> = t
            .cols
            .iter()
            .enumerate()
            .map(|(i, (c, ty))| {
                let ty = match ty {
                    Ty::Int => "INTEGER",
                    Ty::Text => "TEXT",
                    Ty::Real => "REAL",
                };
                let key = if t.key && i == 0 { " PRIMARY KEY" } else { "" };
                format!("\"{c}\" {ty}{key}")
            })
            .collect();
        format!("CREATE TABLE \"{}\" ({});", t.name, cols.join(", "))
    }

    /// The statements that make this schema and its rows.
    pub fn sql(&self) -> String {
        let mut out = String::new();
        for t in &self.tables {
            out.push_str(&Schema::create(t));
            out.push('\n');
            for row in &t.rows {
                let cells: Vec<String> = row.iter().map(literal).collect();
                out.push_str(&format!(
                    "INSERT INTO \"{}\" VALUES ({});\n",
                    t.name,
                    cells.join(", ")
                ));
            }
        }
        out
    }

    fn open(&self, dir: &Path) -> Option<Database> {
        let db = Database::open(dir.join("g.db")).unwrap();
        db.execute_batch(&self.sql()).ok()?;
        Some(db)
    }

    /// One more row in some table, so that the copy has something to catch up.
    fn write(&self, db: &Database, g: &mut Rng) {
        let t = g.pick(&self.tables);
        if t.view_of.is_some() {
            return;
        }
        let row: Vec<Value> = t
            .cols
            .iter()
            .enumerate()
            .map(|(i, (_, ty))| {
                if t.key && i == 0 {
                    Value::Null
                } else {
                    value(g, *ty, false)
                }
            })
            .collect();
        let marks = vec!["?"; row.len()].join(", ");
        db.execute(
            &format!("INSERT INTO \"{}\" VALUES ({marks})", t.name),
            &row,
        )
        .unwrap();
    }
}

fn usual_type(name: &str) -> Ty {
    match name {
        "s" | "name" | "user" | "current_user" | "current_schema" => Ty::Text,
        _ => Ty::Int,
    }
}

fn literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i64::MIN) => "(-9223372036854775807 - 1)".into(),
        Value::Integer(i) => i.to_string(),
        Value::Real(x) if x.is_infinite() => if *x > 0.0 { "9e999" } else { "-9e999" }.into(),
        Value::Real(x) => format!("{x:?}"),
        Value::Text(t) => format!("'{}'", t.replace('\'', "''")),
        other => format!("'{}'", format!("{other:?}").replace('\'', "''")),
    }
}

// ---------------------------------------------------------------------------------------------
// the statement as a tree, so that it can be shrunk
// ---------------------------------------------------------------------------------------------

/// A name as written: bare, or in `"`, `` ` ``, or `[ ]`.
#[derive(Clone)]
pub struct Name {
    text: String,
    quote: u8,
}

impl Name {
    fn render(&self) -> String {
        match self.quote {
            1 => format!("\"{}\"", self.text),
            2 => format!("`{}`", self.text),
            3 => format!("[{}]", self.text),
            _ => self.text.clone(),
        }
    }
}

fn written(g: &mut Rng, text: &str, quoted: usize) -> Name {
    let quote = if g.chance(quoted) {
        if g.chance(90) { 1 } else { 2 + g.next(2) as u8 }
    } else {
        0
    };
    Name {
        text: text.to_string(),
        quote,
    }
}

#[derive(Clone)]
pub enum Expr {
    Col(Option<Name>, Name),
    Lit(String),
    Param(Value),
    /// Text before the operand (`-`, `+`, `NOT `); brackets are `(` with `)`.
    Unary(&'static str, Box<Expr>),
    Paren(Box<Expr>),
    Bin(Box<Expr>, &'static str, Box<Expr>),
    IsNull(Box<Expr>, bool),
    InList(Box<Expr>, Vec<Expr>, bool),
    InSelect(Box<Expr>, Box<Query>, bool),
    Between(Box<Expr>, Box<Expr>, Box<Expr>),
    Exists(Box<Query>, bool),
    Sub(Box<Query>),
    /// A function of one argument, `None` for `count(*)`.
    Call(&'static str, Option<Box<Expr>>, bool),
    /// An aggregate with `FILTER (WHERE ...)`.
    Filtered(Box<Expr>, Box<Expr>),
}

#[derive(Clone)]
pub enum Item {
    Star,
    TableStar(Name),
    Expr(Expr, Option<Name>),
}

#[derive(Clone)]
pub enum FromItem {
    Table(Name),
    Sub(Box<Query>),
}

#[derive(Clone)]
pub struct Source {
    /// `, ` or a join keyword; not used for the first source.
    join: &'static str,
    from: FromItem,
    alias: Option<Name>,
    on: Option<Expr>,
    /// The columns it has, for `*`.
    width: usize,
}

#[derive(Clone, Default)]
pub struct Query {
    distinct: bool,
    items: Vec<Item>,
    from: Vec<Source>,
    filter: Option<Expr>,
    group: Vec<Expr>,
    having: Option<Expr>,
    order: Vec<(Expr, &'static str)>,
    limit: Option<Expr>,
    offset: Option<Expr>,
    /// The tables of `WITH`: name, the names given to the columns, the hint after `AS`, and the body.
    with: Vec<(Name, Vec<Name>, &'static str, Box<Query>)>,
    /// The parts after `UNION`, `INTERSECT`, or `EXCEPT`.
    parts: Vec<(&'static str, Box<Query>)>,
    /// Gives one value: a `LIMIT` may not be taken from it unless it is an aggregate without `GROUP BY`.
    scalar: bool,
    single_row: bool,
}

impl Query {
    /// Whether a `FROM` of this statement, or of a subquery in one, names `table`.
    fn reads(&self, table: &str) -> bool {
        self.from.iter().any(|s| match &s.from {
            FromItem::Table(t) => t.text == table,
            FromItem::Sub(q) => q.reads(table),
        }) || self.with.iter().any(|w| w.3.reads(table))
            || self.parts.iter().any(|p| p.1.reads(table))
    }

    fn width(&self) -> usize {
        self.items
            .iter()
            .map(|i| match i {
                Item::Star => self.from.iter().map(|s| s.width).sum(),
                Item::TableStar(n) => self
                    .from
                    .iter()
                    .find(|s| {
                        s.alias.as_ref().map(|a| &a.text).or(match &s.from {
                            FromItem::Table(t) => Some(&t.text),
                            FromItem::Sub(_) => None,
                        }) == Some(&n.text)
                    })
                    .map_or(0, |s| s.width),
                Item::Expr(..) => 1,
            })
            .sum()
    }

    /// Under `DISTINCT` a term that is no result column takes its value from any of the rows made one.
    fn may_sort_by(&self, term: &Expr) -> bool {
        !self.distinct
            || match term {
                Expr::Col(None, c) => self
                    .items
                    .iter()
                    .any(|i| matches!(i, Item::Expr(_, Some(a)) if a.text == c.text)),
                Expr::Lit(_) | Expr::Unary(..) | Expr::Paren(_) => true,
                _ => false,
            }
    }

    fn ordered(&self) -> bool {
        !self.order.is_empty() || self.limit.is_some()
    }

    /// The text, with the parameters in the order they are written.
    pub fn render(&self, out: &mut String, p: &mut Vec<Value>) {
        for (n, (name, columns, hint, body)) in self.with.iter().enumerate() {
            out.push_str(if n == 0 { "WITH " } else { ", " });
            out.push_str(&name.render());
            if !columns.is_empty() {
                let columns: Vec<String> = columns.iter().map(Name::render).collect();
                out.push_str(&format!("({})", columns.join(", ")));
            }
            out.push_str(" AS ");
            out.push_str(hint);
            out.push('(');
            body.render(out, p);
            out.push_str(") ");
        }
        self.render_select(out, p);
        for (operator, part) in &self.parts {
            out.push_str(operator);
            part.render_select(out, p);
        }
        self.render_tail(out, p);
    }

    fn render_select(&self, out: &mut String, p: &mut Vec<Value>) {
        out.push_str("SELECT ");
        if self.distinct {
            out.push_str("DISTINCT ");
        }
        for (n, item) in self.items.iter().enumerate() {
            if n > 0 {
                out.push_str(", ");
            }
            match item {
                Item::Star => out.push('*'),
                Item::TableStar(t) => {
                    out.push_str(&t.render());
                    out.push_str(".*");
                }
                Item::Expr(e, alias) => {
                    e.render(out, p);
                    if let Some(a) = alias {
                        out.push_str(" AS ");
                        out.push_str(&a.render());
                    }
                }
            }
        }
        for (n, s) in self.from.iter().enumerate() {
            out.push_str(if n == 0 { " FROM " } else { s.join });
            match &s.from {
                FromItem::Table(t) => out.push_str(&t.render()),
                FromItem::Sub(q) => {
                    out.push('(');
                    q.render(out, p);
                    out.push(')');
                }
            }
            if let Some(a) = &s.alias {
                out.push_str(" AS ");
                out.push_str(&a.render());
            }
            if let Some(on) = &s.on
                && n > 0
            {
                out.push_str(" ON ");
                on.render(out, p);
            }
        }
        if let Some(e) = &self.filter {
            out.push_str(" WHERE ");
            e.render(out, p);
        }
        for (n, e) in self.group.iter().enumerate() {
            out.push_str(if n == 0 { " GROUP BY " } else { ", " });
            e.render(out, p);
        }
        if let Some(e) = &self.having {
            out.push_str(" HAVING ");
            e.render(out, p);
        }
    }

    fn render_tail(&self, out: &mut String, p: &mut Vec<Value>) {
        if self.ordered() {
            let mut n = 0;
            // a compound SELECT takes a column number or a name, and SQLite refuses most else
            let compound = !self.parts.is_empty();
            for (e, dir) in self.order.iter().filter(|t| {
                self.may_sort_by(&t.0)
                    && (!compound || matches!(t.0, Expr::Lit(_) | Expr::Col(None, _)))
            }) {
                out.push_str(if n == 0 { " ORDER BY " } else { ", " });
                e.render(out, p);
                out.push_str(dir);
                n += 1;
            }
            // every result column too: rows that tie on all of them are alike
            for k in 1..=self.width() {
                out.push_str(if n == 0 { " ORDER BY " } else { ", " });
                out.push_str(&k.to_string());
                n += 1;
            }
        }
        if let Some(e) = &self.limit {
            out.push_str(" LIMIT ");
            e.render(out, p);
            if let Some(o) = &self.offset {
                out.push_str(" OFFSET ");
                o.render(out, p);
            }
        }
    }

    pub fn text(&self) -> (String, Vec<Value>) {
        let (mut s, mut p) = (String::new(), Vec::new());
        self.render(&mut s, &mut p);
        (s, p)
    }
}

impl Expr {
    fn render(&self, out: &mut String, p: &mut Vec<Value>) {
        match self {
            Expr::Col(t, c) => {
                if let Some(t) = t {
                    out.push_str(&t.render());
                    out.push('.');
                }
                out.push_str(&c.render());
            }
            Expr::Lit(s) => out.push_str(s),
            Expr::Param(v) => {
                p.push(v.clone());
                out.push('?');
            }
            Expr::Unary(op, e) => {
                out.push_str(op);
                // `--` would start a comment
                if op.ends_with('-') {
                    out.push(' ');
                }
                e.render(out, p);
            }
            Expr::Paren(e) => {
                out.push('(');
                e.render(out, p);
                out.push(')');
            }
            Expr::Bin(a, op, b) => {
                a.render(out, p);
                out.push(' ');
                out.push_str(op);
                out.push(' ');
                b.render(out, p);
            }
            Expr::IsNull(e, not) => {
                e.render(out, p);
                out.push_str(if *not { " IS NOT NULL" } else { " IS NULL" });
            }
            Expr::InList(e, list, not) => {
                e.render(out, p);
                out.push_str(if *not { " NOT IN (" } else { " IN (" });
                for (n, x) in list.iter().enumerate() {
                    if n > 0 {
                        out.push_str(", ");
                    }
                    x.render(out, p);
                }
                out.push(')');
            }
            Expr::InSelect(e, q, not) => {
                e.render(out, p);
                out.push_str(if *not { " NOT IN (" } else { " IN (" });
                q.render(out, p);
                out.push(')');
            }
            Expr::Between(a, b, c) => {
                a.render(out, p);
                out.push_str(" BETWEEN ");
                b.render(out, p);
                out.push_str(" AND ");
                c.render(out, p);
            }
            Expr::Exists(q, not) => {
                out.push_str(if *not { "NOT EXISTS (" } else { "EXISTS (" });
                q.render(out, p);
                out.push(')');
            }
            Expr::Sub(q) => {
                out.push('(');
                q.render(out, p);
                out.push(')');
            }
            Expr::Filtered(call, condition) => {
                call.render(out, p);
                out.push_str(" FILTER (WHERE ");
                condition.render(out, p);
                out.push(')');
            }
            Expr::Call(f, arg, distinct) => {
                out.push_str(f);
                out.push('(');
                if *distinct {
                    out.push_str("DISTINCT ");
                }
                match arg {
                    Some(a) => a.render(out, p),
                    None => out.push('*'),
                }
                out.push(')');
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// the grammar
// ---------------------------------------------------------------------------------------------

/// What one `SELECT` offers to the names in it and in the `SELECT`s inside it.
#[derive(Clone, Default)]
struct Scope {
    /// The name a source goes by, and its columns.
    sources: Vec<(String, Vec<(String, Ty)>)>,
    aliases: Vec<(String, Ty)>,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Top,
    Derived,
    Scalar(Ty),
    In(Ty),
    Exists,
    /// A later part of a compound SELECT.
    Part,
}

struct Gen<'a> {
    g: &'a mut Rng,
    schema: &'a Schema,
    /// The subqueries still allowed in this statement.
    subqueries: usize,
    /// The tables of `WITH` that are seen here.
    ctes: Vec<(String, Vec<(String, Ty)>)>,
    /// The types that the columns of the next `SELECT` must have: it is a part of a compound SELECT.
    want: Option<Vec<Ty>>,
}

const COMPARE: [&str; 9] = ["=", "=", "=", "<>", "<", "<=", ">", ">=", "IS"];

impl Gen<'_> {
    fn query(&mut self, kind: Kind, outer: &[Scope], depth: usize) -> (Query, Vec<(String, Ty)>) {
        let mut q = Query::default();
        let mut scope = Scope::default();
        let want = self.want.take();
        // WITH, whose bodies see no SELECT around them
        let base = self.ctes.len();
        let may_with = matches!(kind, Kind::Top | Kind::Derived | Kind::In(_));
        if may_with && depth < 2 && self.g.chance(if kind == Kind::Top { 16 } else { 4 }) {
            for _ in 0..1 + self.g.next(6).saturating_sub(3) {
                let (body, mut cols) = self.query(Kind::Derived, &[], depth + 1);
                // often the name of a table or an alias; mostly not of one that the body reads
                let mut name = String::new();
                for _ in 0..4 {
                    name = if self.g.chance(50) {
                        (*self.g.pick(&TABLES)).to_string()
                    } else {
                        (*self.g.pick(&["c", "w", "d"])).to_string()
                    };
                    if !body.reads(&name) || self.g.chance(4) {
                        break;
                    }
                }
                if self.ctes[base..].iter().any(|c| c.0 == name) {
                    continue;
                }
                // SQLite takes a UNION that reads its own name as recursion, and such a one need not end
                if body.parts.iter().any(|p| p.0.contains("UNION")) && body.reads(&name) {
                    continue;
                }
                let mut renamed = Vec::new();
                if self.g.chance(30) && body.width() == cols.len() {
                    for (at, col) in cols.iter_mut().enumerate() {
                        col.0 = column_name(self.g);
                        if renamed.iter().any(|r: &Name| r.text == col.0) {
                            col.0 = format!("c{at}");
                        }
                        renamed.push(written(self.g, &col.0, 10));
                    }
                }
                let hint = *self
                    .g
                    .pick(&["", "", "", "MATERIALIZED ", "NOT MATERIALIZED "]);
                q.with
                    .push((written(self.g, &name, 8), renamed, hint, Box::new(body)));
                self.ctes.push((name, cols));
            }
        }
        // the sources
        let sources = match self.g.next(20) {
            0..=11 => 1,
            12..=16 => 2,
            _ => 3,
        };
        let sources = if kind == Kind::Top && self.g.chance(2) {
            0
        } else {
            sources
        };
        for n in 0..sources {
            let (from, mut name, cols) = if depth < 2 && self.subqueries > 0 && self.g.chance(13) {
                self.subqueries -= 1;
                // a derived table sees the SELECTs around this one and no source beside it
                let (sub, cols) = self.query(Kind::Derived, outer, depth + 1);
                (FromItem::Sub(Box::new(sub)), None, cols)
            } else if !self.ctes.is_empty()
                && self.g.chance(if n == 0 && self.ctes.len() > base {
                    95
                } else {
                    40
                })
            {
                // most often the last one of a WITH of this SELECT, so that it is read
                let at = if n == 0 && self.ctes.len() > base && self.g.chance(90) {
                    self.ctes.len() - 1
                } else {
                    self.g.next(self.ctes.len())
                };
                let (t, cols) = self.ctes[at].clone();
                (
                    FromItem::Table(written(self.g, &t, 8)),
                    Some(t.clone()),
                    cols,
                )
            } else {
                let schema = self.schema;
                let t = self.g.pick(&schema.tables);
                (
                    FromItem::Table(written(self.g, &t.name, 8)),
                    Some(t.name.clone()),
                    t.cols.clone(),
                )
            };
            let taken = name
                .as_ref()
                .is_some_and(|x| scope.sources.iter().any(|(s, _)| s == x));
            let mut alias = None;
            if self.g.chance(if name.is_none() { 80 } else { 30 }) || (taken && self.g.chance(95)) {
                for _ in 0..4 {
                    let a = self.g.pick(&ALIASES).to_string();
                    let used = scope.sources.iter().any(|(s, _)| *s == a);
                    if !used || self.g.chance(3) {
                        alias = Some(written(self.g, &a, 8));
                        name = Some(a);
                        break;
                    }
                }
            }
            let join = if n == 0 {
                ""
            } else {
                match self.g.next(20) {
                    0..=5 => ", ",
                    6..=10 => " JOIN ",
                    11..=13 => " LEFT JOIN ",
                    14 | 15 => " RIGHT JOIN ",
                    16 | 17 => " FULL JOIN ",
                    18 => " CROSS JOIN ",
                    _ => {
                        if self.g.chance(70) {
                            " INNER JOIN "
                        } else {
                            " NATURAL JOIN "
                        }
                    }
                }
            };
            q.from.push(Source {
                join,
                from,
                alias,
                on: None,
                width: cols.len(),
            });
            scope.sources.push((name.unwrap_or_default(), cols));
        }

        let aggregate = sources > 0
            && self.g.chance(match kind {
                Kind::Scalar(_) => 35,
                Kind::Exists => 8,
                Kind::In(_) => 15,
                _ => 24,
            });
        let grouped = aggregate
            && self.g.chance(match kind {
                Kind::Scalar(_) => 35,
                _ => 55,
            });
        // the result columns: their types and names first, so that every clause may use the names
        let count = match kind {
            Kind::Scalar(_) | Kind::In(_) | Kind::Exists => 1,
            _ => match self.g.next(20) {
                0..=7 => 1,
                8..=16 => 2,
                _ => 3,
            },
        };
        let count = want.as_ref().map_or(count, Vec::len);
        let mut plan = Vec::new();
        for at in 0..count {
            let ty = match (&want, kind) {
                (Some(want), _) => want[at],
                (None, Kind::Scalar(t) | Kind::In(t)) => t,
                _ => some_type(self.g),
            };
            let alias = self
                .g
                .chance(match kind {
                    Kind::Top => 22,
                    _ => 45,
                })
                .then(|| {
                    let around: Vec<&String> = outer
                        .iter()
                        .flat_map(|s| s.sources.iter())
                        .flat_map(|s| s.1.iter().map(|c| &c.0))
                        .collect();
                    if !around.is_empty() && self.g.chance(35) {
                        (*self.g.pick(&around)).clone()
                    } else {
                        column_name(self.g)
                    }
                });
            plan.push((ty, alias));
        }
        for (ty, alias) in &plan {
            if let Some(a) = alias {
                scope.aliases.push((a.clone(), *ty));
            }
        }
        let mut scopes = outer.to_vec();
        scopes.push(scope);

        // ON
        for n in 1..q.from.len() {
            let join = q.from[n].join;
            if join == ", " || join == " NATURAL JOIN " {
                continue;
            }
            if join == " CROSS JOIN " && self.g.chance(80) {
                continue;
            }
            let mut on = None;
            if self.g.chance(70) {
                let here = &scopes[scopes.len() - 1].clone();
                let ints = |s: &(String, Vec<(String, Ty)>)| -> Vec<(String, String)> {
                    s.1.iter()
                        .filter(|c| c.1 == Ty::Int)
                        .map(|c| (s.0.clone(), c.0.clone()))
                        .collect()
                };
                let left: Vec<_> = here.sources[..n].iter().flat_map(ints).collect();
                let right = ints(&here.sources[n]);
                if !left.is_empty() && !right.is_empty() {
                    let l = self.g.pick(&left).clone();
                    let r = self.g.pick(&right).clone();
                    let col = |g: &mut Rng, (t, c): (String, String)| {
                        let t = (!t.is_empty()).then(|| written(g, &t, 4));
                        Expr::Col(t, written(g, &c, 8))
                    };
                    let mut a = col(self.g, l);
                    let mut b = col(self.g, r);
                    // a side may be any name: a later source's, one of a SELECT around, a result name
                    if self.g.chance(14) {
                        a = self.column(Ty::Int, &scopes);
                    }
                    if self.g.chance(14) {
                        b = self.column(Ty::Int, &scopes);
                    }
                    on = Some(Expr::Bin(Box::new(a), "=", Box::new(b)));
                }
            }
            on = match on {
                Some(e) if self.g.chance(22) => {
                    let more = self.condition(&scopes, depth, false);
                    Some(Expr::Bin(Box::new(e), "AND", Box::new(more)))
                }
                None => Some(self.condition(&scopes, depth, false)),
                e => e,
            };
            q.from[n].on = on;
        }

        // GROUP BY
        let mut keys: Vec<(Expr, Ty)> = Vec::new();
        if grouped {
            let n = if self.g.chance(12) { 2 } else { 1 };
            for _ in 0..n {
                if self.g.chance(7) {
                    q.group.push(self.position());
                } else {
                    let mut ty = some_type(self.g);
                    let e = if self.g.chance(20) {
                        ty = Ty::Int;
                        let a = self.column(ty, &scopes);
                        let op = *self.g.pick(&["+", "-", "*", "/"]);
                        let b = Expr::Lit((1 + self.g.next(3)).to_string());
                        Expr::Bin(Box::new(a), op, Box::new(b))
                    } else {
                        self.column(ty, &scopes)
                    };
                    keys.push((e.clone(), ty));
                    q.group.push(e);
                }
            }
        }

        // the result columns
        let mut columns = Vec::new();
        let star = !aggregate && sources > 0 && matches!(kind, Kind::Top | Kind::Derived);
        let stars = sources > 0
            && want.is_none()
            && matches!(kind, Kind::Top | Kind::Derived | Kind::Exists);
        if aggregate && stars && self.g.chance(4) {
            q.items.push(Item::Star);
            for (_, cols) in &scopes[scopes.len() - 1].sources {
                columns.extend(cols.iter().cloned());
            }
            q.items
                .push(Item::Expr(Expr::Call("count", None, false), None));
            columns.push((String::new(), Ty::Int));
        } else if star && self.g.chance(7) {
            q.items.push(Item::Star);
            for (_, cols) in &scopes[scopes.len() - 1].sources {
                columns.extend(cols.iter().cloned());
            }
        } else {
            for (ty, alias) in plan {
                if star && self.g.chance(3) {
                    let (name, cols) = self.g.pick(&scopes[scopes.len() - 1].sources).clone();
                    if !name.is_empty() {
                        q.items.push(Item::TableStar(written(self.g, &name, 4)));
                        columns.extend(cols);
                        continue;
                    }
                }
                let mut ty = ty;
                let e = if kind == Kind::Exists && self.g.chance(70) {
                    Expr::Lit("1".into())
                } else if aggregate {
                    let scalar = matches!(kind, Kind::Scalar(_) | Kind::In(_));
                    if !keys.is_empty() && self.g.chance(if scalar { 15 } else { 45 }) {
                        let (e, t) = self.g.pick(&keys).clone();
                        if !scalar {
                            ty = t;
                        }
                        e
                    } else if self.g.chance(if scalar { 18 } else { 6 }) {
                        // a column that is neither grouped nor aggregated, often one of a SELECT around
                        self.expr(ty, &scopes, depth)
                    } else {
                        let a = self.aggregate(ty, &scopes, depth);
                        if ty == Ty::Int && self.g.chance(12) {
                            let c = self.constant();
                            let op = *self.g.pick(&["+", "-", "*", "/", "/"]);
                            if self.g.chance(70) {
                                Expr::Bin(Box::new(a), op, Box::new(c))
                            } else {
                                Expr::Bin(Box::new(c), op, Box::new(a))
                            }
                        } else {
                            a
                        }
                    }
                } else {
                    self.expr(ty, &scopes, depth)
                };
                // often a column takes its own name again
                let own = match &e {
                    Expr::Col(_, c) => Some(c.text.clone()),
                    _ => None,
                };
                let alias = alias.map(|a| match &own {
                    Some(o) if self.g.chance(35) => o.clone(),
                    _ => a,
                });
                let name = alias.clone().or(own).unwrap_or_default();
                columns.push((name, ty));
                q.items
                    .push(Item::Expr(e, alias.map(|a| written(self.g, &a, 20))));
            }
        }

        if sources > 0 && self.g.chance(if kind == Kind::Top { 40 } else { 50 }) {
            q.filter = Some(self.condition(&scopes, depth, false));
        }
        if aggregate && self.g.chance(if grouped { 50 } else { 30 }) {
            q.having = Some(self.having(&keys, &scopes, depth));
        }
        q.distinct = self.g.chance(6);
        // UNION and the like, with parts whose columns have the types of this one's
        let compound = match kind {
            Kind::Top => 9,
            Kind::Derived => 6,
            Kind::In(_) | Kind::Exists => 2,
            _ => 0,
        };
        if depth < 2 && !columns.is_empty() && self.g.chance(compound) {
            let types: Vec<Ty> = columns.iter().map(|c| c.1).collect();
            for _ in 0..1 + self.g.next(2) {
                self.want = Some(types.clone());
                let (part, _) = self.query(Kind::Part, outer, depth + 1);
                let operator = *self.g.pick(&[
                    " UNION ",
                    " UNION ",
                    " UNION ALL ",
                    " UNION ALL ",
                    " INTERSECT ",
                    " EXCEPT ",
                ]);
                q.parts.push((operator, Box::new(part)));
            }
        }
        q.single_row = aggregate && !grouped;
        q.scalar = matches!(kind, Kind::Scalar(_));
        if kind != Kind::Part && self.g.chance(if kind == Kind::Top { 35 } else { 10 }) {
            let n = if self.g.chance(20) { 2 } else { 1 };
            for _ in 0..n {
                let term = match self.g.next(10) {
                    0..=3 => self.position(),
                    4 | 5 => {
                        let a = &scopes[scopes.len() - 1].aliases;
                        if a.is_empty() {
                            self.position()
                        } else {
                            let a = self.g.pick(a).0.clone();
                            Expr::Col(None, written(self.g, &a, 20))
                        }
                    }
                    _ if !keys.is_empty() && self.g.chance(60) => self.g.pick(&keys).0.clone(),
                    _ => {
                        let ty = some_type(self.g);
                        if aggregate && self.g.chance(50) {
                            self.aggregate(ty, &scopes, depth)
                        } else {
                            self.column(ty, &scopes)
                        }
                    }
                };
                let dir = *self.g.pick(&["", "", " ASC", " DESC", " NULLS LAST"]);
                q.order.push((term, dir));
            }
        }
        let limit = match kind {
            Kind::Part => false,
            Kind::Scalar(_) => !q.single_row || self.g.chance(10),
            Kind::Exists => self.g.chance(12),
            _ => self.g.chance(9),
        };
        if limit {
            let n = if q.scalar { 1 } else { self.g.next(4) as i64 };
            q.limit = Some(if self.g.chance(8) {
                Expr::Param(Value::Integer(n))
            } else {
                Expr::Lit(n.to_string())
            });
            if !q.scalar && self.g.chance(if kind == Kind::Exists { 40 } else { 15 }) {
                q.offset = Some(Expr::Lit(self.g.next(3).to_string()));
            }
        }
        if sources > 0
            && matches!(
                kind,
                Kind::Scalar(Ty::Int) | Kind::In(Ty::Int) | Kind::Exists
            )
            && self.g.chance(5)
        {
            self.outer_by_alias(&mut q, &mut columns, &scopes);
        }
        self.ctes.truncate(base);
        (q, columns)
    }

    /// The one result column becomes a column of a `SELECT` around under a result name, and that name goes
    /// into an aggregate in `HAVING` or `ORDER BY`: the aggregate is the outer query's in SQLite.
    fn outer_by_alias(&mut self, q: &mut Query, columns: &mut Vec<(String, Ty)>, scopes: &[Scope]) {
        let around: Vec<(String, String)> = scopes[..scopes.len() - 1]
            .iter()
            .flat_map(|s| s.sources.iter())
            .filter(|(name, _)| !name.is_empty())
            .flat_map(|(name, cols)| {
                cols.iter()
                    .filter(|c| c.1 == Ty::Int)
                    .map(move |c| (name.clone(), c.0.clone()))
            })
            .collect();
        if around.is_empty() {
            return;
        }
        let (table, column) = self.g.pick(&around).clone();
        let alias = if self.g.chance(70) {
            "zz".to_string()
        } else {
            column_name(self.g)
        };
        let outer = Expr::Col(
            Some(written(self.g, &table, 4)),
            written(self.g, &column, 8),
        );
        q.items = vec![Item::Expr(outer, Some(written(self.g, &alias, 20)))];
        *columns = vec![(alias.clone(), Ty::Int)];
        q.group = vec![self.column(Ty::Int, scopes)];
        let f = *self.g.pick(&["max", "min", "count", "sum"]);
        let used = Expr::Col(None, written(self.g, &alias, 25));
        let aggregate = Expr::Call(f, Some(Box::new(used)), false);
        q.distinct = false;
        q.order.clear();
        q.having = None;
        if self.g.chance(60) {
            let op = *self.g.pick(&COMPARE);
            let bound = Expr::Lit(small(self.g).to_string());
            q.having = Some(Expr::Bin(Box::new(aggregate), op, Box::new(bound)));
        } else {
            q.order.push((aggregate, ""));
        }
        q.single_row = false;
        q.offset = None;
        q.limit = q.scalar.then(|| Expr::Lit("1".into()));
    }

    /// A column number as a sort or group term, bare, signed, or bracketed.
    fn position(&mut self) -> Expr {
        let n = 1 + self.g.next(2);
        let lit = Expr::Lit(n.to_string());
        let wrap = |op, e| Expr::Unary(op, Box::new(e));
        let paren = |e| Expr::Paren(Box::new(e));
        match self.g.next(10) {
            0..=2 => lit,
            3 => wrap("+", lit),
            4 => paren(wrap("+", lit)),
            5 => wrap("-", lit),
            6 => paren(lit),
            7 => paren(paren(wrap("-", paren(lit)))),
            8 => wrap("+", wrap("+", lit)),
            _ => wrap("-", wrap("-", lit)),
        }
    }

    /// A constant for arithmetic: a small number, a zero in several spellings, or a large one.
    fn constant(&mut self) -> Expr {
        let lit = |s: &str| Expr::Lit(s.to_string());
        match self.g.next(12) {
            0 | 1 => lit("0"),
            2 => Expr::Paren(Box::new(Expr::Bin(
                Box::new(lit("1")),
                "-",
                Box::new(lit("1")),
            ))),
            3 => lit("NULL"),
            4 => lit("-1"),
            5 => lit("1000000"),
            _ => Expr::Lit(small(self.g).to_string()),
        }
    }

    /// A name where a value of type `ty` is wanted: mostly a column that is there, sometimes one of a `SELECT`
    /// around, a result name, or any name at all.
    fn column(&mut self, ty: Ty, scopes: &[Scope]) -> Expr {
        let roll = self.g.next(100);
        if roll < 4 {
            let c = column_name(self.g);
            let t = self.g.chance(25).then(|| {
                let names: Vec<&str> = scopes
                    .iter()
                    .flat_map(|s| s.sources.iter().map(|x| x.0.as_str()))
                    .filter(|n| !n.is_empty())
                    .collect();
                let t = if names.is_empty() || self.g.chance(30) {
                    *self.g.pick(&ALIASES)
                } else {
                    *self.g.pick(&names)
                };
                written(self.g, t, 5)
            });
            return Expr::Col(t, written(self.g, &c, 45));
        }
        if roll < 11 {
            // a result name of this SELECT or of one around it
            let names: Vec<&(String, Ty)> = scopes.iter().flat_map(|s| s.aliases.iter()).collect();
            let alike: Vec<&(String, Ty)> = names.iter().copied().filter(|a| a.1 == ty).collect();
            let from = if alike.is_empty() { &names } else { &alike };
            if !from.is_empty() {
                let a = self.g.pick(from).0.clone();
                return Expr::Col(None, written(self.g, &a, 30));
            }
        }
        let mut at = scopes.len() - 1;
        while at > 0 && (scopes[at].sources.is_empty() || self.g.chance(30)) {
            at -= 1;
        }
        let all: Vec<(&String, &(String, Ty))> = scopes[at]
            .sources
            .iter()
            .flat_map(|(s, cols)| cols.iter().map(move |c| (s, c)))
            .collect();
        let alike: Vec<_> = all.iter().copied().filter(|c| (c.1).1 == ty).collect();
        let from = if alike.is_empty() || self.g.chance(2) {
            &all
        } else {
            &alike
        };
        if from.is_empty() {
            return self.literal(ty);
        }
        let (source, (name, _)) = *self.g.pick(from);
        let twice = scopes
            .iter()
            .flat_map(|s| s.sources.iter())
            .flat_map(|s| s.1.iter())
            .filter(|c| c.0 == *name)
            .count()
            > 1;
        let qualified = !source.is_empty() && self.g.chance(if twice { 70 } else { 25 });
        let (source, name) = (source.clone(), name.clone());
        let t = qualified.then(|| written(self.g, &source, 5));
        Expr::Col(t, written(self.g, &name, 18))
    }

    fn literal(&mut self, ty: Ty) -> Expr {
        Expr::Lit(match ty {
            Ty::Int if self.g.chance(8) => self
                .g
                .pick(&[
                    "1000000",
                    "9223372036854775807",
                    "9007199254740993",
                    "-9223372036854775808",
                    "4611686018427387904",
                ])
                .to_string(),
            Ty::Int => small(self.g).to_string(),
            Ty::Text => format!("'{}'", self.g.pick(&TEXTS)),
            Ty::Real => self
                .g
                .pick(&[
                    "0.5", "1.0", "-0.0", "0.0", "2.5", "1e300", "9e999", "-9e999", "0.1", "5e15",
                ])
                .to_string(),
        })
    }

    fn param(&mut self, ty: Ty) -> Expr {
        let other = self.g.chance(10);
        Expr::Param(match (ty, other) {
            (_, true) => match self.g.next(7) {
                0 => Value::Null,
                1 => Value::Blob(b"a".to_vec()),
                2 => Value::Boolean(self.g.chance(50)),
                3 => Value::Real(*self.g.pick(&REALS)),
                4 => Value::Integer(*self.g.pick(&HUGE)),
                5 => Value::from(*self.g.pick(&TEXTS)),
                _ => Value::Integer(small(self.g)),
            },
            (Ty::Int, _) => Value::Integer(small(self.g)),
            (Ty::Text, _) => Value::from(*self.g.pick(&TEXTS)),
            (Ty::Real, _) => Value::Real(*self.g.pick(&REALS)),
        })
    }

    fn subquery(&mut self, kind: Kind, scopes: &[Scope], depth: usize) -> Box<Query> {
        self.subqueries -= 1;
        Box::new(self.query(kind, scopes, depth + 1).0)
    }

    fn may_nest(&mut self, depth: usize) -> bool {
        depth < 2 && self.subqueries > 0
    }

    fn expr(&mut self, ty: Ty, scopes: &[Scope], depth: usize) -> Expr {
        match self.g.next(100) {
            0..=68 => self.column(ty, scopes),
            69..=76 => self.literal(ty),
            77..=80 => self.param(ty),
            81..=87 => match ty {
                Ty::Int => {
                    let a = self.column(ty, scopes);
                    let b = if self.g.chance(50) {
                        self.constant()
                    } else {
                        self.column(ty, scopes)
                    };
                    let op = *self.g.pick(&["+", "-", "*", "/"]);
                    Expr::Bin(Box::new(a), op, Box::new(b))
                }
                Ty::Text => {
                    let a = self.column(ty, scopes);
                    let b = self.column(ty, scopes);
                    Expr::Bin(Box::new(a), "||", Box::new(b))
                }
                Ty::Real => {
                    let a = self.column(ty, scopes);
                    let b = self.literal(ty);
                    let op = *self.g.pick(&["+", "-", "*"]);
                    Expr::Bin(Box::new(a), op, Box::new(b))
                }
            },
            88..=89 => {
                let op = *self.g.pick(&["+", "-", "+"]);
                let e = self.column(ty, scopes);
                if self.g.chance(50) {
                    Expr::Unary(op, Box::new(e))
                } else {
                    Expr::Paren(Box::new(e))
                }
            }
            _ if self.may_nest(depth) => Expr::Sub(self.subquery(Kind::Scalar(ty), scopes, depth)),
            _ => self.column(ty, scopes),
        }
    }

    fn aggregate(&mut self, ty: Ty, scopes: &[Scope], depth: usize) -> Expr {
        let f = match ty {
            Ty::Int => *self
                .g
                .pick(&["count", "count", "sum", "sum", "sum", "min", "max"]),
            Ty::Real => *self.g.pick(&["sum", "avg", "min", "max", "total"]),
            Ty::Text => *self.g.pick(&["min", "max"]),
        };
        if f == "count" && self.g.chance(60) {
            return self.filtered(Expr::Call("count", None, false), scopes, depth);
        }
        let arg_type = if f == "avg" && self.g.chance(70) {
            Ty::Int
        } else {
            ty
        };
        let large = (f == "sum" && arg_type == Ty::Int && self.g.chance(70))
            .then(|| self.large(scopes))
            .flatten();
        let arg = if let Some(column) = large {
            column
        } else if self.g.chance(88) {
            self.column(arg_type, scopes)
        } else {
            self.expr(arg_type, scopes, depth)
        };
        // the column of an aggregate after the name of its source more often than elsewhere
        let arg = match arg {
            Expr::Col(None, c) if self.g.chance(40) => {
                let here = &scopes[scopes.len() - 1];
                let source = here
                    .sources
                    .iter()
                    .find(|(s, cols)| !s.is_empty() && cols.iter().any(|x| x.0 == c.text))
                    .map(|(s, _)| s.clone());
                let t = source.map(|s| written(self.g, &s, 5));
                Expr::Col(t, c)
            }
            other => other,
        };
        let call = Expr::Call(f, Some(Box::new(arg)), self.g.chance(4));
        self.filtered(call, scopes, depth)
    }

    /// `FILTER (WHERE ...)` behind some of the aggregates.
    fn filtered(&mut self, call: Expr, scopes: &[Scope], depth: usize) -> Expr {
        if !self.g.chance(12) {
            return call;
        }
        let condition = self.condition(scopes, depth, false);
        Expr::Filtered(Box::new(call), Box::new(condition))
    }

    /// A column of a source of this `SELECT` that holds integers near the limit, if there is one.
    fn large(&mut self, scopes: &[Scope]) -> Option<Expr> {
        let here = &scopes[scopes.len() - 1];
        let columns: Vec<String> = here
            .sources
            .iter()
            .flat_map(|s| s.1.iter().map(|c| c.0.clone()))
            .filter(|c| {
                self.schema.tables.iter().any(|t| {
                    t.cols.iter().position(|x| x.0 == *c).is_some_and(|i| {
                        t.rows
                            .iter()
                            .any(|r| matches!(r[i], Value::Integer(v) if v > 1 << 60))
                    })
                })
            })
            .collect();
        (!columns.is_empty()).then(|| {
            let c = self.g.pick(&columns).clone();
            Expr::Col(None, written(self.g, &c, 10))
        })
    }

    fn operand_type(&mut self) -> Ty {
        match self.g.next(20) {
            0..=13 => Ty::Int,
            14..=18 => Ty::Text,
            _ => Ty::Real,
        }
    }

    fn condition(&mut self, scopes: &[Scope], depth: usize, nested: bool) -> Expr {
        let ty = self.operand_type();
        let not = self.g.chance(30);
        match self.g.next(100) {
            0..=55 => {
                let a = self.column(ty, scopes);
                let other = if self.g.chance(3) {
                    self.operand_type()
                } else {
                    ty
                };
                let b = self.expr(other, scopes, depth);
                let op = *self.g.pick(&COMPARE);
                if self.g.chance(80) {
                    Expr::Bin(Box::new(a), op, Box::new(b))
                } else {
                    Expr::Bin(Box::new(b), op, Box::new(a))
                }
            }
            56..=61 => Expr::IsNull(Box::new(self.column(ty, scopes)), not),
            62..=66 => {
                let a = self.column(ty, scopes);
                let list = (0..1 + self.g.next(3))
                    .map(|_| self.expr(ty, scopes, depth))
                    .collect();
                Expr::InList(Box::new(a), list, not)
            }
            67..=73 if self.may_nest(depth) => {
                let a = self.column(ty, scopes);
                Expr::InSelect(Box::new(a), self.subquery(Kind::In(ty), scopes, depth), not)
            }
            74..=77 => {
                let a = self.column(ty, scopes);
                let b = self.expr(ty, scopes, depth);
                let c = self.expr(ty, scopes, depth);
                Expr::Between(Box::new(a), Box::new(b), Box::new(c))
            }
            78..=89 if self.may_nest(depth) => {
                Expr::Exists(self.subquery(Kind::Exists, scopes, depth), not)
            }
            90..=95 if !nested => {
                let a = self.condition(scopes, depth, true);
                let b = self.condition(scopes, depth, true);
                let op = if self.g.chance(65) { "AND" } else { "OR" };
                let e = Expr::Bin(Box::new(a), op, Box::new(b));
                if self.g.chance(50) {
                    Expr::Paren(Box::new(e))
                } else {
                    e
                }
            }
            96..=97 if !nested => Expr::Unary(
                "NOT ",
                Box::new(Expr::Paren(Box::new(self.condition(scopes, depth, true)))),
            ),
            98 => self.column(Ty::Int, scopes),
            _ => {
                let a = self.column(ty, scopes);
                let b = self.column(ty, scopes);
                Expr::Bin(Box::new(a), "=", Box::new(b))
            }
        }
    }

    fn having(&mut self, keys: &[(Expr, Ty)], scopes: &[Scope], depth: usize) -> Expr {
        let op = *self.g.pick(&COMPARE);
        let aliases = &scopes[scopes.len() - 1].aliases;
        match self.g.next(10) {
            0..=2 => {
                let ty = self.operand_type();
                let a = if self.g.chance(50) {
                    let f = *self.g.pick(&["min", "max"]);
                    Expr::Call(f, Some(Box::new(self.column(ty, scopes))), false)
                } else {
                    self.aggregate(ty, scopes, depth)
                };
                let b = if ty == Ty::Int && self.g.chance(40) {
                    Expr::Lit("1000000".into())
                } else {
                    self.literal(ty)
                };
                Expr::Bin(Box::new(a), op, Box::new(b))
            }
            3 | 4 if !keys.is_empty() => {
                let (k, ty) = self.g.pick(keys).clone();
                let b = if ty == Ty::Int && self.may_nest(depth) && self.g.chance(50) {
                    Expr::Sub(self.subquery(Kind::Scalar(ty), scopes, depth))
                } else {
                    self.literal(ty)
                };
                Expr::Bin(Box::new(k), op, Box::new(b))
            }
            5..=7 if !aliases.is_empty() => {
                let (a, ty) = self.g.pick(aliases).clone();
                let a = Expr::Col(None, written(self.g, &a, 25));
                let b = self.literal(ty);
                Expr::Bin(Box::new(a), op, Box::new(b))
            }
            _ => self.condition(scopes, depth, false),
        }
    }
}

/// One statement over `schema`.
pub fn statement(g: &mut Rng, schema: &Schema) -> Query {
    let subqueries = match g.next(20) {
        0..=4 => 0,
        5..=12 => 1,
        13..=17 => 2,
        _ => 3,
    };
    Gen {
        g,
        schema,
        subqueries,
        ctes: Vec::new(),
        want: None,
    }
    .query(Kind::Top, &[], 0)
    .0
}

// ---------------------------------------------------------------------------------------------
// the two engines
// ---------------------------------------------------------------------------------------------

pub enum Outcome {
    /// The same answer, and the copy ran it.
    Routed,
    /// The same answer from SQLite; `true` when the copy was tried and raised.
    Kept(bool),
    /// Both refuse it.
    Refused,
    Differs(String),
    /// SQLite did not finish in the time given: nothing to compare with.
    TimedOut,
}

fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Real(p), Value::Real(q)) => p.to_bits() == q.to_bits(),
        (p, q) => std::mem::discriminant(p) == std::mem::discriminant(q) && p == q,
    }
}

pub fn check(db: &Database, q: &Query) -> Outcome {
    let (sql, params) = q.text();
    // a generated statement can ask SQLite for hours of work (a join of CTEs that are joins): the soak skips it
    let mut limits = humemdb::Limits::default();
    limits.time = Some(std::time::Duration::from_secs(20));
    let want = limits.run(|| db.query_on(&sql, &params, Engine::Sqlite));
    if matches!(want, Err(humemdb::Error::Timeout(_))) {
        return Outcome::TimedOut;
    }
    let got = db.query_on(&sql, &params, Engine::DuckDb);
    match (want, got) {
        (Err(_), Err(_)) => Outcome::Refused,
        (Err(e), Ok(g)) => Outcome::Differs(format!(
            "SQLite raises `{e}` and the router answers on {:?} with {:?}",
            g.engine,
            g.rows.to_values()
        )),
        (Ok(w), Err(e)) => Outcome::Differs(format!(
            "SQLite answers {:?} and the router raises `{e}`",
            w.rows.to_values()
        )),
        (Ok(w), Ok(g)) => {
            let (mut a, mut b) = (w.rows.to_values(), g.rows.to_values());
            // SQLite does not keep the sign of a zero, so it may not decide the order of the rows either
            for v in a.iter_mut().chain(b.iter_mut()).flatten() {
                if matches!(v, Value::Real(x) if *x == 0.0) {
                    *v = Value::Real(0.0);
                }
            }
            if !q.ordered() {
                a.sort_by_cached_key(|r| format!("{r:?}"));
                b.sort_by_cached_key(|r| format!("{r:?}"));
            }
            let alike = w.rows.columns == g.rows.columns
                && a.len() == b.len()
                && a.iter()
                    .zip(&b)
                    .all(|(x, y)| x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same(x, y)));
            if !alike {
                return Outcome::Differs(format!(
                    "on {:?}: SQLite {:?} {a:?}, the copy {:?} {b:?}",
                    g.engine, w.rows.columns, g.rows.columns
                ));
            }
            if g.engine == Engine::DuckDb {
                Outcome::Routed
            } else {
                Outcome::Kept(g.reason.starts_with("the copy could not answer"))
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// shrinking
// ---------------------------------------------------------------------------------------------

/// Every statement one step simpler than `q`.
fn simpler(q: &Query) -> Vec<Query> {
    let mut out = Vec::new();
    let mut with = |f: &dyn Fn(&mut Query)| {
        let mut c = q.clone();
        f(&mut c);
        out.push(c);
    };
    if q.filter.is_some() {
        with(&|c| c.filter = None);
    }
    if q.having.is_some() {
        with(&|c| c.having = None);
    }
    if !q.group.is_empty() && !q.scalar {
        with(&|c| c.group.clear());
    }
    for n in 0..q.order.len() {
        with(&|c| {
            c.order.remove(n);
        });
    }
    if q.limit.is_some() && (!q.scalar || (q.single_row && q.group.is_empty())) {
        with(&|c| {
            c.limit = None;
            c.offset = None;
        });
    }
    if q.offset.is_some() {
        with(&|c| c.offset = None);
    }
    if q.distinct {
        with(&|c| c.distinct = false);
    }
    for n in 0..q.with.len() {
        with(&|c| {
            c.with.remove(n);
        });
        for s in simpler(&q.with[n].3) {
            with(&|c| *c.with[n].3 = s.clone());
        }
        if !q.with[n].2.is_empty() {
            with(&|c| c.with[n].2 = "");
        }
    }
    for n in 0..q.parts.len() {
        with(&|c| {
            c.parts.remove(n);
        });
        for s in simpler(&q.parts[n].1) {
            with(&|c| *c.parts[n].1 = s.clone());
        }
    }
    for n in 0..q.from.len() {
        if q.from.len() > 1 {
            with(&|c| {
                c.from.remove(n);
            });
        }
        if q.from[n].alias.is_some() {
            with(&|c| c.from[n].alias = None);
        }
        if !q.from[n].join.is_empty() && q.from[n].join != ", " && q.from[n].join != " JOIN " {
            with(&|c| c.from[n].join = " JOIN ");
        }
        if let FromItem::Sub(sub) = &q.from[n].from {
            for s in simpler(sub) {
                with(&|c| {
                    c.from[n].width = s.width();
                    c.from[n].from = FromItem::Sub(Box::new(s.clone()));
                });
            }
        }
        if let Some(on) = &q.from[n].on {
            for e in simpler_expr(on) {
                with(&|c| c.from[n].on = Some(e.clone()));
            }
        }
    }
    for n in 0..q.items.len() {
        if q.items.len() > 1 {
            with(&|c| {
                c.items.remove(n);
            });
        }
        if let Item::Expr(e, alias) = &q.items[n] {
            if alias.is_some() {
                with(&|c| {
                    if let Item::Expr(_, a) = &mut c.items[n] {
                        *a = None;
                    }
                });
            }
            for e in simpler_expr(e) {
                with(&|c| {
                    if let Item::Expr(x, _) = &mut c.items[n] {
                        *x = e.clone();
                    }
                });
            }
        }
    }
    if let Some(f) = &q.filter {
        for e in simpler_expr(f) {
            with(&|c| c.filter = Some(e.clone()));
        }
    }
    if let Some(f) = &q.having {
        for e in simpler_expr(f) {
            with(&|c| c.having = Some(e.clone()));
        }
    }
    for n in 0..q.group.len() {
        for e in simpler_expr(&q.group[n]) {
            with(&|c| c.group[n] = e.clone());
        }
    }
    for n in 0..q.order.len() {
        for e in simpler_expr(&q.order[n].0) {
            with(&|c| c.order[n].0 = e.clone());
        }
        if !q.order[n].1.is_empty() {
            with(&|c| c.order[n].1 = "");
        }
    }
    out
}

fn simpler_expr(e: &Expr) -> Vec<Expr> {
    let b = |e: &Expr| Box::new(e.clone());
    let mut out = Vec::new();
    match e {
        Expr::Col(t, c) => {
            if t.is_some() {
                out.push(Expr::Col(None, c.clone()));
            }
            if c.quote != 0 {
                out.push(Expr::Col(
                    t.clone(),
                    Name {
                        text: c.text.clone(),
                        quote: 0,
                    },
                ));
            }
        }
        Expr::Lit(_) => {}
        Expr::Param(v) => out.push(Expr::Lit(literal(v))),
        Expr::Unary(op, x) => {
            out.push((**x).clone());
            out.extend(
                simpler_expr(x)
                    .into_iter()
                    .map(|x| Expr::Unary(op, Box::new(x))),
            );
        }
        Expr::Paren(x) => {
            out.push((**x).clone());
            out.extend(
                simpler_expr(x)
                    .into_iter()
                    .map(|x| Expr::Paren(Box::new(x))),
            );
        }
        Expr::Bin(x, op, y) => {
            out.push((**x).clone());
            out.push((**y).clone());
            out.extend(
                simpler_expr(x)
                    .into_iter()
                    .map(|x| Expr::Bin(Box::new(x), op, b(y))),
            );
            out.extend(
                simpler_expr(y)
                    .into_iter()
                    .map(|y| Expr::Bin(b(x), op, Box::new(y))),
            );
        }
        Expr::IsNull(x, not) => {
            out.push((**x).clone());
            out.extend(
                simpler_expr(x)
                    .into_iter()
                    .map(|x| Expr::IsNull(Box::new(x), *not)),
            );
        }
        Expr::InList(x, list, not) => {
            out.push((**x).clone());
            if list.len() > 1 {
                for n in 0..list.len() {
                    let mut l = list.clone();
                    l.remove(n);
                    out.push(Expr::InList(x.clone(), l, *not));
                }
            }
        }
        Expr::InSelect(x, q, not) => {
            out.push((**x).clone());
            out.extend(
                simpler(q)
                    .into_iter()
                    .filter(|q| q.items.len() == 1)
                    .map(|q| Expr::InSelect(b(x), Box::new(q), *not)),
            );
        }
        Expr::Between(x, y, z) => {
            for p in [x, y, z] {
                out.push((**p).clone());
            }
        }
        Expr::Exists(q, not) => {
            out.extend(
                simpler(q)
                    .into_iter()
                    .map(|q| Expr::Exists(Box::new(q), *not)),
            );
        }
        Expr::Sub(q) => {
            out.push(Expr::Lit("1".into()));
            out.extend(
                simpler(q)
                    .into_iter()
                    .filter(|q| q.items.len() == 1)
                    .map(|q| Expr::Sub(Box::new(q))),
            );
        }
        Expr::Filtered(call, condition) => {
            out.push((**call).clone());
            out.extend(
                simpler_expr(condition)
                    .into_iter()
                    .map(|c| Expr::Filtered(call.clone(), Box::new(c))),
            );
        }
        Expr::Call(f, arg, distinct) => {
            if let Some(a) = arg {
                out.push((**a).clone());
                if *distinct {
                    out.push(Expr::Call(f, arg.clone(), false));
                }
                out.extend(
                    simpler_expr(a)
                        .into_iter()
                        .map(|a| Expr::Call(f, Some(Box::new(a)), *distinct)),
                );
            }
        }
    }
    out
}

static DIRS: AtomicUsize = AtomicUsize::new(0);

fn scratch() -> PathBuf {
    let n = DIRS.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("humemdb-grammar-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn differs(db: &Database, q: &Query) -> bool {
    matches!(check(db, q), Outcome::Differs(_))
}

fn differs_on(schema: &Schema, q: &Query) -> bool {
    let dir = scratch();
    let bad = schema.open(&dir).is_some_and(|db| differs(&db, q));
    let _ = std::fs::remove_dir_all(dir);
    bad
}

/// The simplest statement that still differs on `db`.
fn shrink_statement(db: &Database, mut q: Query) -> Query {
    let mut left = 3000;
    'again: loop {
        for c in simpler(&q) {
            if left == 0 {
                return q;
            }
            left -= 1;
            if c.text().0.len() <= q.text().0.len() && differs(db, &c) {
                if c.text() == q.text() {
                    continue;
                }
                q = c;
                continue 'again;
            }
        }
        return q;
    }
}

/// The fewest tables, rows, and columns that still differ; `None` when a fresh database does not.
fn shrink_data(mut schema: Schema, q: &Query) -> Option<Schema> {
    if !differs_on(&schema, q) {
        return None;
    }
    let mut n = 0;
    while n < schema.tables.len() {
        let mut c = schema.clone();
        c.tables.remove(n);
        if differs_on(&c, q) {
            schema = c;
        } else {
            n += 1;
        }
    }
    for t in 0..schema.tables.len() {
        let mut r = 0;
        while r < schema.tables[t].rows.len() {
            let mut c = schema.clone();
            c.tables[t].rows.remove(r);
            if differs_on(&c, q) {
                schema = c;
            } else {
                r += 1;
            }
        }
        let mut col = 0;
        while col < schema.tables[t].cols.len() {
            let mut c = schema.clone();
            let table = &mut c.tables[t];
            let (name, _) = table.cols.remove(col);
            for row in &mut table.rows {
                row.remove(col);
            }
            if col == 0 {
                table.key = false;
            }
            // a view that names it loses it too: SQLite would read a missing `"name"` as a text
            let base = table.name.clone();
            for view in c.tables.iter_mut() {
                if view.view_of.as_ref() == Some(&base) {
                    view.cols.retain(|(n, _)| *n != name);
                    view.key &= col != 0;
                }
            }
            if c.tables.iter().all(|t| !t.cols.is_empty()) && differs_on(&c, q) {
                schema = c;
            } else {
                col += 1;
            }
        }
    }
    Some(schema)
}

/// The statement with its ordinary names and its values masked: what counts as one distinct difference.
fn shape(sql: &str) -> String {
    let mut out = String::new();
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            for d in chars.by_ref() {
                if d == '\'' {
                    break;
                }
            }
            out.push_str("'S'");
        } else if c.is_ascii_alphanumeric() || c == '_' {
            let mut word = c.to_string();
            while let Some(d) = chars.peek().copied() {
                if !(d.is_ascii_alphanumeric() || d == '_') {
                    break;
                }
                word.push(d);
                chars.next();
            }
            if word.chars().all(|c| c.is_ascii_digit()) {
                out.push('#');
            } else if COLUMNS.contains(&word.as_str())
                || TABLES.contains(&word.as_str())
                || ALIASES.contains(&word.as_str())
                || word == "zz"
            {
                out.push('N');
            } else {
                out.push_str(&word);
            }
        } else {
            out.push(c);
        }
    }
    out
}

// ---------------------------------------------------------------------------------------------
// a batch
// ---------------------------------------------------------------------------------------------

/// The statements run over one random schema before the next one.
const PER_SCHEMA: u64 = 100;

#[derive(Default)]
pub struct Stats {
    pub cases: usize,
    pub routed: usize,
    pub kept: usize,
    pub copy_errors: usize,
    pub refused: usize,
    /// Statements skipped because SQLite did not finish them in time.
    pub timed_out: usize,
    pub mismatches: usize,
    /// Routed statements that hold a `FILTER`.
    pub filtered: usize,
    /// Routed statements that begin with `WITH`, and that hold a compound SELECT.
    pub with: usize,
    pub compound: usize,
    pub distinct: BTreeSet<String>,
}

/// One difference, shrunk.
pub struct Finding {
    pub shape: String,
    /// The statement, both answers, and the schema with its rows.
    pub report: String,
    pub statement: u64,
    /// The shape was found before: there is no report.
    pub repeat: bool,
}

/// `statements` statements from `seed`, `found` for every difference. With `keep_going`
/// false the batch stops at its first difference.
pub fn batch(
    seed: u64,
    statements: u64,
    keep_going: bool,
    st: &mut Stats,
    found: &mut dyn FnMut(&Finding),
) {
    let mut g = Rng::new(seed);
    let mut at = 0;
    while at < statements {
        let schema = Schema::random(&mut g);
        let dir = scratch();
        let db = schema.open(&dir).expect("the generated schema is valid");
        for n in 0..PER_SCHEMA.min(statements - at) {
            if n % 40 == 39 {
                schema.write(&db, &mut g);
            }
            let q = statement(&mut g, &schema);
            st.cases += 1;
            match check(&db, &q) {
                Outcome::Routed => {
                    st.routed += 1;
                    let text = q.text().0;
                    st.filtered += usize::from(text.contains("FILTER ("));
                    st.with += usize::from(text.contains("WITH "));
                    st.compound += usize::from(
                        [" UNION ", " INTERSECT ", " EXCEPT "]
                            .iter()
                            .any(|op| text.contains(op)),
                    );
                }
                Outcome::Kept(error) => {
                    st.kept += 1;
                    st.copy_errors += usize::from(error);
                }
                Outcome::Refused => st.refused += 1,
                Outcome::TimedOut => {
                    st.timed_out += 1;
                    println!(
                        "SKIPPED seed={seed} statement={} too slow for SQLite",
                        at + n
                    );
                }
                Outcome::Differs(why) => {
                    st.mismatches += 1;
                    report(&db, &schema, q, why, seed, at + n, st, found);
                    if !keep_going {
                        drop(db);
                        let _ = std::fs::remove_dir_all(dir);
                        return;
                    }
                }
            }
        }
        at += PER_SCHEMA;
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[allow(clippy::too_many_arguments)]
fn report(
    db: &Database,
    schema: &Schema,
    q: Query,
    why: String,
    seed: u64,
    at: u64,
    st: &mut Stats,
    found: &mut dyn FnMut(&Finding),
) {
    let small = shrink_statement(db, q.clone());
    let shape = shape(&small.text().0);
    if !st.distinct.insert(shape.clone()) {
        found(&Finding {
            shape,
            report: String::new(),
            statement: at,
            repeat: true,
        });
        return;
    }
    // the rows as they are now, the writes of the run among them
    let mut now = schema.clone();
    for t in now.tables.iter_mut().filter(|t| t.view_of.is_none()) {
        let cols: Vec<String> = t.cols.iter().map(|(c, _)| format!("\"{c}\"")).collect();
        let sql = format!("SELECT {} FROM \"{}\"", cols.join(", "), t.name);
        if let Ok(r) = db.query_on(&sql, &[], Engine::Sqlite) {
            t.rows = r.rows.to_values();
        }
    }
    let data = shrink_data(now.clone(), &small);
    let (schema, note) = match data {
        Some(s) => (s, "shrunk, reproduced on a fresh database"),
        None => (
            now,
            "not reproduced on a fresh database: needs the run's history",
        ),
    };
    let (sql, params) = small.text();
    let why = {
        let dir = scratch();
        let fresh = schema.open(&dir).map(|db| check(&db, &small));
        let _ = std::fs::remove_dir_all(dir);
        match fresh {
            Some(Outcome::Differs(w)) => w,
            _ => why,
        }
    };
    found(&Finding {
        shape,
        report: format!(
            "seed {seed} statement {at} ({note})\n{sql};\nparameters {params:?}\n{why}\n{}as generated: {}\n",
            schema.sql(),
            q.text().0
        ),
        statement: at,
        repeat: false,
    });
}
