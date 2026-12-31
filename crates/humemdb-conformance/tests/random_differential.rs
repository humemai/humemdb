//! Random graphs and random queries, checked against a second implementation (#107).
//!
//! A seed makes a small random graph (parallel relationships, self loops, nulls, text with
//! non-ASCII characters, `%` and `_`) and a list of random statements of the supported grammar.
//! Every statement is built twice from one description: as Cypher text, which the compiler turns
//! into SQL that runs on SQLite, and as an answer computed by a naive evaluator over the graph held
//! in memory (nested loops, three-valued logic, no SQL). The two answers must be the same rows, in
//! the same order where the statement orders them. The evaluator is the oracle: it is written from
//! the openCypher rules (null propagation, relationship uniqueness inside one `MATCH`, an undirected
//! self loop matching once, nulls last in an ascending `ORDER BY`), not from the SQL.
//!
//! A statement that the compiler refuses with a named fix is counted, not judged; a family that is
//! refused every time fails the test, so that a refusal cannot hide a family. An error or a panic
//! is a failure. Every failure prints the seed and the statement.
//!
//! A second test does the same for `CALL { }` subqueries that run once for each row before them
//! (`random_differential/call.rs`), on a smaller graph from the same seeds. There a refusal is
//! counted by its code, and one statement in ten refused is a failure.
//!
//! | variable | meaning |
//! |---|---|
//! | `HUMEMDB_DIFF_SEEDS` | comma separated seeds (default: the fixed set of 12) |
//! | `HUMEMDB_DIFF_FRESH` | a number of fresh seeds, made from the clock and printed first (the nightly job) |
//! | `HUMEMDB_DIFF_QUERIES` | statements per seed (default 150, and 50 with a `CALL`) |

#[path = "random_differential/call.rs"]
mod call;

use std::collections::BTreeMap;

use humemdb_conformance::cypher::{Adapted, Compiler, adapt};
use humemdb_conformance::{Response, canonical};
use rusqlite::Connection;
use serde_json::{Value, json};

/// The seeds that run on every pull request.
const FIXED_SEEDS: [u64; 12] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 20261207, 0xC0FFEE];

/// splitmix64: a seeded source of numbers, so that a failure repeats from its seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
    fn int(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next() % (hi - lo + 1) as u64) as i64
    }
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len())]
    }
}

/// Text that tells engines apart: case, accents, wildcards of `LIKE`, quotes, CJK, the empty text.
const NAMES: &[&str] = &[
    "Ada",
    "ada",
    "ADA",
    "Émile",
    "émile",
    "Éa",
    "日本",
    "日本語",
    "李",
    "O'Brien",
    "a%b",
    "a_b",
    "ab",
    "",
    "Straße",
    "straße",
    "ñandú",
    "a b",
    "Zoë",
    "zoë",
];

#[derive(Clone)]
struct Person {
    id: i64,
    name: Option<String>,
    age: Option<i64>,
    active: Option<bool>,
    city: Option<i64>,
}

struct City {
    id: i64,
    name: String,
}

struct Knows {
    id: i64,
    a: i64,
    b: i64,
    since: Option<i64>,
}

struct Graph {
    people: Vec<Person>,
    cities: Vec<City>,
    knows: Vec<Knows>,
    /// `knows.a` and `knows.b` are declared TEXT while the key they reference is INTEGER (SQLite
    /// allows it): a search must not run over them, and a listing must read what a join reads.
    text_refs: bool,
}

fn sql_text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn sql_opt<T: ToString>(v: &Option<T>, text: bool) -> String {
    match v {
        None => "NULL".into(),
        Some(v) if text => sql_text(&v.to_string()),
        Some(v) => v.to_string(),
    }
}

impl Graph {
    fn random(rng: &mut Rng) -> Graph {
        let cities: Vec<City> = (1..=rng.int(1, 4))
            .map(|id| City {
                id,
                name: format!("{}{id}", rng.pick(NAMES)),
            })
            .collect();
        let people: Vec<Person> = (1..=rng.int(3, 12))
            .map(|id| Person {
                id,
                name: rng.chance(85).then(|| rng.pick(NAMES).to_string()),
                age: rng.chance(80).then(|| rng.int(-5, 5)),
                active: rng.chance(70).then(|| rng.chance(50)),
                city: rng.chance(75).then(|| 1 + rng.below(cities.len()) as i64),
            })
            .collect();
        let n = people.len() as i64;
        let mut knows: Vec<Knows> = Vec::new();
        for id in 1..=rng.int(0, 28) {
            let a = rng.int(1, n);
            // a self loop one time in six; a copy of an earlier pair (a parallel relationship) one in five
            let b = if rng.chance(17) { a } else { rng.int(1, n) };
            let (a, b) = match knows.last() {
                Some(k) if rng.chance(20) => (k.a, k.b),
                _ => (a, b),
            };
            knows.push(Knows {
                id,
                a,
                b,
                since: rng.chance(75).then(|| rng.int(0, 4)),
            });
        }
        Graph {
            people,
            cities,
            knows,
            text_refs: false,
        }
    }

    fn person(&self, id: i64) -> &Person {
        self.people.iter().find(|p| p.id == id).expect("a person")
    }

    fn sql(&self) -> String {
        let t = if self.text_refs { "TEXT" } else { "INTEGER" };
        let mut s = format!(
            "CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, active INTEGER, city_id INTEGER REFERENCES city(id));
             CREATE TABLE knows(id INTEGER PRIMARY KEY, a {t} NOT NULL REFERENCES person(id), b {t} NOT NULL REFERENCES person(id), since INTEGER);
             CREATE INDEX knows_a ON knows(a);
             CREATE INDEX knows_b ON knows(b);\n",
        );
        for c in &self.cities {
            s += &format!(
                "INSERT INTO city VALUES({}, {});\n",
                c.id,
                sql_text(&c.name)
            );
        }
        for p in &self.people {
            s += &format!(
                "INSERT INTO person VALUES({}, {}, {}, {}, {});\n",
                p.id,
                sql_opt(&p.name, true),
                sql_opt(&p.age, false),
                p.active.map_or("NULL".into(), |b| u8::from(b).to_string()),
                sql_opt(&p.city, false),
            );
        }
        for k in &self.knows {
            s += &format!(
                "INSERT INTO knows VALUES({}, {}, {}, {});\n",
                k.id,
                k.a,
                k.b,
                sql_opt(&k.since, false)
            );
        }
        s
    }
}

fn mapping() -> Value {
    let prop = |name: &str, ty: &str| json!({"name": name, "column": name, "type": ty});
    json!({
        "nodes": [
            {"table": "city", "labels": ["City"], "key": ["id"],
             "properties": [prop("id", "integer"), prop("name", "string")]},
            {"table": "person", "labels": ["Person"], "key": ["id"],
             "properties": [prop("id", "integer"), prop("name", "string"), prop("age", "integer"),
                            prop("active", "boolean")]},
        ],
        "relationships": [
            {"type": "KNOWS", "kind": "junction", "table": "knows", "key": ["id"],
             "from": {"table": "person", "columns": ["a"]},
             "to": {"table": "person", "columns": ["b"]},
             "properties": [prop("id", "integer"), prop("since", "integer")]},
            {"type": "LIVES_IN", "kind": "foreign_key", "table": "person", "key": ["id"],
             "from": {"table": "person", "columns": ["id"]},
             "to": {"table": "city", "columns": ["city_id"]}, "properties": []},
        ],
    })
}

/// The literals of one statement: written in the text, or sent as a parameter.
struct Ctx {
    params: serde_json::Map<String, Value>,
}

impl Ctx {
    fn lit(&mut self, rng: &mut Rng, v: Value) -> String {
        if rng.chance(30) {
            let name = format!("p{}", self.params.len());
            self.params.insert(name.clone(), v);
            return format!("${name}");
        }
        match v {
            Value::String(s) => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'")),
            other => other.to_string(),
        }
    }
}

/// The id of a person that is null.
const NO_ID: i64 = i64::MIN;

/// A condition on one person, in three-valued logic: `None` is null.
#[derive(Clone, Debug)]
enum Pred {
    Int(&'static str, &'static str, i64),
    Text(&'static str, String),
    TextFn(&'static str, String),
    Null(&'static str, bool),
    Flag(bool),
    In(Vec<Option<i64>>),
    Not(Box<Pred>),
    And(Box<Pred>, Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
    Xor(Box<Pred>, Box<Pred>),
}

const CMP: [&str; 6] = ["=", "<>", "<", "<=", ">", ">="];

fn cmp<T: PartialOrd>(op: &str, a: T, b: T) -> bool {
    match op {
        "=" => a == b,
        "<>" => a != b,
        "<" => a < b,
        "<=" => a <= b,
        ">" => a > b,
        _ => a >= b,
    }
}

impl Pred {
    fn random(rng: &mut Rng, depth: usize) -> Pred {
        let leaf = depth == 0 || rng.chance(55);
        if leaf {
            return match rng.below(7) {
                0 => Pred::Int(rng.pick(&["age", "id"]), rng.pick(&CMP), rng.int(-6, 6)),
                1 => Pred::Text(
                    rng.pick(&["=", "<>", "<", ">="]),
                    rng.pick(NAMES).to_string(),
                ),
                2 => Pred::TextFn(rng.pick(&["STARTS WITH", "ENDS WITH", "CONTAINS"]), {
                    // a whole name, a piece of one, a wildcard of LIKE, or the empty text
                    let n = rng.pick(NAMES);
                    let cut = rng.below(n.chars().count() + 1);
                    match rng.below(4) {
                        0 => n.to_string(),
                        1 => n.chars().take(cut).collect(),
                        2 => n.chars().skip(cut).collect(),
                        _ => rng.pick(&["%", "_", "", "É", "é", "a"]).to_string(),
                    }
                }),
                3 => Pred::Null(rng.pick(&["age", "name", "active"]), rng.chance(50)),
                4 => Pred::Flag(rng.chance(50)),
                5 => Pred::In(
                    (0..rng.int(0, 4))
                        .map(|_| rng.chance(85).then(|| rng.int(-5, 5)))
                        .collect(),
                ),
                _ => Pred::Int("age", rng.pick(&CMP), rng.int(-6, 6)),
            };
        }
        let sub = |rng: &mut Rng| Box::new(Pred::random(rng, depth - 1));
        match rng.below(4) {
            0 => Pred::Not(sub(rng)),
            1 => Pred::And(sub(rng), sub(rng)),
            2 => Pred::Or(sub(rng), sub(rng)),
            _ => Pred::Xor(sub(rng), sub(rng)),
        }
    }

    fn text(&self, v: &str, ctx: &mut Ctx, rng: &mut Rng) -> String {
        match self {
            Pred::Int(prop, op, n) => format!("{v}.{prop} {op} {}", ctx.lit(rng, json!(n))),
            Pred::Text(op, s) => format!("{v}.name {op} {}", ctx.lit(rng, json!(s))),
            Pred::TextFn(f, s) => format!("{v}.name {f} {}", ctx.lit(rng, json!(s))),
            Pred::Null(prop, true) => format!("{v}.{prop} IS NULL"),
            Pred::Null(prop, false) => format!("{v}.{prop} IS NOT NULL"),
            Pred::Flag(b) => format!("{v}.active = {b}"),
            Pred::In(xs) => {
                let items: Vec<String> = xs
                    .iter()
                    .map(|x| x.map_or("null".to_owned(), |n| n.to_string()))
                    .collect();
                format!("{v}.age IN [{}]", items.join(", "))
            }
            Pred::Not(p) => format!("NOT ({})", p.text(v, ctx, rng)),
            Pred::And(a, b) => format!("({}) AND ({})", a.text(v, ctx, rng), b.text(v, ctx, rng)),
            Pred::Or(a, b) => format!("({}) OR ({})", a.text(v, ctx, rng), b.text(v, ctx, rng)),
            Pred::Xor(a, b) => format!("({}) XOR ({})", a.text(v, ctx, rng), b.text(v, ctx, rng)),
        }
    }

    fn eval(&self, p: &Person) -> Option<bool> {
        match self {
            Pred::Int(prop, op, n) => {
                let x = if *prop == "id" {
                    (p.id != NO_ID).then_some(p.id)
                } else {
                    p.age
                };
                x.map(|x| cmp(op, x, *n))
            }
            Pred::Text(op, s) => p.name.as_ref().map(|x| cmp(op, x.as_str(), s.as_str())),
            Pred::TextFn(f, s) => p.name.as_ref().map(|x| match *f {
                "STARTS WITH" => x.starts_with(s.as_str()),
                "ENDS WITH" => x.ends_with(s.as_str()),
                _ => x.contains(s.as_str()),
            }),
            Pred::Null(prop, is_null) => {
                let null = match *prop {
                    "age" => p.age.is_none(),
                    "name" => p.name.is_none(),
                    _ => p.active.is_none(),
                };
                Some(null == *is_null)
            }
            Pred::Flag(b) => p.active.map(|a| a == *b),
            Pred::In(xs) => {
                // no element can match, so even null IN [] is false
                if xs.is_empty() {
                    return Some(false);
                }
                let x = p.age?;
                if xs.contains(&Some(x)) {
                    Some(true)
                } else if xs.contains(&None) {
                    None
                } else {
                    Some(false)
                }
            }
            Pred::Not(a) => a.eval(p).map(|x| !x),
            Pred::And(a, b) => match (a.eval(p), b.eval(p)) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
            Pred::Or(a, b) => match (a.eval(p), b.eval(p)) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
            Pred::Xor(a, b) => match (a.eval(p), b.eval(p)) {
                (Some(x), Some(y)) => Some(x != y),
                _ => None,
            },
        }
    }

    /// `WHERE` keeps a row only when the condition is true.
    fn holds(&self, p: &Person) -> bool {
        self.eval(p) == Some(true)
    }
}

fn opt(v: Option<i64>) -> Value {
    v.map_or(Value::Null, |x| json!(x))
}

fn name_of(p: &Person) -> Value {
    p.name.as_ref().map_or(Value::Null, |s| json!(s))
}

fn flag_of(p: &Person) -> Value {
    p.active.map_or(Value::Null, |b| json!(b))
}

/// One statement with the answer the evaluator computed for it.
struct Query {
    family: &'static str,
    text: String,
    params: Value,
    columns: Vec<&'static str>,
    rows: Vec<Vec<Value>>,
    ordered: bool,
}

/// Nulls sort last in an ascending `ORDER BY` and first in a descending one.
fn order_key(v: Option<i64>, desc: bool) -> (u8, i64) {
    match (v, desc) {
        (None, false) => (1, 0),
        (None, true) => (0, 0),
        (Some(x), false) => (0, x),
        (Some(x), true) => (1, -x),
    }
}

/// The aggregates of a list of integers that may be null, as Cypher gives them:
/// `count(*)`, `count(x)`, `sum(x)`, `min(x)`, `max(x)`, `count(DISTINCT x)`.
fn aggregates(xs: &[Option<i64>]) -> Vec<Value> {
    let vals: Vec<i64> = xs.iter().flatten().copied().collect();
    let mut distinct = vals.clone();
    distinct.sort_unstable();
    distinct.dedup();
    vec![
        json!(xs.len()),
        json!(vals.len()),
        json!(vals.iter().sum::<i64>()),
        vals.iter().min().map_or(Value::Null, |x| json!(x)),
        vals.iter().max().map_or(Value::Null, |x| json!(x)),
        json!(distinct.len()),
    ]
}

const AGG_TEXT: &str =
    "count(*) AS n, count(X) AS c, sum(X) AS s, min(X) AS lo, max(X) AS hi, count(DISTINCT X) AS d";
const AGG_COLUMNS: [&str; 6] = ["n", "c", "s", "lo", "hi", "d"];

/// Every trail (no relationship twice) of at most `hi` relationships from `from`, as the node it
/// ends on and its length: `dir` 0 follows relationships, 1 goes against them, 2 either way (a
/// self loop is one step).
fn trails(g: &Graph, from: i64, dir: usize, hi: i64) -> Vec<(i64, i64)> {
    fn walk(
        g: &Graph,
        at: i64,
        dir: usize,
        hi: i64,
        used: &mut Vec<i64>,
        out: &mut Vec<(i64, i64)>,
    ) {
        out.push((at, used.len() as i64));
        if used.len() as i64 == hi {
            return;
        }
        for k in &g.knows {
            if used.contains(&k.id) {
                continue;
            }
            let mut next = Vec::new();
            if (dir == 0 || dir == 2) && k.a == at {
                next.push(k.b);
            }
            if (dir == 1 || dir == 2) && k.b == at && !(dir == 2 && k.a == k.b) {
                next.push(k.a);
            }
            for n in next {
                used.push(k.id);
                walk(g, n, dir, hi, used, out);
                used.pop();
            }
        }
    }
    let mut out = Vec::new();
    walk(g, from, dir, hi, &mut Vec::new(), &mut out);
    out
}

/// The fewest relationships on a path from `from` to `to` that follows relationships, at most `hi`,
/// by breadth first search.
fn shortest_length(g: &Graph, from: i64, to: i64, hi: i64) -> Option<i64> {
    let mut seen = vec![from];
    let mut front = vec![from];
    for depth in 1..=hi {
        let mut next = Vec::new();
        for at in &front {
            for k in g.knows.iter().filter(|k| k.a == *at) {
                if k.b == to {
                    return Some(depth);
                }
                if !seen.contains(&k.b) {
                    seen.push(k.b);
                    next.push(k.b);
                }
            }
        }
        front = next;
    }
    None
}

fn query(g: &Graph, rng: &mut Rng) -> Query {
    let mut ctx = Ctx {
        params: serde_json::Map::new(),
    };
    let pa = Pred::random(rng, 2);
    let pb = Pred::random(rng, 1);
    let family = rng.below(17);
    let mut q = match family {
        0 => {
            let w = pa.text("p", &mut ctx, rng);
            let rows = g
                .people
                .iter()
                .filter(|p| pa.holds(p))
                .map(|p| vec![json!(p.id), name_of(p), opt(p.age), flag_of(p)])
                .collect();
            Query {
                family: "filter",
                text: format!(
                    "MATCH (p:Person) WHERE {w} RETURN p.id AS id, p.name AS name, p.age AS age, p.active AS active"
                ),
                params: Value::Null,
                columns: vec!["id", "name", "age", "active"],
                rows,
                ordered: false,
            }
        }
        1 => {
            let w = pa.text("p", &mut ctx, rng);
            let mut seen = std::collections::BTreeSet::new();
            let rows = g
                .people
                .iter()
                .filter(|p| pa.holds(p))
                .map(|p| vec![name_of(p), opt(p.age)])
                .filter(|r| seen.insert(canonical(&Value::Array(r.clone()))))
                .collect();
            Query {
                family: "distinct",
                text: format!(
                    "MATCH (p:Person) WHERE {w} RETURN DISTINCT p.name AS name, p.age AS age"
                ),
                params: Value::Null,
                columns: vec!["name", "age"],
                rows,
                ordered: false,
            }
        }
        2 => {
            let w = pa.text("p", &mut ctx, rng);
            let desc = rng.chance(50);
            let (skip, limit) = (rng.below(4), rng.below(8));
            let mut kept: Vec<&Person> = g.people.iter().filter(|p| pa.holds(p)).collect();
            kept.sort_by_key(|p| (order_key(p.age, desc), p.id));
            let rows = kept
                .iter()
                .skip(skip)
                .take(limit)
                .map(|p| vec![json!(p.id), opt(p.age)])
                .collect();
            Query {
                family: "order-skip-limit",
                text: format!(
                    "MATCH (p:Person) WHERE {w} RETURN p.id AS id, p.age AS age ORDER BY p.age {}, p.id SKIP {skip} LIMIT {limit}",
                    if desc { "DESC" } else { "ASC" }
                ),
                params: Value::Null,
                columns: vec!["id", "age"],
                rows,
                ordered: true,
            }
        }
        3..=5 => {
            // one relationship, forwards, backwards, or in either direction
            let dir = family - 3;
            let (wa, wb) = (pa.text("a", &mut ctx, rng), pb.text("b", &mut ctx, rng));
            let pattern = [
                "(a:Person)-[k:KNOWS]->(b:Person)",
                "(a:Person)<-[k:KNOWS]-(b:Person)",
                "(a:Person)-[k:KNOWS]-(b:Person)",
            ][dir];
            let since = rng.int(0, 4);
            let with_since = rng.chance(40);
            let mut rows = Vec::new();
            for k in &g.knows {
                let mut ends = vec![];
                match dir {
                    0 => ends.push((k.a, k.b)),
                    1 => ends.push((k.b, k.a)),
                    _ => {
                        ends.push((k.a, k.b));
                        // a self loop is one match, not two
                        if k.a != k.b {
                            ends.push((k.b, k.a));
                        }
                    }
                }
                for (x, y) in ends {
                    let (px, py) = (g.person(x), g.person(y));
                    let since_ok = !with_since || k.since.is_some_and(|s| s >= since);
                    if pa.holds(px) && pb.holds(py) && since_ok {
                        rows.push(vec![json!(x), json!(y), opt(k.since)]);
                    }
                }
            }
            let extra = if with_since {
                format!(" AND k.since >= {since}")
            } else {
                String::new()
            };
            Query {
                family: ["hop", "hop-backwards", "hop-undirected"][dir],
                text: format!(
                    "MATCH {pattern} WHERE ({wa}) AND ({wb}){extra} RETURN a.id AS a, b.id AS b, k.since AS since"
                ),
                params: Value::Null,
                columns: vec!["a", "b", "since"],
                rows,
                ordered: false,
            }
        }
        6 => {
            // two relationships of one pattern are two different relationships
            let wa = pa.text("a", &mut ctx, rng);
            let mut rows = Vec::new();
            for k1 in &g.knows {
                for k2 in &g.knows {
                    if k1.id != k2.id && k1.b == k2.a && pa.holds(g.person(k1.a)) {
                        rows.push(vec![json!(k1.a), json!(k1.b), json!(k2.b)]);
                    }
                }
            }
            Query {
                family: "two-hops",
                text: format!(
                    "MATCH (a:Person)-[k1:KNOWS]->(b:Person)-[k2:KNOWS]->(c:Person) WHERE {wa} RETURN a.id AS a, b.id AS b, c.id AS c"
                ),
                params: Value::Null,
                columns: vec!["a", "b", "c"],
                rows,
                ordered: false,
            }
        }
        7 => {
            // grouped aggregates over a hop
            let (wa, wb) = (pa.text("a", &mut ctx, rng), pb.text("b", &mut ctx, rng));
            let mut groups: BTreeMap<i64, Vec<Option<i64>>> = BTreeMap::new();
            for k in &g.knows {
                if pa.holds(g.person(k.a)) && pb.holds(g.person(k.b)) {
                    groups.entry(k.a).or_default().push(g.person(k.b).age);
                }
            }
            let rows = groups
                .iter()
                .map(|(a, xs)| std::iter::once(json!(a)).chain(aggregates(xs)).collect())
                .collect();
            Query {
                family: "group-aggregates",
                text: format!(
                    "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE ({wa}) AND ({wb}) RETURN a.id AS id, {} ORDER BY id",
                    AGG_TEXT.replace('X', "b.age")
                ),
                params: Value::Null,
                columns: ["id"].into_iter().chain(AGG_COLUMNS).collect(),
                rows,
                ordered: true,
            }
        }
        8 => {
            // one group, even over no rows
            let w = pa.text("p", &mut ctx, rng);
            let ages: Vec<Option<i64>> = g
                .people
                .iter()
                .filter(|p| pa.holds(p))
                .map(|p| p.age)
                .collect();
            Query {
                family: "global-aggregates",
                text: format!(
                    "MATCH (p:Person) WHERE {w} RETURN {}",
                    AGG_TEXT.replace('X', "p.age")
                ),
                params: Value::Null,
                columns: AGG_COLUMNS.to_vec(),
                rows: vec![aggregates(&ages)],
                ordered: false,
            }
        }
        9 => {
            // a WHERE on an OPTIONAL MATCH keeps the row with nulls; the person is never dropped
            let counted = rng.chance(50);
            let wb = pb.text("b", &mut ctx, rng);
            let mut rows = Vec::new();
            for a in &g.people {
                let hits: Vec<i64> = g
                    .knows
                    .iter()
                    .filter(|k| k.a == a.id && pb.holds(g.person(k.b)))
                    .map(|k| k.b)
                    .collect();
                if counted {
                    rows.push(vec![json!(a.id), json!(hits.len())]);
                } else if hits.is_empty() {
                    rows.push(vec![json!(a.id), Value::Null]);
                } else {
                    rows.extend(hits.iter().map(|b| vec![json!(a.id), json!(b)]));
                }
            }
            Query {
                family: if counted {
                    "optional-count"
                } else {
                    "optional"
                },
                text: format!(
                    "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) WHERE {wb} RETURN a.id AS a, {} {}",
                    if counted {
                        "count(b) AS n"
                    } else {
                        "b.id AS b"
                    },
                    if counted { "ORDER BY a" } else { "" }
                ),
                params: Value::Null,
                columns: vec!["a", if counted { "n" } else { "b" }],
                rows,
                ordered: counted,
            }
        }
        10 => {
            // a relationship that a foreign key makes: a person with no city has none
            let optional = rng.chance(50);
            let mut rows = Vec::new();
            for p in g.people.iter().filter(|p| pa.holds(p)) {
                let city = p
                    .city
                    .map(|c| json!(g.cities.iter().find(|x| x.id == c).expect("a city").name));
                match city {
                    Some(c) => rows.push(vec![json!(p.id), c]),
                    None if optional => rows.push(vec![json!(p.id), Value::Null]),
                    None => {}
                }
            }
            let w = pa.text("p", &mut ctx, rng);
            Query {
                family: if optional {
                    "foreign-key-optional"
                } else {
                    "foreign-key"
                },
                text: format!(
                    "MATCH (p:Person) WHERE {w} WITH p {} (p)-[:LIVES_IN]->(c:City) RETURN p.id AS id, c.name AS city",
                    if optional { "OPTIONAL MATCH" } else { "MATCH" }
                ),
                params: Value::Null,
                columns: vec!["id", "city"],
                rows,
                ordered: false,
            }
        }
        11 => {
            // a group on a key that may be null, and a condition on the group
            let m = rng.int(1, 3);
            let mut groups: BTreeMap<Option<i64>, i64> = BTreeMap::new();
            for p in &g.people {
                *groups.entry(p.age).or_default() += 1;
            }
            let mut rows: Vec<(Option<i64>, i64)> =
                groups.into_iter().filter(|(_, n)| *n >= m).collect();
            rows.sort_by_key(|(age, _)| order_key(*age, false));
            Query {
                family: "with-group",
                text: format!(
                    "MATCH (p:Person) WITH p.age AS age, count(*) AS n WHERE n >= {m} RETURN age, n ORDER BY age"
                ),
                params: Value::Null,
                columns: vec!["age", "n"],
                rows: rows
                    .into_iter()
                    .map(|(a, n)| vec![opt(a), json!(n)])
                    .collect(),
                ordered: true,
            }
        }
        13 => {
            // the length of each path, listed: one row for each trail, in a direction
            let dir = rng.below(3);
            let (lo, hi) = [(1, 1), (1, 3), (0, 2), (1, 2), (2, 3)][rng.below(5)];
            let wa = pa.text("a", &mut ctx, rng);
            let arrow = [
                "-[:KNOWS*{lo}..{hi}]->",
                "<-[:KNOWS*{lo}..{hi}]-",
                "-[:KNOWS*{lo}..{hi}]-",
            ][dir]
                .replace("{lo}", &lo.to_string())
                .replace("{hi}", &hi.to_string());
            let mut rows = Vec::new();
            for a in &g.people {
                if pa.holds(a) {
                    for (end, n) in trails(g, a.id, dir, hi) {
                        if n >= lo {
                            rows.push(vec![json!(a.id), json!(end), json!(n)]);
                        }
                    }
                }
            }
            Query {
                family: "path-length-listed",
                text: format!(
                    "MATCH p = (a:Person){arrow}(b:Person) WHERE {wa} RETURN a.id AS a, b.id AS b, length(p) AS n"
                ),
                params: Value::Null,
                columns: vec!["a", "b", "n"],
                rows,
                ordered: false,
            }
        }
        14 => {
            // the shortest length to each node: min over the trails, from one start, directed
            let start = g.people[rng.below(g.people.len())].id;
            let (lo, hi) = [(1, 2), (1, 4), (0, 3), (1, 5)][rng.below(4)];
            let mut best: BTreeMap<i64, i64> = BTreeMap::new();
            for (end, n) in trails(g, start, 0, hi) {
                if n >= lo {
                    let e = best.entry(end).or_insert(n);
                    *e = (*e).min(n);
                }
            }
            let rows = best.iter().map(|(b, n)| vec![json!(b), json!(n)]).collect();
            Query {
                family: "path-length-min",
                text: format!(
                    "MATCH p = (a:Person {{id: {start}}})-[:KNOWS*{lo}..{hi}]->(b:Person) RETURN b.id AS b, min(length(p)) AS n"
                ),
                params: Value::Null,
                columns: vec!["b", "n"],
                rows,
                ordered: false,
            }
        }
        12 => {
            let w = pa.text("p", &mut ctx, rng);
            let d = rng.pick(&[2, 3, -2, 5]);
            let rows = g
                .people
                .iter()
                .filter(|p| pa.holds(p))
                .map(|p| {
                    let sign = match p.age {
                        Some(a) if a > 0 => "pos",
                        Some(a) if a < 0 => "neg",
                        _ => "other",
                    };
                    vec![
                        json!(p.id),
                        json!(p.age.unwrap_or(-1) * 2 + 1),
                        p.name
                            .as_ref()
                            .map_or(Value::Null, |n| json!(n.chars().count())),
                        opt(p.age.map(|a| a % d)),
                        opt(p.age.map(|a| a / d)),
                        json!(sign),
                    ]
                })
                .collect();
            Query {
                family: "expressions",
                text: format!(
                    "MATCH (p:Person) WHERE {w} RETURN p.id AS id, coalesce(p.age, -1) * 2 + 1 AS e, size(p.name) AS len, p.age % {d} AS m, p.age / {d} AS q, CASE WHEN p.age > 0 THEN 'pos' WHEN p.age < 0 THEN 'neg' ELSE 'other' END AS sign"
                ),
                params: Value::Null,
                columns: vec!["id", "e", "len", "m", "q", "sign"],
                rows,
                ordered: false,
            }
        }
        16 => carriers(g, rng),
        _ => {
            // shortestPath between two people: the least length of a trail, no row without one;
            // a start that is the end raises in Neo4j, so the two differ
            let n = g.people.len();
            let ia = rng.below(n);
            let a = g.people[ia].id;
            let b = g.people[(ia + 1 + rng.below(n.max(2) - 1)) % n].id;
            let hi = [1, 2, 4, 8][rng.below(4)];
            let least = if a == b {
                None
            } else {
                shortest_length(g, a, b, hi)
            };
            let rows = least.map(|n| vec![vec![json!(n)]]).unwrap_or_default();
            Query {
                family: "shortest-path",
                text: format!(
                    "MATCH p = shortestPath((a:Person {{id: {a}}})-[:KNOWS*..{hi}]->(b:Person {{id: {b}}})) RETURN length(p) AS n"
                ),
                params: Value::Null,
                columns: vec!["n"],
                rows,
                ordered: false,
            }
        }
    };
    if q.params.is_null() {
        q.params = Value::Object(ctx.params);
    }
    q
}

/// `age <op> v` in Cypher's three-valued logic, where `v` may be of any type: a number compares
/// with a number, a text or a boolean is never equal to one and is not ordered against one, and
/// a null on either side gives null (#820).
fn compare_value(age: Option<i64>, op: &str, v: &Value) -> Option<bool> {
    let age = age?;
    if v.is_null() {
        return None;
    }
    let order = if let Some(i) = v.as_i64() {
        age.cmp(&i)
    } else if let Some(f) = v.as_f64() {
        (age as f64).partial_cmp(&f)?
    } else {
        return match op {
            "=" => Some(false),
            "<>" => Some(true),
            _ => None,
        };
    };
    Some(match op {
        "=" => order.is_eq(),
        "<>" => order.is_ne(),
        "<" => order.is_lt(),
        "<=" => order.is_le(),
        ">" => order.is_gt(),
        _ => order.is_ge(),
    })
}

/// One value of any type, compared with a person's age, handed over in one of four ways: written
/// in the statement, as a whole parameter, as the key of a parameter that is a map, or as the
/// element of a list that `collect()` made. All four must give the answer of the evaluator, or be
/// refused (#820): the type of a value may not depend on how it reached the comparison.
fn carriers(g: &Graph, rng: &mut Rng) -> Query {
    let pool = [
        json!(25),
        json!(30),
        json!(30.0),
        json!(30.5),
        json!(41),
        json!("30"),
        json!("Ada"),
        json!(true),
        json!(false),
        Value::Null,
    ];
    let v = rng.pick(&pool).clone();
    let op = *rng.pick(&["=", "<>", "<", "<=", ">", ">=", "IN"]);
    let carrier = rng.below(4);
    let text = match &v {
        Value::String(s) => format!("'{s}'"),
        other => other.to_string(),
    };
    let (prefix, operand, params) = match carrier {
        0 => (String::new(), text.clone(), json!({})),
        1 => (String::new(), "$v".to_owned(), json!({"v": v})),
        2 => (String::new(), "$m.k".to_owned(), json!({"m": {"k": v}})),
        _ => (
            format!("WITH [{text}] AS l UNWIND l AS x WITH collect(x) AS vs "),
            "vs[0]".to_owned(),
            json!({}),
        ),
    };
    let family = [
        "carrier-literal",
        "carrier-parameter",
        "carrier-map",
        "carrier-collected",
    ][carrier];
    let (expr, op) = if op == "IN" {
        (format!("p.age IN [{operand}]"), "=")
    } else {
        (format!("p.age {op} {operand}"), op)
    };
    let rows = g
        .people
        .iter()
        .map(|p| {
            vec![
                json!(p.id),
                compare_value(p.age, op, &v).map_or(Value::Null, |b| json!(b)),
            ]
        })
        .collect();
    Query {
        family,
        text: format!("{prefix}MATCH (p:Person) RETURN p.id AS id, {expr} AS r"),
        params,
        columns: vec!["id", "r"],
        rows,
        ordered: false,
    }
}

/// A list in one order of its own: the order of `collect()` is not fixed.
fn as_bag(v: &Value) -> Value {
    match v {
        Value::Array(xs) => {
            let mut xs: Vec<Value> = xs.iter().map(as_bag).collect();
            xs.sort_by_key(canonical);
            Value::Array(xs)
        }
        other => other.clone(),
    }
}

fn rows_text(rows: &[Vec<Value>], ordered: bool) -> Vec<String> {
    let mut v: Vec<String> = rows
        .iter()
        .map(|r| canonical(&Value::Array(r.iter().map(as_bag).collect())))
        .collect();
    if !ordered {
        v.sort();
    }
    v
}

#[derive(Default)]
struct Tally {
    same: usize,
    refused: BTreeMap<String, usize>,
    by_family: BTreeMap<&'static str, [usize; 2]>,
}

/// The database of a graph, and the mapping prepared on it.
fn database(graph: &Graph) -> (Connection, Adapted) {
    let db = Connection::open_in_memory().unwrap();
    humemdb_conformance::register_functions(&db).unwrap();
    db.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
    db.execute_batch(&graph.sql()).unwrap();
    let mut ad = adapt(&mapping());
    humemdb_conformance::cypher::prepare(&mut ad, &db).expect("the mapping prepares");
    (db, ad)
}

/// Runs one statement on the compiler and counts it; why it failed, if it did.
fn judge(
    q: &Query,
    seed: u64,
    i: usize,
    (db, ad): &(Connection, Adapted),
    tally: &mut Tally,
) -> Option<String> {
    let family = tally.by_family.entry(q.family).or_default();
    let params = if q.params.is_null() {
        json!({})
    } else {
        q.params.clone()
    };
    let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Compiler.answer(&q.text, &params, ad, db)
    }));
    let why = match got {
        Err(_) => "the compiler panicked".to_owned(),
        Ok(Response::Refused { feature, fix }) => {
            *tally
                .refused
                .entry(format!("{}: {feature}: {fix}", q.family))
                .or_default() += 1;
            family[1] += 1;
            return None;
        }
        Ok(Response::Error { class, message }) => format!("error {class}: {message}"),
        Ok(Response::Rows { columns, rows }) => {
            let want_columns: Vec<String> = q.columns.iter().map(|c| (*c).to_owned()).collect();
            let have = rows_text(&rows, q.ordered);
            let want = rows_text(&q.rows, q.ordered);
            if columns != want_columns {
                format!("columns {columns:?}, the oracle {want_columns:?}")
            } else if have != want {
                format!(
                    "rows differ{}\n  compiler ({}): {have:?}\n  oracle   ({}): {want:?}",
                    if q.ordered { " (in order)" } else { "" },
                    have.len(),
                    want.len()
                )
            } else {
                tally.same += 1;
                family[0] += 1;
                return None;
            }
        }
    };
    Some(format!(
        "seed {seed}, statement {i} ({}), repeat with HUMEMDB_DIFF_SEEDS={seed}:\n  {}\n  params {params}\n  {why}",
        q.family, q.text
    ))
}

/// The statements of one seed on one graph.
fn run_seed(
    seed: u64,
    queries: usize,
    mut rng: Rng,
    mut graph: Graph,
    query: fn(&Graph, &mut Rng) -> Query,
    tally: &mut Tally,
) -> Vec<String> {
    // one graph in three declares the reference columns with another type than their key
    graph.text_refs = seed.is_multiple_of(3);
    let db = database(&graph);
    let mut failures = Vec::new();
    for i in 0..queries {
        let q = query(&graph, &mut rng);
        failures.extend(judge(&q, seed, i, &db, tally));
    }
    if !failures.is_empty() {
        failures.push(format!(
            "the graph of seed {seed}, to load into SQLite:\n{}",
            graph.sql()
        ));
    }
    failures
}

fn env_num(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// The seeds to run: the fixed ones, those asked for, or fresh ones.
fn seeds() -> Vec<u64> {
    let mut seeds: Vec<u64> = match std::env::var("HUMEMDB_DIFF_SEEDS") {
        Ok(list) => list
            .split(',')
            .map(|s| s.trim().parse().expect("HUMEMDB_DIFF_SEEDS: numbers"))
            .collect(),
        Err(_) if env_num("HUMEMDB_DIFF_FRESH", 0) > 0 => Vec::new(),
        Err(_) => FIXED_SEEDS.to_vec(),
    };
    let fresh = env_num("HUMEMDB_DIFF_FRESH", 0);
    if fresh > 0 {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64);
        let mut r = Rng(now);
        seeds.extend((0..fresh).map(|_| r.next() >> 16));
    }
    println!("seeds: {seeds:?}");
    seeds
}

/// Prints the counts, and fails on any failure.
fn report(tally: &Tally, failures: &[String]) {
    let refused: usize = tally.refused.values().sum();
    println!(
        "same answer: {}, refused: {refused}, failures: {}",
        tally.same,
        failures.iter().filter(|f| f.starts_with("seed")).count()
    );
    for (family, [same, refused]) in &tally.by_family {
        println!("  {family}: {same} same, {refused} refused");
    }
    let mut codes: BTreeMap<&str, usize> = BTreeMap::new();
    for (what, n) in &tally.refused {
        println!("refused {n} times: {what}");
        *codes
            .entry(what.split(": ").nth(1).expect("a code"))
            .or_default() += n;
    }
    for (code, n) in codes {
        let share = 100.0 * n as f64 / (tally.same + refused) as f64;
        println!("refused by code: {code}: {n} ({share:.1}%)");
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn random_graphs_and_queries_agree_with_the_evaluator() {
    let seeds = seeds();
    let queries = env_num("HUMEMDB_DIFF_QUERIES", 150);
    let mut tally = Tally::default();
    let mut failures = Vec::new();
    for &seed in &seeds {
        let mut rng = Rng(seed);
        let graph = Graph::random(&mut rng);
        failures.extend(run_seed(seed, queries, rng, graph, query, &mut tally));
    }
    report(&tally, &failures);
    // a family that the compiler refuses every time proves nothing
    for (family, [same, refused]) in &tally.by_family {
        assert!(
            *same > 0 || seeds.len() * queries < 200,
            "family {family}: all {refused} statements were refused"
        );
    }
}

#[test]
fn random_call_subqueries_agree_with_the_evaluator() {
    let seeds = seeds();
    // fewer by default: these statements are long, and SQLite in a test build is slow on them
    let queries = env_num("HUMEMDB_DIFF_QUERIES", 50);
    let mut tally = Tally::default();
    let mut failures = Vec::new();
    for &seed in &seeds {
        let mut rng = Rng(seed);
        let graph = call::small_graph(&mut rng);
        failures.extend(run_seed(seed, queries, rng, graph, call::query, &mut tally));
    }
    report(&tally, &failures);
    let refused: usize = tally.refused.values().sum();
    assert!(
        refused * 10 <= seeds.len() * queries || seeds.len() * queries < 200,
        "{refused} of {} statements were refused",
        seeds.len() * queries
    );
}
