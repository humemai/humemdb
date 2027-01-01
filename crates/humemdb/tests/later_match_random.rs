//! A later pattern that starts from the earlier rows (#1037), against the same read with every
//! pattern whole, on random graphs and random reads: the same rows, and no more than about three
//! times the work, counted in SQLite's virtual machine steps.
//!
//! `HUMEMDB_LATER_SEED` and `HUMEMDB_LATER_ROUNDS` set a long run; a round is one graph and 50
//! reads. `HUMEMDB_LATER_SLACK` is the constant added to three times the steps of the whole read:
//! a small read that SQLite ends early may still have its tables of rows built.

use humemdb::{Database, Mapping, Options, Value};
use humemdb_cypher::mapping::{
    NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};
use humemdb_cypher::plan::read_patterns_whole;
use rusqlite::types::Value as Cell;
use rusqlite::{Connection, StatementStatus};

struct Rng(u64);

impl Rng {
    fn next(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n.max(1) as u64) as usize
    }
    fn chance(&mut self, percent: usize) -> bool {
        self.next(100) < percent
    }
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.next(xs.len())]
    }
    /// A number below `n`, small ones far more often: the hubs of a graph.
    fn skewed(&mut self, n: usize) -> usize {
        if self.chance(30) {
            self.next(n.min(3))
        } else {
            self.next(n)
        }
    }
}

const SCHEMA: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER);
CREATE TABLE post(id INTEGER PRIMARY KEY, len INTEGER);
CREATE TABLE comment(id INTEGER PRIMARY KEY, len INTEGER);
CREATE TABLE tag(a INTEGER NOT NULL, b TEXT NOT NULL, PRIMARY KEY(a, b));
CREATE TABLE word(w TEXT PRIMARY KEY);
CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id));
CREATE TABLE wrote_post(src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES post(id), PRIMARY KEY(src, dst));
CREATE TABLE wrote_comment(src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES comment(id), PRIMARY KEY(src, dst));
CREATE TABLE likes(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id), a INTEGER NOT NULL, b TEXT NOT NULL, FOREIGN KEY(a, b) REFERENCES tag(a, b));
CREATE TABLE says(src INTEGER NOT NULL REFERENCES person(id), dst TEXT NOT NULL REFERENCES word(w), PRIMARY KEY(src, dst));
CREATE INDEX person_name ON person(name); CREATE INDEX person_age ON person(age);
CREATE INDEX knows_src ON knows(src); CREATE INDEX knows_dst ON knows(dst);
CREATE INDEX wrote_post_dst ON wrote_post(dst); CREATE INDEX wrote_comment_dst ON wrote_comment(dst);
CREATE INDEX likes_src ON likes(src); CREATE INDEX likes_tag ON likes(a, b);
CREATE INDEX says_dst ON says(dst);
CREATE TABLE idea(id INTEGER PRIMARY KEY, n INTEGER);
CREATE TABLE thinks(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES idea(id), dst INTEGER NOT NULL REFERENCES idea(id));
";

/// The indexes of both ends of each relationship table.
const INDEXES: &str = "
CREATE INDEX thinks_both ON thinks(src, dst); CREATE INDEX thinks_back ON thinks(dst, src);
CREATE INDEX knows_both ON knows(src, dst); CREATE INDEX knows_back ON knows(dst, src);
CREATE INDEX wrote_post_back ON wrote_post(dst, src); CREATE INDEX wrote_comment_back ON wrote_comment(dst, src);
CREATE INDEX likes_both ON likes(src, a, b); CREATE INDEX likes_back ON likes(a, b, src);
CREATE INDEX says_back ON says(dst, src);
";

const NODES: &[Node] = &[
    ("person", "person", "id"),
    ("post", "post Message", "id"),
    ("comment", "comment Message", "id"),
    ("tag", "tag", "a b"),
    ("word", "word", "w"),
    ("idea", "idea", "id"),
];

const EDGES: &[Edge] = &[
    (
        "thinks",
        "thinks",
        "id",
        ("src", "idea", "id"),
        ("dst", "idea", "id"),
    ),
    (
        "knows",
        "knows",
        "id",
        ("src", "person", "id"),
        ("dst", "person", "id"),
    ),
    (
        "wrote_post",
        "wrote",
        "src dst",
        ("src", "person", "id"),
        ("dst", "post", "id"),
    ),
    (
        "wrote_comment",
        "wrote",
        "src dst",
        ("src", "person", "id"),
        ("dst", "comment", "id"),
    ),
    (
        "likes",
        "likes",
        "id",
        ("src", "person", "id"),
        ("a b", "tag", "a b"),
    ),
    (
        "says",
        "says",
        "src dst",
        ("src", "person", "id"),
        ("dst", "word", "w"),
    ),
];

/// The mapping given at open, for what the tables cannot say (a label on two tables, a type on
/// two tables): the nodes as `(table, labels, key)` and the relationships as
/// `(table, type, key, from, to)`, an end as `(columns, node table, columns)`. Columns are
/// separated by spaces, and every column of the tables of `schema` is a property.
fn mapping(schema: &[&str], nodes: &[Node], edges: &[Edge]) -> Mapping {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    for sql in schema {
        db.execute_batch(sql).unwrap();
    }
    let properties = |table: &str| -> Vec<Property> {
        db.prepare("SELECT name, type FROM pragma_table_info(?1)")
            .unwrap()
            .query_map([table], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .unwrap()
            .map(|c| {
                let (name, declared) = c.unwrap();
                Property {
                    column: name.clone(),
                    value_type: ValueType::from_declared(&declared),
                    name,
                }
            })
            .collect()
    };
    let words = |s: &str| s.split(' ').map(str::to_owned).collect::<Vec<_>>();
    let end = |(columns, table, referenced): End| humemdb_cypher::mapping::End {
        table: table.to_owned(),
        columns: words(columns),
        referenced: words(referenced),
    };
    Mapping {
        nodes: nodes
            .iter()
            .map(|&(table, labels, key)| NodeSource {
                labels: words(labels),
                table: table.to_owned(),
                key: words(key),
                properties: properties(table),
            })
            .collect(),
        relationships: edges
            .iter()
            .map(|&(table, rel_type, key, from, to)| RelationshipSource {
                rel_type: rel_type.to_owned(),
                origin: RelationshipOrigin::Table {
                    table: table.to_owned(),
                    key: words(key),
                },
                from: end(from),
                to: end(to),
                properties: properties(table),
                enforced: true,
            })
            .collect(),
        ..Mapping::default()
    }
}

type Node = (&'static str, &'static str, &'static str);
type End = (&'static str, &'static str, &'static str);
type Edge = (&'static str, &'static str, &'static str, End, End);

struct Graph {
    on: Database,
    off: Database,
    run: Connection,
    people: usize,
    dir: std::path::PathBuf,
}

impl Drop for Graph {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn graph(rng: &mut Rng, name: impl std::fmt::Display) -> Graph {
    let dir = std::env::temp_dir().join(format!("humemdb-later-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("g.db");
    let open = || {
        let options = Options::with_mapping(mapping(&[SCHEMA], NODES, EDGES));
        Database::open_with(&path, options).unwrap()
    };
    let on = open();
    on.execute_batch(SCHEMA).unwrap();
    let people = *rng.pick(&[6, 15, 60, 200]);
    let mut sql = String::from("BEGIN;");
    for w in 0..5 {
        sql += &format!("INSERT INTO word VALUES ('w{w}');");
    }
    for i in 0..people {
        let age = if rng.chance(15) {
            "NULL".to_owned()
        } else {
            (20 + rng.next(8)).to_string()
        };
        let name = if rng.chance(10) {
            "NULL".to_owned()
        } else {
            format!("'n{}'", rng.next(1 + people / 3))
        };
        sql += &format!("INSERT INTO person VALUES ({i}, {name}, {age});");
        sql += &format!("INSERT INTO tag VALUES ({i}, 't{}');", i % 3);
        for n in 0..2 {
            let id = i * 2 + n;
            sql += &format!("INSERT INTO post VALUES ({id}, {});", rng.next(9));
            sql += &format!("INSERT INTO comment VALUES ({id}, {});", rng.next(9));
        }
    }
    let mut edge = 0;
    for i in 0..people {
        for _ in 0..rng.next(4) {
            let (a, b) = if rng.chance(50) {
                (i, rng.skewed(people))
            } else {
                (rng.skewed(people), i)
            };
            sql += &format!("INSERT INTO knows VALUES ({edge}, {a}, {b});");
            edge += 1;
        }
        let t = rng.skewed(people);
        if rng.chance(70) {
            sql += &format!("INSERT INTO likes VALUES ({i}, {i}, {t}, 't{}');", t % 3);
        }
        if rng.chance(50) {
            sql += &format!("INSERT INTO says VALUES ({i}, 'w{}');", rng.skewed(5));
        }
        for n in 0..2 {
            let id = i * 2 + n;
            for table in ["wrote_post", "wrote_comment"] {
                if rng.chance(80) {
                    let by = rng.skewed(people);
                    sql += &format!("INSERT INTO {table} VALUES ({by}, {id});");
                }
            }
        }
    }
    sql += "COMMIT;";
    on.execute_batch(&sql).unwrap();
    on.execute_batch(INDEXES).unwrap();
    for i in 0..people.min(20) {
        let by: Value = (rng.skewed(1 + i) as i64).into();
        on.cypher("CREATE (:idea {n: $n})", &[("n", (i as i64).into())])
            .unwrap();
        on.cypher(
            "MATCH (a:idea {n: $by}), (b:idea {n: $n}) CREATE (a)-[:thinks]->(b)",
            &[("by", by), ("n", (i as i64).into())],
        )
        .unwrap();
    }
    on.execute_batch("ANALYZE").unwrap();
    let off = open();
    let run = Connection::open(&path).unwrap();
    humemdb_conformance::register_functions(&run).unwrap();
    Graph {
        on,
        off,
        run,
        people,
        dir,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Person,
    Message,
    Tag,
    Word,
    Idea,
}

struct Read {
    text: String,
    /// The order of the rows is fixed.
    ordered: bool,
    /// The order inside a collected list is fixed.
    exact_lists: bool,
    /// A `LIMIT` with no order: any rows, so only their number is compared.
    any_rows: bool,
}

struct Writer<'r> {
    rng: &'r mut Rng,
    people: usize,
    vars: Vec<(String, Kind)>,
    values: Vec<String>,
    names: usize,
}

impl Writer<'_> {
    fn fresh(&mut self) -> String {
        self.names += 1;
        format!("v{}", self.names)
    }

    fn key(v: &str, kind: Kind) -> Vec<String> {
        match kind {
            Kind::Person => vec![format!("{v}.id")],
            Kind::Message => vec![format!("{v}.id"), format!("{v}.len")],
            Kind::Tag => vec![format!("{v}.a"), format!("{v}.b")],
            Kind::Word => vec![format!("{v}.w")],
            Kind::Idea => vec![format!("{v}.n")],
        }
    }

    /// A condition on a variable: a lookup, a list, a range, a text test.
    fn condition(&mut self, v: &str, kind: Kind) -> String {
        let n = self.rng.next(self.people);
        match kind {
            Kind::Person => match self.rng.next(7) {
                0 => format!("{v}.id = {n}"),
                1 => format!("{v}.id IN [{n}, 1, 2]"),
                2 => format!("{v}.age > {}", 19 + self.rng.next(9)),
                3 => format!("{v}.name = 'n{}'", self.rng.next(3)),
                4 => format!("{v}.name STARTS WITH 'n{}'", self.rng.next(3)),
                5 => format!("{v}.age = {}", 20 + self.rng.next(8)),
                _ => format!("{v}.id < {n}"),
            },
            Kind::Message => match self.rng.next(3) {
                0 => format!("{v}.id = {n}"),
                1 => format!("{v}.len > {}", self.rng.next(9)),
                _ => format!("{v}.len IN [1, 2]"),
            },
            Kind::Tag => format!("{v}.a = {n}"),
            Kind::Word => format!("{v}.w = 'w{}'", self.rng.next(5)),
            Kind::Idea => format!("{v}.n < {}", self.rng.next(20)),
        }
    }

    /// One relationship from a node of `kind`: its text and what it reaches.
    fn hop(&mut self, kind: Kind) -> (String, Kind, &'static str) {
        match kind {
            Kind::Person => match self.rng.next(10) {
                0 => ("-[:knows]->".into(), Kind::Person, "person"),
                1 => ("<-[:knows]-".into(), Kind::Person, "person"),
                2 => ("-[:knows]-".into(), Kind::Person, "person"),
                3 => {
                    let r = self.fresh();
                    (format!("-[{r}:knows]-"), Kind::Person, "person")
                }
                4 => {
                    let lengths = ["*1..2", "*0..2", "*1..3", "*"];
                    let n = if self.people <= 15 { 4 } else { 2 };
                    let l = lengths[self.rng.next(n)];
                    (format!("-[:knows{l}]->"), Kind::Person, "person")
                }
                5 | 6 => ("-[:wrote]->".into(), Kind::Message, "Message"),
                7 => ("-[:likes]->".into(), Kind::Tag, "tag"),
                _ => ("-[:says]->".into(), Kind::Word, "word"),
            },
            Kind::Message => ("<-[:wrote]-".into(), Kind::Person, "person"),
            Kind::Tag => ("<-[:likes]-".into(), Kind::Person, "person"),
            Kind::Word => ("<-[:says]-".into(), Kind::Person, "person"),
            Kind::Idea => {
                let rel = *self
                    .rng
                    .pick(&["-[:thinks]->", "<-[:thinks]-", "-[:thinks*1..2]->"]);
                (rel.into(), Kind::Idea, "idea")
            }
        }
    }

    fn start(&mut self) -> String {
        let v = self.fresh();
        let (label, kind) = *self.rng.pick(&[
            ("person", Kind::Person),
            ("person", Kind::Person),
            ("person", Kind::Person),
            ("Message", Kind::Message),
            ("tag", Kind::Tag),
            ("word", Kind::Word),
            ("idea", Kind::Idea),
        ]);
        self.vars.push((v.clone(), kind));
        let n = self.rng.next(self.people);
        match self.rng.next(5) {
            0 => format!("MATCH ({v}:{label})"),
            1 => match kind {
                Kind::Person | Kind::Message => format!("MATCH ({v}:{label} {{id: {n}}})"),
                Kind::Tag => format!("MATCH ({v}:{label} {{a: {n}, b: 't{}'}})", n % 3),
                Kind::Word => format!("MATCH ({v}:{label} {{w: 'w1'}})"),
                Kind::Idea => format!("MATCH ({v}:{label} {{n: {n}}})"),
            },
            _ => {
                let c = self.condition(&v, kind);
                format!("MATCH ({v}:{label}) WHERE {c}")
            }
        }
    }

    /// A `MATCH` or `OPTIONAL MATCH` from a variable already there.
    fn pattern(&mut self) -> String {
        let (from, mut kind) = self.vars[self.rng.next(self.vars.len())].clone();
        let mut path = format!("({from})");
        let hops = 1 + self.rng.next(3).min(1);
        let mut added = Vec::new();
        for i in 0..hops {
            let (rel, to, label) = self.hop(kind);
            path += &rel;
            let shared: Vec<String> = self
                .vars
                .iter()
                .filter(|(v, k)| *k == to && *v != from)
                .map(|(v, _)| v.clone())
                .collect();
            if i + 1 == hops && !shared.is_empty() && self.rng.chance(30) {
                path += &format!("({})", self.rng.pick(&shared));
            } else {
                let v = self.fresh();
                if to == Kind::Person && self.rng.chance(8) {
                    path += &format!("({v}:{label} {{name: 'n1'}})");
                } else {
                    path += &format!("({v}:{label})");
                }
                added.push((v, to));
            }
            kind = to;
        }
        let optional = if self.rng.chance(50) { "OPTIONAL " } else { "" };
        let mut text = format!("{optional}MATCH {path}");
        if !added.is_empty() && self.rng.chance(35) {
            let (v, k) = self.rng.pick(&added).clone();
            let c = self.condition(&v, k);
            text += &format!(" WHERE {c}");
        } else if self.rng.chance(12) {
            let (v, k) = self.vars[self.rng.next(self.vars.len())].clone();
            let c = self.condition(&v, k);
            text += &format!(" WHERE {c}");
        }
        self.vars.extend(added);
        text
    }

    fn carried(&self) -> String {
        let mut all: Vec<&str> = self.vars.iter().map(|(v, _)| v.as_str()).collect();
        all.extend(self.values.iter().map(String::as_str));
        all.join(", ")
    }

    fn with(&mut self) -> String {
        match self.rng.next(5) {
            0 | 1 => format!("WITH {} LIMIT 100000", self.carried()),
            2 => format!("WITH DISTINCT {}", self.carried()),
            3 => {
                let (v, k) = self.vars[self.rng.next(self.vars.len())].clone();
                let keys = Self::key(&v, k).join(", ");
                format!("WITH {} ORDER BY {keys} LIMIT 100000", self.carried())
            }
            _ => {
                let (v, k) = self.vars[self.rng.next(self.vars.len())].clone();
                let n = self.fresh();
                let what = Self::key(&v, k)[0].clone();
                let agg = if self.rng.chance(50) {
                    format!("collect({what})")
                } else {
                    format!("count({what})")
                };
                let keep = self.rng.next(self.vars.len());
                self.vars = vec![self.vars[keep].clone()];
                let carried = self.carried();
                self.values.push(n.clone());
                // one row per node that is kept: under the LIMIT that makes rows few
                let limit = if self.people <= 15 && self.rng.chance(50) {
                    " LIMIT 100"
                } else {
                    ""
                };
                format!("WITH {carried}, {agg} AS {n}{limit}")
            }
        }
    }

    fn result(&mut self) -> (String, bool) {
        let mut columns: Vec<String> = Vec::new();
        for (v, k) in &self.vars {
            columns.extend(Self::key(v, *k));
        }
        columns.extend(self.values.iter().cloned());
        match self.rng.next(6) {
            5 => (format!("RETURN {} LIMIT 2", columns.join(", ")), false),
            0 => (format!("RETURN DISTINCT {}", columns.join(", ")), false),
            1 => {
                let first = columns[0].clone();
                let last = columns[columns.len() - 1].clone();
                (format!("RETURN {first}, count({last}) AS total"), false)
            }
            2 => {
                let first = columns[0].clone();
                (format!("RETURN collect({first}) AS all"), false)
            }
            3 => {
                let named: Vec<String> = columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| format!("{c} AS o{i}"))
                    .collect();
                let order: Vec<String> = (0..columns.len()).map(|i| format!("o{i}")).collect();
                let distinct = if self.rng.chance(40) { "DISTINCT " } else { "" };
                (
                    format!(
                        "RETURN {distinct}{} ORDER BY {}",
                        named.join(", "),
                        order.join(", ")
                    ),
                    true,
                )
            }
            _ => (format!("RETURN {}", columns.join(", ")), false),
        }
    }
}

fn read(rng: &mut Rng, people: usize) -> Read {
    let mut w = Writer {
        rng,
        people,
        vars: Vec::new(),
        values: Vec::new(),
        names: 0,
    };
    // the order that a WITH gives stays for a collect of the same variable after a later pattern
    if w.rng.chance(6) {
        let n = w.rng.next(people) + 1;
        let second = if w.rng.chance(60) {
            " MATCH (a)-[:knows]-(y)"
        } else {
            ""
        };
        return Read {
            text: format!(
                "MATCH (a:person) WHERE a.id < {n} WITH a ORDER BY a.name DESC, a.id DESC LIMIT 9 MATCH (a)-[:knows]-(x){second} RETURN collect(a.id) AS all"
            ),
            ordered: false,
            exact_lists: true,
            any_rows: false,
        };
    }
    let mut clauses = vec![w.start()];
    // the start is one node pattern, at most 60 rows on a small graph: a LIMIT of 100 keeps them all
    if w.rng.chance(35) {
        let first = w.with();
        let few = people <= 15 && w.rng.chance(60) && first.ends_with("LIMIT 100000");
        clauses.push(if few {
            first.replace("LIMIT 100000", "LIMIT 100")
        } else {
            first
        });
    }
    for _ in 0..1 + w.rng.next(3) {
        if w.vars.len() < 6 {
            clauses.push(w.pattern());
        }
        if w.rng.chance(30) {
            clauses.push(w.with());
        }
    }
    // now and then a long chain, over the limits of SQLite if nothing bounds it
    if people <= 6 && w.rng.chance(4) {
        for _ in 0..6 {
            clauses.push(w.pattern());
        }
    }
    let (result, ordered) = w.result();
    clauses.push(result.clone());
    Read {
        text: clauses.join(" "),
        ordered,
        any_rows: result.ends_with("LIMIT 2"),
        exact_lists: false,
    }
}

/// The SQL of the read, or why it is refused.
fn sql(db: &Database, text: &str, whole: bool) -> Result<String, String> {
    read_patterns_whole(whole);
    let explained = db.explain(text, &[]);
    read_patterns_whole(false);
    let explained = explained.map_err(|e| e.to_string())?;
    let step = explained.steps.iter().find(|s| s.kind == "query");
    step.and_then(|s| s.sql.clone()).ok_or("no query".into())
}

/// The rows and the virtual machine steps, or the error.
fn rows(db: &Connection, sql: &str, read: &Read) -> Result<(Vec<String>, i64), String> {
    let mut statement = db.prepare(sql).map_err(|e| e.to_string())?;
    let width = statement.column_count();
    let mut found = statement.query([]).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    while let Some(row) = found.next().map_err(|e| e.to_string())? {
        let cells: Vec<String> = (0..width)
            .map(|i| match row.get::<_, Cell>(i).unwrap() {
                Cell::Text(t) if t.starts_with('[') && !read.exact_lists => {
                    let mut list: Vec<serde_json::Value> = serde_json::from_str(&t).unwrap();
                    list.sort_by_key(|v| v.to_string());
                    format!("{list:?}")
                }
                cell => format!("{cell:?}"),
            })
            .collect();
        out.push(cells.join(" | "));
        if out.len() > 200_000 {
            return Err("too many rows to compare".into());
        }
    }
    drop(found);
    if !read.ordered {
        out.sort();
    }
    Ok((out, statement.get_status(StatementStatus::VmStep).into()))
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Seed 1199, read 39 (#1095). Materializing the first three patterns made SQLite scan
/// the message tables for each combination of their branches.
#[test]
fn joining_several_unions_does_not_repeat_the_message_scans() {
    let g = graph(&mut Rng(1199), "regression-1095");
    for result in [
        "RETURN collect(v1.id) AS all",
        "OPTIONAL MATCH (v4)<-[:wrote]-(v5:person) RETURN collect(v1.id) AS all",
        "RETURN v1.id, v4.id",
    ] {
        let read = Read {
            text: format!(
                "MATCH (v1:Message) MATCH (v1)<-[:wrote]-(v2:person) WHERE v2.id IN [40, 1, 2] \
               MATCH (v1)<-[:wrote]-(v3:person) WHERE v3.id = 44 MATCH (v3)-[:wrote]->(v4:Message) \
               {result}"
            ),
            ordered: false,
            exact_lists: false,
            any_rows: false,
        };
        let run = |db: &Database, whole| {
            let sql = sql(db, &read.text, whole).unwrap();
            rows(&g.run, &sql, &read).unwrap()
        };

        let (want, before) = run(&g.off, true);
        let (got, after) = run(&g.on, false);
        assert_eq!(got, want);
        assert!(after < 60_000, "{after} steps, whole {before}");
    }
}

#[test]
fn the_rows_and_the_work_are_those_of_the_patterns_read_whole() {
    let first = env("HUMEMDB_LATER_SEED", 1);
    let rounds = env("HUMEMDB_LATER_ROUNDS", 14);
    let slack = env("HUMEMDB_LATER_SLACK", 50_000) as i64;
    let (mut compared, mut restricted) = (0u64, 0u64);
    let mut failures = Vec::new();
    for seed in first..first + rounds {
        let mut rng = Rng(seed);
        let g = graph(&mut rng, seed);
        for i in 0..50 {
            let read = read(&mut rng, g.people);
            let Ok(whole) = sql(&g.off, &read.text, true) else {
                continue;
            };
            let at = format!("seed {seed} read {i}: {}", read.text);
            let new = match sql(&g.on, &read.text, false) {
                Ok(new) => new,
                Err(e) => {
                    failures.push(format!("{at}\n  refused only when restricted: {e}"));
                    continue;
                }
            };
            if new == whole {
                continue;
            }
            restricted += 1;
            let Ok((want, before)) = rows(&g.run, &whole, &read) else {
                continue;
            };
            compared += 1;
            match rows(&g.run, &new, &read) {
                Err(e) => failures.push(format!("{at}\n  error: {e}")),
                Ok((got, _)) if got.len() != want.len() || (!read.any_rows && got != want) => {
                    failures.push(format!(
                        "{at}\n  rows differ: {} of them, whole {}\n  {:?}\n  {:?}",
                        got.len(),
                        want.len(),
                        &got[..got.len().min(5)],
                        &want[..want.len().min(5)]
                    ))
                }
                Ok((_, after)) if after > 3 * before + slack => failures.push(format!(
                    "{at}\n  work: {after} steps, whole {before}, {} people",
                    g.people
                )),
                Ok(_) => {}
            }
        }
        if failures.len() >= 8 {
            break;
        }
    }
    println!("{restricted} reads restricted, {compared} compared");
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(compared > rounds, "the generator restricts too few reads");
}
