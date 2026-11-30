//! The statements, schemas, mappings, and data of the overhead harness. Every pair is one
//! question asked twice: as Cypher through the mapping, and as the SQL a developer would write
//! by hand on the same tables. Data comes from a fixed seed, so a size always holds the same rows.

use rusqlite::Connection;
use rusqlite::types::ToSqlOutput;
use serde_json::{Value, json};

/// A value to insert. rusqlite has no `ToSql` for `usize`, which the generators count in.
pub enum Arg {
    I(i64),
    F(f64),
    S(String),
}

impl rusqlite::ToSql for Arg {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Arg::I(i) => ToSqlOutput::from(*i),
            Arg::F(f) => ToSqlOutput::from(*f),
            Arg::S(s) => ToSqlOutput::from(s.as_str()),
        })
    }
}

pub trait ToArg {
    fn arg(&self) -> Arg;
}

impl ToArg for usize {
    fn arg(&self) -> Arg {
        Arg::I(*self as i64)
    }
}

impl ToArg for i32 {
    fn arg(&self) -> Arg {
        Arg::I(i64::from(*self))
    }
}

impl ToArg for f64 {
    fn arg(&self) -> Arg {
        Arg::F(*self)
    }
}

impl ToArg for str {
    fn arg(&self) -> Arg {
        Arg::S(self.to_owned())
    }
}

impl ToArg for String {
    fn arg(&self) -> Arg {
        Arg::S(self.clone())
    }
}

impl<T: ToArg + ?Sized> ToArg for &T {
    fn arg(&self) -> Arg {
        (**self).arg()
    }
}

/// Like `rusqlite::params!`, through [`ToArg`].
macro_rules! row {
    ($($x:expr),* $(,)?) => {
        &[$(&ToArg::arg(&$x) as &dyn rusqlite::ToSql),*][..]
    };
}

/// One question: the Cypher, its parameters, and the hand-written SQL (named `$` parameters).
pub struct Pair {
    pub id: String,
    pub cypher: String,
    pub params: Value,
    pub hand: Option<String>,
}

fn pair(id: &str, cypher: &str, params: Value, hand: Option<&str>) -> Pair {
    Pair {
        id: id.to_owned(),
        cypher: cypher.to_owned(),
        params,
        hand: hand.map(str::to_owned),
    }
}

/// A database to build, its mapping in the harness JSON form, and the questions asked of it.
pub struct Workload {
    pub name: String,
    pub schema: String,
    pub fill: Fill,
    pub mapping: Value,
    pub pairs: Vec<Pair>,
}

pub enum Fill {
    Sql(String),
    Tpch(f64),
    Ldbc(f64),
    Labels { tables: usize, rows: usize },
}

/// splitmix64: small, fast, and the same on every platform.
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
        (self.next() % n as u64) as usize
    }
    /// 1..=n, skewed towards small ids (density falls as 1/sqrt), for hubs.
    fn skewed(&mut self, n: usize) -> usize {
        let u = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        1 + ((u * u * n as f64) as usize).min(n - 1)
    }
    fn date(&mut self, first_year: usize, years: usize) -> String {
        format!(
            "{}-{:02}-{:02}",
            first_year + self.below(years),
            1 + self.below(12),
            1 + self.below(28)
        )
    }
}

fn count(base: usize, scale: f64) -> usize {
    ((base as f64 * scale).ceil() as usize).max(2)
}

fn prop(name: &str, column: &str, ty: &str) -> Value {
    json!({"name": name, "column": column, "type": ty})
}

fn node(table: &str, label: &str, key: &str, props: Vec<Value>) -> Value {
    json!({"table": table, "labels": [label], "key": [key], "properties": props})
}

/// A relationship held by a foreign key column of the `from` node's table.
fn fk(ty: &str, table: &str, key: &str, column: &str, to: &str) -> Value {
    json!({"type": ty, "kind": "foreign_key", "table": table, "key": [key],
           "from": {"table": table, "columns": [key]},
           "to": {"table": to, "columns": [column]}, "properties": []})
}

/// A relationship with a table of its own, keyed by `id`.
fn junction(
    ty: &str,
    table: &str,
    from: (&str, &str),
    to: (&str, &str),
    props: Vec<Value>,
) -> Value {
    json!({"type": ty, "kind": "junction", "table": table, "key": ["id"],
           "from": {"table": from.0, "columns": [from.1]},
           "to": {"table": to.0, "columns": [to.1]}, "properties": props})
}

pub fn fill(db: &Connection, f: &Fill) -> rusqlite::Result<()> {
    let tx = db.unchecked_transaction()?;
    match f {
        Fill::Sql(sql) => tx.execute_batch(sql)?,
        Fill::Tpch(s) => tpch_fill(&tx, *s)?,
        Fill::Ldbc(s) => ldbc_fill(&tx, *s)?,
        Fill::Labels { tables, rows } => labels_fill(&tx, *tables, *rows)?,
    }
    tx.commit()
}

// TPC-H shaped: the eight tables reduced to seven (no partsupp), every table keyed by one
// integer, every foreign key indexed. Scale 1 is about TPC-H SF 0.01.

const TPCH_SCHEMA: &str = "
CREATE TABLE region(r_regionkey INTEGER PRIMARY KEY, r_name TEXT NOT NULL);
CREATE TABLE nation(n_nationkey INTEGER PRIMARY KEY, n_name TEXT NOT NULL, n_regionkey INTEGER NOT NULL REFERENCES region(r_regionkey));
CREATE TABLE customer(c_custkey INTEGER PRIMARY KEY, c_name TEXT NOT NULL, c_nationkey INTEGER NOT NULL REFERENCES nation(n_nationkey), c_acctbal REAL, c_mktsegment TEXT);
CREATE TABLE part(p_partkey INTEGER PRIMARY KEY, p_name TEXT, p_brand TEXT, p_retailprice REAL);
CREATE TABLE supplier(s_suppkey INTEGER PRIMARY KEY, s_name TEXT, s_nationkey INTEGER NOT NULL REFERENCES nation(n_nationkey));
CREATE TABLE orders(o_orderkey INTEGER PRIMARY KEY, o_custkey INTEGER NOT NULL REFERENCES customer(c_custkey), o_orderdate TEXT, o_totalprice REAL, o_orderstatus TEXT);
CREATE TABLE lineitem(l_id INTEGER PRIMARY KEY, l_orderkey INTEGER NOT NULL REFERENCES orders(o_orderkey), l_partkey INTEGER NOT NULL REFERENCES part(p_partkey), l_quantity INTEGER, l_extendedprice REAL, l_shipdate TEXT);
CREATE INDEX nation_region ON nation(n_regionkey);
CREATE INDEX customer_nation ON customer(c_nationkey);
CREATE INDEX supplier_nation ON supplier(s_nationkey);
CREATE INDEX orders_cust ON orders(o_custkey);
CREATE INDEX lineitem_order ON lineitem(l_orderkey);
CREATE INDEX lineitem_part ON lineitem(l_partkey);
";

const SEGMENTS: [&str; 5] = [
    "AUTOMOBILE",
    "BUILDING",
    "FURNITURE",
    "MACHINERY",
    "HOUSEHOLD",
];

fn tpch_fill(db: &Connection, s: f64) -> rusqlite::Result<()> {
    let mut r = Rng(96);
    let (ncust, nord, npart, nsupp) = (
        count(1500, s),
        count(15000, s),
        count(2000, s),
        count(100, s),
    );
    for (i, name) in ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"]
        .iter()
        .enumerate()
    {
        db.execute("INSERT INTO region VALUES (?1, ?2)", row![i + 1, name])?;
    }
    for i in 1..=25 {
        db.execute(
            "INSERT INTO nation VALUES (?1, ?2, ?3)",
            row![i, format!("NATION{i:02}"), i % 5 + 1],
        )?;
    }
    let mut ins = db.prepare("INSERT INTO customer VALUES (?1, ?2, ?3, ?4, ?5)")?;
    for i in 1..=ncust {
        let bal = r.below(1_100_000) as f64 / 100.0 - 999.99;
        let seg = SEGMENTS[r.below(5)];
        ins.execute(row![
            i,
            format!("Customer#{i:09}"),
            1 + r.below(25),
            bal,
            seg
        ])?;
    }
    let mut ins = db.prepare("INSERT INTO part VALUES (?1, ?2, ?3, ?4)")?;
    for i in 1..=npart {
        let brand = format!("Brand#{}{}", 1 + r.below(5), 1 + r.below(5));
        ins.execute(row![
            i,
            format!("part {i}"),
            brand,
            900.0 + (i % 1000) as f64 / 10.0
        ])?;
    }
    let mut ins = db.prepare("INSERT INTO supplier VALUES (?1, ?2, ?3)")?;
    for i in 1..=nsupp {
        ins.execute(row![i, format!("Supplier#{i:09}"), 1 + r.below(25)])?;
    }
    let mut ord = db.prepare("INSERT INTO orders VALUES (?1, ?2, ?3, ?4, ?5)")?;
    let mut line = db.prepare("INSERT INTO lineitem VALUES (?1, ?2, ?3, ?4, ?5, ?6)")?;
    let mut lid = 0;
    for o in 1..=nord {
        let cust = 1 + r.below(ncust);
        let date = r.date(1992, 7);
        let mut total = 0.0;
        for _ in 0..1 + r.below(7) {
            lid += 1;
            let part = 1 + r.below(npart);
            let qty = 1 + r.below(50);
            let price = qty as f64 * (900.0 + (part % 1000) as f64 / 10.0);
            total += price;
            line.execute(row![lid, o, part, qty, price, date])?;
        }
        let status = ["F", "O", "P"][r.below(3)];
        ord.execute(row![o, cust, date, total, status])?;
    }
    Ok(())
}

pub fn tpch(size: &str, scale: f64) -> Workload {
    let i = |n: &str, c: &str| prop(n, c, "integer");
    let s = |n: &str, c: &str| prop(n, c, "string");
    let f = |n: &str, c: &str| prop(n, c, "float");
    let mapping = json!({
        "nodes": [
            node("region", "Region", "r_regionkey", vec![i("regionkey", "r_regionkey"), s("name", "r_name")]),
            node("nation", "Nation", "n_nationkey", vec![i("nationkey", "n_nationkey"), s("name", "n_name")]),
            node("customer", "Customer", "c_custkey", vec![i("custkey", "c_custkey"), s("name", "c_name"),
                 f("acctbal", "c_acctbal"), s("mktsegment", "c_mktsegment")]),
            node("part", "Part", "p_partkey", vec![i("partkey", "p_partkey"), s("name", "p_name"),
                 s("brand", "p_brand"), f("retailprice", "p_retailprice")]),
            node("supplier", "Supplier", "s_suppkey", vec![i("suppkey", "s_suppkey"), s("name", "s_name")]),
            node("orders", "Order", "o_orderkey", vec![i("orderkey", "o_orderkey"), s("orderdate", "o_orderdate"),
                 f("totalprice", "o_totalprice"), s("orderstatus", "o_orderstatus")]),
            node("lineitem", "LineItem", "l_id", vec![i("id", "l_id"), i("quantity", "l_quantity"),
                 f("extendedprice", "l_extendedprice"), s("shipdate", "l_shipdate")]),
        ],
        "relationships": [
            fk("IN_REGION", "nation", "n_nationkey", "n_regionkey", "region"),
            fk("IN_NATION", "customer", "c_custkey", "c_nationkey", "nation"),
            fk("IN_NATION", "supplier", "s_suppkey", "s_nationkey", "nation"),
            fk("PLACED_BY", "orders", "o_orderkey", "o_custkey", "customer"),
            fk("PART_OF", "lineitem", "l_id", "l_orderkey", "orders"),
            fk("OF_PART", "lineitem", "l_id", "l_partkey", "part"),
        ],
    });
    let pairs = vec![
        pair(
            "tpch.point",
            "MATCH (c:Customer {custkey: $ck}) RETURN c.name AS name, c.acctbal AS acctbal",
            json!({"ck": 42}),
            Some("SELECT c_name, c_acctbal FROM customer WHERE c_custkey = $ck"),
        ),
        pair(
            "tpch.orders_of",
            "MATCH (o:Order)-[:PLACED_BY]->(c:Customer {custkey: $ck}) RETURN o.orderkey AS orderkey, o.totalprice AS total ORDER BY orderkey",
            json!({"ck": 42}),
            Some(
                "SELECT o_orderkey, o_totalprice FROM orders WHERE o_custkey = $ck ORDER BY o_orderkey",
            ),
        ),
        pair(
            "tpch.revenue_of",
            "MATCH (l:LineItem)-[:PART_OF]->(o:Order)-[:PLACED_BY]->(c:Customer {custkey: $ck}) RETURN count(l) AS lines, sum(l.extendedprice) AS revenue",
            json!({"ck": 42}),
            Some(
                "SELECT count(*), sum(l.l_extendedprice) FROM orders o JOIN lineitem l ON l.l_orderkey = o.o_orderkey WHERE o.o_custkey = $ck",
            ),
        ),
        pair(
            "tpch.by_nation",
            "MATCH (o:Order)-[:PLACED_BY]->(:Customer)-[:IN_NATION]->(n:Nation) WHERE o.orderdate >= $from AND o.orderdate < $to RETURN n.name AS nation, count(o) AS orders, sum(o.totalprice) AS total ORDER BY total DESC",
            json!({"from": "1995-01-01", "to": "1996-01-01"}),
            Some(
                "SELECT n.n_name, count(*), sum(o.o_totalprice) FROM orders o JOIN customer c ON c.c_custkey = o.o_custkey JOIN nation n ON n.n_nationkey = c.c_nationkey WHERE o.o_orderdate >= $from AND o.o_orderdate < $to GROUP BY n.n_nationkey ORDER BY 3 DESC",
            ),
        ),
        pair(
            "tpch.top_orders",
            "MATCH (o:Order) RETURN o.orderkey AS orderkey, o.totalprice AS total ORDER BY total DESC, orderkey LIMIT 10",
            json!({}),
            Some(
                "SELECT o_orderkey, o_totalprice FROM orders ORDER BY o_totalprice DESC, o_orderkey LIMIT 10",
            ),
        ),
        pair(
            "tpch.by_region",
            "MATCH (c:Customer)-[:IN_NATION]->(:Nation)-[:IN_REGION]->(r:Region) RETURN r.name AS region, count(c) AS customers ORDER BY region",
            json!({}),
            Some(
                "SELECT r.r_name, count(*) FROM customer c JOIN nation n ON n.n_nationkey = c.c_nationkey JOIN region r ON r.r_regionkey = n.n_regionkey GROUP BY r.r_regionkey ORDER BY 1",
            ),
        ),
        pair(
            "tpch.orders_with_part",
            "MATCH (p:Part {partkey: $pk})<-[:OF_PART]-(:LineItem)-[:PART_OF]->(o:Order) RETURN o.orderkey AS orderkey, o.orderdate AS date ORDER BY orderkey",
            json!({"pk": 17}),
            Some(
                "SELECT o.o_orderkey, o.o_orderdate FROM lineitem l JOIN orders o ON o.o_orderkey = l.l_orderkey WHERE l.l_partkey = $pk ORDER BY 1",
            ),
        ),
        pair(
            "tpch.segment_scan",
            "MATCH (c:Customer) WHERE c.mktsegment = $seg AND c.acctbal > $bal RETURN count(*) AS n",
            json!({"seg": "BUILDING", "bal": 5000.5}),
            Some("SELECT count(*) FROM customer WHERE c_mktsegment = $seg AND c_acctbal > $bal"),
        ),
    ];
    Workload {
        name: format!("tpch-{size}"),
        schema: TPCH_SCHEMA.to_owned(),
        fill: Fill::Tpch(scale),
        mapping,
        pairs,
    }
}

// LDBC SNB shaped: persons in places, KNOWS stored once per friendship, posts with creators,
// tags, and likes. Creators and friends are skewed towards small ids, so there are hubs.

const LDBC_SCHEMA: &str = "
CREATE TABLE place(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE person(id INTEGER PRIMARY KEY, first_name TEXT, last_name TEXT, birthday TEXT, city_id INTEGER NOT NULL REFERENCES place(id));
CREATE TABLE knows(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES person(id), creation_date TEXT);
CREATE TABLE post(id INTEGER PRIMARY KEY, creator_id INTEGER NOT NULL REFERENCES person(id), creation_date TEXT, length INTEGER, content TEXT);
CREATE TABLE tag(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE post_tag(id INTEGER PRIMARY KEY, post_id INTEGER NOT NULL REFERENCES post(id), tag_id INTEGER NOT NULL REFERENCES tag(id));
CREATE TABLE likes(id INTEGER PRIMARY KEY, person_id INTEGER NOT NULL REFERENCES person(id), post_id INTEGER NOT NULL REFERENCES post(id), creation_date TEXT);
CREATE INDEX person_city ON person(city_id);
CREATE INDEX knows_a ON knows(a);
CREATE INDEX knows_b ON knows(b);
CREATE INDEX post_creator ON post(creator_id);
CREATE INDEX post_tag_post ON post_tag(post_id);
CREATE INDEX post_tag_tag ON post_tag(tag_id);
CREATE INDEX likes_post ON likes(post_id);
CREATE INDEX likes_person ON likes(person_id);
";

fn ldbc_sizes(s: f64) -> (usize, usize, usize, usize, usize) {
    // persons, friendships, posts, tags, likes
    (
        count(1000, s),
        count(10000, s),
        count(10000, s),
        count(100, s.max(1.0)),
        count(20000, s),
    )
}

fn ldbc_fill(db: &Connection, s: f64) -> rusqlite::Result<()> {
    let mut r = Rng(20);
    let (np, nk, npost, ntag, nlike) = ldbc_sizes(s);
    for i in 1..=50 {
        db.execute(
            "INSERT INTO place VALUES (?1, ?2)",
            row![i, format!("city{i}")],
        )?;
    }
    let mut ins = db.prepare("INSERT INTO person VALUES (?1, ?2, ?3, ?4, ?5)")?;
    for i in 1..=np {
        let b = r.date(1980, 20);
        ins.execute(row![
            i,
            format!("First{}", i % 97),
            format!("Last{}", i % 89),
            b,
            1 + r.below(50)
        ])?;
    }
    let mut ins = db.prepare("INSERT INTO knows VALUES (?1, ?2, ?3, ?4)")?;
    let mut k = 0;
    while k < nk {
        let (a, b) = (1 + r.below(np), r.skewed(np));
        if a == b {
            continue;
        }
        k += 1;
        let (a, b) = if r.below(2) == 0 { (a, b) } else { (b, a) };
        ins.execute(row![k, a, b, r.date(2010, 3)])?;
    }
    let mut ins = db.prepare("INSERT INTO post VALUES (?1, ?2, ?3, ?4, ?5)")?;
    for i in 1..=npost {
        ins.execute(row![
            i,
            r.skewed(np),
            r.date(2010, 3),
            r.below(2000),
            format!("post {i}")
        ])?;
    }
    for i in 1..=ntag {
        db.execute(
            "INSERT INTO tag VALUES (?1, ?2)",
            row![i, format!("tag{i}")],
        )?;
    }
    let mut ins = db.prepare("INSERT INTO post_tag VALUES (?1, ?2, ?3)")?;
    let mut id = 0;
    for p in 1..=npost {
        for _ in 0..3 {
            id += 1;
            ins.execute(row![id, p, r.skewed(ntag)])?;
        }
    }
    let mut ins = db.prepare("INSERT INTO likes VALUES (?1, ?2, ?3, ?4)")?;
    for i in 1..=nlike {
        ins.execute(row![i, 1 + r.below(np), r.skewed(npost), r.date(2010, 3)])?;
    }
    Ok(())
}

pub fn ldbc(size: &str, scale: f64) -> Workload {
    let i = |n: &str, c: &str| prop(n, c, "integer");
    let s = |n: &str, c: &str| prop(n, c, "string");
    let mapping = json!({
        "nodes": [
            node("place", "Place", "id", vec![i("id", "id"), s("name", "name")]),
            node("person", "Person", "id", vec![i("id", "id"), s("firstName", "first_name"),
                 s("lastName", "last_name"), s("birthday", "birthday")]),
            node("post", "Post", "id", vec![i("id", "id"), s("creationDate", "creation_date"),
                 i("length", "length"), s("content", "content")]),
            node("tag", "Tag", "id", vec![i("id", "id"), s("name", "name")]),
        ],
        "relationships": [
            fk("IS_LOCATED_IN", "person", "id", "city_id", "place"),
            fk("HAS_CREATOR", "post", "id", "creator_id", "person"),
            junction("KNOWS", "knows", ("person", "a"), ("person", "b"), vec![s("creationDate", "creation_date")]),
            junction("HAS_TAG", "post_tag", ("post", "post_id"), ("tag", "tag_id"), vec![]),
            junction("LIKES", "likes", ("person", "person_id"), ("post", "post_id"), vec![s("creationDate", "creation_date")]),
        ],
    });
    let pid = ldbc_sizes(scale).0 / 10 + 1;
    let p = json!({"pid": pid});
    let pairs = vec![
        pair(
            "ldbc.profile",
            "MATCH (p:Person {id: $pid})-[:IS_LOCATED_IN]->(c:Place) RETURN p.firstName AS first, p.lastName AS last, p.birthday AS birthday, c.name AS city",
            p.clone(),
            Some(
                "SELECT p.first_name, p.last_name, p.birthday, c.name FROM person p JOIN place c ON c.id = p.city_id WHERE p.id = $pid",
            ),
        ),
        pair(
            "ldbc.friends",
            "MATCH (p:Person {id: $pid})-[k:KNOWS]-(f:Person) RETURN f.id AS id, f.firstName AS first, k.creationDate AS since ORDER BY since DESC, id",
            p.clone(),
            Some(
                "SELECT f.id, f.first_name, k.creation_date FROM knows k JOIN person f ON f.id = k.b WHERE k.a = $pid UNION ALL SELECT f.id, f.first_name, k.creation_date FROM knows k JOIN person f ON f.id = k.a WHERE k.b = $pid ORDER BY 3 DESC, 1",
            ),
        ),
        pair(
            "ldbc.recent_posts",
            "MATCH (p:Person {id: $pid})<-[:HAS_CREATOR]-(m:Post) RETURN m.id AS id, m.creationDate AS date ORDER BY date DESC, id DESC LIMIT 10",
            p.clone(),
            Some(
                "SELECT id, creation_date FROM post WHERE creator_id = $pid ORDER BY creation_date DESC, id DESC LIMIT 10",
            ),
        ),
        pair(
            "ldbc.friends_of_friends",
            "MATCH (p:Person {id: $pid})-[:KNOWS]->(:Person)-[:KNOWS]->(f:Person) WHERE f.id <> $pid RETURN DISTINCT f.id AS id ORDER BY id",
            p.clone(),
            Some(
                "SELECT DISTINCT k2.b FROM knows k1 JOIN knows k2 ON k2.a = k1.b WHERE k1.a = $pid AND k2.b <> $pid ORDER BY 1",
            ),
        ),
        pair(
            "ldbc.friend_post_tags",
            "MATCH (p:Person {id: $pid})-[:KNOWS]->(:Person)<-[:HAS_CREATOR]-(m:Post)-[:HAS_TAG]->(t:Tag) RETURN t.name AS tag, count(m) AS posts ORDER BY posts DESC, tag LIMIT 10",
            p.clone(),
            Some(
                "SELECT t.name, count(*) FROM knows k JOIN post m ON m.creator_id = k.b JOIN post_tag pt ON pt.post_id = m.id JOIN tag t ON t.id = pt.tag_id WHERE k.a = $pid GROUP BY t.id ORDER BY 2 DESC, 1 LIMIT 10",
            ),
        ),
        pair(
            "ldbc.reach2",
            "MATCH (p:Person {id: $pid})-[:KNOWS*1..2]->(f:Person) RETURN count(DISTINCT f) AS reach",
            p.clone(),
            Some(
                "SELECT count(*) FROM (SELECT b FROM knows WHERE a = $pid UNION SELECT k2.b FROM knows k1 JOIN knows k2 ON k2.a = k1.b WHERE k1.a = $pid)",
            ),
        ),
        pair(
            "ldbc.fans",
            "MATCH (p:Person {id: $pid})<-[:HAS_CREATOR]-(:Post)<-[:LIKES]-(fan:Person) RETURN fan.id AS fan, count(*) AS likes ORDER BY likes DESC, fan LIMIT 10",
            p.clone(),
            Some(
                "SELECT l.person_id, count(*) FROM post m JOIN likes l ON l.post_id = m.id WHERE m.creator_id = $pid GROUP BY l.person_id ORDER BY 2 DESC, 1 LIMIT 10",
            ),
        ),
        pair(
            "ldbc.long_posts",
            "MATCH (m:Post) WHERE m.length > $len RETURN count(*) AS n",
            json!({"len": 1500}),
            Some("SELECT count(*) FROM post WHERE length > $len"),
        ),
    ];
    Workload {
        name: format!("ldbc-{size}"),
        schema: LDBC_SCHEMA.to_owned(),
        fill: Fill::Ldbc(scale),
        mapping,
        pairs,
    }
}

// One label over N tables: the rows of `Person` split round-robin over person_1..person_N, the
// same rows for every N. The hand-written SQL reads the same split through a UNION ALL subquery,
// as a view over the tables would.

fn labels_fill(db: &Connection, tables: usize, rows: usize) -> rusqlite::Result<()> {
    let mut r = Rng(102);
    for i in 1..=50 {
        db.execute(
            "INSERT INTO city VALUES (?1, ?2)",
            row![i, format!("city{i}")],
        )?;
    }
    let mut ins = Vec::new();
    for k in 1..=tables {
        ins.push(db.prepare(&format!("INSERT INTO person_{k} VALUES (?1, ?2, ?3, ?4)"))?);
    }
    for i in 1..=rows {
        let (age, city) = (18 + r.below(70), 1 + r.below(50));
        ins[(i - 1) % tables].execute(row![i, format!("p{i}"), age, city])?;
    }
    Ok(())
}

pub fn labels(size: &str, tables: usize, rows: usize) -> Workload {
    let mut schema =
        String::from("CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT NOT NULL);\n");
    let mut nodes = vec![node(
        "city",
        "City",
        "id",
        vec![prop("id", "id", "integer"), prop("name", "name", "string")],
    )];
    let mut rels = Vec::new();
    for k in 1..=tables {
        schema.push_str(&format!(
            "CREATE TABLE person_{k}(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, city_id INTEGER NOT NULL REFERENCES city(id));\nCREATE INDEX person_{k}_city ON person_{k}(city_id);\n"
        ));
        nodes.push(node(
            &format!("person_{k}"),
            "Person",
            "id",
            vec![
                prop("id", "id", "integer"),
                prop("name", "name", "string"),
                prop("age", "age", "integer"),
            ],
        ));
        rels.push(fk(
            "LIVES_IN",
            &format!("person_{k}"),
            "id",
            "city_id",
            "city",
        ));
    }
    let from = if tables == 1 {
        "person_1".to_owned()
    } else {
        let parts: Vec<String> = (1..=tables)
            .map(|k| format!("SELECT id, name, age, city_id FROM person_{k}"))
            .collect();
        format!("({})", parts.join(" UNION ALL "))
    };
    let id = json!({"id": rows / 2 + 7});
    let pairs = vec![
        pair(
            "labels.point",
            "MATCH (p:Person {id: $id}) RETURN p.name AS name",
            id.clone(),
            Some(&format!("SELECT name FROM {from} WHERE id = $id")),
        ),
        pair(
            "labels.filter_count",
            "MATCH (p:Person) WHERE p.age >= $age RETURN count(*) AS n",
            json!({"age": 80}),
            Some(&format!("SELECT count(*) FROM {from} WHERE age >= $age")),
        ),
        pair(
            "labels.top10",
            "MATCH (p:Person) RETURN p.id AS id, p.name AS name, p.age AS age ORDER BY age DESC, id LIMIT 10",
            json!({}),
            Some(&format!(
                "SELECT id, name, age FROM {from} ORDER BY age DESC, id LIMIT 10"
            )),
        ),
        pair(
            "labels.hop_count",
            "MATCH (p:Person)-[:LIVES_IN]->(c:City {name: $city}) RETURN count(*) AS n",
            json!({"city": "city7"}),
            Some(&format!(
                "SELECT count(*) FROM {from} p JOIN city c ON c.id = p.city_id WHERE c.name = $city"
            )),
        ),
        pair(
            "labels.node",
            "MATCH (p:Person {id: $id}) RETURN p",
            id,
            None,
        ),
    ];
    Workload {
        name: format!("labels-{size}-n{tables}"),
        schema,
        fill: Fill::Labels { tables, rows },
        mapping: json!({"nodes": nodes, "relationships": rels}),
        pairs,
    }
}

/// Hand-written SQL for the agent-written statements of the agent Cypher corpus, on the
/// `agent` fixture. `collect()` and map results are left out, since their element order is
/// not defined and the rows could not be compared.
pub fn agent_hand(id: &str) -> Option<&'static str> {
    Some(match id {
        "agent.recall_topic" => {
            "SELECT m.text, m.created_at FROM \"user\" u JOIN remembers r ON r._from = u._key JOIN memory m ON m._key = r._to JOIN about a ON a._from = m._key JOIN topic t ON t._key = a._to WHERE u.id = 'u1' AND t.name = $topic ORDER BY m.created_at DESC"
        }
        "agent.recent_memories" => {
            "SELECT m.id, m.text FROM \"user\" u JOIN remembers r ON r._from = u._key JOIN memory m ON m._key = r._to WHERE u.id = $user_id ORDER BY m.created_at DESC LIMIT 5"
        }
        "agent.who_do_i_know" => {
            "SELECT p.name, k.since FROM \"user\" u JOIN knows__user__person k ON k._from = u._key JOIN person p ON p._key = k._to WHERE u.id = 'u1' ORDER BY k.since"
        }
        "agent.friends_of_friends" => {
            "SELECT DISTINCT f.name FROM \"user\" u JOIN knows__user__person k1 ON k1._from = u._key JOIN knows__person__person k2 ON k2._from = k1._to JOIN person f ON f._key = k2._to WHERE u.id = 'u1' AND NOT EXISTS (SELECT 1 FROM knows__user__person k3 WHERE k3._from = u._key AND k3._to = f._key) ORDER BY f.name"
        }
        "agent.people_on_topic" => {
            "SELECT DISTINCT p.name FROM topic t JOIN about a ON a._to = t._key JOIN memory m ON m._key = a._from JOIN mentions mn ON mn._from = m._key JOIN person p ON p._key = mn._to WHERE t.name = $topic"
        }
        "agent.count_per_topic" => {
            "SELECT t.name, count(*) FROM about a JOIN memory m ON m._key = a._from JOIN topic t ON t._key = a._to GROUP BY t._key ORDER BY 2 DESC, 1"
        }
        "agent.search_text" => {
            "SELECT id, text FROM memory WHERE instr(lower(text), lower($word)) > 0"
        }
        "agent.last_messages" => {
            "SELECT msg.role, msg.content FROM session s JOIN has_message h ON h._from = s._key JOIN message msg ON msg._key = h._to WHERE s.id = $session_id ORDER BY msg.ts DESC LIMIT 2"
        }
        "agent.thread_after" => {
            "WITH RECURSIVE w(n, d) AS (SELECT _key, 0 FROM message WHERE id = $message_id UNION ALL SELECT x._to, w.d + 1 FROM w JOIN next x ON x._from = w.n WHERE w.d < 5) SELECT l.content FROM w JOIN message l ON l._key = w.n WHERE w.d >= 1 ORDER BY l.ts"
        }
        "agent.important" => {
            "SELECT text, importance FROM memory WHERE importance >= $min ORDER BY importance DESC"
        }
        "agent.topics_without_memories" => {
            "SELECT t.name FROM topic t WHERE NOT EXISTS (SELECT 1 FROM about a JOIN memory m ON m._key = a._from WHERE a._to = t._key)"
        }
        "agent.preferences" => {
            "SELECT t.name, p.strength FROM \"user\" u JOIN prefers p ON p._from = u._key JOIN topic t ON t._key = p._to WHERE u.id = 'u1' ORDER BY p.strength DESC"
        }
        "agent.active_topics" => {
            "SELECT t.name, count(*) FROM about a JOIN memory m ON m._key = a._from JOIN topic t ON t._key = a._to GROUP BY t._key HAVING count(*) >= 2"
        }
        "agent.mentions_between" => {
            "SELECT m.text, p.name FROM \"user\" u JOIN remembers r ON r._from = u._key JOIN memory m ON m._key = r._to JOIN mentions mn ON mn._from = m._key JOIN person p ON p._key = mn._to JOIN knows__user__person k ON k._from = u._key AND k._to = p._key WHERE u.id = 'u1' ORDER BY p.name"
        }
        "agent.default_role" => "SELECT name, coalesce(role, 'unknown') FROM person ORDER BY name",
        "agent.importance_bucket" => {
            "SELECT id, CASE WHEN importance >= 4 THEN 'high' WHEN importance >= 3 THEN 'medium' ELSE 'low' END FROM memory ORDER BY id"
        }
        _ => return None,
    })
}
