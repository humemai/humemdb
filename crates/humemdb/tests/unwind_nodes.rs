//! `WITH collect(n) AS ns UNWIND ns AS n` keeps `n` a node or a relationship, so that a later
//! clause can match, set, or delete it (#939). It is compiled as `WITH n` without the nulls, and
//! as `WITH DISTINCT n` for `collect(DISTINCT n)`. A list that something else reads stays a list, and so does one
//! whose elements are read as values only.

use humemdb::{Database, Mapping, Options, Value};
use humemdb_cypher::mapping::{
    NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};
use rusqlite::Connection;

const SCHEMA: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER);
CREATE TABLE post(id INTEGER PRIMARY KEY, len INTEGER);
CREATE TABLE comment(id INTEGER PRIMARY KEY, len INTEGER);
CREATE TABLE tag(id INTEGER PRIMARY KEY, name TEXT UNIQUE);
CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id));
CREATE TABLE wrote_post(src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES post(id), PRIMARY KEY(src, dst));
CREATE TABLE wrote_comment(src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES comment(id), PRIMARY KEY(src, dst));
CREATE TABLE tagged(src INTEGER NOT NULL REFERENCES post(id), dst INTEGER NOT NULL REFERENCES tag(id), PRIMARY KEY(src, dst));
CREATE INDEX knows_src ON knows(src); CREATE INDEX knows_dst ON knows(dst);
CREATE INDEX wrote_post_dst ON wrote_post(dst); CREATE INDEX wrote_comment_dst ON wrote_comment(dst);
CREATE INDEX tagged_dst ON tagged(dst);
CREATE TABLE idea(id INTEGER PRIMARY KEY, n INTEGER);
CREATE TABLE thinks(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES idea(id), dst INTEGER NOT NULL REFERENCES idea(id));
";

const NODES: &[Node] = &[
    ("person", "person", "id"),
    ("post", "post Message", "id"),
    ("comment", "comment Message", "id"),
    ("tag", "tag", "id"),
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
        "tagged",
        "tagged",
        "src dst",
        ("src", "post", "id"),
        ("dst", "tag", "id"),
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

struct Rng(u64);

impl Rng {
    fn next(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n.max(1) as u64) as usize
    }
}

struct Graph {
    db: Database,
    dir: std::path::PathBuf,
}

impl Drop for Graph {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn open(name: &str) -> Graph {
    let dir = std::env::temp_dir().join(format!("humemdb-unwind-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let options = Options::with_mapping(mapping(&[SCHEMA], NODES, EDGES));
    let db = Database::open_with(dir.join("g.db"), options).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    Graph { db, dir }
}

/// People with repeated and null names and ages, `KNOWS` with duplicates and loops, posts and
/// comments that share ids, and ideas. A post has two labels.
fn random(seed: u64) -> Graph {
    let g = open(&format!("random-{seed}"));
    let mut rng = Rng(seed);
    let people = [0, 4, 9, 20][rng.next(4)];
    let mut sql = String::from("BEGIN;INSERT INTO tag VALUES (1, 'a'), (2, 'b');");
    for i in 0..people {
        let age = match rng.next(6) {
            0 => "NULL".to_owned(),
            n => (20 + n).to_string(),
        };
        sql += &format!(
            "INSERT INTO person VALUES ({i}, 'n{}', {age});",
            rng.next(4)
        );
    }
    let mut edge = 0;
    for _ in 0..people * 2 {
        let (a, b) = (rng.next(people), rng.next(people));
        for _ in 0..1 + rng.next(5) / 4 {
            sql += &format!("INSERT INTO knows VALUES ({edge}, {a}, {b});");
            edge += 1;
        }
    }
    for i in 0..people * 2 {
        for (node, edge) in [("post", "wrote_post"), ("comment", "wrote_comment")] {
            // (the lengths tell a post from the comment of the same id)
            let len = rng.next(5) + if node == "post" { 0 } else { 10 };
            sql += &format!("INSERT INTO {node} VALUES ({i}, {len});");
            if rng.next(10) < 8 {
                sql += &format!("INSERT INTO {edge} VALUES ({}, {i});", rng.next(people));
            }
        }
        if rng.next(2) == 0 {
            sql += &format!("INSERT INTO tagged VALUES ({i}, {});", 1 + rng.next(2));
        }
    }
    sql += "COMMIT;";
    g.db.execute_batch(&sql).unwrap();
    for i in 0..rng.next(7) {
        g.db.cypher(&format!("CREATE (:idea {{n: {i}}})"), &[])
            .unwrap();
        g.db.cypher(
            "MATCH (a:idea {n: $a}), (b:idea {n: $b}) CREATE (a)-[:thinks]->(b)",
            &[
                ("a", (rng.next(1 + i) as i64).into()),
                ("b", (i as i64).into()),
            ],
        )
        .unwrap();
    }
    g
}

fn rows(db: &Database, q: &str) -> Vec<Vec<Value>> {
    db.cypher(q, &[])
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
}

fn sorted(mut rows: Vec<Vec<Value>>) -> Vec<String> {
    // (a node or relationship and its value in a list print alike as JSON)
    let mut out: Vec<String> = rows
        .drain(..)
        .map(|r| format!("{:?}", r.iter().map(Value::to_json).collect::<Vec<_>>()))
        .collect();
    out.sort();
    out
}

fn ints(db: &Database, q: &str) -> Vec<Vec<i64>> {
    rows(db, q)
        .into_iter()
        .map(|r| {
            r.into_iter()
                .map(|v| match v {
                    Value::Integer(n) => n,
                    Value::Null => -1,
                    v => panic!("{q}: {v:?}"),
                })
                .collect()
        })
        .collect()
}

/// Whether the statement builds a list and reads it back.
fn builds_a_list(db: &Database, q: &str) -> bool {
    let found = db.explain(q, &[]).unwrap_or_else(|e| panic!("{q}: {e}"));
    found
        .steps
        .iter()
        .filter_map(|s| s.sql.as_deref())
        .any(|s| s.contains("json_each"))
}

/// The same answers from the statement and from one that keeps the list (it carries `l` on, so
/// that the elements of `l` are values) and matches each element again by its key.
#[test]
fn random_graphs_give_the_answers_of_the_list_that_is_kept() {
    // the clauses before the `collect()`, the variable collected, and the labels of its nodes
    let starts = [
        (
            "MATCH (p:person {id: 1})-[:knows*1..2]-(n:person) WHERE NOT n = p ",
            "person",
        ),
        ("MATCH (p:person)-[:knows]->(n:person) ", "person"),
        (
            "MATCH (p:person) OPTIONAL MATCH (p)-[:knows]->(n:person) ",
            "person",
        ),
        (
            "MATCH (p:person) WHERE p.id < 0 MATCH (p)-[:knows]->(n:person) ",
            "person",
        ),
        ("MATCH (p:person) UNWIND [p, p, null] AS n ", "value"),
        ("MATCH (p:person)-[:wrote]->(n:Message) ", "Message"),
        (
            "MATCH (p:person) OPTIONAL MATCH (p)-[:wrote]->(n:post) ",
            "post",
        ),
        (
            "MATCH (p:idea) OPTIONAL MATCH (p)-[:thinks]->(n:idea) ",
            "idea",
        ),
        ("MATCH (p:person)-[n:knows]->(:person) ", "knows"),
    ];
    let keys = ["", "p.id % 3 AS k, ", "p AS k, "];
    let (mut compared, mut answered) = (0, 0);
    for seed in 0..6 {
        let g = random(seed);
        for (start, of) in starts {
            if of == "value" {
                continue;
            }
            for key in keys {
                let k = if key.is_empty() { "" } else { "k, " };
                for distinct in ["", "DISTINCT "] {
                    // what the taken form reads of `x`, and the same from the value
                    let tails: &[(&str, &str)] = match of {
                        "person" => &[
                            ("RETURN {k}x.id, x.name", "RETURN {k}x.id, x.name"),
                            (
                                "RETURN {k}count(*), count(x.age), sum(x.id), min(x.name)",
                                "RETURN {k}count(*), count(x.age), sum(x.id), min(x.name)",
                            ),
                            (
                                "MATCH (x)-[:wrote]->(m:Message) RETURN {k}x.id, m.id, m.len",
                                "MATCH (y:person {id: x.id})-[:wrote]->(m:Message) RETURN {k}x.id, m.id, m.len",
                            ),
                            (
                                "OPTIONAL MATCH (x)-[:wrote]->(m:post)-[:tagged]->(t) RETURN {k}x.id, m.id, t.name",
                                "OPTIONAL MATCH (y:person)-[:wrote]->(m:post)-[:tagged]->(t) WHERE y = x RETURN {k}x.id, m.id, t.name",
                            ),
                            (
                                "WITH {k}collect(DISTINCT x) AS again UNWIND again AS z MATCH (z)<-[:knows]-(a) RETURN {k}z.id, a.id",
                                "WITH {k}collect(DISTINCT x) AS again UNWIND again AS z MATCH (a)-[:knows]->(y:person {id: z.id}) RETURN {k}z.id, a.id",
                            ),
                        ],
                        "Message" | "post" => &[(
                            "MATCH (x)<-[:wrote]-(a) RETURN {k}x.id, x.len, a.id",
                            "MATCH (y:Message {id: x.id})<-[:wrote]-(a) WHERE y.len = x.len RETURN {k}x.id, x.len, a.id",
                        )],
                        "idea" => &[(
                            "MATCH (x)-[:thinks]->(m) RETURN {k}x.n, m.n",
                            "MATCH (y:idea {n: x.n})-[:thinks]->(m) RETURN {k}x.n, m.n",
                        )],
                        _ => &[("RETURN {k}x.id, type(x), x", "RETURN {k}x.id, 'knows', x")],
                    };
                    for (tail, kept) in tails {
                        let head =
                            format!("{start}WITH {key}collect({distinct}n) AS l UNWIND l AS x ");
                        let taken = head.clone() + &tail.replace("{k}", k);
                        let list =
                            format!("{head}WITH {k}x, size(l) AS s {}", kept.replace("{k}", k));
                        let needs = ["(x)", "(z)"].iter().any(|n| taken.contains(n));
                        assert_eq!(builds_a_list(&g.db, &taken), !needs, "{taken}");
                        assert!(builds_a_list(&g.db, &list), "{list}");
                        let got = sorted(rows(&g.db, &taken));
                        answered += usize::from(!got.is_empty());
                        compared += 1;
                        assert_eq!(
                            got,
                            sorted(rows(&g.db, &list)),
                            "seed {seed}: {taken}\n{list}"
                        );
                    }
                }
            }
        }
    }
    assert!(answered * 2 > compared, "{answered} of {compared} had rows");
}

/// 1 knows 2 twice and 3 once, 2 knows 3; 2 wrote post 10, 3 wrote comment 10.
fn small(name: &str) -> Graph {
    let g = open(name);
    g.db.execute_batch(
        "INSERT INTO person VALUES (1, 'a', 30), (2, 'b', NULL), (3, 'c', 20), (4, 'd', 40);
         INSERT INTO knows VALUES (1, 1, 2), (2, 1, 2), (3, 1, 3), (4, 2, 3);
         INSERT INTO post VALUES (10, 1); INSERT INTO comment VALUES (10, 2);
         INSERT INTO wrote_post VALUES (2, 10); INSERT INTO wrote_comment VALUES (3, 10);",
    )
    .unwrap();
    g
}

#[test]
fn duplicates_nulls_empty_lists_and_order() {
    let g = small("fixed");
    let db = &g.db;
    let friends = "MATCH (:person {id: 1})-[:knows]->(f) ";
    let written = "MATCH (x)-[:wrote]->(m:Message) RETURN x.id, m.id ORDER BY x.id";
    assert_eq!(
        ints(
            db,
            &format!("{friends}WITH collect(f) AS l UNWIND l AS x {written}")
        ),
        [[2, 10], [2, 10], [3, 10]]
    );
    assert_eq!(
        ints(
            db,
            &format!("{friends}WITH collect(DISTINCT f) AS l UNWIND l AS x {written}")
        ),
        [[2, 10], [3, 10]]
    );
    // the same name again, as LDBC's IC9 writes it
    assert_eq!(
        ints(
            db,
            &format!("{friends}WITH collect(f) AS f UNWIND f AS g MATCH (g) RETURN count(*)")
        ),
        [[3]]
    );
    // a null is left out, and an empty list gives no row, under a key or alone
    let optional = "MATCH (p:person) OPTIONAL MATCH (p)-[:knows]->(f) ";
    assert_eq!(
        ints(
            db,
            &format!(
                "{optional}WITH p.id AS k, collect(f) AS l UNWIND l AS x RETURN k, x.id ORDER BY k, x.id"
            )
        ),
        [[1, 2], [1, 2], [1, 3], [2, 3]]
    );
    let nobody = "OPTIONAL MATCH (f:person {id: 99}) ";
    assert_eq!(
        ints(
            db,
            &format!("{nobody}WITH collect(f) AS l UNWIND l AS x MATCH (x) RETURN count(*)")
        ),
        [[0]]
    );
    // the order of an ORDER BY before the collect() stays
    for distinct in ["", "DISTINCT "] {
        let q = format!(
            "MATCH (p:person) WITH p ORDER BY p.age DESC, p.id WITH collect({distinct}p) AS l UNWIND l AS x RETURN x.id"
        );
        assert_eq!(ints(db, &q), [[2], [4], [1], [3]], "{q}");
    }
    // a `WHERE` on the list's own `WITH DISTINCT` changes nothing: each group is one row
    assert_eq!(
        ints(
            db,
            "MATCH (p:person)-[:knows]->(f) WITH DISTINCT p.id AS k, collect(f) AS l UNWIND l AS x RETURN k, count(*) ORDER BY k"
        ),
        [[1, 3], [2, 1]]
    );
}

#[test]
fn relationships_and_writes() {
    let g = small("writes");
    let db = &g.db;
    assert_eq!(
        ints(
            db,
            "MATCH (:person {id: 1})-[r:knows]->() WITH collect(r) AS l UNWIND l AS x RETURN x.id, endNode(x).id ORDER BY x.id"
        ),
        [[1, 2], [2, 2], [3, 3]]
    );
    db.cypher(
        "MATCH (:person {id: 1})-[:knows]->(f) WITH collect(DISTINCT f) AS l UNWIND l AS x SET x.age = 7",
        &[],
    )
    .unwrap();
    assert_eq!(
        ints(
            db,
            "MATCH (p:person) WHERE p.age = 7 RETURN p.id ORDER BY p.id"
        ),
        [[2], [3]]
    );
    db.cypher(
        "MATCH (p:person) WHERE p.id = 4 WITH collect(p) AS l UNWIND l AS x DETACH DELETE x",
        &[],
    )
    .unwrap();
    assert_eq!(ints(db, "MATCH (p:person) RETURN count(*)"), [[3]]);
    // `x['name']` is `x.name`, as it is on a node that a `MATCH` binds
    for q in [
        "MATCH (p:person {id: 1}) RETURN p['name']",
        "MATCH (p:person {id: 1}) WITH collect(p) AS l UNWIND l AS x RETURN x['name']",
    ] {
        assert_eq!(rows(db, q), [[Value::from("a")]], "{q}");
    }
    // after a write a `WITH` still only passes rows on
    let q = "MATCH (p:person {id: 1}) SET p.age = 1 WITH collect(p) AS l UNWIND l AS x RETURN x.id";
    let e = db.cypher(q, &[]).expect_err(q).to_string();
    assert!(e.contains("write.multipart"), "{e}");
}

#[test]
fn a_list_that_is_read_elsewhere_stays_a_list() {
    let g = small("kept");
    let db = &g.db;
    let collect = "MATCH (:person {id: 1})-[:knows]->(f) ";
    // each of these reads the list, or needs it: the elements are values, as before
    let kept = [
        "WITH collect(f) AS l UNWIND l AS x RETURN x.id, size(l)",
        "WITH collect(f) AS l UNWIND l AS x RETURN *",
        "WITH collect(f) AS l UNWIND l AS x WITH x, l RETURN x.id",
        "WITH collect(f) AS l UNWIND l AS x RETURN x.id, [y IN l | y.id]",
        "WITH collect(f) AS l UNWIND l AS x UNWIND l AS y RETURN x.id, y.id",
        "WITH collect(f) AS l, count(*) AS c UNWIND l AS x RETURN x.id, c",
        "WITH collect(f) AS l ORDER BY size(l) UNWIND l AS x RETURN x.id",
        "WITH collect(f) AS l WHERE size(l) > 0 UNWIND l AS x RETURN x.id",
        "WITH collect(f) AS `my list` UNWIND `my list` AS x RETURN x.id",
    ];
    for tail in kept {
        let q = format!("{collect}{tail}");
        assert!(builds_a_list(db, &q), "{q}");
        assert!(!rows(db, &q).is_empty(), "{q}");
        let matched = q.replace("RETURN", "MATCH (x)-[:wrote]->() RETURN");
        let e = db.cypher(&matched, &[]).expect_err(&matched).to_string();
        assert!(e.contains("match it again by its key"), "{matched}: {e}");
    }
    // what runs with values stays on them, though `x` could be a node: the first refuses nodes of two tables
    for q in [
        "MATCH (a:person) WITH collect(a) AS l UNWIND l AS x RETURN x UNION ALL MATCH (b:post) WITH collect(b) AS l UNWIND l AS x RETURN x",
        "MATCH (a:person) WITH a ORDER BY a.age WITH collect(a) AS l UNWIND l AS x RETURN x.id LIMIT 2",
    ] {
        assert!(builds_a_list(db, q), "{q}");
        db.cypher(q, &[]).unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    // the list is gone after a `WITH` that does not name it, and the next part of a UNION has its own
    let wrote = "MATCH (x)-[:wrote]->(m:Message)";
    for q in [
        format!("{collect}WITH collect(f) AS l UNWIND l AS x {wrote} WITH x.id AS id RETURN *"),
        format!(
            "{collect}WITH collect(f) AS l UNWIND l AS x {wrote} RETURN m.id AS id UNION ALL {collect}WITH collect(f) AS l UNWIND l AS x {wrote} RETURN x.id AS id"
        ),
    ] {
        assert!(!builds_a_list(db, &q), "{q}");
        assert!(!rows(db, &q).is_empty(), "{q}");
    }
    // a second list that only gives values keeps its order, though the first gives nodes
    let q = format!(
        "{collect}WITH collect(f) AS l UNWIND l AS x {wrote} WITH m ORDER BY m.len DESC WITH collect(DISTINCT m) AS ms UNWIND ms AS y RETURN y.len LIMIT 1"
    );
    assert!(builds_a_list(db, &q), "{q}");
    assert_eq!(ints(db, &q), [[2]]);
    // two columns of one name are an error, whether or not one is the list
    let q = "MATCH (p:person) WITH collect(p) AS l, p AS l UNWIND l AS x MATCH (x) RETURN x.id";
    let e = db.cypher(q, &[]).expect_err(q).to_string();
    assert!(e.contains("same name"), "{e}");
    // the way docs/cypher.md names to match an element that stays a value
    let q = "MATCH (p:person) WITH collect(p) AS people UNWIND people AS x \
             MATCH (again:person {id: x.id})-[:knows]->(f) \
             RETURN size(people) AS n, x.id, f.id ORDER BY x.id, f.id";
    assert_eq!(ints(db, q), [[4, 1, 2], [4, 1, 2], [4, 1, 3], [4, 2, 3]]);
    // a property of the same name is not a read of the list
    let q = format!("{collect}WITH collect(f) AS name UNWIND name AS x MATCH (x) RETURN x.name");
    assert!(!builds_a_list(db, &q), "{q}");
}

/// The statements of LDBC SNB Interactive IC6 and IC9, in small: the pattern after the `UNWIND`
/// starts from the friends and searches the indexes of the edges.
#[test]
fn the_pattern_after_the_unwind_starts_from_the_friends() {
    let g = small("plans");
    let ic9 = "MATCH (root:person {id: 1})-[:knows*1..2]-(friend:person) WHERE NOT friend = root \
         WITH collect(DISTINCT friend) AS friends UNWIND friends AS friend \
         MATCH (friend)-[:wrote]->(message:Message) WHERE message.len < 5 \
         RETURN friend.id, message.len ORDER BY message.len DESC, friend.id LIMIT 20";
    let ic6 = "MATCH (known:tag {name: 'a'}) WITH known.id AS knownId \
         MATCH (p:person {id: 1})-[:knows*1..2]-(friend) WHERE NOT p = friend \
         WITH knownId, collect(DISTINCT friend) AS friends UNWIND friends AS f \
         MATCH (f)-[:wrote]->(post:post), (post)-[:tagged]->(t:tag {id: knownId}), (post)-[:tagged]->(other:tag) \
         WHERE NOT t = other \
         WITH other.name AS name, count(post) AS posts RETURN name, posts ORDER BY posts DESC, name LIMIT 10";
    assert_eq!(ints(&g.db, ic9), [[3, 2], [2, 1]]);
    assert!(rows(&g.db, ic6).is_empty());
    let run = Connection::open(g.dir.join("g.db")).unwrap();
    humemdb_conformance::register_functions(&run).unwrap();
    for q in [ic9, ic6] {
        let found = g.db.explain(q, &[]).unwrap();
        let sql = found.steps.iter().find_map(|s| s.sql.as_deref()).unwrap();
        let mut plan = run.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let lines: Vec<String> = plan
            .query_map([], |r| r.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        // no table of edges is read from end to end
        for line in &lines {
            assert!(
                !(line.starts_with("SCAN") && (line.contains("knows") || line.contains("wrote"))),
                "{q}: {lines:#?}"
            );
        }
    }
}
