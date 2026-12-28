//! A later pattern that shares a variable with the rows before it starts from those rows (#1037).
//!
//! The rows are checked against the form without that filter: the plan for the analytical copy,
//! which reads every pattern whole, rendered as SQLite's SQL. The data holds only values of each
//! column's declared type, where the two plans read the same. The work is counted in SQLite's
//! virtual machine steps and in the loops of its query plan, never in time.

use humemdb_conformance::{cypher, register_functions};
use humemdb_cypher::{Dialect, plan, render, resolve, syntax};
use rusqlite::types::Value as Cell;
use rusqlite::{Connection, StatementStatus};
use serde_json::{Value, json};

/// `people` persons in a ring with chords, each with posts and comments. `seed` also gives
/// parallel relationships, self loops, nulls, and people with nothing.
fn graph(people: i64, seed: Option<u64>) -> (Connection, cypher::Adapted) {
    let db = Connection::open_in_memory().unwrap();
    register_functions(&db).unwrap();
    db.execute_batch(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER);
         CREATE TABLE post(id INTEGER PRIMARY KEY, len INTEGER);
         CREATE TABLE comment(id INTEGER PRIMARY KEY, len INTEGER);
         CREATE TABLE tag(a INTEGER NOT NULL, b TEXT NOT NULL, PRIMARY KEY(a, b));
         CREATE TABLE knows(id INTEGER PRIMARY KEY, a INTEGER NOT NULL REFERENCES person(id), b INTEGER NOT NULL REFERENCES person(id));
         CREATE TABLE wrote_post(post INTEGER PRIMARY KEY REFERENCES post(id), person INTEGER NOT NULL REFERENCES person(id));
         CREATE TABLE wrote_comment(comment INTEGER PRIMARY KEY REFERENCES comment(id), person INTEGER NOT NULL REFERENCES person(id));
         CREATE TABLE likes(person INTEGER NOT NULL REFERENCES person(id), a INTEGER NOT NULL, b TEXT NOT NULL, FOREIGN KEY(a, b) REFERENCES tag(a, b));
         CREATE TABLE country(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE city(id INTEGER PRIMARY KEY, country INTEGER NOT NULL REFERENCES country(id));
         CREATE TABLE lives(person INTEGER PRIMARY KEY REFERENCES person(id), city INTEGER NOT NULL REFERENCES city(id));
         CREATE TABLE post_in(post INTEGER PRIMARY KEY REFERENCES post(id), country INTEGER NOT NULL REFERENCES country(id));
         CREATE TABLE comment_in(comment INTEGER PRIMARY KEY REFERENCES comment(id), country INTEGER NOT NULL REFERENCES country(id));
         CREATE TABLE reply(comment INTEGER PRIMARY KEY REFERENCES comment(id), post INTEGER NOT NULL REFERENCES post(id));
         CREATE INDEX city_country ON city(country); CREATE INDEX lives_city ON lives(city);
         CREATE INDEX post_in_country ON post_in(country); CREATE INDEX comment_in_country ON comment_in(country);
         CREATE INDEX reply_post ON reply(post); CREATE INDEX country_name ON country(name);
         CREATE INDEX knows_a ON knows(a); CREATE INDEX knows_b ON knows(b);
         CREATE INDEX wrote_post_person ON wrote_post(person); CREATE INDEX wrote_comment_person ON wrote_comment(person);
         CREATE INDEX likes_person ON likes(person); CREATE INDEX likes_tag ON likes(a, b);",
    )
    .unwrap();
    let mut state = seed.unwrap_or(0);
    let mut random = move |n: i64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((state >> 33) % n as u64) as i64
    };
    let run = |sql: String| db.execute_batch(&sql).unwrap();
    run("BEGIN".into());
    for i in 0..6 {
        run(format!("INSERT INTO country VALUES ({i}, 'c{i}')"));
    }
    for i in 0..6 {
        run(format!("INSERT INTO city VALUES ({i}, {})", (i + 1) % 6));
    }
    for i in 0..people {
        let age = match seed {
            Some(_) if random(4) == 0 => "NULL".into(),
            _ => (20 + i % 7).to_string(),
        };
        run(format!(
            "INSERT INTO person VALUES ({i}, 'p{}', {age})",
            i % 5
        ));
        run(format!("INSERT INTO tag VALUES ({i}, 't{}')", i % 3));
    }
    for i in 0..people {
        let at = |n: i64| {
            if seed.is_some() {
                (i * 7 + n) % 5 % 6
            } else {
                (i + n) % 6
            }
        };
        run(format!("INSERT INTO lives VALUES ({i}, {})", at(0)));
    }
    let mut edge = 0;
    for i in 0..people {
        let others: Vec<i64> = match seed {
            None => [1, 2, 5].iter().map(|k| (i + k) % people).collect(),
            Some(_) => (0..random(4)).map(|_| random(people)).collect(),
        };
        for j in others {
            edge += 1;
            run(format!("INSERT INTO knows VALUES ({edge}, {i}, {j})"));
        }
        for n in 0..2 {
            let id = i * 2 + n;
            let author = if seed.is_some() { random(people) } else { i };
            run(format!("INSERT INTO post VALUES ({id}, {})", id % 9));
            run(format!("INSERT INTO wrote_post VALUES ({id}, {author})"));
            run(format!("INSERT INTO comment VALUES ({id}, {})", id % 4));
            run(format!("INSERT INTO wrote_comment VALUES ({id}, {author})"));
            let t = if seed.is_some() { random(people) } else { i };
            run(format!(
                "INSERT INTO post_in VALUES ({id}, {})",
                (i + n) % 6
            ));
            run(format!(
                "INSERT INTO comment_in VALUES ({id}, {})",
                (i + 2 * n) % 6
            ));
            // the replies of a post: two on every post, whatever the size of the graph
            run(format!("INSERT INTO reply VALUES ({id}, {})", id - n));
            run(format!("INSERT INTO likes VALUES ({i}, {t}, 't{}')", t % 3));
        }
    }
    run("COMMIT; ANALYZE".into());
    let prop = |name: &str, ty: &str| json!({"name": name, "column": name, "type": ty});
    let node = |table: &str, labels: Value, key: Value, properties: Value| json!({"table": table, "labels": labels, "key": key, "properties": properties});
    let edge = |rel: &str, table: &str, key: &str, from: (&str, &str), to: (&str, &str)| {
        json!({"type": rel, "kind": "junction", "table": table, "key": [key],
               "from": {"table": from.0, "columns": [from.1]},
               "to": {"table": to.0, "columns": [to.1]}, "properties": []})
    };
    let mapping = json!({
        "nodes": [
            node("person", json!(["Person"]), json!(["id"]),
                 json!([prop("id", "integer"), prop("name", "string"), prop("age", "integer")])),
            node("post", json!(["Post", "Message"]), json!(["id"]),
                 json!([prop("id", "integer"), prop("len", "integer")])),
            node("comment", json!(["Comment", "Message"]), json!(["id"]),
                 json!([prop("id", "integer"), prop("len", "integer")])),
            node("country", json!(["Country"]), json!(["id"]),
                 json!([prop("id", "integer"), prop("name", "string")])),
            node("city", json!(["City"]), json!(["id"]), json!([prop("id", "integer")])),
            node("tag", json!(["Tag"]), json!(["a", "b"]),
                 json!([prop("a", "integer"), prop("b", "string")])),
        ],
        "relationships": [
            edge("KNOWS", "knows", "id", ("person", "a"), ("person", "b")),
            edge("HAS_CREATOR", "wrote_post", "post", ("post", "post"), ("person", "person")),
            edge("HAS_CREATOR", "wrote_comment", "comment", ("comment", "comment"), ("person", "person")),
            edge("IS_LOCATED_IN", "lives", "person", ("person", "person"), ("city", "city")),
            edge("IS_LOCATED_IN", "post_in", "post", ("post", "post"), ("country", "country")),
            edge("IS_LOCATED_IN", "comment_in", "comment", ("comment", "comment"), ("country", "country")),
            edge("IS_PART_OF", "city", "id", ("city", "id"), ("country", "country")),
            edge("REPLY_OF", "reply", "comment", ("comment", "comment"), ("post", "post")),
            {"type": "LIKES", "kind": "junction", "table": "likes", "key": ["rowid"],
             "from": {"table": "person", "columns": ["person"]},
             "to": {"table": "tag", "columns": ["a", "b"]}, "properties": []},
        ],
    });
    let mut adapted = cypher::adapt(&mapping);
    cypher::prepare(&mut adapted, &db).expect("the mapping prepares");
    (db, adapted)
}

/// The SQL of `query`: as it is run, or with `whole`, with every pattern read whole.
fn sql(adapted: &cypher::Adapted, query: &str, whole: bool) -> String {
    let m = &adapted.mapping;
    let tree = syntax::parse(query).unwrap();
    let bound = resolve::resolve(query, &tree, m).unwrap_or_else(|e| panic!("{query}: {e}"));
    let planned = if whole {
        plan::plan_for_copy(query, &bound, m)
    } else {
        plan::plan(query, &bound, m)
    }
    .unwrap_or_else(|e| panic!("{query}: {e}"));
    assert!(planned.binds.is_empty(), "{query}: write the values in it");
    render::render(&planned.plan, Dialect::Sqlite)
}

/// The rows as a bag, and the virtual machine steps they took.
fn rows(db: &Connection, sql: &str) -> (Vec<String>, i32) {
    let mut statement = db.prepare(sql).unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let width = statement.column_count();
    let mut found = statement.query([]).unwrap();
    let mut out = Vec::new();
    while let Some(row) = found.next().unwrap() {
        let cells: Vec<Cell> = (0..width).map(|i| row.get(i).unwrap()).collect();
        out.push(format!("{cells:?}"));
    }
    drop(found);
    out.sort();
    (out, statement.get_status(StatementStatus::VmStep))
}

/// The loops of the query plan that read all of a node or edge table.
fn table_scans(db: &Connection, sql: &str) -> Vec<String> {
    let mut statement = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    statement
        .query_map([], |r| r.get::<_, String>(3))
        .unwrap()
        .map(Result::unwrap)
        .filter(|line| {
            line.strip_prefix("SCAN ").is_some_and(|alias| {
                alias.starts_with(['r', 'n'])
                    && alias[1..].starts_with(|c: char| c.is_ascii_digit())
            })
        })
        .collect()
}

/// Reads whose later pattern is restricted to the earlier rows.
const RESTRICTED: &[&str] = &[
    // OPTIONAL MATCH of two relationships
    "MATCH (m:Post {id: 3})-[:HAS_CREATOR]->(a:Person)-[:KNOWS]-(p) OPTIONAL MATCH (m)-[:HAS_CREATOR]->(x:Person)-[r:KNOWS]-(p) RETURN p.id, r IS NOT NULL",
    // a label on two tables
    "MATCH (m:Message {id: 3})<-[:HAS_CREATOR*0..0]-(m) OPTIONAL MATCH (m)-[:HAS_CREATOR]->(a:Person)-[r:KNOWS]-(p) RETURN m.len, a.id, p.id, r IS NULL",
    "MATCH (p:Person {id: 2})<-[:HAS_CREATOR]-(m:Message) WITH m LIMIT 100 MATCH (m)-[:HAS_CREATOR]->(a)-[:KNOWS*1..2]-(f) RETURN m.len, count(f)",
    // after WITH ... LIMIT and collect()
    "MATCH (a:Person {id: 2}) WITH a LIMIT 1 MATCH (a)-[:KNOWS*1..2]-(f)<-[:HAS_CREATOR]-(x) RETURN count(x)",
    "MATCH (a:Person {id: 2})-[:KNOWS]-(o) WITH a, collect(o.id) AS os MATCH (a)-[:KNOWS]-(f) RETURN DISTINCT size(os), f.id",
    // A lookup on a shared Message still lets KNOWS start from the creator.
    "MATCH (m:Message) MATCH (m)-[:HAS_CREATOR]->(p:Person) MATCH (m)-[:IS_LOCATED_IN]->(c:Country) WHERE m.id = 4 MATCH (p)-[:KNOWS]-(q:Person) RETURN count(q)",
    "MATCH (m:Message) MATCH (m)-[:HAS_CREATOR]->(p:Person) WHERE m.id = 4 MATCH (p)-[:KNOWS]-(q:Person) RETURN count(q)",
    // two earlier rows per key, and several per pattern: bags
    "MATCH (a:Person)-[:KNOWS]->(b) WHERE a.id IN [0, 1, 2, 3] WITH a, b LIMIT 100 OPTIONAL MATCH (b)-[:KNOWS]->(c)-[:KNOWS]->(d) RETURN a.id, b.id, c.id, d.id",
    // one relationship, two tables
    "MATCH (a:Person {id: 2}) OPTIONAL MATCH (a)-[:KNOWS]->(f) RETURN f.name, f.age",
    // WHERE inside the OPTIONAL MATCH, and several in a chain
    "MATCH (a:Person) WHERE a.age = 23 WITH a LIMIT 100 OPTIONAL MATCH (a)-[:KNOWS]-(b)-[:KNOWS]-(c) WHERE c.age > a.age OPTIONAL MATCH (c)<-[:HAS_CREATOR]-(m:Post) WHERE m.len > 2 RETURN a.id, b.id, c.id, m.id",
    // a shared variable that is null
    "MATCH (a:Person) WHERE a.id IN [2, 3, 4] WITH a LIMIT 100 OPTIONAL MATCH (a)-[:KNOWS]->(b) WHERE b.id > 5 OPTIONAL MATCH (b)-[:KNOWS]->(c)-[:KNOWS]->(d) RETURN a.id, b.id, c.id, d.id",
    // two shared variables
    "MATCH (a:Person {id: 1})-[r:KNOWS]-(b) WITH a, b, r.id AS via LIMIT 50 MATCH (a)-[:KNOWS]-(b)-[:KNOWS]-(c) RETURN DISTINCT via, b.id, c.id",
    "MATCH (a:Person)-[:KNOWS]->(b) WHERE a.id IN [0, 1, 2, 3, 4, 5] WITH a, b LIMIT 100 OPTIONAL MATCH (b)-[:KNOWS*1..2]-(a) RETURN a.id, b.id",
    // a key of two columns
    "MATCH (a:Person {id: 2})-[:LIKES]->(t:Tag) OPTIONAL MATCH (t)<-[:LIKES]-(o:Person)-[:KNOWS]->(f) RETURN t.a, t.b, o.id, f.id",
    // a UNION, and a MATCH after an OPTIONAL MATCH
    "MATCH (a:Person {id: 2}) WITH a LIMIT 1 MATCH (a)-[:KNOWS]-(f) RETURN count(f) AS id UNION ALL MATCH (a:Person {id: 3}) WITH a LIMIT 1 MATCH (a)-[:KNOWS]-(f) RETURN count(f) AS id",
    "MATCH (a:Person {id: 2}) OPTIONAL MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) MATCH (c)-[:KNOWS]-(d) RETURN DISTINCT b.id, c.id, d.id",
];

/// The shapes of LDBC SNB Interactive IS7 and IC3, with their values written in.
const SNB: &[&str] = &[
    "MATCH (m:Message {id: 4})<-[:REPLY_OF]-(c:Comment)-[:HAS_CREATOR]->(p:Person) OPTIONAL MATCH (m)-[:HAS_CREATOR]->(a:Person)-[r:KNOWS]-(p) RETURN c.id, p.id, CASE r WHEN null THEN false ELSE true END AS k ORDER BY c.id DESC, p.id",
    "MATCH (m:Message {id: 4})<-[:REPLY_OF]-(c:Comment)-[:HAS_CREATOR]->(p:Person), (m)-[:HAS_CREATOR]->(a:Person) OPTIONAL MATCH (a)-[r:KNOWS]-(p) RETURN c.id, p.id, r IS NOT NULL ORDER BY c.id DESC, p.id",
    "MATCH (countryX:Country {name: 'c1'}), (countryY:Country {name: 'c2'}), (person:Person {id: 3}) WITH person, countryX, countryY LIMIT 1 MATCH (city:City)-[:IS_PART_OF]->(country:Country) WHERE country IN [countryX, countryY] WITH person, countryX, countryY, collect(city) AS cities MATCH (person)-[:KNOWS*1..2]-(friend)-[:IS_LOCATED_IN]->(city) WHERE NOT person=friend AND NOT city IN cities WITH DISTINCT friend, countryX, countryY MATCH (friend)<-[:HAS_CREATOR]-(message), (message)-[:IS_LOCATED_IN]->(country) WHERE 100000 > message.len >= 0 AND country IN [countryX, countryY] WITH friend, CASE WHEN country=countryX THEN 1 ELSE 0 END AS messageX, CASE WHEN country=countryY THEN 1 ELSE 0 END AS messageY WITH friend, sum(messageX) AS xCount, sum(messageY) AS yCount WHERE xCount>0 AND yCount>0 RETURN friend.id, xCount, yCount, xCount + yCount AS xyCount ORDER BY xyCount DESC, friend.id ASC LIMIT 20",
];

/// Reads that stay as they were: nothing shared, or SQLite already searches from the earlier rows.
const UNCHANGED: &[&str] = &[
    // a lookup inside an OPTIONAL MATCH bounds nothing before it
    "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(t:Person {id: 2}) OPTIONAL MATCH (t)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN count(c)",
    // an IN list, a range, an equality on a column that is not unique, a large LIMIT, and a
    // node that nothing joins to the lookup: the rows may be most of a table
    "MATCH (a:Person) WHERE a.id IN [2, 3] OPTIONAL MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN count(c)",
    "MATCH (a:Person) WHERE a.id < 3 OPTIONAL MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN count(c)",
    "MATCH (a:Person) WHERE a.age = 23 OPTIONAL MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN count(c)",
    "MATCH (a:Person) WITH a LIMIT 101 OPTIONAL MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN count(c)",
    "MATCH (a:Person {id: 2}), (x:Person) OPTIONAL MATCH (x)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN count(c)",
    "MATCH (a:Person) WITH a LIMIT 100 MATCH (a)-[:KNOWS]-(f:Person) WHERE f.id = 3 RETURN DISTINCT a.id",
    // the pattern looks a value up, and starts from it
    "MATCH (a:Person {id: 2}) OPTIONAL MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c:Person {name: 'p1'}) RETURN count(c)",
    // the order of a WITH ... ORDER BY stays for what reads it, through two later patterns
    "MATCH (a:Person) WITH a ORDER BY a.name DESC, a.id DESC LIMIT 9 MATCH (a)-[:KNOWS]-(f) MATCH (a)-[:KNOWS]-(g) RETURN collect(a.id)",
    // a range leaves the earlier rows as many as the graph: the pattern is read as it was
    "MATCH (a:Person) WHERE a.age > 0 MATCH (a)-[:KNOWS]-(b) WHERE b.id > 3 RETURN count(*)",
    "MATCH (a:Person) WHERE a.age > 0 MATCH (a)-[:LIKES]->(t) RETURN count(t)",
    "MATCH (a:Person) WHERE a.age > 22 OPTIONAL MATCH (a)-[:KNOWS]->(b) WHERE b.name STARTS WITH 'p' RETURN count(b)",
    // the pattern looks a value up: it starts from there, not from the earlier rows
    "MATCH (a:Person) WHERE a.age > 0 MATCH (a)-[:KNOWS]-(b:Person {name: 'p1'}) RETURN count(*)",
    "MATCH (a:Person) WHERE a.age > 0 MATCH (a)-[:KNOWS]-(b:Person) WHERE b.name IN ['p1', 'p2'] RETURN count(*)",
    "MATCH (a:Person) WHERE a.age > 0 OPTIONAL MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c:Person {name: 'p1'}) RETURN count(c)",
    // every person narrows nothing
    "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person {name: 'p1'}) RETURN count(b)",
    "MATCH (a:Person) MATCH (a)-[:KNOWS*1..2]-(f) WHERE a.id = 2 RETURN f.id",
    "MATCH (a:Person {id: 2}) OPTIONAL MATCH (b:Person)-[:KNOWS]->(c) WHERE b.id = a.id + 1 RETURN c.id",
    "MATCH (a:Person)-[:KNOWS]->(b) MATCH (b)-[:KNOWS]->(c) RETURN count(*)",
];

#[test]
fn the_rows_are_those_of_the_patterns_read_whole() {
    for seed in 1..=12 {
        let (db, adapted) = graph(3 + seed as i64, Some(seed));
        for query in RESTRICTED.iter().chain(SNB).chain(UNCHANGED) {
            let (new, old) = (sql(&adapted, query, false), sql(&adapted, query, true));
            assert_eq!(rows(&db, &new).0, rows(&db, &old).0, "seed {seed}: {query}");
        }
    }
}

#[test]
fn the_filter_is_where_it_helps_and_nowhere_else() {
    let (_, adapted) = graph(12, None);
    for query in RESTRICTED.iter().chain(SNB) {
        let text = sql(&adapted, query, false);
        assert!(text.contains("AS MATERIALIZED"), "{query}\n{text}");
    }
    for query in UNCHANGED {
        let text = sql(&adapted, query, false);
        assert!(!text.contains("humemdb_rows"), "{query}\n{text}");
    }
}

#[test]
fn the_work_does_not_grow_with_the_graph() {
    let (small, a) = graph(100, None);
    let (large, b) = graph(1000, None);
    // Two lookups by ID, or relationship IDs used only in the result, should still
    // let the last match use both indexes on KNOWS.
    let lookups = [
        "MATCH (a:Person)<-[:HAS_CREATOR]-(m:Message) MATCH (a)-[:KNOWS]->(b:Person) WHERE b.id = 2 MATCH (m)-[:HAS_CREATOR]->(c:Person) WHERE c.id IN [1, 2] MATCH (m)-[:HAS_CREATOR]->(d:Person) WHERE d.id = 1 MATCH (d)-[:KNOWS]-(e:Person) RETURN count(e)",
        "MATCH (m:Message) WHERE m.id < 5 MATCH (m)-[:HAS_CREATOR]->(a:Person) WHERE a.id IN [1, 2] MATCH (m)-[:HAS_CREATOR]->(b:Person) WHERE b.id = 2 MATCH (b)-[:KNOWS]-(q:Person) RETURN count(q)",
        "MATCH (m:Message {id: 4}) MATCH (m)-[:HAS_CREATOR]->(p:Person)-[:KNOWS]->(q:Person) WHERE p.id = 2 MATCH (q)-[:KNOWS]-(f:Person) RETURN count(f)",
        "MATCH (a:Person {id: 1})<-[r:HAS_CREATOR]-(b:Message) MATCH (a)<-[s:HAS_CREATOR]-(c:Message) WHERE c.id = 2 MATCH (a)-[:KNOWS]-(d:Person) RETURN count(r), count(s), count(d)",
        "MATCH (m:Message {id: 4}) OPTIONAL MATCH (m)-[:HAS_CREATOR]->(p:Person)-[:KNOWS]->(q:Person) WHERE p.id = 2 MATCH (q)-[:KNOWS]-(f:Person) RETURN count(f)",
    ];
    // Two undirected patterns also give two unions, but their plain integer keys still
    // let the last pattern use the indexes on both ends of KNOWS (#1095).
    let undirected = "MATCH (a:Person {id: 1})-[:KNOWS]-(b:Person) MATCH (a)-[:KNOWS]-(c:Person) WHERE c.id = 2 MATCH (b)-[:KNOWS]-(d:Person) RETURN count(d)";
    for query in RESTRICTED[..5]
        .iter()
        .chain(SNB)
        .chain([&undirected])
        .chain(&lookups)
    {
        let text = sql(&b, query, false);
        assert_eq!(
            table_scans(&large, &text),
            Vec::<String>::new(),
            "{query}\n{text}"
        );
        let few = rows(&small, &sql(&a, query, false)).1;
        let many = rows(&large, &text).1;
        let whole = rows(&large, &sql(&b, query, true)).1;
        println!("steps {few} on 100 people, {many} on 1000, {whole} read whole: {query}");
        if std::env::var_os("SHOW").is_some() {
            for w in [true, false] {
                let t = sql(&b, query, w);
                let mut s = large.prepare(&format!("EXPLAIN QUERY PLAN {t}")).unwrap();
                let lines: Vec<String> = s
                    .query_map([], |r| r.get(3))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                println!("whole={w}\n{}\n{t}", lines.join("\n"));
            }
        }
        assert!(many < few * 2, "{query}: {few} then {many}");
    }
}

/// The table of earlier rows is computed once, however often it is read.
#[test]
fn earlier_rows_are_computed_once() {
    let (db, adapted) = graph(40, None);
    for query in RESTRICTED.iter().chain(SNB) {
        let text = sql(&adapted, query, false);
        let mut statement = db.prepare(&format!("EXPLAIN QUERY PLAN {text}")).unwrap();
        let lines: Vec<String> = statement
            .query_map([], |r| r.get(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let tables = text.matches("AS MATERIALIZED").count();
        for table in (1..=tables).map(|i| format!("MATERIALIZE humemdb_rows{i}")) {
            let times = lines.iter().filter(|l| **l == table).count();
            assert_eq!(times, 1, "{query}\n{lines:#?}");
        }
    }
}

/// SQLite expands a table of rows at every name of it, and refuses a statement that names too
/// many: a long chain of patterns is restricted only as far as that allows.
#[test]
fn a_long_chain_of_patterns_still_prepares() {
    let (db, adapted) = graph(12, None);
    for hops in ["*1..2", "*1..5", ""] {
        let mut query = "MATCH (n0:Person {id: 1})".to_owned();
        for i in 0..14 {
            let next = i + 1;
            query += &format!(" OPTIONAL MATCH (n{i})-[:KNOWS{hops}]-(n{next}:Person)");
            if hops == "*1..5" && i == 3 {
                break;
            }
        }
        query += " RETURN count(*)";
        let text = sql(&adapted, &query, false);
        db.prepare(&text).unwrap_or_else(|e| panic!("{query}: {e}"));
    }
}
