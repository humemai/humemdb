//! A path without an upper bound that starts, or ends, at a node an earlier `WITH` carried walks
//! from the carried nodes only, not from every node of the table: the same rows in the same order
//! as the walk from everywhere, the bounded form, and a plain walk in Rust.

use humemdb::{Database, Value};
use humemdb_cypher::plan::read_patterns_whole;
use rusqlite::Connection;

const PEOPLE: i64 = 9;
/// A chain, two cycles, a self loop, two ways between a pair, and a node with nothing.
const KNOWS: &[(i64, i64)] = &[
    (1, 2),
    (2, 3),
    (3, 1),
    (3, 4),
    (4, 5),
    (5, 4),
    (5, 5),
    (2, 6),
    (6, 4),
    (7, 6),
    (8, 7),
];

/// Messages: posts 1 to 3, and comments that reply to a post or to a comment.
const SCHEMA: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY);
CREATE TABLE post(id INTEGER PRIMARY KEY, at INTEGER);
CREATE TABLE comment(id INTEGER PRIMARY KEY, at INTEGER);
CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id));
CREATE TABLE wrote_post(src INTEGER PRIMARY KEY REFERENCES post(id), dst INTEGER NOT NULL REFERENCES person(id));
CREATE TABLE wrote_comment(src INTEGER PRIMARY KEY REFERENCES comment(id), dst INTEGER NOT NULL REFERENCES person(id));
CREATE TABLE on_post(src INTEGER PRIMARY KEY REFERENCES comment(id), dst INTEGER NOT NULL REFERENCES post(id));
CREATE TABLE on_comment(src INTEGER PRIMARY KEY REFERENCES comment(id), dst INTEGER NOT NULL REFERENCES comment(id));
CREATE INDEX knows_src ON knows(src); CREATE INDEX knows_dst ON knows(dst);
CREATE INDEX wrote_post_dst ON wrote_post(dst); CREATE INDEX wrote_comment_dst ON wrote_comment(dst);
CREATE INDEX on_post_dst ON on_post(dst); CREATE INDEX on_comment_dst ON on_comment(dst);
CREATE PROPERTY GRAPH g
  VERTEX TABLES (person, post LABEL post LABEL message, comment LABEL comment LABEL message)
  EDGE TABLES (
    knows SOURCE KEY (src) REFERENCES person (id) DESTINATION KEY (dst) REFERENCES person (id),
    wrote_post SOURCE KEY (src) REFERENCES post (id) DESTINATION KEY (dst) REFERENCES person (id) LABEL has_creator,
    wrote_comment SOURCE KEY (src) REFERENCES comment (id) DESTINATION KEY (dst) REFERENCES person (id) LABEL has_creator,
    on_post SOURCE KEY (src) REFERENCES comment (id) DESTINATION KEY (dst) REFERENCES post (id) LABEL reply_of,
    on_comment SOURCE KEY (src) REFERENCES comment (id) DESTINATION KEY (dst) REFERENCES comment (id) LABEL reply_of);
";

fn open(name: &str) -> (Database, std::path::PathBuf) {
    let path = std::env::temp_dir().join(format!("humemdb-carried-{}-{name}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let mut sql = String::from("BEGIN;");
    for i in 1..=PEOPLE {
        sql += &format!("INSERT INTO person VALUES ({i});");
    }
    for (a, b) in KNOWS {
        sql += &format!("INSERT INTO knows (src, dst) VALUES ({a}, {b});");
    }
    for p in 1..=3 {
        // post 1 is among the newest messages of person 1, between comments
        sql += &format!("INSERT INTO post VALUES ({p}, {});", 102 + p);
        sql += &format!("INSERT INTO wrote_post VALUES ({p}, {p});");
    }
    // comment c replies to post 1..3 (c <= 3), or to the comment three before it
    for c in 1..=12 {
        sql += &format!("INSERT INTO comment VALUES ({c}, {});", 100 + c % 5);
        sql += &format!("INSERT INTO wrote_comment VALUES ({c}, {});", 1 + c % 2);
        if c <= 3 {
            sql += &format!("INSERT INTO on_post VALUES ({c}, {c});");
        } else {
            sql += &format!("INSERT INTO on_comment VALUES ({c}, {});", c - 3);
        }
    }
    sql += "COMMIT;";
    db.execute_batch(&sql).unwrap();
    (db, path)
}

fn rows(db: &Database, query: &str) -> Vec<Vec<Value>> {
    db.cypher(query, &[])
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_values()
}

fn sorted(mut rows: Vec<Vec<Value>>) -> Vec<String> {
    let mut out: Vec<String> = rows.drain(..).map(|r| format!("{r:?}")).collect();
    out.sort();
    out
}

/// The same read with no seed limited to the earlier rows. The end a walk starts from is chosen
/// as for the limited one.
fn whole(db: &Database, query: &str) -> Vec<Vec<Value>> {
    // a text the compiler has not seen, so that it compiles again
    read_patterns_whole(true);
    let out = rows(db, &format!("{query} "));
    read_patterns_whole(false);
    out
}

/// The `(end, length)` of each path from `at` that takes no relationship twice.
fn trails(at: i64, back: bool, used: &mut Vec<usize>, out: &mut Vec<(i64, i64)>) {
    out.push((at, used.len() as i64));
    for (i, &(a, b)) in KNOWS.iter().enumerate() {
        let (from, to) = if back { (b, a) } else { (a, b) };
        if from == at && !used.contains(&i) {
            used.push(i);
            trails(to, back, used, out);
            used.pop();
        }
    }
}

/// Rows `(start, end, length)` of the plain walk from each of `starts`.
fn walked(starts: &[i64], back: bool, min: i64) -> Vec<String> {
    let mut out = Vec::new();
    for &s in starts {
        let mut found = Vec::new();
        trails(s, back, &mut Vec::new(), &mut found);
        out.extend(
            found
                .into_iter()
                .filter(|(_, d)| *d >= min)
                .map(|(e, d)| vec![Value::from(s), Value::from(e), Value::from(d)]),
        );
    }
    sorted(out)
}

/// The statement of a read, and the lines of `EXPLAIN QUERY PLAN` for it.
fn plan(db: &Database, path: &std::path::Path, query: &str) -> (String, Vec<String>) {
    let sql: Vec<String> = db
        .explain(query, &[])
        .unwrap()
        .steps
        .into_iter()
        .filter(|s| s.kind == "query")
        .filter_map(|s| s.sql)
        .collect();
    let sql = sql.join("\n");
    let run = Connection::open(path).unwrap();
    humemdb_conformance::register_functions(&run).unwrap();
    let mut statement = run.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let mut found = statement.raw_query();
    let mut lines = Vec::new();
    while let Some(row) = found.next().unwrap() {
        lines.push(row.get::<_, String>(3).unwrap());
    }
    (sql, lines)
}

/// The walks of `query` start from the earlier rows: each seed reads its node table by key.
fn assert_starts_from_the_rows(db: &Database, path: &std::path::Path, query: &str) {
    let (sql, lines) = plan(db, path, query);
    assert!(sql.contains("humemdb_rows1"), "{query}\n{sql}");
    // the first SELECT of each recursive table is its seed
    let seeds: Vec<usize> = (0..lines.len()).filter(|&i| lines[i] == "SETUP").collect();
    assert!(!seeds.is_empty(), "{query}\n{lines:#?}");
    for i in seeds {
        assert!(
            lines[i + 1].starts_with("SEARCH n") && lines[i + 1].contains("PRIMARY KEY"),
            "{query}\n{lines:#?}"
        );
    }
}

#[test]
fn a_walk_from_carried_nodes_starts_from_them_only() {
    let (db, path) = open("walk");
    // (query, the rows of a plain walk)
    let cases: Vec<(&str, Vec<String>)> = vec![
        // a carried start
        (
            "MATCH (a:person) WHERE a.id IN [2, 5] WITH a LIMIT 10 MATCH p = (a)-[:knows*]->(b:person) RETURN a.id, b.id, length(p)",
            walked(&[2, 5], false, 1),
        ),
        // a carried end, and a free start
        (
            "MATCH (a:person {id: 4}) WITH a MATCH p = (b:person)-[:knows*0..]->(a) RETURN a.id, b.id, length(p)",
            walked(&[4], true, 0),
        ),
        // the pattern written from the other side
        (
            "MATCH (a:person {id: 4}) WITH a MATCH p = (a)<-[:knows*2..]-(b:person) RETURN a.id, b.id, length(p)",
            walked(&[4], true, 2),
        ),
        // after two WITH stages
        (
            "MATCH (a:person) WITH a ORDER BY a.id DESC LIMIT 5 WITH a ORDER BY a.id LIMIT 2 MATCH p = (a)-[:knows*]->(b:person) RETURN a.id, b.id, length(p)",
            walked(&[5, 6], false, 1),
        ),
    ];
    for (query, expected) in cases {
        let got = rows(&db, query);
        assert_eq!(sorted(got.clone()), expected, "{query}");
        assert_eq!(sorted(whole(&db, query)), expected, "{query}");
        assert_starts_from_the_rows(&db, &path, query);
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn optional_match_both_ends_and_an_end_with_tests() {
    let (db, path) = open("optional");
    let cases = [
        // no path leaves the carried row with a null
        "MATCH (a:person) WHERE a.id IN [1, 9] WITH a LIMIT 10 OPTIONAL MATCH (a)-[:knows*]->(b:person) RETURN a.id, b.id",
        // both ends carried
        "MATCH (a:person {id: 1}), (b:person {id: 4}) WITH a, b MATCH p = (a)-[:knows*]->(b) RETURN a.id, b.id, length(p)",
        // the other end has a test of its own
        "MATCH (a:person {id: 1}) WITH a MATCH p = (a)-[:knows*]->(b:person) WHERE b.id > 3 RETURN a.id, b.id, length(p)",
        // two walks from the carried node in one MATCH
        "MATCH (a:person {id: 7}) WITH a MATCH (a)-[:knows*]->(b:person {id: 6}), (a)<-[:knows*]-(c:person) RETURN a.id, b.id, c.id",
        // undirected, over the cycles
        "MATCH (a:person {id: 6}) WITH a MATCH p = (a)-[:knows*0..]-(b:person {id: 7}) RETURN a.id, b.id, length(p)",
    ];
    for query in cases {
        let got = sorted(rows(&db, query));
        assert!(!got.is_empty(), "{query}");
        assert_eq!(got, sorted(whole(&db, query)), "{query}");
        // a bounded form has at most 64 branches: two walks, or an undirected one, are past it
        if query.matches('*').count() == 1 && query.contains("*]->") {
            let bounded = query.replace("*]", "*..20]").replace("*0..]", "*0..20]");
            assert_eq!(got, sorted(rows(&db, &bounded)), "{query}");
        }
    }
    assert_starts_from_the_rows(&db, &path, cases[0]);
    assert_starts_from_the_rows(&db, &path, cases[1]);
    std::fs::remove_file(path).unwrap();
}

/// LDBC IS2: a node of one of two tables, carried in an order under a `LIMIT`.
#[test]
fn a_message_of_either_table_carried_in_order() {
    let (db, path) = open("message");
    // the rows come in the order they had when the walk started from every node: here the posts
    // first, then the comments, each in the order of the WITH
    let stage = "MATCH (:person {id: 1})<-[:has_creator]-(m) WITH m, m.id AS id, m.at AS at ORDER BY at DESC, id ASC LIMIT 6 ";
    let walk = "MATCH (m)-[:reply_of*0..]->(p:post), (p)-[:has_creator]->(who) RETURN id, at, p.id, who.id";
    let query = format!("{stage}{walk}");
    let got = rows(&db, &query);
    assert_eq!(got, whole(&db, &query));
    assert_eq!(
        sorted(got.clone()),
        sorted(rows(&db, &query.replace("*0..]", "*0..8]")))
    );
    assert_eq!(got.len(), 6);
    // posts and comments are among them: comments have the ids above the posts' here
    assert!(got.iter().any(|r| r[0] == r[2]), "{got:?}");
    assert_starts_from_the_rows(&db, &path, &query);
    let ordered = rows(&db, &format!("{query} ORDER BY at DESC, id ASC"));
    assert_eq!(sorted(ordered), sorted(got));
    // of one table, the rows keep the order of the WITH
    let one = "MATCH (m:comment) WITH m ORDER BY m.at DESC, m.id LIMIT 6 MATCH (m)-[:reply_of*]->(p:post) RETURN m.at, m.id";
    let key = |r: &Vec<Value>| match (&r[0], &r[1]) {
        (Value::Integer(at), Value::Integer(id)) => (-at, *id),
        other => panic!("{other:?}"),
    };
    let got = rows(&db, one);
    assert_eq!(got.len(), 6);
    assert!(got.is_sorted_by_key(key), "{got:?}");
    assert_eq!(got, whole(&db, one));
    assert_starts_from_the_rows(&db, &path, one);
    // a second pattern after the walk
    let more = format!(
        "{stage}MATCH (m)-[:reply_of*0..]->(p:post) MATCH (p)-[:has_creator]->(who) RETURN id, at, p.id, who.id"
    );
    assert_eq!(sorted(rows(&db, &more)), sorted(whole(&db, &more)));
    // a tie under the LIMIT is broken once: the walk starts from the rows that are joined
    let tied = "MATCH (m:comment) WITH m ORDER BY m.at LIMIT 3 MATCH (m)-[:reply_of*]->(p:post) RETURN m.id, p.id";
    assert_eq!(rows(&db, tied).len(), 3);
    assert_starts_from_the_rows(&db, &path, tied);
    std::fs::remove_file(path).unwrap();
}

/// Many carried rows: SQLite could read the whole walk again for each, so the statement stays
/// as it was, and so does an end that is weighed only when its rows limit the seed.
#[test]
fn many_carried_rows_and_order_behind_a_match_are_left_as_they_were() {
    let (db, path) = open("many");
    for query in [
        "MATCH (a:person) WHERE a.id > 1 WITH a MATCH (b:person)-[:knows*]->(a) RETURN a.id, b.id",
        "MATCH (a:person) WITH a ORDER BY a.id MATCH (a)-[:knows*]->(b:person) RETURN a.id, b.id",
        "MATCH (:person {id: 1})-[:knows*]->(a) WITH a MATCH (a)-[:knows*]->(b:person) RETURN a.id, b.id",
        "MATCH (a:person {id: 1}) WITH a ORDER BY a.id MATCH (a)-[:knows]->(x) MATCH (a)-[:knows*]->(b:person) WHERE b.id > 3 RETURN x.id, b.id",
    ] {
        let (sql, _) = plan(&db, &path, query);
        assert!(!sql.contains("humemdb_rows"), "{query}\n{sql}");
        assert_eq!(
            sorted(rows(&db, query)),
            sorted(whole(&db, query)),
            "{query}"
        );
    }
    std::fs::remove_file(path).unwrap();
}
