//! A path without an upper bound that other patterns join is listed once and searched by its
//! two ends (#1093): the work, counted in SQLite's virtual machine steps, grows with the data, the
//! rows are those of the walk that is read whole for each row, and a statement that needs only
//! the first path, or none, does not list them all.
//!
//! `HUMEMDB_WALK_SEED` and `HUMEMDB_WALK_ROUNDS` set a long run of the random comparison: a round
//! is one graph and 25 reads, each with and without `ANALYZE`.

use humemdb::{Database, Options};
use humemdb_cypher::mapping::{
    End, Mapping, NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};
use humemdb_cypher::plan::read_patterns_whole;
use rusqlite::types::Value as Cell;
use rusqlite::{Connection, StatementStatus};
use std::sync::atomic::{AtomicU32, Ordering};

struct Db {
    db: Database,
    path: std::path::PathBuf,
}

impl Drop for Db {
    fn drop(&mut self) {
        for end in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{end}", self.path.display()));
        }
    }
}

/// A relationship of [`mapping`]: `(type, table, [column of the start, node table there],
/// [column of the end, node table there])`.
type Edge<'a> = (&'a str, &'a str, [&'a str; 2], [&'a str; 2]);

/// The mapping of the tables at `path` that gives `nodes`, as `(table, labels)`, and `edges`: a
/// node table with several labels, and a relationship that no key of its table says, which only a
/// mapping given at open can express. Each column is a property of its table.
fn mapping(path: &std::path::Path, nodes: &[(&str, &[&str])], edges: &[Edge]) -> Mapping {
    let db = Connection::open(path).unwrap();
    // the columns of a table: name, declared type, and place in the primary key
    let columns = |table: &str| -> Vec<(String, String, i64)> {
        db.prepare("SELECT name, type, pk FROM pragma_table_info(?1)")
            .unwrap()
            .query_map([table], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    let properties = |table: &str| -> Vec<Property> {
        columns(table)
            .into_iter()
            .map(|(name, declared, _)| Property {
                column: name.clone(),
                value_type: ValueType::from_declared(&declared),
                name,
            })
            .collect()
    };
    let key = |table: &str| -> Vec<String> {
        let mut key: Vec<_> = columns(table).into_iter().filter(|c| c.2 > 0).collect();
        key.sort_by_key(|c| c.2);
        key.into_iter().map(|c| c.0).collect()
    };
    let enforced = |table: &str, end: [&str; 2]| -> bool {
        let sql = "SELECT count(*) FROM pragma_foreign_key_list(?1) \
                   WHERE \"from\" = ?2 AND \"table\" = ?3";
        let found: i64 = db
            .query_row(sql, [table, end[0], end[1]], |r| r.get(0))
            .unwrap();
        found > 0
    };
    let end = |[column, table]: [&str; 2]| End {
        table: table.into(),
        columns: vec![column.into()],
        referenced: key(table),
    };
    Mapping {
        nodes: nodes
            .iter()
            .map(|(table, labels)| NodeSource {
                labels: labels.iter().map(|l| (*l).into()).collect(),
                table: (*table).into(),
                key: key(table),
                properties: properties(table),
            })
            .collect(),
        relationships: edges
            .iter()
            .map(|&(rel_type, table, from, to)| {
                // a column of a node table that refers from its own row
                let own = from[1] == table && key(table) == [from[0]];
                RelationshipSource {
                    rel_type: rel_type.into(),
                    origin: if own {
                        RelationshipOrigin::ForeignKey {
                            table: table.into(),
                        }
                    } else {
                        RelationshipOrigin::Table {
                            table: table.into(),
                            key: key(table),
                        }
                    },
                    from: end(from),
                    to: end(to),
                    properties: if own { Vec::new() } else { properties(table) },
                    enforced: (own || enforced(table, from)) && enforced(table, to),
                }
            })
            .collect(),
        ..Mapping::default()
    }
}

/// The node tables and the relationships of a schema.
struct Graph {
    nodes: &'static [(&'static str, &'static [&'static str])],
    edges: &'static [Edge<'static>],
}

fn open(name: &str, schema: &str, graph: &Graph) -> Db {
    // tests run at the same time, and two of them may ask for one name
    static OPENED: AtomicU32 = AtomicU32::new(0);
    let nth = OPENED.fetch_add(1, Ordering::Relaxed);
    let file = format!("humemdb-byends-{}-{nth}-{name}", std::process::id());
    let path = std::env::temp_dir().join(file);
    let _ = std::fs::remove_file(&path);
    Database::open(&path)
        .unwrap()
        .execute_batch(schema)
        .unwrap();
    let options = Options::with_mapping(mapping(&path, graph.nodes, graph.edges));
    let db = Database::open_with(&path, options).unwrap();
    Db { db, path }
}

/// The SQL of a read whose parameters are all literals; `whole` gives the form that reads the
/// walk again for each row.
fn sql(db: &Database, query: &str, whole: bool) -> String {
    read_patterns_whole(whole);
    // a text the compiler has not seen, so that it compiles again
    let text = format!("{query}{}", if whole { " " } else { "" });
    let explained = db.explain(&text, &[]);
    read_patterns_whole(false);
    let steps = explained.unwrap_or_else(|e| panic!("{query}: {e}")).steps;
    let step = steps.into_iter().rfind(|s| s.kind == "query").unwrap();
    step.sql.unwrap()
}

/// The rows, sorted, and the virtual machine steps; `None` when it takes more than `most`.
fn run(d: &Db, sql: &str, most: i64) -> Option<(Vec<String>, i64)> {
    let mut db = Connection::open(&d.path).unwrap();
    humemdb_conformance::register_functions(&db).unwrap();
    let mut left = most / 1000;
    db.progress_handler(
        1000,
        Some(move || {
            left -= 1;
            left < 0
        }),
    )
    .unwrap();
    let mut statement = db.prepare(sql).unwrap();
    let width = statement.column_count();
    let mut found = statement.raw_query();
    let mut out = Vec::new();
    loop {
        match found.next() {
            Ok(Some(row)) => {
                let cells: Vec<Cell> = (0..width).map(|i| row.get(i).unwrap()).collect();
                out.push(format!("{cells:?}"));
            }
            Ok(None) => break,
            Err(e) if e.to_string().contains("interrupted") => return None,
            Err(e) => panic!("{e}\n{sql}"),
        }
    }
    drop(found);
    out.sort();
    Some((out, statement.get_status(StatementStatus::VmStep).into()))
}

const NO_END: i64 = 2_000_000_000;

/// The two forms of a read give the same rows; the steps of the new one, and of the old one.
fn compare(d: &Db, query: &str) -> (i64, i64) {
    let (new, steps) = run(d, &sql(&d.db, query, false), NO_END).unwrap();
    let (old, before) = run(d, &sql(&d.db, query, true), NO_END).unwrap();
    assert!(!old.is_empty(), "{query}");
    assert_eq!(new, old, "{query}");
    (steps, before)
}

const FORUMS_GRAPH: Graph = Graph {
    nodes: &[
        ("person", &["person"]),
        ("forum", &["forum"]),
        ("tag", &["tag"]),
        ("post", &["post", "message"]),
        ("comment", &["comment", "message"]),
    ],
    edges: &[
        ("wrote", "post", ["id", "post"], ["author", "person"]),
        ("owned", "forum", ["id", "forum"], ["owner", "person"]),
        ("inside", "post", ["id", "post"], ["forum", "forum"]),
        ("has_tag", "has_tag", ["src", "comment"], ["dst", "tag"]),
        ("reply_of", "comment", ["id", "comment"], ["post", "post"]),
        (
            "reply_of",
            "comment",
            ["id", "comment"],
            ["comment", "comment"],
        ),
    ],
};

const FORUMS: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, country TEXT);
CREATE TABLE forum(id INTEGER PRIMARY KEY, owner INTEGER NOT NULL REFERENCES person(id));
CREATE TABLE tag(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE post(id INTEGER PRIMARY KEY, author INTEGER NOT NULL REFERENCES person(id), forum INTEGER NOT NULL REFERENCES forum(id));
CREATE TABLE comment(id INTEGER PRIMARY KEY, post INTEGER REFERENCES post(id), comment INTEGER REFERENCES comment(id));
CREATE TABLE has_tag(src INTEGER NOT NULL REFERENCES comment(id), dst INTEGER NOT NULL REFERENCES tag(id), PRIMARY KEY(src, dst));
CREATE INDEX post_author ON post(author); CREATE INDEX post_forum ON post(forum);
CREATE INDEX forum_owner ON forum(owner); CREATE INDEX has_tag_dst ON has_tag(dst);
CREATE INDEX comment_post ON comment(post); CREATE INDEX comment_comment ON comment(comment);
";

/// 10 persons, a forum for every 10 posts, and under each post a chain of 3 comments.
fn forums(posts: i64) -> Db {
    let d = open(&format!("forums{posts}"), FORUMS, &FORUMS_GRAPH);
    let to = |n: i64| {
        format!("WITH RECURSIVE i(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM i WHERE i + 1 < {n})")
    };
    d.db.execute_batch(&format!(
        "INSERT INTO person {} SELECT i, 'c' || (i % 5) FROM i;
         INSERT INTO tag {} SELECT i, 't' || i FROM i;
         INSERT INTO forum {} SELECT i, i % 10 FROM i;
         INSERT INTO post {} SELECT i, i % 10, i / 10 FROM i;
         INSERT INTO comment {} SELECT i, iif(i % 3 = 0, i / 3, NULL), iif(i % 3 = 0, NULL, i - 1) FROM i;
         INSERT INTO has_tag {} SELECT i, i % 7 FROM i;
         ANALYZE;",
        to(10),
        to(7),
        to(posts / 10),
        to(posts),
        to(3 * posts),
        to(3 * posts),
    ))
    .unwrap();
    d
}

/// Ten tagged comments, each at the end of a three-comment chain (#1094).
#[test]
fn a_walk_starts_from_the_comments_with_the_rare_tag() {
    let schema = FORUMS.replace("name TEXT", "name TEXT UNIQUE");
    let mut steps = Vec::new();
    for posts in [1000, 4000, 16000] {
        let d = open("rare", &schema, &FORUMS_GRAPH);
        d.db.execute_batch(&format!(
            "INSERT INTO person VALUES (1, 'c');
             INSERT INTO forum VALUES (1, 1);
             INSERT INTO tag VALUES (1, 'rare');
             WITH RECURSIVE i(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM i WHERE n + 1 < {posts})
             INSERT INTO post SELECT n, 1, 1 FROM i;
             WITH RECURSIVE i(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM i WHERE n + 1 < {posts} * 3)
             INSERT INTO comment SELECT n, iif(n % 3 = 0, n / 3, NULL), iif(n % 3 = 0, NULL, n - 1) FROM i;
             INSERT INTO has_tag SELECT id, 1 FROM comment WHERE id < 30 AND id % 3 = 2;"
        ))
        .unwrap();
        let query = "MATCH (c:comment)-[:has_tag]->(:tag {name: 'rare'}), (c)-[:reply_of*]->(p:post) RETURN count(*) AS n";
        let statement = sql(&d.db, query, false).replace("?1", "'rare'");
        assert!(statement.contains(" IN (SELECT "), "{statement}");
        let (rows, count) = run(&d, &statement, NO_END).unwrap();
        assert_eq!(rows, ["[Integer(10)]"]);
        println!("{} comments: {count} steps", 3 * posts);
        steps.push(count);
    }
    assert!(steps[2] < 2 * steps[0], "{steps:?}");
}

#[test]
fn the_neighbour_can_be_at_either_end_and_the_join_keeps_duplicates() {
    let d = forums(10);
    d.db.execute_batch(
        "UPDATE tag SET name = 't1' WHERE id = 2; INSERT INTO has_tag VALUES (1, 2);",
    )
    .unwrap();
    for walk in [
        "(c:comment)-[:reply_of*]->(p:post)",
        "(p:post)<-[:reply_of*]-(c:comment)",
    ] {
        let query =
            format!("MATCH {walk}, (t:tag)<-[:has_tag]-(c) WHERE t.id = $tag RETURN count(*) AS n");
        let rows =
            d.db.cypher(&query, &[("tag", 1.into())])
                .unwrap()
                .to_values();
        assert_eq!(rows, [[humemdb::Value::Integer(5)]]);
        let query = format!(
            "MATCH {walk}, (t:tag)<-[:has_tag]-(c) WHERE t.name = 't1' RETURN count(*) AS n"
        );
        let (rows, _) = run(&d, &sql(&d.db, &query, false), NO_END).unwrap();
        assert_eq!(rows, ["[Integer(10)]"]);
    }
}

#[test]
fn a_popular_tag_does_not_reverse_a_walk_from_one_post() {
    let d = forums(1);
    d.db.execute_batch(
        "DELETE FROM has_tag;
         INSERT INTO has_tag SELECT id, 1 FROM comment;",
    )
    .unwrap();
    let q = "MATCH (p:post)<-[:reply_of*]-(c:comment), (c)-[:has_tag]->(:tag {id: 1}) RETURN count(*) AS n";
    let statement = sql(&d.db, q, false);
    let seed = statement
        .rsplit("WITH RECURSIVE")
        .next()
        .unwrap()
        .split("UNION ALL")
        .next()
        .unwrap();
    assert!(seed.contains("FROM \"post\""), "{seed}");
    assert_eq!(run(&d, &statement, NO_END).unwrap().0, ["[Integer(3)]"]);
}

#[test]
fn the_walk_prefers_a_carried_or_filtered_end_to_a_neighbour() {
    let d = forums(10);
    d.db.execute_batch(
        "DELETE FROM has_tag; UPDATE tag SET name = 'popular' WHERE id = 1;
        INSERT INTO has_tag SELECT id, 1 FROM comment;
        CREATE UNIQUE INDEX tag_name ON tag(name);",
    )
    .unwrap();
    for query in [
        "MATCH (p:post {id: 1}) WITH p MATCH (c:comment)-[:reply_of*]->(p), (c)-[:has_tag]->(:tag {name: 'popular'}) RETURN count(*) AS n",
        "MATCH (c:comment)-[:reply_of*]->(p:post), (c)-[:has_tag]->(:tag {name: 'popular'}) WHERE p.id < 2 RETURN count(*) AS n",
        "MATCH (c:comment)-[:reply_of*]->(p:post), (c)-[:has_tag]->(:tag {name: 'popular'}) WHERE p.id IN [1] RETURN count(*) AS n",
    ] {
        let statement = sql(&d.db, query, false);
        let seed = statement
            .split("WITH RECURSIVE")
            .last()
            .unwrap()
            .split("UNION ALL")
            .next()
            .unwrap();
        assert!(seed.contains("FROM \"post\""), "{seed}");
        let count = if query.contains(" < 2") { 6 } else { 3 };
        assert_eq!(
            run(&d, &statement, NO_END).unwrap().0,
            [format!("[Integer({count})]")]
        );
    }
}

#[test]
fn two_walks_can_share_a_neighbour_without_disabling_join_pruning() {
    let d = forums(10);
    let query = "MATCH (c:comment)-[:has_tag]->(:tag {id: 1}), (c)-[:reply_of*0..]->(x:comment), (c)-[:reply_of*0..]->(y:comment) RETURN count(*) AS n";
    let statement = sql(&d.db, query, false);
    assert_eq!(statement.matches(" IN (SELECT ").count(), 2);
    assert!(!statement.contains(" JOIN \"post\" AS"), "{statement}");
    assert_eq!(run(&d, &statement, NO_END).unwrap().0, ["[Integer(17)]"]);
}

#[test]
fn the_neighbour_lookup_needs_an_index_and_unique_edge_pairs() {
    let query = "MATCH (c:comment)-[:reply_of*]->(p:post), (c)-[:has_tag]->(:tag {id: 1}) RETURN count(*) AS n";
    // The index of the reverse end holds both ends.
    let d = open(
        "indexed",
        &FORUMS.replace("has_tag(dst)", "has_tag(dst, src)"),
        &FORUMS_GRAPH,
    );
    assert!(sql(&d.db, query, false).contains(" IN (SELECT "));
    d.db.execute_batch("DROP INDEX has_tag_dst;").unwrap();
    assert!(!sql(&d.db, query, false).contains(" IN (SELECT "));
    d.db.execute_batch("CREATE INDEX partial_tag ON has_tag(dst) WHERE dst > 5;")
        .unwrap();
    assert!(!sql(&d.db, query, false).contains(" IN (SELECT "));

    d.db.execute_batch("CREATE INDEX other_order ON has_tag(dst COLLATE NOCASE);")
        .unwrap();
    assert!(!sql(&d.db, query, false).contains(" IN (SELECT "));

    for schema in [
        FORUMS.replace("PRIMARY KEY(src, dst)", "id INTEGER PRIMARY KEY"),
        FORUMS.replace("dst INTEGER", "dst TEXT"),
    ] {
        let d = open("fallback", &schema, &FORUMS_GRAPH);
        let statement = sql(&d.db, query, false);
        assert!(!statement.contains(" IN (SELECT "), "{statement}");
    }
}

#[test]
fn a_foreign_key_is_not_a_unique_lookup() {
    let d = forums(10);
    let query = "MATCH (c:comment)-[:reply_of*]->(p:post), (p)-[:inside]->(:forum {owner: 0}) RETURN count(*) AS n";
    let statement = sql(&d.db, query, false);
    assert!(!statement.contains(" IN (SELECT "), "{statement}");
    assert_eq!(run(&d, &statement, NO_END).unwrap().0, ["[Integer(30)]"]);
}

const THREADS_GRAPH: Graph = Graph {
    nodes: &[
        ("person", &["person"]),
        ("post", &["post", "message"]),
        ("comment", &["comment", "message"]),
    ],
    edges: &[
        ("wrote", "post", ["id", "post"], ["author", "person"]),
        ("reply_of", "comment", ["id", "comment"], ["post", "post"]),
        (
            "reply_of",
            "comment",
            ["id", "comment"],
            ["comment", "comment"],
        ),
    ],
};

const THREADS: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY);
CREATE TABLE post(id INTEGER PRIMARY KEY, author INTEGER NOT NULL REFERENCES person(id));
CREATE TABLE comment(id INTEGER PRIMARY KEY, post INTEGER REFERENCES post(id), comment INTEGER REFERENCES comment(id));
CREATE INDEX post_author ON post(author);
CREATE INDEX comment_post ON comment(post); CREATE INDEX comment_comment ON comment(comment);
";

/// The same threads with no forums and tags.
fn threads(posts: i64) -> Db {
    let d = open(&format!("threads{posts}"), THREADS, &THREADS_GRAPH);
    let mut sql = String::from("BEGIN;");
    for i in 0..10 {
        sql += &format!("INSERT INTO person VALUES ({i});");
    }
    for i in 0..posts {
        sql += &format!("INSERT INTO post VALUES ({i}, {});", i % 10);
        let c = 3 * i;
        sql += &format!(
            "INSERT INTO comment VALUES ({c}, {i}, NULL), ({}, NULL, {c}), ({}, NULL, {});",
            c + 1,
            c + 2,
            c + 1
        );
    }
    d.db.execute_batch(&(sql + "COMMIT;")).unwrap();
    d
}

/// Twice the data costs about twice the steps, and not four times.
fn assert_grows_with_the_data(make: fn(i64) -> Db, query: &str) {
    let steps = [250, 500, 1000].map(|posts| compare(&make(posts), query));
    println!("{steps:?} {query}");
    for pair in steps.windows(2) {
        assert!(2 * pair[1].0 < 5 * pair[0].0, "{steps:?} {query}");
    }
    assert!(3 * steps[2].0 < steps[2].1, "{steps:?} {query}");
}

/// LDBC BI9.
#[test]
fn the_steps_of_a_walk_beside_its_author_grow_with_the_data() {
    let query = "MATCH (who:person)<-[:wrote]-(p:post)<-[:reply_of*0..]-(m:message) RETURN who.id AS who, count(DISTINCT m) AS messages";
    assert_grows_with_the_data(threads, query);
}

/// LDBC BI3: both ends of the walk are joined to more of the pattern.
#[test]
fn the_steps_of_a_walk_between_two_patterns_grow_with_the_data() {
    let query = "MATCH (who:person {country: 'c1'})<-[:owned]-(f:forum)<-[:inside]-(p:post)<-[:reply_of*0..]-(m:message)-[:has_tag]->(t:tag {name: 't2'}) RETURN f.id AS forum, who.id AS who, count(DISTINCT m) AS messages ORDER BY messages DESC, forum LIMIT 20";
    assert_grows_with_the_data(forums, query);
}

const PEOPLE_GRAPH: Graph = Graph {
    nodes: &[("person", &["person"])],
    edges: &[("knows", "knows", ["src", "person"], ["dst", "person"])],
};

const PEOPLE: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY);
CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id));
CREATE INDEX knows_src ON knows(src);
INSERT INTO person VALUES (1), (2), (3), (4), (5), (6), (7), (8);
INSERT INTO knows (src, dst) SELECT a.id, b.id FROM person a, person b WHERE a.id <> b.id;
";

/// 8 persons who all know each other have more paths than any test could list: a statement that
/// needs the first path only stops there, and one that may stop is compiled as it was.
#[test]
fn a_statement_that_needs_one_path_stops_there() {
    let d = open("dense", PEOPLE, &PEOPLE_GRAPH);
    for query in [
        "MATCH (:person {id: 1})-[:knows*]->(b:person) RETURN b.id AS id LIMIT 1",
        "MATCH (a:person {id: 1}) WHERE EXISTS { (a)-[:knows*]->(:person {id: 2}) } RETURN a.id AS id",
    ] {
        let found = run(&d, &sql(&d.db, query, false), 20_000);
        let (rows, _) = found.unwrap_or_else(|| panic!("reads on after the first path: {query}"));
        assert_eq!(rows.len(), 1, "{query}");
    }
    let d = open("forms", NAMED, &NAMED_GRAPH);
    let walk = "MATCH (a:person {id: 1})-[:knows]->(c:person)-[:works_for*]->(b:person)";
    for (rest, by_ends) in [
        ("RETURN b.id AS id LIMIT 1", false),
        // the sort key has one value, so SQLite sorts nothing
        ("RETURN a.id AS a, b.id AS id ORDER BY a LIMIT 1", false),
        // the LIMIT comes before the aggregation
        ("WITH b LIMIT 2 RETURN count(b) AS n", false),
        // SQLite may read the first row only
        ("RETURN min(a.id) AS n", false),
        ("RETURN min(a.id) AS n, min(a.id) + 1 AS m", false),
        // the count belongs to a SELECT of its own
        ("RETURN min(a.id) + COUNT { (:person) } AS n", false),
        ("RETURN min(a.id) AS n, count(b) AS m", true),
        ("RETURN a.id AS a, count(b) AS n LIMIT 1", true),
        ("RETURN count(b) AS n", true),
        ("RETURN b.id AS id ORDER BY id", true),
    ] {
        let query = format!("{walk} {rest}");
        let same = sql(&d.db, &query, false) == sql(&d.db, &query, true);
        assert_eq!(!same, by_ends, "{query}");
        // people know any number of others: the paths could be too many to list
        let query = query.replace("works_for*", "knows*");
        assert_eq!(
            sql(&d.db, &query, false),
            sql(&d.db, &query, true),
            "{query}"
        );
    }
}

/// LDBC BI17 in short: two walks, each with patterns at both ends, and tests after them.
#[test]
fn two_walks_in_one_pattern_are_each_searched() {
    let query = "MATCH (t:tag {name: 't2'}), (t)<-[:has_tag]-(m:comment)-[:reply_of*0..]->(p:post)-[:inside]->(f:forum)-[:owned]->(who:person)<-[:wrote]-(q:post)<-[:reply_of*0..]-(n:comment)-[:has_tag]->(t) MATCH (q)-[:inside]->(g:forum) WHERE n.id > m.id AND f.id <> g.id RETURN who.id AS who, count(DISTINCT n) AS n";
    let (new, old) = compare(&forums(250), query);
    println!("{new} {old} {query}");
    assert!(5 * new < old, "{new} {old}");
}

const STAR_GRAPH: Graph = Graph {
    nodes: &[("person", &["person"])],
    edges: &[
        ("knows", "knows", ["src", "person"], ["dst", "person"]),
        ("works_for", "person", ["id", "person"], ["boss", "person"]),
    ],
};

const STAR: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, boss INTEGER REFERENCES person(id));
CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id));
CREATE INDEX knows_src ON knows(src); CREATE INDEX person_boss ON person(boss);
";

const NAMED_GRAPH: Graph = Graph {
    nodes: &[("person", &["person"]), ("post", &["post"])],
    edges: &[
        ("knows", "knows", ["src", "person"], ["dst", "person"]),
        ("works_for", "person", ["id", "person"], ["boss", "person"]),
        ("wrote", "post", ["author", "person"], ["id", "post"]),
    ],
};

const NAMED: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, boss INTEGER REFERENCES person(id));
CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id));
CREATE TABLE post(id INTEGER PRIMARY KEY, day INTEGER, author INTEGER NOT NULL REFERENCES person(id));
CREATE INDEX knows_src ON knows(src); CREATE INDEX knows_dst ON knows(dst);
CREATE INDEX person_boss ON person(boss); CREATE INDEX post_author ON post(author);
";

/// A relationship fixes the start to one node, the centre of a star. SQLite may read the other
/// end before the walk, and must then not read every path for each of its rows.
#[test]
fn the_steps_of_a_walk_from_one_node_grow_with_its_paths() {
    let stars = [400, 800].map(|n| {
        let d = open(&format!("star{n}"), STAR, &STAR_GRAPH);
        let mut sql = format!("BEGIN; INSERT INTO person(id) VALUES (0), ({n});");
        sql += &format!("INSERT INTO knows VALUES (0, {n}, 0);");
        for i in 1..n {
            sql += &format!("INSERT INTO person VALUES ({i}, 0);");
            sql += &format!("INSERT INTO knows VALUES ({i}, 0, {i});");
        }
        d.db.execute_batch(&(sql + "COMMIT;")).unwrap();
        d
    });
    for query in [
        "MATCH ()-[r:knows {id: 0}]->(s:person)-[:knows*]->(b:person) RETURN count(*) AS n",
        "MATCH ()-[r:knows {id: 0}]->(s:person)<-[:works_for*]-(b:person) RETURN count(*) AS n",
    ] {
        let steps = [compare(&stars[0], query), compare(&stars[1], query)];
        println!("{steps:?} {query}");
        assert!(2 * steps[1].0 < 5 * steps[0].0, "{steps:?} {query}");
        assert!(steps[1].0 < 2 * steps[1].1, "{steps:?} {query}");
    }
}

/// A filter of a later clause leaves no end node: SQLite still reads that before the walk, which
/// on this graph has more paths than a test can wait for.
#[test]
fn a_filter_after_the_walk_is_still_read_before_it() {
    let d = open("reject", NAMED, &NAMED_GRAPH);
    d.db.execute_batch(
        "INSERT INTO person(id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e'), (6, 'f'), (7, 'g'), (8, 'h');
         INSERT INTO knows (src, dst) SELECT a.id, b.id FROM person a, person b WHERE a.id <> b.id AND a.id < 7 AND b.id < 7;
         INSERT INTO post VALUES (1, 1, 1), (2, 2, 2);",
    )
    .unwrap();
    // a line of 200 more people: 20,000 paths
    for i in 10..210 {
        let boss = if i == 10 {
            "NULL".to_owned()
        } else {
            (i - 1).to_string()
        };
        d.db.execute_batch(&format!("INSERT INTO person VALUES ({i}, 'z', {boss});"))
            .unwrap();
    }
    d.db.execute_batch("ANALYZE").unwrap();
    for query in [
        "MATCH (a:person)-[:knows*]->(b:person) WITH b WHERE b.name = 'missing' RETURN count(*) AS n",
        "MATCH (a:person)-[:works_for*]->(b:person) WITH b WHERE b.name = 'missing' RETURN count(*) AS n",
    ] {
        let (old, _) = run(&d, &sql(&d.db, query, true), 20_000).expect(query);
        let new = run(&d, &sql(&d.db, query, false), 20_000);
        let (new, _) = new.unwrap_or_else(|| panic!("lists the walk: {query}"));
        assert_eq!(new, old, "{query}");
    }
}

/// A unique column is no proof of one relationship per node where the join to the node compares
/// over two types or without case: '1' and '01' are two texts, and both refer to the integer 1.
#[test]
fn a_unique_column_that_joins_one_node_twice_keeps_the_old_form() {
    for (key, src, dst, by_ends) in [
        ("INTEGER", "INTEGER", "INTEGER", true),
        ("TEXT", "TEXT", "TEXT", true),
        ("INTEGER", "TEXT", "INTEGER", false),
        ("INTEGER", "INTEGER", "TEXT", false),
        ("TEXT", "TEXT COLLATE NOCASE", "TEXT", false),
        ("TEXT COLLATE NOCASE", "TEXT", "TEXT COLLATE NOCASE", false),
    ] {
        let d = open(
            "exact",
            &format!(
                "CREATE TABLE n(id {key} NOT NULL PRIMARY KEY);
                 CREATE TABLE up(id INTEGER PRIMARY KEY, src {src} UNIQUE REFERENCES n(id), dst {dst} REFERENCES n(id));"
            ),
            &Graph {
                nodes: &[("n", &["n"])],
                edges: &[("up", "up", ["src", "n"], ["dst", "n"])],
            },
        );
        let query = "MATCH (a:n)-[:up*]->(b:n) RETURN count(*) AS n";
        let same = sql(&d.db, query, false) == sql(&d.db, query, true);
        assert_eq!(!same, by_ends, "{key} from {src} to {dst}");
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n.max(1) as u64) as usize
    }
    fn pick(&mut self, xs: &[&str]) -> String {
        xs[self.next(xs.len())].to_owned()
    }
}

/// People who know each other (none, a few, a star, or everyone, which no walk could list), who
/// have a boss each or none (trees, chains, and cycles), and who wrote posts.
fn random_graph(rng: &mut Rng, name: &str) -> (Db, usize) {
    let shape = rng.next(4);
    let people = match shape {
        3 => 5 + rng.next(5),
        _ => [6, 20, 60, 200][rng.next(4)],
    };
    let d = open(name, NAMED, &NAMED_GRAPH);
    let mut sql = String::from("BEGIN;");
    let (mut knows, mut bosses) = (Vec::new(), String::new());
    for i in 0..people {
        let boss = match rng.next(8) {
            0 => "NULL".to_owned(),
            1 => rng.next(people).to_string(),
            _ => rng.next(i + 1).to_string(),
        };
        sql += &format!(
            "INSERT INTO person VALUES ({i}, 'n{}', NULL);",
            rng.next(1 + people / 3)
        );
        bosses += &format!("UPDATE person SET boss = {boss} WHERE id = {i};");
        match shape {
            0 if i > 0 && rng.next(3) > 0 => knows.push((rng.next(i), i)),
            1 if i > 0 => knows.push((0, i)),
            2 => knows.push((i, rng.next(people))),
            3 => knows.extend((0..people).filter(|j| *j != i).map(|j| (i, j))),
            _ => {}
        }
    }
    sql += &bosses;
    for (a, b) in knows {
        sql += &format!("INSERT INTO knows (src, dst) VALUES ({a}, {b});");
    }
    for i in 0..people * rng.next(5) {
        let by = rng.next(people);
        sql += &format!("INSERT INTO post VALUES ({i}, {}, {by});", rng.next(9));
    }
    d.db.execute_batch(&(sql + "COMMIT;")).unwrap();
    (d, people)
}

fn random_test(rng: &mut Rng, v: &str, people: usize) -> String {
    let n = rng.next(people + 1);
    match rng.next(6) {
        0 | 1 => format!("{v}.id = {n}"),
        2 => format!("{v}.id < {n}"),
        3 => format!("{v}.name = 'missing'"),
        4 => format!("{v}.name = 'n{}'", rng.next(4)),
        _ => format!("{v}.id IN [{n}, 1]"),
    }
}

fn random_read(rng: &mut Rng, people: usize) -> String {
    let low = rng.pick(&["*", "*0..", "*2.."]);
    let walk = |rng: &mut Rng, to: &str| match rng.next(5) {
        0 | 1 => format!("-[:works_for{low}]->({to}:person)"),
        2 => format!("<-[:works_for{low}]-({to}:person)"),
        3 => format!("-[:knows{low}]->({to}:person)"),
        _ => format!("<-[:knows{low}]-({to}:person)"),
    };
    let before = match rng.next(7) {
        0 => String::new(),
        1 | 2 => "(p:post)<-[:wrote]-".to_owned(),
        3 => format!("(p:post {{id: {}}})<-[:wrote]-", rng.next(people)),
        4 => format!("()-[:knows {{id: {}}}]->", rng.next(people)),
        5 => "(:post)<-[:wrote]-(:person)-[:works_for]->".to_owned(),
        _ => "(:person)-[:knows]->".to_owned(),
    };
    let mut text = format!("MATCH {before}(a:person){}", walk(rng, "b"));
    text += &match rng.next(6) {
        0 => "-[:wrote]->(q:post)".to_owned(),
        1 => format!("-[:wrote]->(q:post {{day: {}}})", rng.next(12)),
        2 => "-[:works_for]->(c:person)".to_owned(),
        3 if people <= 20 => walk(rng, "c"),
        _ => String::new(),
    };
    let tests: Vec<String> = ["a", "b"]
        .iter()
        .flat_map(|v| (rng.next(3) == 0).then(|| random_test(rng, v, people)))
        .collect();
    if !tests.is_empty() {
        text += &format!(" WHERE {}", tests.join(" AND "));
    }
    match rng.next(6) {
        0 | 1 => {
            let v = rng.pick(&["a", "b"]);
            text += &format!(" WITH a, b WHERE {}", random_test(rng, &v, people));
        }
        2 => {
            let v = rng.pick(&["a", "b"]);
            text += &format!(" MATCH ({v})-[:wrote]->(z:post)");
            if rng.next(2) == 0 {
                text += &format!(" WHERE z.day = {}", rng.next(12));
            }
        }
        3 => text += &format!(" WITH a, b WHERE a.id + b.id = {}", rng.next(2 * people)),
        _ => {}
    }
    text + &rng.pick(&[
        " RETURN count(*) AS n",
        " RETURN a.id AS a, count(DISTINCT b) AS n",
        " RETURN a.id AS a, b.id AS b",
        " RETURN DISTINCT b.id AS b ORDER BY b",
        " RETURN min(a.id) AS n",
        " RETURN max(b.id) + COUNT { (:post) } AS n",
        " RETURN min(a.id) AS n, max(b.id) AS m",
        " RETURN b.name AS name, min(a.id) AS n",
    ])
}

/// Random graphs and reads: the rows of the earlier form, and at most three times its steps, the
/// steps to list every path once for each walk, and a constant: SQLite may test a filter
/// that leaves no row after it has listed the walk, and tested it before.
#[test]
fn the_rows_and_the_work_are_those_of_the_walk_read_for_each_row() {
    let env = |name: &str, default: u64| -> u64 {
        std::env::var(name).map_or(default, |v| v.parse().unwrap())
    };
    let first = env("HUMEMDB_WALK_SEED", 1);
    let rounds = env("HUMEMDB_WALK_ROUNDS", 12);
    const MOST: i64 = 3_000_000;
    const SLACK: i64 = 5_000;
    let (mut compared, mut long, mut same) = (0, 0, 0);
    let mut worst = (0.0, String::new());
    let (mut over, mut most) = (0, 0);
    let mut failures = Vec::new();
    for seed in first..first + rounds {
        let mut rng = Rng(seed);
        let (d, people) = random_graph(&mut rng, &format!("random{seed}"));
        let reads: Vec<String> = (0..25).map(|_| random_read(&mut rng, people)).collect();
        for analyzed in [false, true] {
            if analyzed {
                d.db.execute_batch("ANALYZE").unwrap();
            }
            let all = "MATCH (a:person)-[:works_for*0..]->(b:person) RETURN count(*) AS n";
            let (_, once) = run(&d, &sql(&d.db, all, true), NO_END).unwrap();
            for query in &reads {
                let (new, old) = (sql(&d.db, query, false), sql(&d.db, query, true));
                if new.trim() == old.trim() {
                    same += 1;
                    continue;
                }
                let Some((want, before)) = run(&d, &old, MOST) else {
                    long += 1;
                    continue;
                };
                compared += 1;
                let at = format!("seed {seed}, {people} people, analyzed {analyzed}: {query}");
                let listing = once * query.matches("works_for*").count() as i64;
                let Some((got, after)) = run(&d, &new, 3 * before + listing + SLACK) else {
                    failures.push(format!(
                        "{at}\n  {:?} steps, over three times the {before} before and the {listing} of the listings",
                        run(&d, &new, 20_000_000).map(|(_, n)| n)
                    ));
                    continue;
                };
                if got != want {
                    failures.push(format!("{at}\n  {} rows, before {}", got.len(), want.len()));
                }
                over += i32::from(after > 3 * before + SLACK);
                most = most.max(after - 3 * before);
                let ratio = after as f64 / before as f64;
                if ratio > worst.0 {
                    worst = (ratio, format!("{after} steps, before {before}, {at}"));
                }
            }
        }
    }
    println!("{compared} compared, {long} too long before, {same} in one form");
    println!(
        "{over} over three times the steps and {SLACK}; at most {most} steps over three times"
    );
    println!("worst ratio {:.2}: {}", worst.0, worst.1);
    assert!(
        failures.is_empty(),
        "{} failures\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert!(compared > 10 * rounds, "too few reads change");
}

/// Keys that SQLite compares in another way when both sides are columns: the start of the walk
/// is an integer or a text key, and the relationship before it refers to it from a column of the
/// other type, or of one under another collation.
#[test]
fn keys_of_other_types_and_collations_give_the_same_rows() {
    let kinds = [
        ("INT", "INT", Some(true)),
        ("TEXT", "TEXT", Some(true)),
        ("TEXT COLLATE NOCASE", "TEXT", Some(false)),
        ("TEXT", "TEXT COLLATE NOCASE", Some(true)),
        ("INT", "TEXT", None),
        ("TEXT", "INT", None),
        ("REAL", "REAL", Some(false)),
        ("NUMERIC", "NUMERIC", Some(false)),
        ("BLOB", "BLOB", Some(false)),
    ];
    let references = ["", "REFERENCES n(k)"];
    let kinds = kinds.iter().flat_map(|k| references.map(|r| (*k, r)));
    for (i, ((key, refers, searched), reference)) in kinds.enumerate() {
        let d = open(
            &format!("keys{i}"),
            &format!(
                "CREATE TABLE a(id INTEGER PRIMARY KEY);
                 CREATE TABLE n(k {key} NOT NULL PRIMARY KEY);
                 CREATE TABLE at(src INTEGER NOT NULL REFERENCES a(id), dst {refers} NOT NULL {reference}, PRIMARY KEY (src, dst));
                 CREATE TABLE up(src {key} NOT NULL PRIMARY KEY REFERENCES n(k), dst {key} NOT NULL REFERENCES n(k));                 INSERT INTO a VALUES (1), (2), (3), (4);
                 INSERT OR IGNORE INTO n VALUES ('1'), ('01'), ('2'), ('x'), ('X'), ('3.0'), ('1e1'), ('3'), ('10');
                 INSERT OR IGNORE INTO at VALUES (1, '1'), (1, '01'), (2, '2'), (3, 'x'), (3, 'X'), (4, '3.0'), (4, '1e1');
                 INSERT INTO up (src, dst) VALUES ('1', '2'), ('2', 'x'), ('x', '1'), ('3.0', '2'), ('1e1', 'x');"
            ),
            &Graph {
                nodes: &[("a", &["a"]), ("n", &["n"])],
                edges: &[
                    ("at", "at", ["src", "a"], ["dst", "n"]),
                    ("up", "up", ["src", "n"], ["dst", "n"]),
                ],
            },
        );
        for query in [
            "MATCH (a:a)-[:at]->(n:n)-[:up*0..]->(m:n) RETURN a.id AS a, n.k AS n, m.k AS m",
            "MATCH (a:a)-[:at]->(:n)-[:up*]->(m:n) RETURN a.id AS a, count(m.k) AS m ORDER BY a LIMIT 3",
            "MATCH (n:n)-[:up*0..]->(m:n)<-[:at]-(a:a) WHERE m.k = 'x' OR a.id > 1 RETURN a.id AS a, n.k AS n",
        ] {
            compare(&d, query);
        }
        let read = "MATCH (a:a)-[:at]->(n:n)-[:up*0..]->(m:n) RETURN a.id AS a, m.k AS m";
        let by_ends = sql(&d.db, read, false).contains("WHERE +\"t\" =");
        // over two types it depends on which column the join reads
        if let Some(searched) = searched {
            assert_eq!(by_ends, searched, "{key} from {refers} {reference}");
        }
    }
}
