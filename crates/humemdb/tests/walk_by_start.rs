//! A path without an upper bound that other patterns join is listed once and searched by its
//! start (#1093): the work, counted in SQLite's virtual machine steps, grows with the data, the
//! rows are those of the walk that is read whole for each row, and a statement that needs only
//! the first path still stops there.

use humemdb::Database;
use humemdb_cypher::plan::read_patterns_whole;
use rusqlite::types::Value as Cell;
use rusqlite::{Connection, StatementStatus};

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

fn open(name: &str, schema: &str) -> Db {
    let path = std::env::temp_dir().join(format!("humemdb-bystart-{}-{name}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Database::open(&path).unwrap();
    db.execute_batch(schema).unwrap();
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
CREATE PROPERTY GRAPH g
  VERTEX TABLES (person, forum, tag, post LABEL post LABEL message, comment LABEL comment LABEL message)
  EDGE TABLES (
    post AS wrote SOURCE KEY (id) REFERENCES post (id) DESTINATION KEY (author) REFERENCES person (id),
    forum AS owned SOURCE KEY (id) REFERENCES forum (id) DESTINATION KEY (owner) REFERENCES person (id),
    post AS inside SOURCE KEY (id) REFERENCES post (id) DESTINATION KEY (forum) REFERENCES forum (id),
    has_tag SOURCE KEY (src) REFERENCES comment (id) DESTINATION KEY (dst) REFERENCES tag (id),
    comment AS on_post KEY (id) SOURCE KEY (id) REFERENCES comment (id) DESTINATION KEY (post) REFERENCES post (id) LABEL reply_of,
    comment AS on_comment KEY (id) SOURCE KEY (id) REFERENCES comment (id) DESTINATION KEY (comment) REFERENCES comment (id) LABEL reply_of);
";

/// 10 persons, a forum for every 10 posts, and under each post a chain of 3 comments.
fn forums(posts: i64) -> Db {
    let d = open(&format!("forums{posts}"), FORUMS);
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

const THREADS: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY);
CREATE TABLE post(id INTEGER PRIMARY KEY, author INTEGER NOT NULL REFERENCES person(id));
CREATE TABLE comment(id INTEGER PRIMARY KEY, post INTEGER REFERENCES post(id), comment INTEGER REFERENCES comment(id));
CREATE INDEX post_author ON post(author);
CREATE INDEX comment_post ON comment(post); CREATE INDEX comment_comment ON comment(comment);
CREATE PROPERTY GRAPH g VERTEX TABLES (person, post LABEL post LABEL message, comment LABEL comment LABEL message)
  EDGE TABLES (
    post AS wrote SOURCE KEY (id) REFERENCES post (id) DESTINATION KEY (author) REFERENCES person (id),
    comment AS on_post KEY (id) SOURCE KEY (id) REFERENCES comment (id) DESTINATION KEY (post) REFERENCES post (id) LABEL reply_of,
    comment AS on_comment KEY (id) SOURCE KEY (id) REFERENCES comment (id) DESTINATION KEY (comment) REFERENCES comment (id) LABEL reply_of);
";

/// The same threads with no forums and tags.
fn threads(posts: i64) -> Db {
    let d = open(&format!("threads{posts}"), THREADS);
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

const PEOPLE: &str = "
CREATE TABLE person(id INTEGER PRIMARY KEY);
CREATE TABLE knows(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES person(id), dst INTEGER NOT NULL REFERENCES person(id));
CREATE INDEX knows_src ON knows(src);
CREATE PROPERTY GRAPH g VERTEX TABLES (person) EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id) DESTINATION KEY (dst) REFERENCES person (id));
INSERT INTO person VALUES (1), (2), (3), (4), (5), (6), (7), (8);
INSERT INTO knows (src, dst) SELECT a.id, b.id FROM person a, person b WHERE a.id <> b.id;
";

/// 8 persons who all know each other have more paths than any test could list: a statement that
/// needs the first path only stops there, and one that may stop is compiled as it was.
#[test]
fn a_statement_that_needs_one_path_stops_there() {
    let d = open("dense", PEOPLE);
    for query in [
        "MATCH (:person {id: 1})-[:knows*]->(b:person) RETURN b.id AS id LIMIT 1",
        "MATCH (a:person {id: 1}) WHERE EXISTS { (a)-[:knows*]->(:person {id: 2}) } RETURN a.id AS id",
    ] {
        let found = run(&d, &sql(&d.db, query, false), 20_000);
        let (rows, _) = found.unwrap_or_else(|| panic!("reads on after the first path: {query}"));
        assert_eq!(rows.len(), 1, "{query}");
    }
    let walk = "MATCH (a:person {id: 1})-[:knows]->(c:person)-[:knows*]->(b:person)";
    for (rest, by_start) in [
        ("RETURN b.id AS id LIMIT 1", false),
        // the sort key has one value, so SQLite sorts nothing
        ("RETURN a.id AS a, b.id AS id ORDER BY a LIMIT 1", false),
        // the LIMIT comes before the aggregation
        ("WITH b LIMIT 2 RETURN count(b) AS n", false),
        // SQLite may read the first row only
        ("RETURN min(a.id) AS n", false),
        ("RETURN min(a.id) AS n, min(a.id) + 1 AS m", false),
        ("RETURN min(a.id) AS n, count(b) AS m", true),
        ("RETURN a.id AS a, count(b) AS n LIMIT 1", true),
        ("RETURN count(b) AS n", true),
        ("RETURN b.id AS id ORDER BY id", true),
    ] {
        let query = format!("{walk} {rest}");
        let same = sql(&d.db, &query, false) == sql(&d.db, &query, true);
        assert_eq!(!same, by_start, "{query}");
    }
}

/// Keys that SQLite compares in another way when both sides are columns: the start of the walk
/// is an integer or a text key, and the relationship before it refers to it from a column of the
/// other type, or of one under another collation.
#[test]
fn keys_of_other_types_and_collations_give_the_same_rows() {
    let kinds = [
        ("INT", "INT", Some(true)),
        ("TEXT", "TEXT", Some(true)),
        ("TEXT COLLATE NOCASE", "TEXT", Some(true)),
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
                 CREATE TABLE up(id INTEGER PRIMARY KEY, src {key} NOT NULL REFERENCES n(k), dst {key} NOT NULL REFERENCES n(k));
                 CREATE PROPERTY GRAPH g VERTEX TABLES (a, n)
                   EDGE TABLES (at SOURCE KEY (src) REFERENCES a (id) DESTINATION KEY (dst) REFERENCES n (k),
                                up SOURCE KEY (src) REFERENCES n (k) DESTINATION KEY (dst) REFERENCES n (k));
                 INSERT INTO a VALUES (1), (2), (3), (4);
                 INSERT OR IGNORE INTO n VALUES ('1'), ('01'), ('2'), ('x'), ('X'), ('3.0'), ('1e1'), ('3'), ('10');
                 INSERT OR IGNORE INTO at VALUES (1, '1'), (1, '01'), (2, '2'), (3, 'x'), (3, 'X'), (4, '3.0'), (4, '1e1');
                 INSERT INTO up (src, dst) VALUES ('1', '2'), ('2', 'x'), ('x', '1'), ('3.0', '2'), ('1e1', 'x');"
            ),
        );
        for query in [
            "MATCH (a:a)-[:at]->(n:n)-[:up*0..]->(m:n) RETURN a.id AS a, n.k AS n, m.k AS m",
            "MATCH (a:a)-[:at]->(:n)-[:up*]->(m:n) RETURN a.id AS a, count(m.k) AS m ORDER BY a LIMIT 3",
            "MATCH (n:n)-[:up*0..]->(m:n)<-[:at]-(a:a) WHERE m.k = 'x' OR a.id > 1 RETURN a.id AS a, n.k AS n",
        ] {
            compare(&d, query);
        }
        let read = "MATCH (a:a)-[:at]->(n:n)-[:up*0..]->(m:n) RETURN a.id AS a, m.k AS m";
        let by_start = sql(&d.db, read, false).contains("WHERE +\"t\" =");
        // over two types it depends on which column the join reads
        if let Some(searched) = searched {
            assert_eq!(by_start, searched, "{key} from {refers} {reference}");
        }
    }
}
