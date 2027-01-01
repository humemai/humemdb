//! A later MATCH can start from an indexed name after ANALYZE (#1090).
use humemdb::{Database, Mapping, Options, Value};
use humemdb_cypher::mapping::{
    NodeSource, Property, RelationshipOrigin, RelationshipSource, ValueType,
};

const QUERY: &str = "MATCH (:Class {name: $n})<-[:OF_CLASS]-(t:Tag) WITH t
                     MATCH (m:Message)-[:HAS_TAG]->(t) RETURN count(m) AS n";

/// The tables, their rows, and the index of each relationship table from its far end.
const TABLES: &str = "CREATE TABLE class(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE tag(id INTEGER PRIMARY KEY);
CREATE TABLE sub(src INTEGER, dst INTEGER, PRIMARY KEY(src,dst));
CREATE TABLE post(id INTEGER PRIMARY KEY);
CREATE TABLE comment(id INTEGER PRIMARY KEY);
CREATE TABLE of_class(src INTEGER, dst INTEGER, PRIMARY KEY(src,dst));
CREATE TABLE post_tag(src INTEGER, dst INTEGER, PRIMARY KEY(src,dst));
CREATE TABLE comment_tag(src INTEGER, dst INTEGER, PRIMARY KEY(src,dst));
WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<400)
INSERT INTO class SELECT i, 'c' || ((i-1)/2) FROM n;
INSERT INTO tag SELECT id FROM class;
INSERT INTO post SELECT id FROM class;
INSERT INTO comment SELECT id FROM class;
INSERT INTO of_class SELECT id,id FROM class;
INSERT INTO post_tag SELECT id,id FROM class;
INSERT INTO comment_tag SELECT id,id FROM class;
CREATE INDEX sub_dst ON sub(dst, src);
CREATE INDEX of_class_dst ON of_class(dst, src);
CREATE INDEX post_tag_dst ON post_tag(dst, src);
CREATE INDEX comment_tag_dst ON comment_tag(dst, src);";

const NODES: &[Node] = &[
    ("class", "Class", "id"),
    ("tag", "Tag", "id"),
    ("post", "Post Message", "id"),
    ("comment", "Comment Message", "id"),
];

const EDGES: &[Edge] = &[
    (
        "sub",
        "SUB",
        "src dst",
        ("src", "tag", "id"),
        ("dst", "tag", "id"),
    ),
    (
        "of_class",
        "OF_CLASS",
        "src dst",
        ("src", "tag", "id"),
        ("dst", "class", "id"),
    ),
    (
        "post_tag",
        "HAS_TAG",
        "src dst",
        ("src", "post", "id"),
        ("dst", "tag", "id"),
    ),
    (
        "comment_tag",
        "HAS_TAG",
        "src dst",
        ("src", "comment", "id"),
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

fn graph(index: &str) -> Database {
    let options = Options::with_mapping(mapping(&[TABLES, index], NODES, EDGES));
    let db = Database::open_in_memory_with(options).unwrap();
    db.execute_batch(TABLES).unwrap();
    db.execute_batch(index).unwrap();
    db
}

fn check(db: &Database, expected: i64, restricted: bool) {
    let params = &[("n", Value::from("c5"))];
    assert_eq!(
        db.cypher(QUERY, params).unwrap().to_values(),
        vec![vec![Value::from(expected)]]
    );
    let sql = db
        .explain(QUERY, params)
        .unwrap()
        .steps
        .into_iter()
        .find_map(|s| s.sql.filter(|s| s.contains("post_tag")))
        .unwrap();
    assert_eq!(sql.contains("humemdb_rows1"), restricted, "{sql}");
    if restricted {
        let plan = db
            .query(&format!("EXPLAIN QUERY PLAN {sql}"), &[Value::from("c5")])
            .unwrap()
            .to_values();
        for index in ["post_tag_dst", "comment_tag_dst"] {
            assert!(plan.iter().any(|r| matches!(&r[3], Value::Text(detail)
                if detail.contains("SEARCH") && detail.contains(index) && detail.contains("dst=?"))), "{plan:?}");
        }
    }
}

#[test]
fn an_analyzed_name_restricts_both_branches_and_preserves_every_match() {
    let db = graph("CREATE INDEX class_name ON class(name)");
    check(&db, 4, false);
    db.execute_batch("ANALYZE").unwrap();
    check(&db, 4, true);
    check(&db, 4, true);
    let before = db.cache_stats().misses;
    db.execute_batch("UPDATE class SET name = 'c5'; ANALYZE")
        .unwrap();
    check(&db, 800, false);
    assert!(db.cache_stats().misses > before);
    let before = db.cache_stats().misses;
    db.transaction(|tx| tx.execute_batch("UPDATE class SET name = 'c' || ((id-1)/2); ANALYZE"))
        .unwrap();
    check(&db, 4, true);
    assert!(db.cache_stats().misses > before);
}

#[test]
fn a_dangling_begin_does_not_hide_an_earlier_committed_analyze() {
    let db = graph("CREATE INDEX class_name ON class(name)");
    db.execute_batch("ANALYZE").unwrap();
    check(&db, 4, true);
    let before = db.cache_stats().misses;
    assert!(
        db.execute_batch("UPDATE class SET name='c5'; ANALYZE; BEGIN; SELECT 1")
            .is_err()
    );
    check(&db, 800, false);
    assert!(db.cache_stats().misses > before);
}

#[test]
fn optimizing_through_a_pragma_table_refreshes_the_cached_program() {
    let db = graph("CREATE INDEX class_name ON class(name)");
    db.execute_batch("ANALYZE").unwrap();
    check(&db, 4, true);
    db.execute_batch(
        "UPDATE class SET name='c5';
         WITH RECURSIVE n(i) AS (VALUES(401) UNION ALL SELECT i+1 FROM n WHERE i<30000)
         INSERT INTO class SELECT i, 'c5' FROM n;",
    )
    .unwrap();
    db.query("SELECT count(*) FROM class WHERE name='c5'", &[])
        .unwrap();
    let before = db.cache_stats().misses;
    db.query("SELECT * FROM pragma_optimize", &[]).unwrap();
    check(&db, 800, false);
    assert!(db.cache_stats().misses > before);
}

// a file and a second thread, so that the read runs on a reader, which refuses the `ANALYZE`
#[test]
fn a_view_over_the_optimize_pragma_runs_where_a_reader_refuses_it() {
    let dir = std::env::temp_dir().join(format!("humemdb-refresh-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let index = "CREATE INDEX class_name ON class(name)";
    let options = Options::with_mapping(mapping(&[TABLES, index], NODES, EDGES));
    let db = Database::open_with(dir.join("a.db"), options).unwrap();
    db.execute_batch(TABLES).unwrap();
    db.execute_batch(index).unwrap();
    db.execute_batch("ANALYZE; CREATE VIEW refresh AS SELECT * FROM pragma_optimize")
        .unwrap();
    check(&db, 4, true);
    db.execute_batch(
        "UPDATE class SET name='c5';
         WITH RECURSIVE n(i) AS (VALUES(401) UNION ALL SELECT i+1 FROM n WHERE i<30000)
         INSERT INTO class SELECT i, 'c5' FROM n;",
    )
    .unwrap();
    let before = db.cache_stats().misses;
    std::thread::scope(|s| {
        s.spawn(|| {
            db.query("SELECT count(*) FROM class WHERE name='c5'", &[])
                .unwrap();
            db.query("SELECT * FROM refresh", &[]).unwrap();
        });
    });
    // the statistics are new: the name is no longer rare
    check(&db, 800, false);
    assert!(db.cache_stats().misses > before);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_broad_name_or_an_unusable_index_does_not_restrict_the_match() {
    for index in [
        "CREATE INDEX by_name ON class(name) WHERE id < 350",
        "CREATE INDEX by_name ON class(name COLLATE NOCASE)",
        "CREATE INDEX by_name ON class(lower(name))",
        "CREATE INDEX by_id_name ON class(id, name)",
    ] {
        let db = graph(index);
        db.execute_batch("ANALYZE").unwrap();
        check(&db, 4, false);
    }
    let db = graph("CREATE INDEX class_name ON class(name)");
    db.execute_batch("UPDATE class SET name = 'c5'; ANALYZE")
        .unwrap();
    check(&db, 800, false);
}

#[test]
fn a_popular_value_keeps_every_row_despite_a_small_average() {
    let db = graph("CREATE INDEX class_name ON class(name,id)");
    db.execute_batch("UPDATE class SET name = 'c5' WHERE id <= 100; ANALYZE")
        .unwrap();
    check(&db, 200, true);
}

#[test]
fn a_reused_index_name_cannot_import_statistics_from_a_different_table() {
    let db = graph(
        "CREATE TABLE old(name TEXT);
        INSERT INTO old SELECT name FROM class;
        CREATE INDEX by_name ON old(name);
        ANALYZE;
        ALTER TABLE old RENAME TO renamed;
        DROP TABLE renamed;
        CREATE INDEX by_name ON class(name);",
    );
    check(&db, 4, false);
}

#[test]
fn a_second_index_cannot_hide_a_broad_estimate() {
    let db = graph("CREATE INDEX a ON class(name); CREATE INDEX b ON class(name, id);");
    db.execute_batch("ANALYZE").unwrap();
    check(&db, 4, true);
    db.execute_batch("UPDATE class SET name = 'c5'; ANALYZE b")
        .unwrap();
    check(&db, 800, false);
}

#[test]
fn hand_edited_estimates_refresh_the_cached_program() {
    let db = graph("CREATE INDEX a ON class(name)");
    db.execute_batch("ANALYZE").unwrap();
    check(&db, 4, true);
    let before = db.cache_stats().misses;
    db.execute_batch("UPDATE sqlite_stat1 SET stat='400 400' WHERE idx='a'; ANALYZE sqlite_schema")
        .unwrap();
    check(&db, 4, false);
    assert!(db.cache_stats().misses > before);
}

#[test]
fn a_without_rowid_primary_key_has_an_estimate_for_its_leading_column() {
    let db = graph("ALTER TABLE class RENAME TO old;
        CREATE TABLE class(id INTEGER UNIQUE NOT NULL, name TEXT, PRIMARY KEY(name,id)) WITHOUT ROWID;
        INSERT INTO class SELECT * FROM old;");
    db.execute_batch("ANALYZE").unwrap();
    check(&db, 4, true);
}

#[test]
fn estimates_do_not_propagate_through_a_union_or_into_a_later_walk() {
    let db = graph(
        "CREATE INDEX class_name ON class(name);
         ALTER TABLE post ADD COLUMN title TEXT;
         ALTER TABLE comment ADD COLUMN title TEXT;
         UPDATE post SET title = 'p' || id;
         UPDATE comment SET title = 'p1';
         CREATE INDEX post_title ON post(title);",
    );
    db.execute_batch("ANALYZE").unwrap();
    for query in [
        "MATCH (m:Message {title:'p1'}) WITH m
         MATCH (m)-[:HAS_TAG]->(t:Tag) RETURN count(t)",
        "MATCH (:Class {name:'c5'})<-[:OF_CLASS]-(t:Tag) WITH t
         MATCH (m:Message)-[:HAS_TAG]->(t)
         MATCH (t)-[:SUB*]->(u:Tag) RETURN count(u)",
    ] {
        let plan = db.explain(query, &[]).unwrap();
        let sql = plan
            .steps
            .iter()
            .filter_map(|s| s.sql.as_deref())
            .find(|s| s.contains("post_tag"))
            .unwrap();
        assert!(!sql.contains("humemdb_rows1"), "{sql}");
    }
}
