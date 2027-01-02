//! A relationship type that joins several pairs of node labels (#1324), declared as LadybugDB
//! does, over shapes of the LDBC social network graph: one table for each pair.

use humemdb::{Database, Error, ImportKind, ImportOptions, OnConflict, Value};

const SCHEMA: &str = "
CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY (id));
CREATE NODE TABLE Post(id INT64, content STRING, PRIMARY KEY (id));
CREATE NODE TABLE Comment(id INT64, content STRING, PRIMARY KEY (id));
CREATE NODE TABLE Company(id INT64, name STRING, PRIMARY KEY (id));
CREATE NODE TABLE City(id INT64, name STRING, PRIMARY KEY (id));
CREATE REL TABLE KNOWS(FROM Person TO Person);
CREATE REL TABLE HAS_CREATOR(FROM Post TO Person, FROM Comment TO Person);
CREATE REL TABLE LIKES(FROM Person TO Post, FROM Person TO Comment, since INT64);
CREATE REL TABLE REPLY_OF(FROM Comment TO Post, FROM Comment TO Comment);
CREATE REL TABLE IS_LOCATED_IN(FROM Person TO City, FROM Company TO City, FROM Post TO City);
";

const DATA: &str = "CREATE (a:Person {id: 1, name: 'Ada'}), (b:Person {id: 2, name: 'Bob'}),
     (post:Post {id: 1, content: 'post'}), (c1:Comment {id: 1, content: 'first'}),
     (c2:Comment {id: 2, content: 'second'}), (co:Company {id: 1, name: 'Acme'}),
     (city:City {id: 1, name: 'Delft'}),
     (a)-[:KNOWS]->(b), (post)-[:HAS_CREATOR]->(a), (c1)-[:HAS_CREATOR]->(b),
     (c2)-[:HAS_CREATOR]->(a), (a)-[:LIKES {since: 2020}]->(c1),
     (b)-[:LIKES {since: 2021}]->(post), (c1)-[:REPLY_OF]->(post), (c2)-[:REPLY_OF]->(c1),
     (a)-[:IS_LOCATED_IN]->(city), (co)-[:IS_LOCATED_IN]->(city),
     (post)-[:IS_LOCATED_IN]->(city)";

fn db() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(DATA, &[]).unwrap();
    db
}

fn rows(db: &Database, q: &str) -> Vec<Vec<Value>> {
    db.cypher(q, &[]).unwrap().to_values()
}

fn sql(db: &Database, q: &str) -> Vec<Vec<Value>> {
    db.query(q, &[]).unwrap().to_values()
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

fn int(i: i64) -> Value {
    Value::Integer(i)
}

fn count(db: &Database, q: &str) -> i64 {
    match rows(db, q)[0][0] {
        Value::Integer(n) => n,
        ref other => panic!("{q}: {other:?}"),
    }
}

fn refused(r: Result<impl Sized, Error>, part: &str) {
    match r {
        Ok(_) => panic!("not refused: {part}"),
        Err(e) => assert!(e.to_string().contains(part), "{e}"),
    }
}

#[test]
fn sql_sees_one_table_with_foreign_keys_for_each_pair() {
    let db = db();
    assert_eq!(
        sql(
            &db,
            "SELECT name FROM sqlite_schema WHERE type = 'table' AND name LIKE 'LIKES%' ORDER BY name"
        ),
        [[text("LIKES_Person_Comment")], [text("LIKES_Person_Post")]]
    );
    assert_eq!(
        sql(
            &db,
            "SELECT \"table\", \"from\" FROM pragma_foreign_key_list('LIKES_Person_Post') ORDER BY 2"
        ),
        [[text("Post"), text("dst")], [text("Person"), text("src")]]
    );
    assert_eq!(
        sql(&db, "SELECT src, dst, since FROM LIKES_Person_Post"),
        [[int(2), int(1), int(2021)]]
    );
    // a row written in SQL is an edge of the type
    db.execute("INSERT INTO LIKES_Person_Post(src, dst) VALUES (1, 1)", &[])
        .unwrap();
    assert_eq!(count(&db, "MATCH ()-[l:LIKES]->() RETURN count(l)"), 3);
    refused(
        db.execute("INSERT INTO LIKES_Person_Post(src, dst) VALUES (9, 1)", &[]),
        "FOREIGN KEY",
    );
}

#[test]
fn patterns_read_every_pair_from_either_end() {
    let db = db();
    assert_eq!(
        rows(
            &db,
            "MATCH (m)-[:HAS_CREATOR]->(p:Person {id: 1}) RETURN labels(m)[0] AS l, m.content \
             ORDER BY l"
        ),
        [
            [text("Comment"), text("second")],
            [text("Post"), text("post")]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (p:Person)-[l:LIKES]->(m) RETURN p.name, m.content, l.since, type(l) \
             ORDER BY p.name"
        ),
        [
            [text("Ada"), text("first"), int(2020), text("LIKES")],
            [text("Bob"), text("post"), int(2021), text("LIKES")]
        ]
    );
    assert_eq!(
        count(
            &db,
            "MATCH (x)-[:IS_LOCATED_IN]->(:City {name: 'Delft'}) RETURN count(x)"
        ),
        3
    );
    assert_eq!(
        count(&db, "MATCH (:Person {id: 1})-[r]-() RETURN count(r)"),
        5
    );
    // the edges of two tables have their own identities
    assert_eq!(
        count(
            &db,
            "MATCH ()-[l:LIKES]->() RETURN count(DISTINCT elementId(l))"
        ),
        2
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (p:Person) OPTIONAL MATCH (p)-[:LIKES]->(m:Post) RETURN p.id, m.id ORDER BY p.id"
        ),
        [[int(1), Value::Null], [int(2), int(1)]]
    );
}

#[test]
fn variable_length_and_shortest_paths_cross_pairs() {
    let db = db();
    assert_eq!(
        rows(
            &db,
            "MATCH path = (c:Comment {id: 2})-[:REPLY_OF*1..]->(p:Post) RETURN p.id, length(path)"
        ),
        [[int(1), int(2)]]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (p:Post {id: 1})<-[:REPLY_OF*]-(c:Comment) RETURN c.id ORDER BY c.id"
        ),
        [[int(1)], [int(2)]]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH p = shortestPath((c:Comment {id: 2})-[:REPLY_OF*]->(m:Post {id: 1})) \
             RETURN length(p)"
        )[0][0],
        int(2)
    );
    // across types of several pairs, in both directions
    assert_eq!(
        count(
            &db,
            "MATCH p = shortestPath((a:Person {id: 1})-[:LIKES|HAS_CREATOR*]-(b:Person {id: 2})) \
             RETURN length(p)"
        ),
        2
    );
}

#[test]
fn create_merge_set_and_delete_pick_the_table_of_the_pair() {
    let db = db();
    db.cypher(
        "MATCH (p:Person {id: 2}), (c:Comment {id: 2}) CREATE (p)-[:LIKES {since: 2022}]->(c)",
        &[],
    )
    .unwrap();
    db.cypher(
        "UNWIND [1, 2] AS id MATCH (p:Person {id: 1}), (m:Post {id: 1}) MERGE (p)-[l:LIKES]->(m) \
         ON CREATE SET l.since = 2023",
        &[],
    )
    .unwrap();
    assert_eq!(
        sql(&db, "SELECT count(*) FROM LIKES_Person_Post"),
        [[int(2)]]
    );
    assert_eq!(
        sql(&db, "SELECT count(*) FROM LIKES_Person_Comment"),
        [[int(2)]]
    );
    // MERGE that creates both ends, and a write that reaches the arrow from the other side
    db.cypher(
        "MERGE (c:Comment {id: 3}) MERGE (p:Person {id: 3}) MERGE (p)<-[:HAS_CREATOR]-(c)",
        &[],
    )
    .unwrap();
    assert_eq!(
        sql(
            &db,
            "SELECT src, dst FROM HAS_CREATOR_Comment_Person WHERE src = 3"
        ),
        [[int(3), int(3)]]
    );
    // a SET says which table: the labels at both ends
    refused(
        db.cypher("MATCH ()-[l:LIKES]->() SET l.since = 1", &[]),
        "one table",
    );
    for m in ["Post", "Comment"] {
        db.cypher(
            &format!("MATCH (:Person)-[l:LIKES]->(:{m}) SET l.since = 1"),
            &[],
        )
        .unwrap();
    }
    assert_eq!(count(&db, "MATCH ()-[l:LIKES]->() RETURN sum(l.since)"), 4);
    db.cypher("MATCH (:Person {id: 1})-[l:LIKES]->() DELETE l", &[])
        .unwrap();
    assert_eq!(count(&db, "MATCH ()-[l:LIKES]->() RETURN count(l)"), 2);
    refused(
        db.cypher("MATCH (p:Post {id: 1}) DELETE p", &[]),
        "still has relationships",
    );
    db.cypher("MATCH (p:Post {id: 1}) DETACH DELETE p", &[])
        .unwrap();
    assert_eq!(
        sql(
            &db,
            "SELECT count(*) FROM LIKES_Person_Post UNION ALL SELECT count(*) FROM \
             REPLY_OF_Comment_Post UNION ALL SELECT count(*) FROM HAS_CREATOR_Post_Person"
        ),
        [[int(0)], [int(0)], [int(0)]]
    );
}

#[test]
fn a_pair_that_is_not_declared_is_refused() {
    let db = db();
    refused(
        db.cypher(
            "MATCH (p:Person {id: 1}), (c:Company) CREATE (p)-[:LIKES]->(c)",
            &[],
        ),
        "declare this one again with every pair",
    );
    refused(
        db.cypher(
            "MATCH (p:Person {id: 1}), (m:Post) CREATE (m)-[:LIKES]->(p)",
            &[],
        ),
        "write the arrow the other way",
    );
}

#[test]
fn a_hop_uses_an_index_from_either_end() {
    let db = db();
    for q in [
        "MATCH (:Person {id: 1})-[:LIKES]->(m) RETURN m.id",
        "MATCH (m:Post {id: 1})<-[:LIKES]-(p) RETURN p.id",
        "MATCH (p:Person {id: 1})<-[:HAS_CREATOR]-(m) RETURN m.id",
        "MATCH (c:City {id: 1})<-[:IS_LOCATED_IN]-(x) RETURN x.id",
    ] {
        let explain = db.explain(q, &[]).unwrap();
        let read = explain.steps.iter().find(|s| s.kind == "query").unwrap();
        let plan: Vec<String> = sql(
            &db,
            &format!("EXPLAIN QUERY PLAN {}", read.sql.as_deref().unwrap()),
        )
        .iter()
        .map(|r| format!("{:?}", r[3]))
        .collect();
        let plan = plan.join("\n");
        assert!(plan.contains("humemdb_traversal_"), "{q}\n{plan}");
        for table in ["LIKES_", "HAS_CREATOR_", "IS_LOCATED_IN_"] {
            assert!(!plan.contains(&format!("SCAN {table}")), "{q}\n{plan}");
        }
    }
}

#[test]
fn properties_and_drop_apply_to_every_pair() {
    let db = db();
    db.cypher("ALTER TABLE LIKES ADD weight DOUBLE DEFAULT 0.5", &[])
        .unwrap();
    db.execute("ALTER TABLE LIKES RENAME weight TO score", &[])
        .unwrap();
    assert_eq!(
        rows(&db, "MATCH ()-[l:LIKES]->() RETURN DISTINCT l.score"),
        [[Value::Real(0.5)]]
    );
    db.execute_batch("ALTER TABLE LIKES DROP score; ALTER TABLE LIKES ADD at DATE NOT NULL DEFAULT '2020-01-01';")
        .unwrap();
    // a write that needs a new property is told the statement that adds it to the type
    refused(
        db.cypher(
            "MATCH (p:Person {id: 1}), (m:Post {id: 1}) CREATE (p)-[:LIKES {stars: 5}]->(m)",
            &[],
        ),
        "ALTER TABLE LIKES ADD stars INT64",
    );
    refused(
        db.cypher("ALTER TABLE LIKES_Person_Post ADD stars INT64", &[]),
        "ALTER TABLE LIKES changes all of them",
    );
    for q in [
        "ALTER TABLE LIKES RENAME TO ADORES",
        "ALTER TABLE LIKES_Person_Post RENAME TO ADORES",
    ] {
        refused(db.cypher(q, &[]), "renaming is not built for LIKES");
    }
    refused(
        db.cypher("CREATE REL TABLE LIKES(FROM Person TO Company)", &[]),
        "LIKES is declared already",
    );
    refused(
        db.cypher("ALTER TABLE LIKES ADD FROM Person TO Company", &[]),
        "not added",
    );
    refused(
        db.cypher("DROP TABLE Post", &[]),
        "is an end of HAS_CREATOR_Post_Person, IS_LOCATED_IN_Post_City, LIKES_Person_Post, \
         REPLY_OF_Comment_Post",
    );
    db.cypher(
        "CREATE REL TABLE IF NOT EXISTS LIKES(FROM Person TO Post, FROM Person TO Comment)",
        &[],
    )
    .unwrap();
    // one pair can be dropped by its table, and the type by its name
    db.cypher("DROP TABLE REPLY_OF_Comment_Comment", &[])
        .unwrap();
    assert_eq!(count(&db, "MATCH ()-[r:REPLY_OF]->() RETURN count(r)"), 1);
    db.execute("DROP TABLE LIKES", &[]).unwrap();
    assert_eq!(count(&db, "MATCH ()-[r:LIKES]->() RETURN count(r)"), 0);
    assert_eq!(
        sql(
            &db,
            "SELECT count(*) FROM humemdb_objects WHERE tbl LIKE 'LIKES%'"
        ),
        [[int(0)]]
    );
    db.cypher("CREATE REL TABLE LIKES(FROM Person TO Company)", &[])
        .unwrap();
}

#[test]
fn a_renamed_node_table_keeps_the_pairs() {
    let db = db();
    db.cypher("ALTER TABLE Post RENAME TO Message", &[])
        .unwrap();
    assert_eq!(
        count(&db, "MATCH (:Person)-[l:LIKES]->(:Message) RETURN count(l)"),
        1
    );
    // the table of the pair keeps its name
    assert_eq!(
        sql(&db, "SELECT count(*) FROM LIKES_Person_Post"),
        [[int(1)]]
    );
}

#[test]
fn a_name_that_a_pair_needs_and_a_pair_written_twice_are_refused() {
    let db = db();
    refused(
        db.cypher(
            "CREATE REL TABLE R(FROM Person TO Post, FROM Person TO Post)",
            &[],
        ),
        "written twice",
    );
    db.execute("CREATE TABLE R_Person_Post(x)", &[]).unwrap();
    refused(
        db.cypher(
            "CREATE REL TABLE R(FROM Person TO Comment, FROM Person TO Post)",
            &[],
        ),
        "needs a table named R_Person_Post",
    );
    // nothing of the refused statement is left
    assert_eq!(
        sql(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE name = 'R_Person_Comment'"
        ),
        [[int(0)]]
    );
}

#[test]
fn a_file_keeps_the_pairs_and_an_import_picks_one_by_its_ends() {
    let dir = std::env::temp_dir().join(format!("humemdb-multipair-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("g.db");
    let csv = dir.join("likes.csv");
    std::fs::write(&csv, "src,dst,since\n2,1,2030\n").unwrap();
    {
        let db = Database::open(&path).unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db.cypher(DATA, &[]).unwrap();
    }
    let db = Database::open(&path).unwrap();
    let to = |target: Option<&str>| ImportOptions {
        kind: ImportKind::Relationship {
            name: "LIKES".into(),
            source: Some("Person".into()),
            target: target.map(str::to_owned),
            source_key: "src".into(),
            target_key: "dst".into(),
        },
        format: None,
        on_conflict: OnConflict::Fail,
    };
    refused(db.import_file(&csv, &to(None)), "joins several pairs");
    refused(
        db.import_file(&csv, &to(Some("Company"))),
        "does not join Person to Company",
    );
    db.import_file(&csv, &to(Some("Comment"))).unwrap();
    assert_eq!(
        sql(&db, "SELECT count(*) FROM LIKES_Person_Comment"),
        [[int(2)]]
    );
    assert_eq!(count(&db, "MATCH ()-[l:LIKES]->() RETURN count(l)"), 3);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_change_that_one_pair_cannot_take_changes_none_of_them() {
    let db = db();
    // the table of the first pair is empty and could be made again, the other one holds rows
    db.cypher(
        "CREATE REL TABLE SEES(FROM Person TO Company, FROM Person TO City)",
        &[],
    )
    .unwrap();
    db.cypher(
        "MATCH (p:Person {id: 1}), (c:City) CREATE (p)-[:SEES]->(c)",
        &[],
    )
    .unwrap();
    let before = sql(&db, "SELECT name, sql FROM sqlite_schema ORDER BY name");
    refused(
        db.cypher("ALTER TABLE SEES ADD n INT64 NOT NULL", &[]),
        "it holds rows",
    );
    assert_eq!(
        sql(&db, "SELECT name, sql FROM sqlite_schema ORDER BY name"),
        before
    );
}

#[test]
fn a_property_index_covers_every_pair_and_the_schema_lists_the_type_once() {
    let db = db();
    db.cypher(
        "CREATE INDEX IF NOT EXISTS FOR ()-[l:LIKES]-() ON (l.since)",
        &[],
    )
    .unwrap();
    assert_eq!(
        sql(
            &db,
            "SELECT count(DISTINCT tbl) FROM humemdb_objects WHERE tbl LIKE 'LIKES%' AND kind <> \
             'GRAPH TABLE' AND columns = '[\"since\"]'"
        ),
        [[int(2)]]
    );
    refused(
        db.cypher("ALTER TABLE LIKES DROP since", &[]),
        "is covered by",
    );
    assert_eq!(
        rows(
            &db,
            "CALL apoc.meta.data() YIELD label, property, other, elementType, type \
             WHERE property = 'LIKES' AND elementType = 'node' RETURN label, other"
        ),
        [[
            text("Person"),
            Value::List(vec![text("Comment"), text("Post")])
        ]]
    );
}

#[test]
fn another_object_of_a_name_is_not_taken_for_a_type_or_a_pair() {
    let db = db();
    db.execute("CREATE VIEW LIKES AS SELECT 1 AS x", &[])
        .unwrap();
    refused(db.execute("DROP TABLE LIKES", &[]), "DROP VIEW");
    assert_eq!(count(&db, "MATCH ()-[l:LIKES]->() RETURN count(l)"), 2);
    db.execute("DROP VIEW LIKES", &[]).unwrap();
    refused(
        db.cypher("CREATE CONSTRAINT FOR (n:LIKES) REQUIRE n.x IS UNIQUE", &[]),
        "LIKES already",
    );
    db.execute("CREATE TEMP TABLE R_Person_Post(x)", &[])
        .unwrap();
    refused(
        db.cypher(
            "CREATE REL TABLE R(FROM Person TO Comment, FROM Person TO Post)",
            &[],
        ),
        "temp.R_Person_Post exists",
    );
    let csv = std::env::temp_dir().join(format!("humemdb-multipair-{}.csv", std::process::id()));
    let options = ImportOptions {
        kind: ImportKind::Relationship {
            name: "LIKES".into(),
            source: Some("Person".into()),
            target: Some("Post".into()),
            source_key: "src".into(),
            target_key: "dst".into(),
        },
        format: None,
        on_conflict: OnConflict::Fail,
    };
    std::fs::write(&csv, "src,dst,stars\n1,1,5\n").unwrap();
    refused(db.import_file(&csv, &options), "ALTER TABLE \"LIKES\" ADD");
    // an import of the type goes to the pair, also where SQL has made a table of its name
    db.execute("CREATE TABLE LIKES(src INTEGER, dst INTEGER)", &[])
        .unwrap();
    std::fs::write(&csv, "src,dst,stars\n1,1,5\n").unwrap();
    refused(db.import_file(&csv, &options), "rename it");
    db.cypher(
        "CREATE REL TABLE IF NOT EXISTS LIKES(FROM Person TO Post, FROM Person TO Comment)",
        &[],
    )
    .unwrap();
    refused(db.cypher("DROP TABLE Post", &[]), "LIKES_Person_Post");
    std::fs::write(&csv, "src,dst\n1,1\n").unwrap();
    db.import_file(&csv, &options).unwrap();
    assert_eq!(
        sql(&db, "SELECT count(*) FROM LIKES_Person_Post"),
        [[int(2)]]
    );
    assert_eq!(sql(&db, "SELECT count(*) FROM main.LIKES"), [[int(0)]]);
    std::fs::remove_file(csv).unwrap();
}

#[test]
fn a_drop_of_an_attached_table_and_a_pragma_name_leave_the_graph_alone() {
    let db = db();
    db.execute("ATTACH ':memory:' AS aux", &[]).unwrap();
    db.execute("CREATE TABLE aux.LIKES(x)", &[]).unwrap();
    db.execute("DROP TABLE LIKES", &[]).unwrap();
    assert_eq!(count(&db, "MATCH ()-[l:LIKES]->() RETURN count(l)"), 2);
    db.execute_batch(
        "CREATE NODE TABLE `table`(id INT64, PRIMARY KEY (id));
         CREATE NODE TABLE list(id INT64, PRIMARY KEY (id));",
    )
    .unwrap();
    // the pair tables are pragma_table_list and pragma_list_table
    db.cypher(
        "CREATE REL TABLE pragma(FROM `table` TO list, FROM list TO `table`)",
        &[],
    )
    .unwrap();
    assert_eq!(count(&db, "MATCH ()-[l:LIKES]->() RETURN count(l)"), 2);
}

#[test]
fn a_node_table_is_not_taken_for_one_whose_name_starts_with_its_name() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE Person(id INT64, PRIMARY KEY (id));
         CREATE NODE TABLE PersonArchive(id INT64, PRIMARY KEY (id));
         CREATE NODE TABLE Post(id INT64, PRIMARY KEY (id));
         CREATE REL TABLE R(FROM Person TO Post, FROM PersonArchive TO Post);",
    )
    .unwrap();
    // only the pair that ends at Person is in the way: the other stays
    refused(
        db.cypher("DROP TABLE Person", &[]),
        "DROP TABLE R_Person_Post first",
    );
}

#[test]
fn a_write_of_a_new_property_does_not_say_to_alter_a_table_of_sql_of_the_types_name() {
    let db = db();
    db.execute("CREATE TABLE LIKES(x)", &[]).unwrap();
    let e = db
        .cypher(
            "MATCH (a:Person {id: 1}), (p:Post {id: 1}) CREATE (a)-[:LIKES {stars: 5}]->(p)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(!e.contains("ALTER TABLE LIKES"), "{e}");
}

#[test]
fn a_type_of_one_pair_may_start_with_pragma_() {
    let db = db();
    db.cypher("CREATE REL TABLE pragma_mentions(FROM Person TO Post)", &[])
        .unwrap();
}

#[test]
fn an_import_takes_the_type_as_it_is_spelled() {
    let db = db();
    let csv = std::env::temp_dir().join(format!("humemdb-spelled-{}.csv", std::process::id()));
    std::fs::write(&csv, "src,dst\n1,1\n").unwrap();
    let options = ImportOptions {
        kind: ImportKind::Relationship {
            name: "likes".into(),
            source: Some("Person".into()),
            target: Some("Post".into()),
            source_key: "src".into(),
            target_key: "dst".into(),
        },
        format: None,
        on_conflict: OnConflict::Fail,
    };
    refused(db.import_file(&csv, &options), "is LIKES, not likes");
    std::fs::remove_file(csv).unwrap();
}
