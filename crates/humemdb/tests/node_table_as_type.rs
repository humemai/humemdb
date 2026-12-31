//! A relationship type that is the label of a node table, and a label that is the type of a relationship, match nothing
//! as in Neo4j, and the notice of the result says why and what to run (#797). The answers are the same as without it.

use humemdb::{Database, Value};

const TABLES: &str = "
CREATE TABLE item(id INTEGER PRIMARY KEY, k INTEGER);
CREATE TABLE link(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES item(id), dst INTEGER NOT NULL REFERENCES item(id));
INSERT INTO item VALUES (1, 1), (2, 2);
INSERT INTO link(src, dst) VALUES (1, 2);
";

const QUERY: &str = "MATCH (a:item)-[:link]->(b:item) RETURN a.k AS a, b.k AS b";

fn database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(TABLES).unwrap();
    db
}

/// The notices of the result that talk about `word`, leaving the one about traversal indexes out.
fn about(rows: &humemdb::Rows, word: &str) -> Vec<String> {
    rows.notices
        .iter()
        .filter(|n| n.starts_with(word))
        .cloned()
        .collect()
}

#[test]
fn a_node_table_written_as_a_relationship_type_says_so_and_names_the_statement_that_fixes_it() {
    let db = database();
    let rows = db.cypher(QUERY, &[]).unwrap();
    // the answer is what it was: nothing
    assert!(rows.to_values().is_empty());
    // one notice names the node table and the statement
    let told = about(&rows, "the relationship type link");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    assert!(
        told[0].contains("label of the node table link"),
        "{}",
        told[0]
    );
    let at = told[0].find("CREATE PROPERTY GRAPH").expect(&told[0]);
    let statement = &told[0][at..];
    assert_eq!(
        statement,
        "CREATE PROPERTY GRAPH g VERTEX TABLES (item) EDGE TABLES (link SOURCE KEY (src) REFERENCES item (id) DESTINATION KEY (dst) REFERENCES item (id))"
    );
    // the statement in the notice makes the query return the row
    db.execute_batch(statement).unwrap();
    let rows = db.cypher(QUERY, &[]).unwrap();
    assert_eq!(
        rows.to_values(),
        vec![vec![Value::Integer(1), Value::Integer(2)]]
    );
    assert!(about(&rows, "the relationship type").is_empty());
}

#[test]
fn a_type_that_names_nothing_still_returns_nothing_with_the_old_notice() {
    let db = database();
    let rows = db
        .cypher("MATCH (a:item)-[:nothing]->(b:item) RETURN a.k AS a", &[])
        .unwrap();
    assert!(rows.to_values().is_empty());
    assert_eq!(
        about(&rows, "the relationship type nothing"),
        vec![
            "the relationship type nothing is not in the mapping: its relationship types are dst, src"
                .to_owned()
        ]
    );
}

#[test]
fn a_node_table_without_two_foreign_keys_gets_the_notice_without_a_statement() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE item(id INTEGER PRIMARY KEY, k INTEGER);
         CREATE TABLE note(id INTEGER PRIMARY KEY, item_id INTEGER REFERENCES item(id), text TEXT);",
    )
    .unwrap();
    let rows = db
        .cypher("MATCH (a:item)-[:note]->(b:item) RETURN a.k AS a", &[])
        .unwrap();
    let told = about(&rows, "the relationship type note");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    assert!(
        told[0].contains("label of the node table note"),
        "{}",
        told[0]
    );
    assert!(!told[0].contains("SOURCE KEY"), "{}", told[0]);
}

#[test]
fn a_relationship_type_written_as_a_label_says_so() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE item(id INTEGER PRIMARY KEY, k INTEGER);
         CREATE TABLE link(src INTEGER NOT NULL REFERENCES item(id), dst INTEGER NOT NULL REFERENCES item(id), PRIMARY KEY (src, dst));
         INSERT INTO item VALUES (1, 1), (2, 2);
         INSERT INTO link VALUES (1, 2);",
    )
    .unwrap();
    // the relationship works as a type
    let rows = db.cypher(QUERY, &[]).unwrap();
    assert_eq!(rows.to_values().len(), 1);
    // and as a label it matches nothing, with the reason
    let rows = db.cypher("MATCH (l:link) RETURN l.src AS s", &[]).unwrap();
    assert!(rows.to_values().is_empty());
    let told = about(&rows, "the label link");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    assert!(told[0].contains("relationship type"), "{}", told[0]);
}

#[test]
fn a_reference_to_a_unique_column_keeps_the_column_and_the_statement_still_works() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE item(id INTEGER PRIMARY KEY, code INTEGER NOT NULL UNIQUE, k INTEGER);
         CREATE TABLE link(id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES item(code), dst INTEGER NOT NULL REFERENCES item(code));
         INSERT INTO item VALUES (1, 101, 1), (2, 202, 2);
         INSERT INTO link(src, dst) VALUES (101, 202);",
    )
    .unwrap();
    let rows = db.cypher(QUERY, &[]).unwrap();
    let told = about(&rows, "the relationship type link");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    let statement = &told[0][told[0].find("CREATE PROPERTY GRAPH").expect(&told[0])..];
    assert!(statement.contains("REFERENCES item (code)"), "{statement}");
    db.execute_batch(statement).unwrap();
    assert_eq!(
        db.cypher(QUERY, &[]).unwrap().to_values(),
        vec![vec![Value::Integer(1), Value::Integer(2)]]
    );
}

#[test]
fn with_a_graph_stored_the_notice_has_no_statement_that_would_be_refused() {
    let db = database();
    db.execute_batch("CREATE PROPERTY GRAPH g0 VERTEX TABLES (item)")
        .unwrap();
    let rows = db.cypher(QUERY, &[]).unwrap();
    let told = about(&rows, "the relationship type link");
    assert_eq!(told.len(), 1, "{:?}", rows.notices);
    assert!(
        told[0].contains("label of the node table link"),
        "{}",
        told[0]
    );
    assert!(!told[0].contains("SOURCE KEY"), "{}", told[0]);
}

const CITY: &str = "
CREATE TABLE city (id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE person (id INTEGER PRIMARY KEY, name TEXT, city_id INTEGER);
INSERT INTO city VALUES (1, 'Delft');
INSERT INTO person VALUES (1, 'Ann', 1);
";

fn with(sql: &str) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(sql).unwrap();
    db
}

fn notices(db: &Database, query: &str) -> Vec<String> {
    let rows = db.cypher(query, &[]).unwrap();
    // the notice about traversal indexes is not this test's
    rows.notices
        .into_iter()
        .filter(|n| n.starts_with("the relationship type") || n.starts_with("the property"))
        .collect()
}

#[test]
fn an_unknown_type_is_the_only_notice_when_the_properties_exist() {
    let told = notices(
        &with(CITY),
        "MATCH (p:person)-[:lives_in]->(c:city) RETURN p.name, c.name",
    );
    assert_eq!(
        told,
        vec![
            "the relationship type lives_in is not in the mapping: it has no relationship types"
                .to_owned()
        ]
    );
}

#[test]
fn a_property_that_does_not_exist_is_still_reported_behind_an_unknown_type() {
    let db = with(CITY);
    let told = notices(
        &db,
        "MATCH (p:person)-[:lives_in]->(c:city) WITH p, c RETURN p.name, p.nope, c.name",
    );
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(
        told.contains(&"the property nope of p is not in the mapping".to_owned()),
        "{told:?}"
    );
    // unlabelled ends: some table has name, none has nope
    let told = notices(&db, "MATCH (a)-[:x]->(b:city) RETURN a.name, b.nope");
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(told[1].contains("property nope of b"), "{told:?}");
}

#[test]
fn an_unknown_type_names_the_types_there_are() {
    // a property that the written type lacks is reported, though the labels leave it no source
    let db = with(
        "CREATE TABLE city(id INTEGER PRIMARY KEY);
         CREATE TABLE person(id INTEGER PRIMARY KEY);
         CREATE TABLE employment(a INTEGER REFERENCES person(id), b INTEGER REFERENCES city(id),
             role TEXT, PRIMARY KEY (a, b));
         CREATE TABLE enrollment(a INTEGER REFERENCES person(id), b INTEGER REFERENCES city(id),
             PRIMARY KEY (a, b));",
    );
    let told = notices(&db, "MATCH (:city)-[r:enrollment]->(:city) RETURN r.role");
    assert_eq!(
        told,
        vec!["the property role of r is not in the mapping".to_owned()]
    );
    let told = notices(&db, "MATCH (:city)-[r:employment]->(:city) RETURN r.role");
    assert!(told.is_empty(), "{told:?}");

    let db = database_with_types(12);
    let told = notices(&db, "MATCH (a:item)-[:nothing]->(b:item) RETURN a.id");
    assert_eq!(
        told,
        vec![
            "the relationship type nothing is not in the mapping: its relationship types are \
             e00, e01, e02, e03, e04, e05, e06, e07, e08, e09, and 2 more"
                .to_owned()
        ]
    );
}

fn database_with_types(n: usize) -> Database {
    let mut sql = "CREATE TABLE item(id INTEGER PRIMARY KEY);".to_owned();
    for i in 0..n {
        sql += &format!(
            "CREATE TABLE e{i:02}(a INTEGER REFERENCES item(id), b INTEGER REFERENCES item(id), PRIMARY KEY (a, b));"
        );
    }
    with(&sql)
}

/// The statements of the notice about traversal indexes, and how many indexes it left out.
fn index_statements(db: &Database) -> Option<(Vec<String>, bool)> {
    let rows = db
        .cypher("MATCH (a:item) RETURN a.id LIMIT 1", &[])
        .unwrap();
    let text = rows.notices.iter().find(|n| n.starts_with("the columns"))?;
    let (_, run) = text.split_once("run as SQL: ").expect(text);
    let (run, cut) = match run.split_once(" more, which") {
        Some((head, _)) => (&head[..head.rfind(" (").unwrap()], true),
        None => (run, false),
    };
    let statements = run
        .split("; CREATE ")
        .map(|s| format!("CREATE {}", s.trim_start_matches("CREATE ")))
        .collect();
    Some((statements, cut))
}

#[test]
fn running_the_index_statements_of_the_notice_removes_it() {
    let mut sql = "CREATE TABLE item(id INTEGER PRIMARY KEY, title TEXT);
        CREATE TABLE sqlite(id INTEGER PRIMARY KEY, item_id INTEGER REFERENCES item(id));
        CREATE TABLE \"order\"(id INTEGER PRIMARY KEY, \"the item\" INTEGER REFERENCES item(id));
        CREATE TABLE enrollment(a INTEGER REFERENCES item(id), b INTEGER REFERENCES item(id), PRIMARY KEY (a, b));"
        .to_owned();
    for i in 0..12 {
        sql += &format!(
            "CREATE TABLE t{i:02}(id INTEGER PRIMARY KEY, item_id INTEGER REFERENCES item(id));"
        );
    }
    let db = with(&sql);
    // a search index has a name that SQLite does not list, and a temporary table hides a mapped one
    db.cypher(
        "CREATE FULLTEXT INDEX t00_item_id IF NOT EXISTS FOR (n:item) ON EACH [n.title]",
        &[],
    )
    .unwrap();
    db.execute_batch("CREATE TEMP TABLE t01(id INTEGER PRIMARY KEY, item_id INTEGER)")
        .unwrap();
    let (first, cut) = index_statements(&db).unwrap();
    assert_eq!((first.len(), cut), (10, true), "{first:?}");
    let mut all = first.clone();
    for s in &first {
        db.execute_batch(s).unwrap();
    }
    // the rest are named once these are made
    let (rest, cut) = index_statements(&db).unwrap();
    assert!(!cut, "{rest:?}");
    for s in &rest {
        db.execute_batch(s).unwrap();
    }
    all.extend(rest);
    assert!(
        all.contains(
            &"CREATE INDEX IF NOT EXISTS main.\"order_the item\" ON \"order\" (\"the item\")"
                .to_owned()
        ),
        "{all:?}"
    );
    assert!(
        all.contains(
            &"CREATE INDEX IF NOT EXISTS main.enrollment_b_a ON enrollment (b, a)".to_owned()
        ),
        "{all:?}"
    );
    for name in [
        "main.t00_item_id_2 ON t00",
        "main.index_sqlite_item_id ON sqlite",
    ] {
        assert!(all.iter().any(|s| s.contains(name)), "{name}: {all:?}");
    }
    assert_eq!(index_statements(&db), None);
}

#[test]
fn a_column_that_needs_a_unique_constraint_is_not_told_to_be_indexed_as_well() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE city(id INTEGER PRIMARY KEY);
         CREATE TABLE person(id INTEGER PRIMARY KEY, city_id INTEGER REFERENCES city(id));
         CREATE TABLE visit(id INTEGER PRIMARY KEY, person_city_id INTEGER REFERENCES person(city_id));",
    )
    .unwrap();
    let query = "MATCH (p:person)-[:city]->(c:city) RETURN p.id AS p";
    let notices = db.cypher(query, &[]).unwrap().notices;
    let told = notices
        .iter()
        .find(|n| n.contains("unique index"))
        .expect("a notice")
        .clone();
    assert!(!told.contains("ON person (city_id)"), "{told}");
    // every statement of the notice runs, in the order it gives them
    if let Some((_, sql)) = told.split_once("run as SQL: ") {
        for statement in sql.split("; a key that").next().unwrap().split("; ") {
            db.execute_batch(statement).unwrap();
        }
    }
    let (_, constraint) = told.split_once("has no unique index: run ").expect(&told);
    for statement in constraint.split(" and ") {
        db.cypher(statement, &[]).unwrap();
    }
    let left = db.cypher(query, &[]).unwrap().notices;
    assert!(
        !left.iter().any(|n| n.contains("have no index")),
        "{left:?}"
    );
}
