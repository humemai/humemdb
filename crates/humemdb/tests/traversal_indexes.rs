//! The traversal indexes follow from the schema (#510): `CREATE PROPERTY GRAPH` makes them, the
//! SQL a refusal hands out includes them, an inferred mapping gets one notice, and a traversal
//! runs by an index in both directions.

use humemdb::{Database, Value};

const TABLES: &str = "
CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, city_id INTEGER REFERENCES city(id));
CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), since INTEGER,
                   PRIMARY KEY (src, dst));
INSERT INTO city VALUES (1, 'Delft');
INSERT INTO person VALUES (1, 'Ada', 1), (2, 'Grace', NULL);
INSERT INTO knows VALUES (1, 2, 2020);
";

fn name(table: &str, columns: &[&str]) -> String {
    humemdb_cypher::traversal::Traversal {
        table: table.into(),
        columns: columns.iter().map(|c| (*c).into()).collect(),
        rel_types: Vec::new(),
    }
    .name()
}

fn knows_dst() -> String {
    name("knows", &["dst", "src"])
}

fn person_city() -> String {
    name("person", &["city_id"])
}

fn traversals() -> Vec<String> {
    let mut v = vec![knows_dst(), person_city()];
    v.sort();
    v
}

fn database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(TABLES).unwrap();
    db
}

fn column(db: &Database, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|mut r| match r.remove(0) {
            Value::Text(t) => t,
            other => format!("{other:?}"),
        })
        .collect()
}

fn made(db: &Database) -> Vec<String> {
    column(
        db,
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND name LIKE 'humemdb\\_traversal\\_%' \
         ESCAPE '\\' ORDER BY name",
    )
}

fn recorded(db: &Database) -> Vec<String> {
    if column(
        db,
        "SELECT name FROM sqlite_schema WHERE name = 'humemdb_objects'",
    )
    .is_empty()
    {
        return Vec::new();
    }
    column(
        db,
        "SELECT object FROM humemdb_objects WHERE kind = 'TRAVERSAL' ORDER BY object",
    )
}

fn plan(db: &Database, sql: &str) -> String {
    db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|r| match &r[3] {
            Value::Text(t) => t.clone(),
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join(" | ")
}

fn pin(db: &Database) {
    let statement = db.property_graph().unwrap();
    db.execute(&statement, &[]).unwrap();
}

#[test]
fn create_property_graph_makes_exactly_the_missing_traversal_indexes() {
    let db = database();
    assert!(made(&db).is_empty(), "a plain table gets no index");
    pin(&db);
    // the foreign key, and the second column of the composite key with the first after it; the
    // key itself leads with both ends, and the primary and referenced keys are indexed already
    assert_eq!(made(&db), traversals());
    assert_eq!(recorded(&db), traversals());
    // CREATE OR REPLACE makes none twice
    let statement = db.property_graph().unwrap();
    db.execute(
        &statement.replace("CREATE PROPERTY", "CREATE OR REPLACE PROPERTY"),
        &[],
    )
    .unwrap();
    assert_eq!(made(&db), traversals());
    assert_eq!(recorded(&db), traversals());
}

#[test]
fn an_index_the_user_has_on_the_column_is_used_not_repeated() {
    let db = database();
    db.execute_batch("CREATE INDEX knows_by_dst ON knows(dst, src)")
        .unwrap();
    pin(&db);
    assert_eq!(made(&db), [person_city()]);
    assert_eq!(recorded(&db), [person_city()]);
    // and the one the user made is not HumemDB's: dropping the graph leaves it
    db.execute("DROP PROPERTY GRAPH inferred", &[]).unwrap();
    assert!(made(&db).is_empty());
    assert_eq!(
        column(
            &db,
            "SELECT name FROM sqlite_schema WHERE name = 'knows_by_dst'"
        ),
        ["knows_by_dst"]
    );
}

#[test]
fn an_index_on_one_end_of_an_edge_table_does_not_stand_for_both() {
    let db = database();
    db.execute_batch("CREATE INDEX knows_by_dst ON knows(dst)")
        .unwrap();
    pin(&db);
    assert_eq!(made(&db), traversals());
}

#[test]
fn create_or_replace_renews_the_one_column_indexes_of_an_older_version() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY);
         CREATE TABLE likes(src INTEGER NOT NULL REFERENCES person(id),
                            dst INTEGER NOT NULL REFERENCES person(id));",
    )
    .unwrap();
    pin(&db);
    let new = made(&db);
    // the database as 0.5 left it: one column each, recorded as HumemDB's own
    for index in &new {
        db.execute_batch(&format!("DROP INDEX \"{index}\""))
            .unwrap();
    }
    db.execute_batch("DELETE FROM humemdb_objects WHERE kind = 'TRAVERSAL'")
        .unwrap();
    for column in ["src", "dst"] {
        let old = name("likes", &[column]);
        db.execute_batch(&format!(
            "CREATE INDEX \"{old}\" ON likes({column});
             INSERT INTO humemdb_objects (name, kind, entity, tbl, columns, type, object, sql)
             VALUES ('{old}', 'TRAVERSAL', 'likes', 'likes', '[\"{column}\"]', 'index', '{old}', '')"
        ))
        .unwrap();
    }
    let statement = db.property_graph().unwrap();
    db.execute(
        &statement.replace("CREATE PROPERTY", "CREATE OR REPLACE PROPERTY"),
        &[],
    )
    .unwrap();
    assert_eq!(made(&db), new);
    assert_eq!(recorded(&db), new);
}

#[test]
fn a_pattern_that_closes_a_cycle_searches_by_both_ends() {
    let db = database();
    pin(&db);
    for q in [
        "SELECT dst FROM knows WHERE src = 1 AND dst = 2",
        "SELECT src FROM knows WHERE dst = 2",
    ] {
        let p = plan(&db, q);
        assert!(p.contains("USING COVERING INDEX"), "{q}: {p}");
    }
}

#[test]
fn a_traversal_index_does_not_stand_in_the_way_of_a_constraint_on_the_same_columns() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE student(id INTEGER PRIMARY KEY);
         CREATE TABLE course(id INTEGER PRIMARY KEY);
         CREATE TABLE enrollment(id INTEGER PRIMARY KEY, student_id INTEGER REFERENCES student(id),
                                 course_id INTEGER REFERENCES course(id));
         CREATE PROPERTY GRAPH g
           VERTEX TABLES (student, course, enrollment)
           EDGE TABLES (enrollment AS took
             SOURCE KEY (student_id) REFERENCES student (id)
             DESTINATION KEY (course_id) REFERENCES course (id));",
    )
    .unwrap();
    assert!(made(&db).contains(&name("enrollment", &["student_id", "course_id"])));
    db.cypher(
        "CREATE CONSTRAINT once FOR (e:enrollment) REQUIRE (e.student_id, e.course_id) IS UNIQUE",
        &[],
    )
    .unwrap();
}

#[test]
fn an_edge_table_whose_end_is_its_own_key_gets_no_index_of_both_ends() {
    let db = database();
    db.execute_batch(
        "CREATE PROPERTY GRAPH g
           VERTEX TABLES (city, person)
           EDGE TABLES (person AS lives_in
             SOURCE KEY (id) REFERENCES person (id)
             DESTINATION KEY (city_id) REFERENCES city (id));",
    )
    .unwrap();
    // `lives_in` needs `person(city_id)` alone; `knows` is inferred as before
    assert_eq!(made(&db), traversals());
}

#[test]
fn dropping_the_graph_drops_its_traversal_indexes() {
    let db = database();
    pin(&db);
    assert_eq!(made(&db), traversals());
    db.execute("DROP PROPERTY GRAPH inferred", &[]).unwrap();
    assert!(made(&db).is_empty());
    assert!(recorded(&db).is_empty());
}

#[test]
fn a_traversal_in_each_direction_runs_by_an_index() {
    let db = database();
    let queries = [
        "SELECT * FROM person WHERE city_id = 1",
        "SELECT * FROM knows WHERE src = 1",
        "SELECT * FROM knows WHERE dst = 1",
    ];
    let before: Vec<String> = queries.iter().map(|q| plan(&db, q)).collect();
    assert!(before[0].contains("SCAN person"), "{}", before[0]);
    assert!(before[2].contains("SCAN knows"), "{}", before[2]);
    pin(&db);
    for q in queries {
        let p = plan(&db, q);
        assert!(
            p.contains("USING INDEX") || p.contains("USING COVERING INDEX"),
            "{q}: {p}"
        );
        assert!(!p.contains("SCAN"), "{q}: {p}");
    }
}

#[test]
fn a_relationship_table_between_sql_tables_is_made_with_its_indexes() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO person VALUES (1, 'Ada'), (2, 'Grace');")
        .unwrap();
    // SQL made `person`, so the refusal names what is missing and gives no statement
    let refused = db
        .cypher(
            "MATCH (a:person {id: 1}), (b:person {id: 2}) CREATE (a)-[:likes]->(b)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(refused.contains("CREATE REL TABLE"), "{refused}");
    assert!(!refused.contains("Run: "), "{refused}");
    let statement = "CREATE REL TABLE likes(FROM person TO person)";
    db.execute_batch(statement).unwrap();
    let mut both = vec![
        name("likes", &["dst", "src"]),
        name("likes", &["src", "dst"]),
    ];
    both.sort();
    assert_eq!(made(&db), both);
    let created = db
        .cypher(
            "MATCH (a:person {id: 1}), (b:person {id: 2}) CREATE (a)-[:likes]->(b)",
            &[],
        )
        .unwrap();
    assert_eq!(created.counters.unwrap().relationships_created, 1);
    for q in [
        "SELECT * FROM likes WHERE src = 1",
        "SELECT * FROM likes WHERE dst = 1",
    ] {
        let p = plan(&db, q);
        assert!(p.contains("INDEX") && !p.contains("SCAN"), "{q}: {p}");
    }
    // the graph over these tables has nothing left to make
    let before = made(&db);
    pin(&db);
    assert_eq!(made(&db), before);
}

#[test]
fn an_inferred_mapping_gives_one_notice_and_an_indexed_one_none() {
    let db = database();
    let first = db
        .cypher("MATCH (p:person) RETURN p.name AS n", &[])
        .unwrap();
    assert_eq!(first.notices.len(), 1, "{:?}", first.notices);
    let text = &first.notices[0];
    assert!(
        text.contains("person(city_id)") && text.contains("knows(dst)"),
        "{text}"
    );
    assert!(
        text.contains("CREATE INDEX IF NOT EXISTS main.person_city_id ON person (city_id)"),
        "{text}"
    );
    assert!(
        !text.contains("person(id)") && !text.contains("knows(src"),
        "{text}"
    );
    // the same mapping does not say it again, on this statement or another
    let again = db
        .cypher("MATCH (p:person) RETURN p.name AS n", &[])
        .unwrap();
    assert!(again.notices.is_empty(), "{:?}", again.notices);
    let other = db.cypher("MATCH (c:city) RETURN c.name AS n", &[]).unwrap();
    assert!(other.notices.is_empty(), "{:?}", other.notices);
    // running the statement that was named fixes it
    pin(&db);
    let fixed = db
        .cypher("MATCH (p:person) RETURN p.name AS n", &[])
        .unwrap();
    assert!(fixed.notices.is_empty(), "{:?}", fixed.notices);

    let indexed = database();
    indexed
        .execute_batch(
            "CREATE INDEX person_city ON person(city_id); CREATE INDEX knows_dst ON knows(dst)",
        )
        .unwrap();
    let none = indexed
        .cypher("MATCH (p:person) RETURN p.name AS n", &[])
        .unwrap();
    assert!(none.notices.is_empty(), "{:?}", none.notices);
}

#[test]
fn a_referenced_key_that_is_not_unique_gets_the_constraint_in_the_same_notice() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE city(id INTEGER, code TEXT UNIQUE, name TEXT);
         CREATE TABLE person(id INTEGER PRIMARY KEY, city_id INTEGER REFERENCES city(id), name TEXT);
         CREATE INDEX person_city ON person(city_id);",
    )
    .unwrap();
    // city has a unique constraint (so it is a node) but its referenced column `id` is not unique
    let rows = db
        .cypher("MATCH (p:person) RETURN p.name AS n", &[])
        .unwrap();
    assert_eq!(rows.notices.len(), 1, "{:?}", rows.notices);
    assert!(
        rows.notices[0].contains(
            "CREATE CONSTRAINT city_id IF NOT EXISTS FOR (n:city) REQUIRE n.id IS UNIQUE"
        ),
        "{:?}",
        rows.notices
    );
}

#[test]
fn the_indexes_share_the_transaction_of_the_graph_whichever_it_is() {
    // inside a caller's transaction that rolls back: neither the graph nor its indexes remain
    let db = database();
    let statement = db.property_graph().unwrap();
    let rolled = db.transaction(|tx| {
        tx.execute(&statement, &[])?;
        Err::<(), _>(humemdb::Error::Rollback("undo".into()))
    });
    assert!(rolled.is_err());
    assert!(made(&db).is_empty());
    assert!(
        db.property_graph()
            .unwrap()
            .starts_with("CREATE PROPERTY GRAPH inferred")
    );
    assert!(
        column(
            &db,
            "SELECT name FROM sqlite_schema WHERE name = 'humemdb_objects'"
        )
        .is_empty()
            || recorded(&db).is_empty()
    );
    // a graph that is refused in autocommit leaves no index either
    let refused = db.execute(
        "CREATE PROPERTY GRAPH bad VERTEX TABLES (nothing_here)",
        &[],
    );
    assert!(refused.is_err());
    assert!(made(&db).is_empty());
    // inside a transaction that commits: both
    db.transaction(|tx| {
        tx.execute(&statement, &[])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(made(&db), traversals());
    // and dropping the graph in a transaction that rolls back keeps both
    let rolled = db.transaction(|tx| {
        tx.execute("DROP PROPERTY GRAPH inferred", &[])?;
        Err::<(), _>(humemdb::Error::Rollback("undo".into()))
    });
    assert!(rolled.is_err());
    assert_eq!(made(&db), traversals());
    assert_eq!(recorded(&db), traversals());
}

#[test]
fn names_do_not_collide_and_a_users_index_of_the_same_name_in_any_case_is_never_ours() {
    assert_ne!(name("a_b", &["c"]), name("a", &["b_c"]));
    let db = database();
    // the user's own unique index, named like ours in capitals: pinning leaves it, and the
    // graph's drop never removes it
    let upper = person_city().to_uppercase();
    db.execute_batch(&format!("CREATE UNIQUE INDEX {upper} ON person(name)"))
        .unwrap();
    pin(&db);
    assert!(!recorded(&db).contains(&person_city()));
    db.execute("DROP PROPERTY GRAPH inferred", &[]).unwrap();
    assert_eq!(
        column(
            &db,
            "SELECT name FROM sqlite_schema WHERE name = '{}' COLLATE NOCASE"
                .replace("{}", &upper)
                .as_str()
        ),
        [upper]
    );
}

#[test]
fn an_index_of_another_collation_or_an_expression_does_not_cover_the_column() {
    let db = database();
    db.execute_batch("CREATE INDEX person_city_nocase ON person(city_id COLLATE NOCASE)")
        .unwrap();
    let text = db
        .cypher("MATCH (p:person) RETURN p.name AS n", &[])
        .unwrap()
        .notices
        .join(" ");
    assert!(text.contains("person(city_id)"), "{text}");
    pin(&db);
    assert!(made(&db).contains(&person_city()));
    // a unique index on a key and an expression does not make the key unique
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE city(id INTEGER, code TEXT UNIQUE, name TEXT);
         CREATE UNIQUE INDEX city_expr ON city(id, lower(name));
         CREATE TABLE person(id INTEGER PRIMARY KEY, city_id INTEGER REFERENCES city(id));
         CREATE INDEX person_city ON person(city_id);",
    )
    .unwrap();
    let text = db
        .cypher("MATCH (p:person) RETURN p.id AS n", &[])
        .unwrap()
        .notices
        .join(" ");
    assert!(text.contains("CREATE CONSTRAINT city_id"), "{text}");
}

#[test]
fn a_failed_index_step_leaves_nothing_of_the_graph_in_the_callers_transaction() {
    let db = database();
    // a table of the name of an index that the graph would make: the step fails
    db.execute_batch(&format!("CREATE TABLE \"{}\"(x)", person_city()))
        .unwrap();
    let statement = db.property_graph().unwrap();
    db.transaction(|tx| {
        assert!(tx.execute(&statement, &[]).is_err());
        Ok(())
    })
    .unwrap();
    assert!(
        db.property_graph()
            .unwrap()
            .starts_with("CREATE PROPERTY GRAPH inferred")
    );
    assert!(recorded(&db).is_empty());
    assert!(made(&db).is_empty());
}

#[test]
fn explain_carries_the_warning_and_a_stale_one_is_not_told() {
    let db = database();
    let plan = db
        .explain("MATCH (p:person) RETURN p.name AS n", &[])
        .unwrap();
    assert!(
        plan.notices.iter().any(|n| n.contains("person(city_id)")),
        "{:?}",
        plan.notices
    );
    // pinned before any statement carried it: nothing is told afterwards
    pin(&db);
    let rows = db
        .cypher("MATCH (p:person) RETURN p.name AS n", &[])
        .unwrap();
    assert!(rows.notices.is_empty(), "{:?}", rows.notices);
}

#[test]
fn a_temp_table_of_the_same_name_does_not_give_its_collation_to_the_main_column() {
    let db = database();
    // a NOCASE index does not cover the BINARY column of the main table; a temp table that shadows
    // it declares the column NOCASE, which must not be read for the main one
    db.execute_batch("CREATE INDEX person_city_nocase ON person(city_id COLLATE NOCASE)")
        .unwrap();
    db.execute_batch(
        "CREATE TEMP TABLE person(id INTEGER PRIMARY KEY, city_id INTEGER COLLATE NOCASE)",
    )
    .unwrap();
    pin(&db);
    assert!(made(&db).contains(&person_city()), "{:?}", made(&db));
}

#[test]
fn an_explain_in_a_rolled_back_transaction_leaves_the_notice_state_of_the_held_mapping() {
    let db = database();
    let q = "MATCH (p:person) RETURN p.name AS n";
    // 1. a statement reads the mapping and carries its notice
    assert_eq!(db.cypher(q, &[]).unwrap().notices.len(), 1);
    // 2. an explain in a transaction that makes the graph sees no gap; the transaction is undone
    let statement = db.property_graph().unwrap();
    let undone = db.transaction(|tx| {
        tx.execute(&statement, &[])?;
        let plan = tx.explain(q, &[])?;
        assert!(plan.notices.is_empty(), "{:?}", plan.notices);
        Err::<(), _>(humemdb::Error::Rollback("undo".into()))
    });
    assert!(undone.is_err());
    assert!(made(&db).is_empty());
    // 3. the mapping is the one of step 1 and was told: a schema change that leaves the same gap
    //    does not tell it again
    db.execute_batch("CREATE TABLE other(x)").unwrap();
    let rows = db.cypher(q, &[]).unwrap();
    assert!(rows.notices.is_empty(), "{:?}", rows.notices);
    // and a committed fix still clears the state: the gap comes back, it is told again
    pin(&db);
    assert!(db.cypher(q, &[]).unwrap().notices.is_empty());
    db.execute("DROP PROPERTY GRAPH inferred", &[]).unwrap();
    assert_eq!(db.cypher(q, &[]).unwrap().notices.len(), 1);
}
