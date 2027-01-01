//! The traversal indexes follow from the schema (#510): `CREATE REL TABLE` makes those of its
//! table, an inferred mapping gets one notice that names the missing ones as SQL, and a traversal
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

/// The `CREATE INDEX` statements that the notice of the inferred mapping names.
fn named(db: &Database) -> Vec<String> {
    let notices = db
        .explain("MATCH (c:city) RETURN c.name AS n", &[])
        .unwrap()
        .notices
        .join(" ");
    notices
        .split_once("run as SQL: ")
        .map_or("", |(_, rest)| rest)
        .split("; ")
        .take_while(|s| s.starts_with("CREATE INDEX"))
        .map(str::to_owned)
        .collect()
}

/// Run what the notice names.
fn index(db: &Database) {
    let statements = named(db);
    assert!(!statements.is_empty());
    for statement in statements {
        db.execute(&statement, &[]).unwrap();
    }
}

fn indexed(db: &Database) -> Vec<String> {
    column(
        db,
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND sql IS NOT NULL ORDER BY name",
    )
}

const GRAPH: &str = "
CREATE NODE TABLE person(id INT64 PRIMARY KEY);
CREATE REL TABLE knows(FROM person TO person, since INT64);
";

fn declared() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(GRAPH).unwrap();
    db
}

/// The two indexes of the relationship table `knows`.
fn knows() -> Vec<String> {
    let mut v = vec![
        name("knows", &["dst", "src"]),
        name("knows", &["src", "dst"]),
    ];
    v.sort();
    v
}

#[test]
fn a_pattern_that_closes_a_cycle_searches_by_both_ends() {
    let db = declared();
    for q in [
        "SELECT dst FROM knows WHERE src = 1 AND dst = 2",
        "SELECT src FROM knows WHERE dst = 2",
    ] {
        let p = plan(&db, q);
        assert!(p.contains("USING COVERING INDEX"), "{q}: {p}");
    }
}

#[test]
fn dropping_the_relationship_table_drops_its_traversal_indexes() {
    let db = declared();
    assert_eq!(made(&db), knows());
    assert_eq!(recorded(&db), knows());
    db.execute("DROP TABLE knows", &[]).unwrap();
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
    index(&db);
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
    // running the statements that were named fixes it
    index(&db);
    assert_eq!(indexed(&db), ["knows_dst_src", "person_city_id"]);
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
fn the_indexes_share_the_transaction_of_the_table_whichever_it_is() {
    let create = "CREATE REL TABLE knows(FROM person TO person)";
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE NODE TABLE person(id INT64 PRIMARY KEY)")
        .unwrap();
    // inside a caller's transaction that rolls back: neither the table nor its indexes remain
    let rolled = db.transaction(|tx| {
        tx.execute(create, &[])?;
        Err::<(), _>(humemdb::Error::Rollback("undo".into()))
    });
    assert!(rolled.is_err());
    assert!(made(&db).is_empty());
    assert!(recorded(&db).is_empty());
    // inside a transaction that commits: both
    db.transaction(|tx| {
        tx.execute(create, &[])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(made(&db), knows());
    // and dropping the table in a transaction that rolls back keeps both
    let rolled = db.transaction(|tx| {
        tx.execute("DROP TABLE knows", &[])?;
        Err::<(), _>(humemdb::Error::Rollback("undo".into()))
    });
    assert!(rolled.is_err());
    assert_eq!(made(&db), knows());
    assert_eq!(recorded(&db), knows());
}

#[test]
fn names_of_traversal_indexes_do_not_collide() {
    assert_ne!(name("a_b", &["c"]), name("a", &["b_c"]));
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
    index(&db);
    assert!(indexed(&db).contains(&"person_city_id".to_owned()));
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
fn a_failed_index_step_leaves_nothing_of_the_table_in_the_callers_transaction() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch("CREATE NODE TABLE person(id INT64 PRIMARY KEY)")
        .unwrap();
    // a table of the name of an index that the statement would make: the step fails
    let taken = name("knows", &["src", "dst"]);
    db.execute_batch(&format!("CREATE TABLE \"{taken}\"(x)"))
        .unwrap();
    db.transaction(|tx| {
        assert!(
            tx.execute("CREATE REL TABLE knows(FROM person TO person)", &[])
                .is_err()
        );
        Ok(())
    })
    .unwrap();
    assert!(column(&db, "SELECT name FROM sqlite_schema WHERE name = 'knows'").is_empty());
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
    // indexed before any statement carried it: nothing is told afterwards
    index(&db);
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
    let statements = named(&db);
    assert!(
        statements.iter().any(|s| s.contains("ON person (city_id)")),
        "{statements:?}"
    );
}

#[test]
fn an_explain_in_a_rolled_back_transaction_leaves_the_notice_state_of_the_held_mapping() {
    let db = database();
    let q = "MATCH (p:person) RETURN p.name AS n";
    // 1. a statement reads the mapping and carries its notice
    assert_eq!(db.cypher(q, &[]).unwrap().notices.len(), 1);
    // 2. an explain in a transaction that makes the indexes sees no gap; the transaction is undone
    let statements = named(&db);
    let undone = db.transaction(|tx| {
        for statement in &statements {
            tx.execute(statement, &[])?;
        }
        let plan = tx.explain(q, &[])?;
        assert!(plan.notices.is_empty(), "{:?}", plan.notices);
        Err::<(), _>(humemdb::Error::Rollback("undo".into()))
    });
    assert!(undone.is_err());
    assert!(indexed(&db).is_empty());
    // 3. the mapping is the one of step 1 and was told: a schema change that leaves the same gap
    //    does not tell it again
    db.execute_batch("CREATE TABLE other(x)").unwrap();
    let rows = db.cypher(q, &[]).unwrap();
    assert!(rows.notices.is_empty(), "{:?}", rows.notices);
    // and a committed fix still clears the state: the gap comes back, it is told again
    index(&db);
    assert!(db.cypher(q, &[]).unwrap().notices.is_empty());
    for index in indexed(&db) {
        db.execute(&format!("DROP INDEX {index}"), &[]).unwrap();
    }
    assert_eq!(db.cypher(q, &[]).unwrap().notices.len(), 1);
}
