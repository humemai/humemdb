//! `MANY_ONE`, `ONE_MANY`, and `ONE_ONE` of `CREATE REL TABLE` (#1365), as LadybugDB writes
//! them: a unique index on the end, or ends, that may appear only once.

use humemdb::{Database, ImportKind, ImportOptions, OnConflict, Value};

const NODES: &str = "
CREATE NODE TABLE person(id INT64 PRIMARY KEY);
CREATE NODE TABLE city(id INT64 PRIMARY KEY);
CREATE NODE TABLE country(id INT64 PRIMARY KEY);
";

fn db(declare: &str) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(NODES).unwrap();
    db.cypher(declare, &[]).unwrap();
    db.cypher(
        "CREATE (:person {id: 1}), (:person {id: 2}), (:city {id: 1}), (:city {id: 2}),
         (:country {id: 1})",
        &[],
    )
    .unwrap();
    db
}

/// `INSERT` by SQL of an edge from person `a` to city `b`: `None`, or the error.
fn insert(db: &Database, a: i64, b: i64) -> Option<String> {
    db.execute(
        &format!("INSERT INTO lives_in (src, dst) VALUES ({a}, {b})"),
        &[],
    )
    .err()
    .map(|e| e.to_string())
}

fn link(db: &Database, how: &str, a: i64, b: i64) -> Option<String> {
    db.cypher(
        &format!("MATCH (p:person {{id: {a}}}), (c:city {{id: {b}}}) {how} (p)-[:lives_in]->(c)"),
        &[],
    )
    .err()
    .map(|e| e.to_string())
}

fn edges(db: &Database) -> Vec<Vec<Value>> {
    db.query("SELECT src, dst FROM lives_in ORDER BY src, dst", &[])
        .unwrap()
        .to_values()
}

fn pair(a: i64, b: i64) -> Vec<Value> {
    vec![Value::Integer(a), Value::Integer(b)]
}

fn assert_broken(e: Option<String>, index: &str) {
    let e = e.unwrap_or_else(|| panic!("not refused: {index}"));
    assert!(
        e.contains(&format!("UNIQUE constraint failed: index '{index}'")),
        "{e}"
    );
}

#[test]
fn each_rule_holds_for_cypher_and_sql_writes() {
    for (rule, second_from, second_to) in [
        ("MANY_ONE", false, true),
        ("ONE_MANY", true, false),
        ("ONE_ONE", false, false),
        ("MANY_MANY", true, true),
    ] {
        let db = db(&format!(
            "CREATE REL TABLE lives_in(FROM person TO city, {rule})"
        ));
        assert_eq!(link(&db, "CREATE", 1, 1), None, "{rule}");
        // a second edge from person 1
        let from = link(&db, "CREATE", 1, 2);
        assert_eq!(from.is_none(), second_from, "{rule}: {from:?}");
        if !second_from {
            let index = format!("humemdb_lives_in_{rule}_src");
            assert_broken(from, &index);
            assert_broken(insert(&db, 1, 2), &index);
        }
        db.execute("DELETE FROM lives_in WHERE NOT (src = 1 AND dst = 1)", &[])
            .unwrap();
        // a second edge to city 1
        let to = link(&db, "MERGE", 2, 1);
        assert_eq!(to.is_none(), second_to, "{rule}: {to:?}");
        if !second_to {
            let index = format!("humemdb_lives_in_{rule}_dst");
            assert_broken(to, &index);
            assert_broken(insert(&db, 2, 1), &index);
        }
        // the edge that is there is matched, not made again
        assert_eq!(link(&db, "MERGE", 1, 1), None, "{rule}");
    }
}

#[test]
fn an_update_is_held_and_a_deleted_edge_makes_room() {
    let db = db("CREATE REL TABLE lives_in(FROM person TO city, MANY_ONE)");
    assert_eq!(link(&db, "CREATE", 1, 1), None);
    assert_eq!(link(&db, "CREATE", 2, 2), None);
    let e = db
        .execute("UPDATE lives_in SET src = 1 WHERE src = 2", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("humemdb_lives_in_MANY_ONE_src"), "{e}");
    db.cypher("MATCH (:person {id: 1})-[old:lives_in]->() DELETE old", &[])
        .unwrap();
    assert_eq!(link(&db, "CREATE", 1, 2), None);
    assert_eq!(edges(&db), [pair(1, 2), pair(2, 2)]);
}

#[test]
fn the_rule_is_in_the_file_for_a_connection_that_has_none_of_humemdb() {
    let path = std::env::temp_dir().join(format!("humemdb-one-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    {
        let db = Database::open(&path).unwrap();
        db.execute_batch(NODES).unwrap();
        db.cypher(
            "CREATE REL TABLE lives_in(FROM person TO city, since INT64, MANY_ONE)",
            &[],
        )
        .unwrap();
    }
    let plain = rusqlite::Connection::open(&path).unwrap();
    plain
        .execute_batch("INSERT INTO person VALUES (1); INSERT INTO city VALUES (1), (2)")
        .unwrap();
    let add = "INSERT INTO lives_in (src, dst) VALUES (1, ?1)";
    plain.execute(add, [1]).unwrap();
    let e = plain.execute(add, [2]).unwrap_err().to_string();
    assert!(e.contains("index 'humemdb_lives_in_MANY_ONE_src'"), "{e}");
    drop(plain);
    let db = Database::open(&path).unwrap();
    assert_eq!(edges(&db), [pair(1, 1)]);
    assert_broken(insert(&db, 1, 2), "humemdb_lives_in_MANY_ONE_src");
    drop(db);
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn the_rule_follows_the_type_through_a_rename_and_goes_with_it() {
    let db = db("CREATE REL TABLE lives_in(FROM person TO city, ONE_ONE)");
    db.cypher("ALTER TABLE lives_in ADD since INT64", &[])
        .unwrap();
    db.cypher("ALTER TABLE lives_in RENAME TO home", &[])
        .unwrap();
    let add = "INSERT INTO home (src, dst) VALUES (1, 1)";
    db.execute(add, &[]).unwrap();
    let e = db.execute(add, &[]).unwrap_err().to_string();
    assert!(e.contains("index 'humemdb_home_ONE_ONE_"), "{e}");
    // the old name is free again, and so are the names of its indexes
    db.cypher(
        "CREATE REL TABLE lives_in(FROM person TO city, ONE_ONE)",
        &[],
    )
    .unwrap();
    db.cypher("DROP TABLE lives_in", &[]).unwrap();
    db.cypher("DROP CONSTRAINT humemdb_home_ONE_ONE_src", &[])
        .unwrap();
    db.execute("INSERT INTO home (src, dst) VALUES (1, 2)", &[])
        .unwrap();
    let e = db.execute(add, &[]).unwrap_err().to_string();
    assert!(e.contains("index 'humemdb_home_ONE_ONE_dst'"), "{e}");
}

#[test]
fn an_import_that_ignores_conflicts_skips_an_edge_that_breaks_the_rule() {
    let db = db("CREATE REL TABLE lives_in(FROM person TO city, MANY_ONE)");
    let file = std::env::temp_dir().join(format!("humemdb-one-{}.csv", std::process::id()));
    std::fs::write(&file, "src,dst\n1,1\n1,2\n").unwrap();
    let options = |on_conflict| ImportOptions {
        kind: ImportKind::Relationship {
            name: "lives_in".into(),
            source: None,
            target: None,
            source_key: "src".into(),
            target_key: "dst".into(),
        },
        format: None,
        on_conflict,
    };
    let e = db
        .import_file(&file, &options(OnConflict::Fail))
        .unwrap_err()
        .to_string();
    assert!(e.contains("humemdb_lives_in_MANY_ONE_src"), "{e}");
    let done = db.import_file(&file, &options(OnConflict::Ignore)).unwrap();
    assert_eq!((done.rows, done.skipped), (2, 1));
    std::fs::remove_file(&file).unwrap();
    assert_eq!(edges(&db), [pair(1, 1)]);
}

#[test]
fn ends_are_compared_as_the_key_that_they_name_compares() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE tag (name TEXT COLLATE NOCASE PRIMARY KEY);
         CREATE NODE TABLE person(id INT64 PRIMARY KEY);
         CREATE REL TABLE likes(FROM tag TO person, MANY_ONE);
         INSERT INTO tag VALUES ('ada');
         INSERT INTO person VALUES (1), (2);
         INSERT INTO likes (src, dst) VALUES ('ada', 1);",
    )
    .unwrap();
    let e = db
        .execute("INSERT INTO likes (src, dst) VALUES ('ADA', 2)", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("humemdb_likes_MANY_ONE_src"), "{e}");
}

#[test]
fn a_composite_key_is_one_end() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE seat(row INT64, n INT64, PRIMARY KEY (row, n));
         CREATE NODE TABLE person(id INT64 PRIMARY KEY);
         CREATE REL TABLE sits_in(FROM person TO seat, ONE_ONE);
         INSERT INTO person VALUES (1), (2), (3);
         INSERT INTO seat VALUES (1, 1), (1, 2);",
    )
    .unwrap();
    db.execute(
        "INSERT INTO sits_in (src, dst_row, dst_n) VALUES (1, 1, 1)",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO sits_in (src, dst_row, dst_n) VALUES (2, 1, 2)",
        &[],
    )
    .unwrap();
    let e = db
        .execute(
            "INSERT INTO sits_in (src, dst_row, dst_n) VALUES (3, 1, 1)",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("humemdb_sits_in_ONE_ONE_dst"), "{e}");
}

#[test]
fn several_pairs_are_held_where_no_two_share_the_end() {
    let db = db("CREATE REL TABLE visits(FROM person TO city, FROM person TO country, ONE_MANY)");
    let visit = "MATCH (p:person {id: 1}), (c:city {id: 1}) CREATE (p)-[:visits]->(c)";
    db.cypher(visit, &[]).unwrap();
    let e = db.cypher(visit, &[]).unwrap_err().to_string();
    assert!(e.contains("humemdb_visits_person_city_ONE_MANY_dst"), "{e}");

    for (rule, pairs, shared) in [
        (
            "MANY_ONE",
            "FROM person TO city, FROM person TO country",
            "person after FROM",
        ),
        (
            "ONE_MANY",
            "FROM person TO city, FROM country TO city",
            "city after TO",
        ),
        (
            "ONE_ONE",
            "FROM person TO city, FROM country TO city",
            "city after TO",
        ),
    ] {
        let e = db
            .cypher(&format!("CREATE REL TABLE r({pairs}, {rule})"), &[])
            .unwrap_err()
            .to_string();
        assert!(
            e.contains(&format!("{rule} is not built for r")) && e.contains(shared),
            "{e}"
        );
    }
    let made = db
        .query(
            "SELECT name FROM sqlite_schema WHERE name LIKE 'r\\_%' ESCAPE '\\'",
            &[],
        )
        .unwrap()
        .to_values();
    assert!(made.is_empty(), "{made:?}");
}
