//! `ALTER TABLE ... RENAME TO` of a table that `CREATE NODE TABLE` or `CREATE REL TABLE` declared
//! (#1363): a label or a relationship type gets another name, and everything tied to the table
//! follows it.

use humemdb::{Database, Error, Options, Value};

const SCHEMA: &str = "
CREATE NODE TABLE person(id INT64, name STRING, email STRING, e BLOB, PRIMARY KEY (id));
CREATE NODE TABLE city(id INT64, name STRING, PRIMARY KEY (id));
CREATE REL TABLE city_of(FROM person TO city, since INT64);
CREATE REL TABLE knows(FROM person TO person);
";

const DATA: &str = "CREATE (a:person {id: 1, name: 'Ada', email: 'a@x'}), \
     (b:person {id: 2, name: 'Bob', email: 'b@x'}), (c:city {id: 1, name: 'Delft'}), \
     (a)-[:city_of {since: 2020}]->(c), (a)-[:knows]->(b)";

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

fn dump(db: &Database) -> Vec<Vec<Value>> {
    let mut out = sql(
        db,
        "SELECT type, name, sql FROM sqlite_schema ORDER BY type, name",
    );
    out.extend(sql(
        db,
        "SELECT * FROM humemdb_objects ORDER BY name, object",
    ));
    out
}

/// No SQLite object and no row of the record names `old` any more.
fn gone(db: &Database, old: &str) {
    for row in dump(db) {
        for v in row {
            let Value::Text(t) = v else { continue };
            let words = t
                .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .any(|w| w == old || w.starts_with(&format!("humemdb_traversal_{old}_")));
            assert!(!words, "{old} is still in {t}");
        }
    }
}

const PAIRS: &str =
    "MATCH (p:human)-[l:LIVES_IN]->(c:town) RETURN p.name AS p, c.name AS c, l.since AS s";

#[test]
fn labels_and_types_are_renamed_with_their_foreign_keys_indexes_and_record() {
    let db = db();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.email IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT one_name FOR (p:person) REQUIRE p.name IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher("CREATE INDEX IF NOT EXISTS FOR (c:city) ON (c.name)", &[])
        .unwrap();
    db.cypher("ALTER TABLE city_of RENAME TO LIVES_IN", &[])
        .unwrap();
    db.execute("ALTER TABLE person RENAME TO human", &[])
        .unwrap();
    db.execute_batch("ALTER TABLE city RENAME TO town;")
        .unwrap();
    assert_eq!(
        rows(&db, PAIRS),
        [[text("Ada"), text("Delft"), Value::Integer(2020)]]
    );
    for old in ["city_of", "person", "city"] {
        gone(&db, old);
    }
    assert!(
        rows(&db, "MATCH (p:person) RETURN p").is_empty(),
        "the old label is gone"
    );
    assert!(sql(&db, "PRAGMA foreign_key_check").is_empty());
    // the ends are enforced, and the constraints hold under the new label
    assert!(
        db.execute("INSERT INTO LIVES_IN(src, dst) VALUES (9, 1)", &[])
            .is_err()
    );
    for q in [
        "CREATE (:human {id: 3, email: 'a@x'})",
        "CREATE (:human {id: 3, name: 'Ada'})",
    ] {
        assert!(db.cypher(q, &[]).is_err(), "{q}");
    }
    // the traversal indexes are there under the new names, both ways
    for t in ["LIVES_IN", "knows"] {
        let n = sql(
            &db,
            &format!(
                "SELECT count(*) FROM pragma_index_list('{t}') AS l JOIN humemdb_objects AS o \
                 ON o.object = l.name AND o.tbl = '{t}' WHERE o.kind = 'TRAVERSAL'"
            ),
        );
        assert_eq!(n, [[Value::Integer(2)]], "{t}");
    }
    // a constraint that the user named keeps its name; one that HumemDB named can be made again
    // for a new table of the old name
    db.cypher("DROP CONSTRAINT one_name", &[]).unwrap();
    db.execute_batch(
        "CREATE NODE TABLE person(id INT64, email STRING, PRIMARY KEY (id));
         CREATE NODE TABLE city(id INT64, name STRING, PRIMARY KEY (id));
         CREATE REL TABLE city_of(FROM person TO city);",
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.email IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher("CREATE INDEX IF NOT EXISTS FOR (c:city) ON (c.name)", &[])
        .unwrap();
    assert_eq!(
        sql(
            &db,
            "SELECT count(*) FROM pragma_index_list('city_of') WHERE origin = 'c'"
        ),
        [[Value::Integer(2)]]
    );
    assert_eq!(
        sql(
            &db,
            "SELECT count(*) FROM pragma_index_list('city') WHERE origin = 'c'"
        ),
        [[Value::Integer(1)]]
    );
    // and a renamed table is changed and dropped like any declared one
    db.cypher("ALTER TABLE human ADD age INT64", &[]).unwrap();
    db.cypher("DROP TABLE LIVES_IN", &[]).unwrap();
    db.cypher("DROP TABLE knows", &[]).unwrap();
    db.cypher("DROP TABLE human", &[]).unwrap();
}

#[test]
fn the_case_of_a_name_can_be_changed() {
    let db = db();
    db.cypher("ALTER TABLE city_of RENAME TO CITY_OF", &[])
        .unwrap();
    db.cypher("ALTER TABLE person RENAME TO Person", &[])
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (p:Person)-[:CITY_OF]->(c:city) RETURN p.name, c.name"
        ),
        [[text("Ada"), text("Delft")]]
    );
    gone(&db, "person");
    gone(&db, "city_of");
    assert!(sql(&db, "PRAGMA foreign_key_check").is_empty());
    assert_eq!(
        sql(
            &db,
            "SELECT count(*) FROM pragma_index_list('CITY_OF') WHERE origin = 'c'"
        ),
        [[Value::Integer(2)]]
    );
}

#[test]
fn search_indexes_follow_the_table() {
    let db = db();
    db.cypher(
        "CREATE FULLTEXT INDEX names IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
        &[],
    )
    .unwrap();
    db.execute(
        "UPDATE person SET e = vector_from_json(CASE id WHEN 1 THEN '[1,0]' ELSE '[0,1]' END)",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE VECTOR INDEX near ON person(e) WITH (metric = 'l2')",
        &[],
    )
    .unwrap();
    // through the SQL entry point, which also has its own statement for an indexed table
    db.execute("ALTER TABLE person RENAME TO human", &[])
        .unwrap();
    // a new table of the old name is no content of the index
    db.cypher("CREATE NODE TABLE person(id INT64, PRIMARY KEY (id))", &[])
        .unwrap();
    db.cypher("CREATE (:human {id: 3, name: 'Cleo', e: [5.0, 5.0]})", &[])
        .unwrap();
    for (word, id) in [("Ada", 1), ("Cleo", 3)] {
        assert_eq!(
            rows(
                &db,
                &format!(
                    "CALL db.index.fulltext.queryNodes('names', '{word}') YIELD node RETURN node.id"
                )
            ),
            [[Value::Integer(id)]]
        );
    }
    assert_eq!(
        sql(
            &db,
            "SELECT id FROM human ORDER BY vector_distance(e, vector_from_json('[5,5]'), 'l2') \
             LIMIT 1"
        ),
        [[Value::Integer(3)]]
    );
    db.execute(
        "INSERT INTO humemdb_fts_names(humemdb_fts_names, rank) VALUES ('integrity-check', 1)",
        &[],
    )
    .unwrap();
    db.cypher("DROP INDEX names", &[]).unwrap();
    db.cypher("DROP INDEX near", &[]).unwrap();
}

#[test]
fn a_search_index_over_a_key_table_and_one_of_a_relationship_type_follow() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE doc(key STRING, body STRING, PRIMARY KEY (key));
         CREATE REL TABLE cites(FROM doc TO doc, e BLOB);",
    )
    .unwrap();
    db.cypher(
        "CREATE (a:doc {key: 'a', body: 'kiwi'}), (b:doc {key: 'b', body: 'fig'}), \
         (a)-[:cites]->(b)",
        &[],
    )
    .unwrap();
    db.execute("UPDATE cites SET e = vector_from_json('[1,0]')", &[])
        .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX bodies IF NOT EXISTS FOR (d:doc) ON EACH [d.body]",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE VECTOR INDEX cited IF NOT EXISTS FOR ()-[r:cites]-() ON r.e OPTIONS {indexConfig: \
         {`vector.dimensions`: 2, `vector.similarity_function`: 'euclidean'}}",
        &[],
    )
    .unwrap();
    db.cypher("ALTER TABLE doc RENAME TO paper", &[]).unwrap();
    db.cypher("ALTER TABLE cites RENAME TO refs", &[]).unwrap();
    db.cypher(
        "MATCH (b:paper {key: 'b'}) CREATE (:paper {key: 'c', body: 'plum'})-[:refs]->(b)",
        &[],
    )
    .unwrap();
    db.execute(
        "UPDATE refs SET e = vector_from_json('[0,1]') WHERE src = 'c'",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(
            &db,
            "CALL db.index.fulltext.queryNodes('bodies', 'plum') YIELD node RETURN node.key"
        ),
        [[text("c")]]
    );
    assert_eq!(
        rows(
            &db,
            "CALL db.index.vector.queryRelationships('cited', 1, [0.0, 1.0]) YIELD relationship \
             RETURN type(relationship), relationship.e IS NOT NULL"
        ),
        [[text("refs"), Value::Boolean(true)]]
    );
    assert_eq!(
        sql(
            &db,
            "SELECT src FROM refs ORDER BY vector_distance(e, vector_from_json('[0,1]'), 'l2') \
             LIMIT 1"
        ),
        [[text("c")]]
    );
}

#[test]
fn refusals_change_nothing() {
    let db = db();
    db.execute_batch("CREATE TABLE plain(id INTEGER PRIMARY KEY); CREATE VIEW v AS SELECT 1 AS x;")
        .unwrap();
    let before = dump(&db);
    for (q, why) in [
        ("ALTER TABLE person RENAME TO city", "exists already"),
        ("ALTER TABLE person RENAME TO CITY", "exists already"),
        ("ALTER TABLE person RENAME TO knows", "exists already"),
        ("ALTER TABLE person RENAME TO plain", "exists already"),
        ("ALTER TABLE person RENAME TO v", "already"),
        ("ALTER TABLE person RENAME TO person", "already"),
        ("ALTER TABLE person RENAME TO humemdb_x", "not allowed"),
        ("ALTER TABLE person RENAME TO sqlite_x", "not allowed"),
        (
            "ALTER TABLE plain RENAME TO other",
            "not a table that CREATE",
        ),
        (
            "ALTER TABLE nothing RENAME TO other",
            "not a table that CREATE",
        ),
        (
            "ALTER TABLE person RENAME TO a b",
            "the end of the statement",
        ),
        (
            "ALTER TABLE knows ADD FROM person TO city",
            "pair is not added",
        ),
        (
            "ALTER TABLE knows DROP FROM person TO person",
            "pair is not added",
        ),
        (
            "ALTER TABLE knows ADD IF NOT EXISTS FROM person TO city",
            "pair is not added",
        ),
    ] {
        let e = db.cypher(q, &[]).unwrap_err().to_string();
        assert!(e.contains(why), "{q}: {e}");
        assert_eq!(dump(&db), before, "{q}");
    }
    db.execute("PRAGMA legacy_alter_table = ON", &[]).unwrap();
    let e = db
        .cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("legacy_alter_table"), "{e}");
    assert_eq!(dump(&db), before);
}

#[test]
fn columns_named_from_and_to_are_columns() {
    let db = db();
    for q in [
        "ALTER TABLE knows ADD from STRING",
        "ALTER TABLE knows ADD \"to\" STRING DEFAULT 'x'",
        "ALTER TABLE knows RENAME to TO until",
        "ALTER TABLE knows DROP from",
        "ALTER TABLE knows ADD `from` STRING",
        "ALTER TABLE knows RENAME until TO to",
        "ALTER TABLE knows DROP `from`",
        // a table that is named to
        "ALTER TABLE knows RENAME TO to",
    ] {
        db.cypher(q, &[]).unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    assert_eq!(sql(&db, "SELECT \"to\" FROM \"to\""), [[text("x")]]);
}

#[test]
fn a_rollback_takes_the_rename_with_it() {
    let db = db();
    db.cypher(
        "CREATE FULLTEXT INDEX names IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
        &[],
    )
    .unwrap();
    let before = dump(&db);
    let out: Result<(), Error> = db.transaction(|tx| {
        tx.cypher("ALTER TABLE person RENAME TO human", &[])?;
        tx.execute("ALTER TABLE city_of RENAME TO LIVES_IN", &[])?;
        let n = tx.cypher("MATCH (:human)-[:LIVES_IN]->(c) RETURN c.name", &[])?;
        assert_eq!(n.to_values(), [[text("Delft")]]);
        Err(Error::Misuse("stop".into()))
    });
    assert!(out.is_err());
    assert_eq!(dump(&db), before);
    assert_eq!(
        rows(&db, "MATCH (p:person)-[:city_of]->() RETURN p.name"),
        [[text("Ada")]]
    );
}

#[test]
fn another_handle_on_the_file_reads_the_new_name() {
    let dir = std::env::temp_dir().join(format!("humemdb-1363-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("r.db");
    let db = Database::open(&path).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(DATA, &[]).unwrap();
    let other = Database::open(&path).unwrap();
    // its mapping and its compiled programs are of the old names
    let q = "MATCH (p:person)-[:city_of]->(c) RETURN c.name";
    assert_eq!(rows(&other, q), [[text("Delft")]]);
    db.cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap();
    db.cypher("ALTER TABLE city_of RENAME TO LIVES_IN", &[])
        .unwrap();
    assert!(rows(&other, q).is_empty());
    assert_eq!(
        rows(&other, "MATCH (p:human)-[:LIVES_IN]->(c) RETURN c.name"),
        [[text("Delft")]]
    );
    drop((db, other));
    let again = Database::open(&path).unwrap();
    assert_eq!(
        rows(&again, "MATCH (p:human)-[:knows]->(b) RETURN b.name"),
        [[text("Bob")]]
    );
    drop(again);
    let _ = std::fs::remove_dir_all(dir);
}

/// The analytical copy has its own tables and change log by table name: it follows the rename, and
/// a new table of the old name is not mixed with the renamed one.
#[cfg(feature = "analytics")]
#[test]
fn the_duckdb_copy_follows_the_rename() {
    use humemdb::Engine;
    let dir = std::env::temp_dir().join(format!("humemdb-1363-duck-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::open(dir.join("r.db")).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(DATA, &[]).unwrap();
    let names = |label: &str| {
        let q = format!("MATCH (p:{label}) RETURN p.name AS n, count(*) AS c ORDER BY n");
        let r = db.cypher_on(&q, &[], Engine::DuckDb).unwrap();
        assert_eq!(r.engine, Engine::DuckDb, "{}", r.reason);
        r.rows.to_values()
    };
    let one = |v: &[&str]| {
        v.iter()
            .map(|n| vec![text(n), Value::Integer(1)])
            .collect::<Vec<_>>()
    };
    assert_eq!(names("person"), one(&["Ada", "Bob"]));
    db.cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap();
    db.cypher("CREATE (:human {id: 3, name: 'Cleo'})", &[])
        .unwrap();
    assert_eq!(names("human"), one(&["Ada", "Bob", "Cleo"]));
    db.cypher(
        "CREATE NODE TABLE person(id INT64, name STRING, PRIMARY KEY (id))",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:person {id: 9, name: 'New'})", &[])
        .unwrap();
    assert_eq!(names("person"), one(&["New"]));
    assert_eq!(names("human").len(), 3);
    db.cypher("ALTER TABLE human RENAME TO Human", &[]).unwrap();
    db.cypher("MATCH (p:Human {id: 3}) DELETE p", &[]).unwrap();
    assert_eq!(names("Human"), one(&["Ada", "Bob"]));
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_table_that_a_constraint_made_is_renamed_and_completed_under_the_new_name() {
    let db = Database::open_in_memory().unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (u:User) REQUIRE u.email IS UNIQUE",
        &[],
    )
    .unwrap();
    db.cypher("ALTER TABLE User RENAME TO Account", &[])
        .unwrap();
    // still open to a later constraint
    db.cypher(
        "CREATE CONSTRAINT FOR (u:Account) REQUIRE u.age IS :: INTEGER",
        &[],
    )
    .unwrap();
    db.cypher("CREATE (:Account {email: 'a@x', age: 36})", &[])
        .unwrap();
    assert!(db.cypher("CREATE (:Account {email: 'a@x'})", &[]).is_err());
}

/// The server opens its database restricted: the statement reads a PRAGMA to guard itself.
#[test]
fn a_restricted_database_renames_too() {
    let dir = std::env::temp_dir().join(format!("humemdb-1363-r-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut options = Options::default();
    options.restricted = true;
    let db = Database::open_with(dir.join("r.db"), options).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.cypher(DATA, &[]).unwrap();
    db.cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap();
    db.execute("ALTER TABLE human RENAME TO Human", &[])
        .unwrap();
    assert_eq!(
        rows(&db, "MATCH (p:Human {id: 1}) RETURN p.name"),
        [[text("Ada")]]
    );
    assert!(db.execute("PRAGMA legacy_alter_table = ON", &[]).is_err());
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// The unnamed constraint of `person(contact_email)` would get the name, but for the case, that
/// the one of `Human_contact(email)` has.
#[test]
fn a_rename_never_loses_a_constraint_to_a_taken_index_name() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE person(id INT64, contact_email STRING, PRIMARY KEY (id));
         CREATE NODE TABLE Human_contact(id INT64, email STRING, PRIMARY KEY (id));",
    )
    .unwrap();
    for q in [
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.contact_email IS UNIQUE",
        "CREATE CONSTRAINT FOR (h:Human_contact) REQUIRE h.email IS UNIQUE",
        "CREATE (:person {id: 1, contact_email: 'a@x'})",
    ] {
        db.cypher(q, &[]).unwrap();
    }
    let before = dump(&db);
    let e = db
        .cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("DROP CONSTRAINT humemdb_person_contact_email_unique"),
        "{e}"
    );
    assert_eq!(dump(&db), before);
    assert!(
        db.cypher("CREATE (:person {id: 2, contact_email: 'a@x'})", &[])
            .is_err()
    );
}

#[test]
fn a_temp_table_takes_the_sql_statement_that_does_not_say_main() {
    let db = db();
    db.execute_batch("CREATE TEMP TABLE person(id INTEGER PRIMARY KEY, old INT)")
        .unwrap();
    let before = dump(&db);
    let temp = |db: &Database, name: &str| {
        sql(
            db,
            &format!("SELECT name FROM pragma_table_info('{name}', 'temp') ORDER BY cid"),
        )
    };
    db.execute("ALTER TABLE person ADD age INTEGER", &[])
        .unwrap();
    db.execute("ALTER TABLE person RENAME old TO years", &[])
        .unwrap();
    db.execute("ALTER TABLE person DROP age", &[]).unwrap();
    db.execute("ALTER TABLE person RENAME TO scratch", &[])
        .unwrap();
    assert_eq!(temp(&db, "scratch"), [[text("id")], [text("years")]]);
    assert_eq!(dump(&db), before);
    db.execute_batch("CREATE TEMP TABLE person(x); DROP TABLE person;")
        .unwrap();
    assert!(temp(&db, "person").is_empty());
    assert_eq!(dump(&db), before);
    // `main.` and Cypher name the graph's table
    db.execute_batch("CREATE TEMP TABLE person(x)").unwrap();
    db.execute("ALTER TABLE main.person RENAME TO human", &[])
        .unwrap();
    // but not back to the name that the temp table has
    let e = db
        .cypher("ALTER TABLE human RENAME TO person", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("temp.person exists"), "{e}");
    assert_eq!(temp(&db, "person"), [[text("x")]]);
    assert_eq!(
        rows(&db, "MATCH (p:human {id: 1}) RETURN p.name"),
        [[text("Ada")]]
    );
}

/// A mapping given at open names tables, which HumemDB cannot rewrite.
#[test]
fn a_table_that_the_mapping_given_at_open_names_is_not_renamed() {
    use humemdb::Mapping;
    use humemdb_cypher::mapping::{NodeSource, Property, ValueType};
    let dir = std::env::temp_dir().join(format!("humemdb-1363-m-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("r.db");
    Database::open(&path)
        .unwrap()
        .execute_batch(SCHEMA)
        .unwrap();
    let mut mapping = Mapping::default();
    mapping.nodes.push(NodeSource {
        labels: vec!["person".into()],
        table: "person".into(),
        key: vec!["id".into()],
        properties: vec![Property {
            name: "id".into(),
            column: "id".into(),
            value_type: ValueType::Integer,
        }],
    });
    let db = Database::open_with(&path, Options::with_mapping(mapping)).unwrap();
    // a forced read (the shadow mode of the soak) makes the copy, whose log and triggers are no change of the schema
    let mine = |db: &Database| {
        let mut rows = dump(db);
        rows.retain(|r| {
            !matches!(&r[1], Value::Text(n) if n.starts_with("humemdb_analytics") || n.as_str() == "sqlite_sequence")
        });
        rows
    };
    let before = mine(&db);
    for q in [
        "ALTER TABLE person RENAME TO human",
        "ALTER TABLE person RENAME TO Person",
    ] {
        let e = db.cypher(q, &[]).unwrap_err().to_string();
        assert!(
            e.contains("mapping given when the database was opened"),
            "{e}"
        );
        assert!(db.execute(q, &[]).is_err());
        assert_eq!(mine(&db), before);
    }
    // a table that the mapping does not name is renamed
    db.cypher("ALTER TABLE city RENAME TO town", &[]).unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_column_that_reads_like_an_fts5_option_is_no_option() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE doc(key STRING, `content='doc'` STRING, PRIMARY KEY (key));",
    )
    .unwrap();
    db.cypher("CREATE (:doc {key: 'a', `content='doc'`: 'kiwi'})", &[])
        .unwrap();
    db.cypher(
        "CREATE FULLTEXT INDEX f IF NOT EXISTS FOR (d:doc) ON EACH [d.`content='doc'`]",
        &[],
    )
    .unwrap();
    db.cypher("ALTER TABLE doc RENAME TO paper", &[]).unwrap();
    db.cypher("CREATE (:paper {key: 'b', `content='doc'`: 'fig'})", &[])
        .unwrap();
    for (word, key) in [("kiwi", "a"), ("fig", "b")] {
        assert_eq!(
            rows(
                &db,
                &format!(
                    "CALL db.index.fulltext.queryNodes('f', '{word}') YIELD node RETURN node.key"
                )
            ),
            [[text(key)]]
        );
    }
}

/// A search index has its name in the record only: the constraint that is made again must not
/// take it, or `DROP INDEX` of one would drop both.
#[test]
fn a_rename_does_not_give_an_index_the_name_of_a_search_index() {
    let db = db();
    db.cypher(
        "CREATE FULLTEXT INDEX humemdb_human_email_unique IF NOT EXISTS FOR (c:city) ON EACH [c.name]",
        &[],
    )
    .unwrap();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.email IS UNIQUE",
        &[],
    )
    .unwrap();
    let before = dump(&db);
    let e = db
        .cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("is taken"), "{e}");
    assert_eq!(dump(&db), before);
}

/// A trigger and an index may have one name.
#[test]
fn a_trigger_of_the_new_index_name_is_no_obstacle() {
    let db = db();
    db.cypher(
        "CREATE CONSTRAINT FOR (p:person) REQUIRE p.email IS UNIQUE",
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE TRIGGER humemdb_human_email_unique AFTER DELETE ON city BEGIN SELECT 1; END",
        &[],
    )
    .unwrap();
    db.cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap();
}

#[test]
fn a_temp_table_of_the_search_table_name_does_not_take_the_rebuild() {
    let db = db();
    db.cypher(
        "CREATE FULLTEXT INDEX f IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
        &[],
    )
    .unwrap();
    db.execute("CREATE TEMP TABLE humemdb_fts_f(humemdb_fts_f)", &[])
        .unwrap();
    db.cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap();
    assert_eq!(
        sql(&db, "SELECT count(*) FROM temp.humemdb_fts_f"),
        [[Value::Integer(0)]]
    );
    db.execute("DROP TABLE temp.humemdb_fts_f", &[]).unwrap();
    assert_eq!(
        rows(
            &db,
            "CALL db.index.fulltext.queryNodes('f', 'Ada') YIELD node RETURN node.id"
        ),
        [[Value::Integer(1)]]
    );
}

#[test]
fn a_case_change_is_refused_when_a_temp_table_has_the_name_it_goes_through() {
    let db = db();
    db.execute_batch(
        "CREATE TEMP TABLE humemdb_renaming(x);
         CREATE TEMP VIEW seen AS SELECT name FROM person;",
    )
    .unwrap();
    let e = db
        .cypher("ALTER TABLE person RENAME TO Person", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("temp.humemdb_renaming"), "{e}");
    assert_eq!(sql(&db, "SELECT count(*) FROM seen"), [[Value::Integer(2)]]);
}

/// A number such as `.5` has a dot, which names no schema.
#[test]
fn a_dot_that_is_no_schema_leaves_the_statement_to_the_temp_table() {
    let db = db();
    db.execute_batch("CREATE TEMP TABLE person(x)").unwrap();
    let before = dump(&db);
    db.execute("ALTER TABLE person ADD COLUMN score REAL DEFAULT .5", &[])
        .unwrap();
    assert_eq!(
        sql(
            &db,
            "SELECT count(*) FROM pragma_table_info('person', 'temp')"
        ),
        [[Value::Integer(2)]]
    );
    assert_eq!(dump(&db), before);
}

#[test]
fn an_index_name_of_the_form_that_humemdb_gives_is_not_written_by_a_statement() {
    let db = db();
    for q in [
        "CREATE CONSTRAINT humemdb_person_email_unique IF NOT EXISTS FOR (p:person) REQUIRE p.email IS UNIQUE",
        "CREATE CONSTRAINT Humemdb_x IF NOT EXISTS FOR (p:Undeclared) REQUIRE p.email IS UNIQUE",
        "CREATE INDEX humemdb_person_name IF NOT EXISTS FOR (p:person) ON (p.name)",
    ] {
        let before = dump(&db);
        let e = db.cypher(q, &[]).unwrap_err().to_string();
        assert!(e.contains("start with humemdb_"), "{q}: {e}");
        assert_eq!(dump(&db), before, "{q}");
    }
}

/// A mapping given at open can name a table in a search index only.
#[test]
fn a_table_that_a_search_index_of_the_given_mapping_names_is_not_renamed() {
    use humemdb::Mapping;
    use humemdb_cypher::mapping::{SearchIndex, SearchKind};
    let dir = std::env::temp_dir().join(format!("humemdb-1363-s-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("r.db");
    Database::open(&path)
        .unwrap()
        .execute_batch(SCHEMA)
        .unwrap();
    let mut mapping = Mapping::default();
    mapping.search.push(SearchIndex {
        name: "names".into(),
        kind: SearchKind::FullText,
        table: "person".into(),
        search_table: "names_fts".into(),
        key_table: None,
        columns: vec!["name".into()],
        tokenizer: None,
        graph: None,
    });
    let db = Database::open_with(&path, Options::with_mapping(mapping)).unwrap();
    let e = db
        .cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("mapping given when the database was opened"),
        "{e}"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_table_is_not_renamed_to_the_name_of_a_pragma() {
    let db = db();
    let before = dump(&db);
    for to in ["pragma_table_list", "PRAGMA_x"] {
        let e = db
            .cypher(&format!("ALTER TABLE city RENAME TO {to}"), &[])
            .unwrap_err()
            .to_string();
        assert!(e.contains("starts with pragma_"), "{e}");
    }
    assert_eq!(dump(&db), before);
    assert_eq!(rows(&db, "MATCH (p:person) RETURN p.id").len(), 2);
}

/// A table of that name takes the place of the table-valued form of the pragma.
#[test]
fn a_table_named_as_the_legacy_alter_pragma_does_not_hide_the_setting() {
    for made in [
        "CREATE TABLE pragma_legacy_alter_table(x); INSERT INTO pragma_legacy_alter_table VALUES (1)",
        "CREATE TEMP TABLE pragma_legacy_alter_table(legacy_alter_table)",
    ] {
        let db = db();
        db.execute_batch(made).unwrap();
        db.execute("PRAGMA legacy_alter_table = ON", &[]).unwrap();
        let e = db
            .cypher("ALTER TABLE person RENAME TO human", &[])
            .unwrap_err()
            .to_string();
        assert!(e.contains("legacy_alter_table = OFF"), "{made}: {e}");
        db.execute("PRAGMA legacy_alter_table = OFF", &[]).unwrap();
        db.cypher("ALTER TABLE person RENAME TO human", &[])
            .unwrap();
    }
}

#[test]
fn a_table_is_not_renamed_to_the_name_of_a_temp_table() {
    let db = db();
    db.execute_batch("CREATE TEMP TABLE human(id)").unwrap();
    let before = dump(&db);
    let e = db
        .cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("temp.human exists"), "{e}");
    assert_eq!(dump(&db), before);
}

#[test]
fn a_temp_view_of_the_table_is_not_handed_to_a_temp_table_of_the_new_name() {
    let db = db();
    db.execute_batch(
        "CREATE TEMP TABLE human(name);
         CREATE TEMP VIEW seen AS SELECT name FROM person;",
    )
    .unwrap();
    let before = dump(&db);
    let e = db
        .cypher("ALTER TABLE person RENAME TO Human", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("temp.Human exists"), "{e}");
    assert_eq!(dump(&db), before);
    assert_eq!(sql(&db, "SELECT count(*) FROM seen"), [[Value::Integer(2)]]);
}

/// The index of the renamed table keeps the name that HumemDB gave it, which an unnamed one of a
/// new table of the old name would have too.
#[test]
fn an_unnamed_search_index_does_not_take_a_renamed_index_for_its_own() {
    let db = db();
    let creates = [
        "CREATE FULLTEXT INDEX IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
        "CREATE VECTOR INDEX IF NOT EXISTS FOR (p:person) ON p.e \
         OPTIONS {indexConfig: {`vector.dimensions`: 2}}",
    ];
    for q in creates {
        db.cypher(q, &[]).unwrap();
        // the same statement again is the index that is there
        db.cypher(q, &[]).unwrap();
    }
    db.cypher("ALTER TABLE person RENAME TO human", &[])
        .unwrap();
    db.execute_batch("CREATE NODE TABLE person(id INT64, name STRING, e BLOB, PRIMARY KEY (id))")
        .unwrap();
    let before = dump(&db);
    for q in creates {
        let e = db.cypher(q, &[]).unwrap_err().to_string();
        assert!(e.contains("is taken by an index on human"), "{q}: {e}");
    }
    assert_eq!(dump(&db), before);
    // nor does an unnamed range index, whose name ends with the property
    db.cypher("ALTER TABLE person ADD name_fulltext STRING", &[])
        .unwrap();
    let before = dump(&db);
    let q = "CREATE INDEX IF NOT EXISTS FOR (p:person) ON (p.name_fulltext)";
    let e = db.cypher(q, &[]).unwrap_err().to_string();
    assert!(e.contains("is taken by an index on human"), "{e}");
    assert_eq!(dump(&db), before);
    db.cypher(
        "CREATE FULLTEXT INDEX names IF NOT EXISTS FOR (p:person) ON EACH [p.name]",
        &[],
    )
    .unwrap();
}

/// The record holds the columns of an index as JSON, which escapes a newline as `\u000a`.
#[test]
fn a_rename_reads_the_columns_of_the_record_as_json() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE NODE TABLE pair(`a\nb` INT64, c INT64, PRIMARY KEY (`a\nb`, c));
         CREATE REL TABLE link(FROM pair TO pair);",
    )
    .unwrap();
    db.cypher("ALTER TABLE link RENAME TO joined", &[]).unwrap();
    let columns = sql(
        &db,
        "SELECT i.name FROM pragma_index_list('joined') AS l, pragma_index_info(l.name) AS i \
         WHERE l.name LIKE 'humemdb_traversal_%'",
    );
    assert!(columns.contains(&vec![text("src_a\nb")]), "{columns:?}");
}
