//! `CREATE PROPERTY GRAPH` and `DROP PROPERTY GRAPH` are the mapping override (#444): parsed by
//! HumemDB, stored in the record table of the database, applied on top of the inferred mapping
//! for every connection, and readable back as the same DDL.

use humemdb::{Database, Error, Value};

const TABLES: &str = "
CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, city_id INTEGER REFERENCES city(id));
CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id), since INTEGER,
                   PRIMARY KEY (src, dst));
CREATE TABLE note(id INTEGER PRIMARY KEY, day TEXT, body TEXT);
INSERT INTO city VALUES (1, 'Delft');
INSERT INTO person VALUES (1, 'Ada', 1), (2, 'Grace', NULL);
INSERT INTO knows VALUES (1, 2, 2020);
INSERT INTO note VALUES (1, '2026-01-31', 'hello');
";

fn database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(TABLES).unwrap();
    db
}

fn names(db: &Database, query: &str) -> Vec<Value> {
    db.cypher(query, &[])
        .unwrap()
        .to_values()
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect()
}

fn misuse(e: Error) -> String {
    match e {
        Error::Misuse(m) => m.to_string(),
        other => panic!("not a misuse: {other}"),
    }
}

const RENAME: &str = "CREATE PROPERTY GRAPH g
    VERTEX TABLES (person PROPERTIES (id, name AS full_name) LABEL Person)
    EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
                 DESTINATION KEY (dst) REFERENCES person (id) LABEL KNOWS)";

#[test]
fn the_graph_overrides_the_tables_it_names_and_inference_keeps_the_rest() {
    let db = database();
    // inferred: the label is the table's name
    assert_eq!(
        names(&db, "MATCH (p:person) RETURN p.name AS n ORDER BY n").len(),
        2
    );
    db.execute(RENAME, &[]).unwrap();
    let got = names(
        &db,
        "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.full_name AS a, b.full_name AS b",
    );
    assert_eq!(got, [Value::Text("Ada".into())]);
    // the old names match nothing, and a table the graph does not name keeps its inferred mapping
    assert!(names(&db, "MATCH (p:person) RETURN p.name AS n").is_empty());
    assert_eq!(names(&db, "MATCH (c:city) RETURN c.name AS n").len(), 1);
    // person's own foreign key to city stays, since the graph names no edge table on person
    assert_eq!(
        names(&db, "MATCH (p:Person)-[:city]->(c:city) RETURN c.name AS n").len(),
        1
    );
}

#[test]
fn the_mapping_reads_back_as_ddl_that_makes_it() {
    let db = database();
    let inferred = db.property_graph().unwrap();
    assert!(
        inferred.starts_with("CREATE PROPERTY GRAPH inferred"),
        "{inferred}"
    );
    assert!(inferred.contains("knows"), "{inferred}");
    db.execute(RENAME, &[]).unwrap();
    let now = db.property_graph().unwrap();
    assert!(now.starts_with("CREATE PROPERTY GRAPH g"), "{now}");
    assert!(now.contains("name AS full_name"), "{now}");
    // run back, it gives the same mapping and the same read back
    db.execute("DROP PROPERTY GRAPH g", &[]).unwrap();
    db.execute(&now, &[]).unwrap();
    assert_eq!(db.property_graph().unwrap(), now);
    // the inferred one runs back as well
    db.execute("DROP PROPERTY GRAPH g", &[]).unwrap();
    let again = db.property_graph().unwrap();
    assert_eq!(again, inferred);
    db.execute(&inferred, &[]).unwrap();
    assert_eq!(db.property_graph().unwrap(), inferred);
}

#[test]
fn drop_returns_to_inference_and_a_second_graph_is_refused_with_the_fix() {
    let db = database();
    db.execute(RENAME, &[]).unwrap();
    let e = misuse(db.execute(RENAME, &[]).unwrap_err());
    assert!(
        e.contains("DROP PROPERTY GRAPH g") && e.contains("CREATE OR REPLACE"),
        "{e}"
    );
    let e = misuse(
        db.execute("CREATE PROPERTY GRAPH h VERTEX TABLES (city)", &[])
            .unwrap_err(),
    );
    assert!(
        e.contains("one graph") && e.contains("DROP PROPERTY GRAPH g"),
        "{e}"
    );
    // IF NOT EXISTS and OR REPLACE
    db.execute(
        &RENAME.replace(
            "CREATE PROPERTY GRAPH g",
            "CREATE PROPERTY GRAPH IF NOT EXISTS g",
        ),
        &[],
    )
    .unwrap();
    db.execute(
        "CREATE OR REPLACE PROPERTY GRAPH h VERTEX TABLES (city LABEL Town)",
        &[],
    )
    .unwrap();
    assert_eq!(names(&db, "MATCH (c:Town) RETURN c.name AS n").len(), 1);
    assert!(names(&db, "MATCH (p:Person) RETURN p.name AS n").is_empty());
    let e = misuse(db.execute("DROP PROPERTY GRAPH g", &[]).unwrap_err());
    assert!(e.contains("the database has h"), "{e}");
    db.execute("DROP PROPERTY GRAPH h", &[]).unwrap();
    let e = misuse(db.execute("DROP PROPERTY GRAPH h", &[]).unwrap_err());
    assert!(
        e.contains("nothing to drop") && e.contains("inferred"),
        "{e}"
    );
    db.execute("DROP PROPERTY GRAPH IF EXISTS h", &[]).unwrap();
    // inference again
    assert_eq!(names(&db, "MATCH (p:person) RETURN p.name AS n").len(), 2);
}

#[test]
fn a_statement_that_does_not_fit_the_tables_stores_nothing() {
    let db = database();
    let e = misuse(
        db.execute("CREATE PROPERTY GRAPH g VERTEX TABLES (nope)", &[])
            .unwrap_err(),
    );
    assert!(
        e.contains("the table nope does not exist") && e.contains("person"),
        "{e}"
    );
    let e = misuse(
        db.execute(
            "CREATE PROPERTY GRAPH g VERTEX TABLES (person DYNAMIC LABEL (nope))",
            &[],
        )
        .unwrap_err(),
    );
    assert!(e.contains("nope"), "{e}");
    let e = misuse(
        db.execute("CREATE PROPERTY GRAPH g VERTEX TABLES person", &[])
            .unwrap_err(),
    );
    assert!(
        e.contains("expected `(`") && e.contains("the form is CREATE PROPERTY GRAPH"),
        "{e}"
    );
    // nothing was stored, so the mapping is the inferred one
    assert!(
        db.property_graph()
            .unwrap()
            .starts_with("CREATE PROPERTY GRAPH inferred")
    );
    assert_eq!(names(&db, "MATCH (p:person) RETURN p.name AS n").len(), 2);
}

#[test]
fn a_cast_types_a_column_and_a_batch_and_a_block_run_the_statement() {
    let db = database();
    db.execute_batch(
        "CREATE PROPERTY GRAPH g VERTEX TABLES (note PROPERTIES (id, CAST(day AS DATE) AS day, body) LABEL Note);
         CREATE INDEX note_day ON note(day);",
    )
    .unwrap();
    let rows = db.cypher("MATCH (n:Note) RETURN n.day AS d", &[]).unwrap();
    assert_eq!(rows.types()[0], humemdb::Type::Date);
    assert!(
        db.property_graph()
            .unwrap()
            .contains("CAST(day AS DATE) AS day")
    );
    // inside a block, and rolled back with it
    let rolled = db.transaction(|tx| {
        tx.execute("DROP PROPERTY GRAPH g", &[])?;
        assert!(
            tx.property_graph()?
                .starts_with("CREATE PROPERTY GRAPH inferred")
        );
        Err::<(), _>(Error::Rollback("undo".into()))
    });
    assert!(rolled.is_err());
    assert!(
        db.property_graph()
            .unwrap()
            .starts_with("CREATE PROPERTY GRAPH g")
    );
    db.transaction(|tx| {
        tx.execute("DROP PROPERTY GRAPH g", &[])?;
        Ok(())
    })
    .unwrap();
    assert!(
        db.property_graph()
            .unwrap()
            .starts_with("CREATE PROPERTY GRAPH inferred")
    );
}

#[test]
fn the_graph_lives_in_the_file_and_every_connection_sees_it() {
    let dir = std::env::temp_dir().join(format!("humemdb-pg-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("db.sqlite");
    {
        let db = Database::open(&path).unwrap();
        db.execute_batch(TABLES).unwrap();
        // warm a read connection first: a change must reach it
        assert_eq!(names(&db, "MATCH (p:person) RETURN p.name AS n").len(), 2);
        db.execute(RENAME, &[]).unwrap();
        assert_eq!(
            names(&db, "MATCH (p:Person) RETURN p.full_name AS n").len(),
            2
        );
    }
    let db = Database::open(&path).unwrap();
    assert_eq!(
        names(&db, "MATCH (p:Person) RETURN p.full_name AS n").len(),
        2
    );
    // a table the graph names is gone: the statement says what to do
    db.execute("ALTER TABLE knows RENAME TO met", &[]).unwrap();
    let e = db
        .cypher("MATCH (p:Person) RETURN p.full_name AS n", &[])
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("no longer fits") && e.contains("DROP PROPERTY GRAPH g"),
        "{e}"
    );
    db.execute("DROP PROPERTY GRAPH g", &[]).unwrap();
    assert_eq!(names(&db, "MATCH (p:person) RETURN p.name AS n").len(), 2);
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

const OPEN: &str = "
CREATE TABLE thing(id INTEGER PRIMARY KEY, kind TEXT NOT NULL, props TEXT, title TEXT);
INSERT INTO thing VALUES (1, 'Person', '{\"name\": \"Ada\", \"age\": 36}', 'a');
INSERT INTO thing VALUES (2, 'Person', '{\"name\": \"Grace\"}', 'b');
INSERT INTO thing VALUES (3, 'Place', '{\"name\": \"Delft\"}', 'c');
CREATE TABLE link(id INTEGER PRIMARY KEY, src INTEGER REFERENCES thing(id), dst INTEGER REFERENCES thing(id));
INSERT INTO link VALUES (1, 1, 3), (2, 2, 3);
";

const OPEN_GRAPH: &str = "CREATE PROPERTY GRAPH g
    VERTEX TABLES (thing LABEL Thing PROPERTIES (id, title) DYNAMIC LABEL (kind) DYNAMIC PROPERTIES (props))
    EDGE TABLES (link SOURCE KEY (src) REFERENCES thing (id)
                 DESTINATION KEY (dst) REFERENCES thing (id) LABEL LIVES)";

fn open_database() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(OPEN).unwrap();
    db.execute(OPEN_GRAPH, &[]).unwrap();
    db
}

#[test]
fn a_label_column_and_a_json_column_map_the_open_graph() {
    let db = open_database();
    let text = |s: &str| Value::Text(s.into());
    // a label that is not the mapping's is a test of the label column
    assert_eq!(
        names(&db, "MATCH (p:Person) RETURN p.name AS n ORDER BY n"),
        [text("Ada"), text("Grace")]
    );
    assert_eq!(
        names(&db, "MATCH (p:Place) RETURN p.name AS n"),
        [text("Delft")]
    );
    assert!(names(&db, "MATCH (p:Nobody) RETURN p.name AS n").is_empty());
    // the mapping's own label is every row; a listed property is read from its column, and a
    // property the mapping does not list from the JSON column
    assert_eq!(names(&db, "MATCH (t:Thing) RETURN t.title AS n").len(), 3);
    assert_eq!(
        names(&db, "MATCH (t:Thing) WHERE t.age > 30 RETURN t.name AS n"),
        [text("Ada")]
    );
    assert_eq!(
        names(&db, "MATCH (p:Person {name: 'Grace'}) RETURN p.title AS n"),
        [text("b")]
    );
    // labels() has the mapping's labels and the column's value
    let Value::List(mut l) = names(&db, "MATCH (p:Place) RETURN labels(p) AS l").remove(0) else {
        panic!("not a list")
    };
    l.sort_by_key(|v| format!("{v:?}"));
    assert_eq!(l, [text("Place"), text("Thing")]);
    // a relationship ends at a labelled row
    assert_eq!(
        names(
            &db,
            "MATCH (p:Person)-[:LIVES]->(c:Place) RETURN p.name AS n ORDER BY n"
        ),
        [text("Ada"), text("Grace")]
    );
}

#[test]
fn the_open_graph_reads_back_and_a_node_is_deleted_by_its_key() {
    let db = open_database();
    let ddl = db.property_graph().unwrap();
    assert!(
        ddl.contains("DYNAMIC LABEL (kind) DYNAMIC PROPERTIES (props)"),
        "{ddl}"
    );
    // the text parses again and gives the same text
    db.execute(
        &ddl.replace("CREATE PROPERTY GRAPH", "CREATE OR REPLACE PROPERTY GRAPH"),
        &[],
    )
    .unwrap();
    assert_eq!(db.property_graph().unwrap(), ddl);
    // a listed property is written as any other
    db.cypher("MATCH (t:Thing {id: 3}) SET t.title = 'z'", &[])
        .unwrap();
    assert_eq!(
        names(&db, "MATCH (t:Place) RETURN t.title AS n"),
        [Value::Text("z".into())]
    );
    // a node found by its dynamic label is deleted by its key
    db.execute("INSERT INTO thing VALUES (4, 'Person', '{}', 'd')", &[])
        .unwrap();
    db.cypher("MATCH (p:Person {id: 4}) DELETE p", &[]).unwrap();
    assert_eq!(names(&db, "MATCH (t:Thing) RETURN t.id AS n").len(), 3);
    // an edge table has a fixed type
    let e = misuse(
        db.execute(
            "CREATE OR REPLACE PROPERTY GRAPH g VERTEX TABLES (thing) EDGE TABLES (link SOURCE KEY (src) REFERENCES thing (id) DESTINATION KEY (dst) REFERENCES thing (id) DYNAMIC LABEL (id))",
            &[],
        )
        .unwrap_err(),
    );
    assert!(e.contains("edge"), "{e}");
}

fn one(db: &Database, q: &str) -> Value {
    names(db, q).remove(0)
}

#[test]
fn a_label_and_properties_that_the_mapping_does_not_list_are_written_to_the_columns() {
    let db = open_database();
    let text = |s: &str| Value::Text(s.into());
    db.cypher(
        "CREATE (:Person {id: 10, name: 'Linus', age: 7, ok: true, score: 1.5, tags: ['a', 'b'], title: 't'})",
        &[],
    )
    .unwrap();
    let row = db
        .query("SELECT kind, json_extract(props, '$.name'), json_extract(props, '$.age'), json_type(props, '$.ok'), json_extract(props, '$.score'), json_extract(props, '$.tags'), title FROM thing WHERE id = 10", &[])
        .unwrap()
        .to_values()
        .remove(0);
    assert_eq!(
        row,
        [
            text("Person"),
            text("Linus"),
            Value::Integer(7),
            text("true"),
            Value::Real(1.5),
            text("[\"a\",\"b\"]"),
            text("t")
        ]
    );
    // a number stays a number
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 10}) RETURN p.age + 1 AS n"),
        Value::Integer(8)
    );
    // a parameter's value, and a null that sets nothing
    db.cypher(
        "CREATE (:Person {id: 11, name: $n, gone: null})",
        &[("n", Value::Text("Ken".into()))],
    )
    .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 11}) RETURN p.name AS n"),
        text("Ken")
    );
    let props = one(&db, "MATCH (p:Thing {id: 11}) RETURN p.name AS n");
    assert_eq!(props, text("Ken"));
    // a label with a listed one
    db.cypher("CREATE (:Thing:Robot {id: 12})", &[]).unwrap();
    assert_eq!(
        one(&db, "MATCH (r:Robot) RETURN r.id AS n"),
        Value::Integer(12)
    );
    // SET and REMOVE of a property that is not listed
    db.cypher("MATCH (p:Person {id: 10}) SET p.nickname = 'Li'", &[])
        .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 10}) RETURN p.nickname AS n"),
        text("Li")
    );
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 10}) RETURN p.name AS n"),
        text("Linus")
    );
    db.cypher(
        "MATCH (p:Person {id: 10}) SET p.age = 8, p.nickname = 'Lin'",
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 10}) RETURN p.age AS n"),
        Value::Integer(8)
    );
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 10}) RETURN p.nickname AS n"),
        text("Lin")
    );
    db.cypher("MATCH (p:Person {id: 10}) REMOVE p.nickname", &[])
        .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 10}) RETURN p.nickname AS n"),
        Value::Null
    );
    db.cypher("MATCH (p:Person {id: 10}) SET p.name = null", &[])
        .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 10}) RETURN p.name AS n"),
        Value::Null
    );
    // a row whose JSON column is empty takes a key
    db.cypher(
        "MATCH (p:Place {id: 3}) SET p.country = 'NL', p.rank = 2",
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Place) RETURN p.country AS n"),
        text("NL")
    );
    db.execute("INSERT INTO thing VALUES (20, 'Person', NULL, 'z')", &[])
        .unwrap();
    db.cypher("MATCH (p:Person {id: 20}) SET p.name = 'N'", &[])
        .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 20}) RETURN p.name AS n"),
        text("N")
    );
    // a column that is not a JSON object is refused with the fix
    db.execute(
        "INSERT INTO thing VALUES (21, 'Person', 'not json', 'y')",
        &[],
    )
    .unwrap();
    let e = db
        .cypher("MATCH (p:Person {id: 21}) SET p.name = 'N'", &[])
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("not a JSON object") && e.contains("json_valid"),
        "{e}"
    );
}

#[test]
fn merge_of_a_label_that_the_mapping_does_not_list_matches_the_label_column() {
    let db = open_database();
    let text = |s: &str| Value::Text(s.into());
    let kind = |id: i64| {
        db.query(&format!("SELECT kind FROM thing WHERE id = {id}"), &[])
            .unwrap()
            .to_values()
    };
    // a row that is there with the label is found, and ON MATCH SET writes a key of the JSON column
    db.cypher(
        "MERGE (p:Person {id: 1}) ON MATCH SET p.visits = 1 ON CREATE SET p.title = 'new'",
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.visits AS n"),
        Value::Integer(1)
    );
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.title AS n"),
        text("a")
    );
    // a row that is not there is created, with the label in the column
    db.cypher("MERGE (p:Robot {id: 30}) ON CREATE SET p.title = 'r'", &[])
        .unwrap();
    assert_eq!(kind(30), [[text("Robot")]]);
    assert_eq!(one(&db, "MATCH (r:Robot) RETURN r.title AS n"), text("r"));
    // and found the second time
    db.cypher("MERGE (p:Robot {id: 30})", &[]).unwrap();
    assert_eq!(names(&db, "MATCH (r:Robot) RETURN r.id AS n").len(), 1);
    // a row with the key and another label cannot be a second node
    let e = db
        .cypher("MERGE (p:Place {id: 1})", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("another") || e.contains("not Place"), "{e}");
}

#[test]
fn merge_matches_the_properties_of_the_json_column_and_creates_the_row() {
    let db = open_database();
    let text = |s: &str| Value::Text(s.into());
    let count = |q: &str| names(&db, q).len();
    // found by the label column and a key of the JSON column
    db.cypher(
        "MERGE (p:Person {name: 'Grace'}) ON MATCH SET p.seen = 1 ON CREATE SET p.title = 'x'",
        &[],
    )
    .unwrap();
    assert_eq!(count("MATCH (p:Person) RETURN p.id AS n"), 2);
    assert_eq!(
        one(&db, "MATCH (p:Person {name: 'Grace'}) RETURN p.seen AS n"),
        Value::Integer(1)
    );
    // the same name under another label is another node
    db.cypher("MERGE (p:Robot {name: 'Grace', age: 3})", &[])
        .unwrap();
    assert_eq!(count("MATCH (p:Robot) RETURN p.id AS n"), 1);
    assert_eq!(
        one(&db, "MATCH (p:Robot) RETURN p.age AS n"),
        Value::Integer(3)
    );
    // a second MERGE finds it, and ON CREATE SET reads what the pattern wrote
    db.cypher(
        "MERGE (p:Robot {name: 'Grace', age: 3}) ON CREATE SET p.title = p.name",
        &[],
    )
    .unwrap();
    assert_eq!(count("MATCH (p:Robot) RETURN p.id AS n"), 1);
    db.cypher(
        "MERGE (p:Robot {name: 'Ada'}) ON CREATE SET p.title = p.name",
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Robot {name: 'Ada'}) RETURN p.title AS n"),
        text("Ada")
    );
    // a null is raised, as Neo4j does
    let e = db
        .cypher("MERGE (p:Robot {name: $n})", &[("n", Value::Null)])
        .unwrap_err()
        .to_string();
    assert!(e.contains("null property value"), "{e}");
}

#[test]
fn merge_on_the_json_column_tells_types_and_bad_json_apart() {
    let db = open_database();
    db.execute(
        "INSERT INTO thing VALUES (40, 'Robot', '{\"ok\": true, \"tags\": [1]}', 'r')",
        &[],
    )
    .unwrap();
    // a boolean is not the number 1, and a list is not found by its text
    db.cypher("MERGE (p:Robot {ok: 1})", &[]).unwrap();
    assert_eq!(names(&db, "MATCH (r:Robot) RETURN r.id AS n").len(), 2);
    let e = db
        .cypher("MERGE (p:Robot {tags: [1]})", &[])
        .unwrap_err()
        .to_string();
    assert!(e.contains("list"), "{e}");
    // a label is compared exactly
    db.cypher("MERGE (p:robot {id: 77})", &[]).unwrap();
    assert_eq!(names(&db, "MATCH (r:robot) RETURN r.id AS n").len(), 1);
    // a column that is not a JSON object names the fix, in MERGE and in ON MATCH SET
    db.execute(
        "INSERT INTO thing VALUES (900, 'Bad', 'not json', 'b')",
        &[],
    )
    .unwrap();
    let e = db
        .cypher("MERGE (p:Bad {id: 900}) ON MATCH SET p.name = 'N'", &[])
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("not a JSON object") && e.contains("json_valid"),
        "{e}"
    );
    let e = db
        .cypher("MERGE (p:Bad {name: 'x'})", &[])
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("not a JSON object") && e.contains("json_valid"),
        "{e}"
    );
    // a value that an earlier SET changes is not read before it
    let e = db
        .cypher(
            "MATCH (p:Person {id: 1}) SET p.title = 'new' MERGE (q:Robot {name: p.title})",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("MERGE after a SET"), "{e}");
}

#[test]
fn set_plus_equals_with_unlisted_keys_writes_them_to_the_json_column() {
    let db = open_database();
    let text = |s: &str| Value::Text(s.into());
    // listed and unlisted keys together, a number, a boolean, a list, and a null that removes
    db.cypher(
        "MATCH (p:Person {id: 1}) SET p += {title: 'T', nickname: 'Ad', age: 37, ok: true, tags: ['a', 'b'], name: null}",
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.title AS n"),
        text("T")
    );
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.nickname AS n"),
        text("Ad")
    );
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.age + 1 AS n"),
        Value::Integer(38)
    );
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.name AS n"),
        Value::Null
    );
    let row = db
        .query(
            "SELECT json_type(props, '$.ok'), json_extract(props, '$.tags') FROM thing WHERE id = 1",
            &[],
        )
        .unwrap()
        .to_values()
        .remove(0);
    assert_eq!(row, [text("true"), text("[\"a\",\"b\"]")]);
    // a parameter's map with a key that is not listed is still refused, and the error names the way
    let e = db
        .cypher(
            "MATCH (p:Person {id: 1}) SET p += $m",
            &[(
                "m",
                Value::Map([("city".to_owned(), Value::Text("Delft".into()))].into()),
            )],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("SET n += {key: $value}"), "{e}");
    // a row whose JSON column is empty takes the keys
    db.execute("INSERT INTO thing VALUES (30, 'Person', NULL, 'z')", &[])
        .unwrap();
    db.cypher("MATCH (p:Person {id: 30}) SET p += {city: 'Delft'}", &[])
        .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 30}) RETURN p.city AS n"),
        text("Delft")
    );
    // a column that is not a JSON object is refused with the fix
    db.execute(
        "INSERT INTO thing VALUES (31, 'Person', 'not json', 'y')",
        &[],
    )
    .unwrap();
    let e = db
        .cypher("MATCH (p:Person {id: 31}) SET p += {x: 1}", &[])
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("not a JSON object") && e.contains("json_valid"),
        "{e}"
    );
}

#[test]
fn set_plus_equals_chains_many_keys_and_keeps_json_types() {
    let db = open_database();
    // twenty unlisted keys in one SET: the SQL grows linearly with the keys, so this is quick
    let keys: Vec<String> = (0..20).map(|i| format!("k{i}: {i}")).collect();
    db.cypher(
        &format!(
            "MATCH (p:Person {{id: 1}}) SET p += {{{}}}",
            keys.join(", ")
        ),
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.k19 AS n"),
        Value::Integer(19)
    );
    // two rows that write the same values to different keys of one column do not conflict
    db.cypher(
        "UNWIND [1, 1] AS id MATCH (p:Person {id: id}) SET p += {a: 1, b: $m.v}",
        &[(
            "m",
            Value::Map([("v".to_owned(), Value::Integer(2))].into()),
        )],
    )
    .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.b AS n"),
        Value::Integer(2)
    );
    // a value read from an unlisted key would lose its JSON type (true would become 1): refused
    db.cypher("MATCH (p:Person {id: 1}) SET p += {ok: true}", &[])
        .unwrap();
    assert!(
        db.cypher("MATCH (p:Person {id: 1}) SET p += {copy: p.ok}", &[])
            .is_err()
    );
}

#[test]
fn merge_refuses_a_repeated_unlisted_key_and_a_stale_on_create_read() {
    let db = open_database();
    // a null does not hide a repeated key: x is given twice
    assert!(
        db.cypher(
            "MERGE (p:Robot {id: 50}) ON CREATE SET p.x = 1, p.x = null, p.y = p.x",
            &[],
        )
        .is_err()
    );
    // ON CREATE reads a node that ON MATCH of an earlier row changes: refused
    let e = db
        .cypher(
            "MATCH (a:Person {id: 1}) UNWIND [1, 40] AS i MERGE (b:Person {id: i}) ON CREATE SET b.copy = a.title ON MATCH SET b.title = 'changed'",
            &[],
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("reads another"), "{e}");
}

#[test]
fn merge_on_create_and_on_match_set_unlisted_properties() {
    let db = open_database();
    let text = |s: &str| Value::Text(s.into());
    let q = "MERGE (p:Robot {id: 40}) ON CREATE SET p.created = 'yes', p.name = 'New' ON MATCH SET p.seen = 'again'";
    db.cypher(q, &[]).unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Robot {id: 40}) RETURN p.created AS n"),
        text("yes")
    );
    assert_eq!(
        one(&db, "MATCH (p:Robot {id: 40}) RETURN p.name AS n"),
        text("New")
    );
    assert_eq!(
        one(&db, "MATCH (p:Robot {id: 40}) RETURN p.seen AS n"),
        Value::Null
    );
    db.cypher(q, &[]).unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Robot {id: 40}) RETURN p.seen AS n"),
        text("again")
    );
    assert_eq!(
        one(&db, "MATCH (p:Robot {id: 40}) RETURN p.created AS n"),
        text("yes")
    );
    assert_eq!(
        one(&db, "MATCH (p:Robot) WHERE p.id = 40 RETURN count(p) AS n"),
        Value::Integer(1)
    );
    // a match on an existing row leaves ON CREATE alone
    db.cypher(
        "MERGE (p:Person {id: 1}) ON CREATE SET p.fresh = 1 ON MATCH SET p.stale = 1",
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.fresh AS n"),
        Value::Null
    );
    assert_eq!(
        one(&db, "MATCH (p:Person {id: 1}) RETURN p.stale AS n"),
        Value::Integer(1)
    );
}
