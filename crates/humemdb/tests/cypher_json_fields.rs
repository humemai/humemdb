//! `n.column.field` reads a field of the JSON object that a text column holds, with no mapping
//! statement (#1325).

use humemdb::{Database, Value};

fn memory() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        r#"CREATE TABLE person(id INTEGER PRIMARY KEY, profile TEXT, age INTEGER);
           CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id),
                              info TEXT COLLATE NOCASE, PRIMARY KEY (src, dst));
           INSERT INTO person VALUES
             (1, '{"city":"Delft","n":5,"ok":true,"list":[1,"a"],"at":{"zip":"26"},"text":"5",
                   "a b":1,"a.b":2,"q\"r":3,"it''s":4,"back\\slash":6}', 40),
             (2, '{}', 41),
             (3, NULL, 42);
           INSERT INTO knows VALUES (1, 2, '{"since":2020}');"#,
    )
    .unwrap();
    db
}

fn rows(db: &Database, cypher: &str) -> Vec<Vec<Value>> {
    db.cypher(cypher, &[])
        .unwrap_or_else(|e| panic!("{cypher}: {e}"))
        .to_values()
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

fn int(i: i64) -> Value {
    Value::Integer(i)
}

#[test]
fn a_field_reads_with_its_json_type() {
    let db = memory();
    assert_eq!(
        rows(
            &db,
            "MATCH (p:person) RETURN p.profile.city, p.profile.n + 1, p.profile.ok, \
             p.profile.list, p.profile.at.zip, p.profile.text, p.profile.gone ORDER BY p.id"
        ),
        [
            vec![
                text("Delft"),
                int(6),
                Value::Boolean(true),
                Value::List(vec![int(1), text("a")]),
                text("26"),
                text("5"),
                Value::Null,
            ],
            vec![Value::Null; 7],
            vec![Value::Null; 7],
        ]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (:person)-[k:knows]->() RETURN k.info.since, k.info"
        ),
        [[int(2020), text(r#"{"since":2020}"#)]]
    );
}

#[test]
fn a_key_that_needs_quoting_reads() {
    let db = memory();
    assert_eq!(
        rows(
            &db,
            "MATCH (p:person {id: 1}) RETURN p.profile.`a b`, p.profile.`a.b`, p.profile.`q\"r`, \
             p.profile.`it's`, p.profile.`back\\slash`"
        ),
        [[int(1), int(2), int(3), int(4), int(6)]]
    );
}

#[test]
fn a_field_filters_orders_and_groups() {
    let db = memory();
    for filter in [
        "p.profile.city = 'Delft'",
        "p.profile.n > 3",
        "p.profile.ok = true",
        "'a' IN p.profile.list",
    ] {
        let query = format!("MATCH (p:person) WHERE {filter} RETURN p.id");
        assert_eq!(rows(&db, &query), [[int(1)]], "{filter}");
    }
    // the string "5" is not the number 5
    assert!(rows(&db, "MATCH (p:person) WHERE p.profile.text = 5 RETURN p.id").is_empty());
    assert_eq!(
        rows(
            &db,
            "MATCH (p:person) RETURN p.profile.city AS city, count(*), sum(p.profile.n) \
             ORDER BY city"
        ),
        [
            [text("Delft"), int(1), int(5)],
            [Value::Null, int(2), int(0)]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (p:person) RETURN p.id ORDER BY p.profile.n, p.id"
        ),
        [[int(1)], [int(2)], [int(3)]]
    );
}

#[test]
fn text_that_is_no_object_is_an_error_that_names_the_column() {
    for stored in ["not json", "[1]", "5", "\"Delft\""] {
        let db = memory();
        db.execute(
            "UPDATE person SET profile = ?1 WHERE id = 2",
            &[text(stored)],
        )
        .unwrap();
        for query in [
            "MATCH (p:person) RETURN p.profile.city",
            "MATCH (p:person) WHERE p.profile.city = 'Delft' RETURN p.id",
            "MATCH (p:person) WHERE p.profile.n > 3 RETURN p.id",
            "MATCH (p:person) RETURN count(p.profile.at.zip)",
        ] {
            let error = db.cypher(query, &[]).expect_err(query).to_string();
            assert!(
                error.contains("person.profile holds text that is not a JSON object"),
                "{stored} {query}: {error}"
            );
        }
        // the whole column, and rows that an earlier filter leaves out
        assert_eq!(rows(&db, "MATCH (p:person) RETURN p.profile").len(), 3);
        assert_eq!(
            rows(
                &db,
                "MATCH (p:person) WHERE p.age = 40 AND p.profile.city = 'Delft' RETURN p.id"
            ),
            [[int(1)]]
        );
    }
}

#[test]
fn a_column_that_is_not_text_and_a_write_stay_refused() {
    let db = memory();
    let error = db
        .cypher("MATCH (p:person) RETURN p.age.city", &[])
        .unwrap_err()
        .to_string();
    assert!(error.contains("property `city` of a Integer"), "{error}");
    for (query, function) in [
        ("MATCH (p:person) SET p.profile.city = 'x'", "json_set"),
        ("MATCH (p:person) REMOVE p.profile.city", "json_remove"),
    ] {
        let error = db.cypher(query, &[]).unwrap_err().to_string();
        assert!(error.contains(function), "{error}");
    }
}

#[test]
fn advise_gives_an_index_that_the_filter_uses() {
    for filter in ["p.profile.city = 'Delft'", "p.profile.n > 3"] {
        let db = memory();
        let query = format!("MATCH (p:person) WHERE {filter} RETURN p.id");
        let advice = db.advise(&query, &[]).unwrap().to_values();
        let [row] = advice.as_slice() else {
            panic!("{filter}: {advice:?}");
        };
        let Value::Text(create) = &row[1] else {
            panic!("{row:?}");
        };
        assert!(create.contains("json_extract"), "{create}");
        db.execute(create, &[]).unwrap();
        assert!(db.advise(&query, &[]).unwrap().to_values().is_empty());
        let sql = db.explain(&query, &[]).unwrap().steps[0]
            .sql
            .clone()
            .unwrap();
        let plan = db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[]).unwrap();
        let plan = format!("{:?}", plan.to_values());
        assert!(plan.contains("USING INDEX person_"), "{filter}: {plan}");
        assert_eq!(rows(&db, &query), [[int(1)]]);
    }
}

#[cfg(feature = "analytics")]
#[test]
fn a_field_is_read_on_sqlite() {
    let db = memory();
    let routed = db
        .cypher_on(
            "MATCH (p:person) RETURN p.profile.city AS city, count(*) ORDER BY city",
            &[],
            humemdb::Engine::DuckDb,
        )
        .unwrap();
    assert_eq!(routed.engine, humemdb::Engine::Sqlite, "{}", routed.reason);
}

#[test]
fn a_subscript_by_position_reads_a_stored_array() {
    let db = memory();
    db.execute("UPDATE person SET profile = '[1,2]' WHERE id = 2", &[])
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (p:person {id: 2}) RETURN p.profile[0], p.profile[1]"
        ),
        [[int(1), int(2)]]
    );
}

fn two_labels() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE town(id INTEGER PRIMARY KEY);
         CREATE TABLE person(id INTEGER PRIMARY KEY, profile TEXT, age INTEGER,
                             town_id INTEGER REFERENCES town(id));
         CREATE TABLE firm(id INTEGER PRIMARY KEY, profile TEXT,
                           town_id INTEGER REFERENCES town(id));
         INSERT INTO town VALUES (1);
         INSERT INTO person VALUES (1, '{\"n\":5}', 40, 1);",
    )
    .unwrap();
    db
}

#[test]
fn a_filter_over_several_labels_checks_the_text_first() {
    for stored in ["not json", "[1]"] {
        let db = two_labels();
        db.execute("INSERT INTO firm VALUES (1, ?1, 1)", &[text(stored)])
            .unwrap();
        for query in [
            "MATCH (n)-[:town_id]->() WHERE n.profile.n > 3 RETURN n.age",
            "MATCH (n)-[:town_id]->() WHERE n.profile.city = 'Delft' RETURN n.age",
            "MATCH (n)-[:town_id]->() WITH n WHERE n.profile.n > 3 RETURN n.age",
            "MATCH (n)-[:town_id]->() WITH DISTINCT n WHERE n.profile.n > 3 RETURN n.age",
        ] {
            let result = db.cypher(query, &[]);
            let error = match result {
                Ok(r) => panic!("{stored} {query}: {:?}", r.to_values()),
                Err(e) => e.to_string(),
            };
            assert!(
                error.contains("holds text that is not a JSON object"),
                "{stored} {query}: {error}"
            );
        }
    }
}

#[test]
fn a_nocase_column_uses_an_index_and_compares_exactly() {
    let db = memory();
    db.execute_batch(
        "CREATE TABLE tag(id INTEGER PRIMARY KEY, info TEXT COLLATE NOCASE);
         INSERT INTO tag VALUES (1, '{\"since\":2020,\"city\":\"Delft\"}');
         CREATE INDEX tag_since ON tag(json_extract(info, '$.\"since\"'));
         CREATE INDEX knows_since ON knows(json_extract(info, '$.\"since\"'));",
    )
    .unwrap();
    for (query, index) in [
        (
            "MATCH (t:tag) WHERE t.info.since > 3 RETURN t.info.since",
            "tag_since",
        ),
        (
            "MATCH ()-[k:knows]->() WHERE k.info.since = 2020 RETURN k.info.since",
            "knows_since",
        ),
    ] {
        let sql = db.explain(query, &[]).unwrap().steps[0]
            .sql
            .clone()
            .unwrap();
        let plan = db.query(&format!("EXPLAIN QUERY PLAN {sql}"), &[]).unwrap();
        let plan = format!("{:?}", plan.to_values());
        assert!(plan.contains(index), "{query}: {sql}\n{plan}");
        assert_eq!(rows(&db, query), [[int(2020)]]);
    }
    for filter in [
        "t.info.city = 'delft'",
        "t.info = '{\"SINCE\":2020,\"CITY\":\"DELFT\"}'",
    ] {
        let query = format!("MATCH (t:tag) WHERE {filter} RETURN t.id");
        assert!(rows(&db, &query).is_empty(), "{filter}");
    }
}

#[test]
fn an_optional_match_checks_the_text_first() {
    let db = memory();
    db.execute("UPDATE person SET profile = '[1]' WHERE id = 2", &[])
        .unwrap();
    for query in [
        "OPTIONAL MATCH (p:person) WHERE p.profile.city = 'Delft' RETURN DISTINCT p.id",
        "OPTIONAL MATCH (p:person) WHERE p.profile.n > 3 RETURN DISTINCT p.id",
        "OPTIONAL MATCH (p:person) WHERE p.profile.n > 3 OR p.profile.city = 'x' RETURN DISTINCT p.id",
        "OPTIONAL MATCH (p:person) MATCH (q:person {id: 1}) WHERE p.profile.city = 'Delft' RETURN DISTINCT p.id",
    ] {
        let error = match db.cypher(query, &[]) {
            Ok(r) => panic!("{query}: {:?}", r.to_values()),
            Err(e) => e.to_string(),
        };
        assert!(
            error.contains("holds text that is not a JSON object"),
            "{query}: {error}"
        );
    }
}

#[test]
fn an_object_or_a_list_field_compares_by_value() {
    let db = memory();
    db.execute_batch(
        r#"UPDATE person SET profile = '{"s":{"b":2,"a":1},"t":{"a":1,"b":2},"l":[{"y":1,"x":2}],"w":"{\"a\":1,\"b\":2}"}'
             WHERE id = 1"#,
    )
    .unwrap();
    for filter in [
        "p.profile.s = {a: 1, b: 2}",
        "{a: 1.0, b: 2} = p.profile.s",
        "p.profile.s = p.profile.t",
        "p.profile.l = [{x: 2, y: 1}]",
        "p.profile.s <> {a: 1}",
    ] {
        let query = format!("MATCH (p:person) WHERE {filter} RETURN p.id");
        assert_eq!(rows(&db, &query), [[int(1)]], "{filter}");
    }
    for filter in [
        "p.profile.s <> {a: 1, b: 2}",
        "p.profile.s <> p.profile.t",
        "p.profile.w = {a: 1, b: 2}",
    ] {
        let query = format!("MATCH (p:person) WHERE {filter} AND p.id = 1 RETURN p.id");
        assert!(rows(&db, &query).is_empty(), "{filter}");
    }
    assert_eq!(
        rows(
            &db,
            "MATCH (p:person) RETURN p.profile.s = {a: 1, b: 2}, p.profile.w <> {a: 1} ORDER BY p.id"
        ),
        [
            vec![Value::Boolean(true), Value::Boolean(true)],
            vec![Value::Null; 2],
            vec![Value::Null; 2],
        ]
    );
}

#[test]
fn a_string_that_holds_json_is_not_opened_as_an_object() {
    let db = humemdb::Database::open_in_memory().unwrap();
    db.execute_batch(
        r#"CREATE TABLE person(id INTEGER PRIMARY KEY, profile TEXT);
           INSERT INTO person VALUES
             (1, '{"address": {"city": "Delft"}, "tags": ["a"]}'),
             (2, '{"address": "Delft", "tags": "[1]"}'),
             (3, '{"address": "{\"city\": \"Delft\"}"}');"#,
    )
    .unwrap();
    let text = |s: &str| humemdb::Value::Text(s.to_owned());
    let null = humemdb::Value::Null;
    let rows = db
        .cypher(
            "MATCH (p:person) RETURN p.profile.address.city AS c, p.profile.tags[0] AS t ORDER BY p.id",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows.to_values(),
        vec![
            vec![text("Delft"), text("a")],
            vec![null.clone(), null.clone()],
            vec![null.clone(), null],
        ]
    );
}
