//! `CALL apoc.merge.relationship(start, type, identProps, onCreateProps, end, onMatchProps) YIELD
//! rel`, a `MERGE` whose type and maps are values (#1285, `docs/research/apoc-writes.md`).

use std::collections::BTreeMap;

use humemdb::{Database, Options, Value};

const SCHEMA: &str = "CREATE TABLE entity(id TEXT PRIMARY KEY);
    CREATE TABLE knows(k INTEGER PRIMARY KEY, s TEXT REFERENCES entity(id),
        t TEXT REFERENCES entity(id), since INTEGER, note TEXT, why TEXT,
        ok BOOLEAN, src TEXT);
    CREATE TABLE likes(k INTEGER PRIMARY KEY, s TEXT REFERENCES entity(id),
        t TEXT REFERENCES entity(id), score REAL);";

const GRAPH: &str = "CREATE PROPERTY GRAPH g
    VERTEX TABLES (entity LABEL __Entity__ PROPERTIES (id))
    EDGE TABLES (
        knows SOURCE KEY (s) REFERENCES entity (id) DESTINATION KEY (t) REFERENCES entity (id)
              LABEL KNOWS PROPERTIES (since, note, why, ok, src),
        likes SOURCE KEY (s) REFERENCES entity (id) DESTINATION KEY (t) REFERENCES entity (id)
              LABEL LIKES PROPERTIES (score))";

fn database(schema: &str, graph: &str) -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(schema).unwrap();
    db.execute(graph, &[]).unwrap();
    db
}

fn declared() -> Database {
    database(SCHEMA, GRAPH)
}

fn open() -> Database {
    Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap()
}

fn value(v: serde_json::Value) -> Value {
    match v {
        serde_json::Value::Array(a) => Value::List(a.into_iter().map(value).collect()),
        serde_json::Value::Object(o) => Value::Map(
            o.into_iter()
                .map(|(k, x)| (k, value(x)))
                .collect::<BTreeMap<_, _>>(),
        ),
        v => Value::from_json(v),
    }
}

fn params(v: &serde_json::Value) -> Vec<(String, Value)> {
    v.as_object()
        .unwrap()
        .iter()
        .map(|(k, x)| (k.clone(), value(x.clone())))
        .collect()
}

fn run(db: &Database, q: &str, p: serde_json::Value) -> Result<Vec<String>, humemdb::Error> {
    let p = params(&p);
    let p: Vec<(&str, Value)> = p.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
    let rows = db.cypher(q, &p)?;
    Ok(rows
        .to_values()
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| format!("{v:?}"))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect())
}

fn ok(db: &Database, q: &str, p: serde_json::Value) -> Vec<String> {
    run(db, q, p).unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn fails(db: &Database, q: &str, p: serde_json::Value, part: &str) {
    let e = run(db, q, p).expect_err(q).to_string();
    assert!(e.contains(part), "{q}: {e}");
}

/// The rows of a SQL query, as text.
fn sql(db: &Database, q: &str) -> Vec<String> {
    db.query(q, &[])
        .unwrap()
        .to_values()
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Null => "-".to_owned(),
                    Value::Text(t) => t.clone(),
                    Value::Integer(i) => i.to_string(),
                    Value::Real(x) => format!("{x:?}"),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

/// A statement of the agent corpus, by its id.
fn corpus(id: &str) -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/research/experiments/agent-cypher/corpus/statements.jsonl"
    );
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .find(|v| v["id"] == id)
        .unwrap()["statement"]
        .as_str()
        .unwrap()
        .to_owned()
}

const KNOWS: &str = "SELECT s, t, since, note, why, ok, src FROM knows ORDER BY k";

#[test]
fn langchain_relationship_import_runs_as_written() {
    let q = corpus("langchain-neo4j._get_rel_import_query.52");
    let data = serde_json::json!({"data": [
        {"source": "a", "target": "b", "type": "KNOWS",
         "properties": {"since": 1, "why": "school", "ok": true, "note": null}},
        {"source": "a", "target": "b", "type": "LIKES", "properties": {"score": 0.5}},
        // the same triple again: the first makes it, as in Neo4j
        {"source": "a", "target": "b", "type": "KNOWS", "properties": {"since": 9, "note": "n"}},
        {"source": "b", "target": "a", "type": "KNOWS", "properties": {}},
    ]});
    let db = declared();
    assert_eq!(ok(&db, &q, data.clone()).len(), 1);
    let knows = ["a b 1 - school 1 -", "b a - - - - -"];
    assert_eq!(sql(&db, KNOWS), knows);
    assert_eq!(sql(&db, "SELECT s, t, score FROM likes"), ["a b 0.5"]);
    // a second import finds what is there
    ok(&db, &q, data);
    assert_eq!(sql(&db, KNOWS), knows);
    assert_eq!(sql(&db, "SELECT count(*) FROM likes"), ["1"]);
}

#[test]
fn a_row_that_names_no_table_refuses_the_statement() {
    let q = corpus("langchain-neo4j._get_rel_import_query.52");
    let db = declared();
    let row = |t: serde_json::Value| {
        serde_json::json!({"data": [
            {"source": "a", "target": "b", "type": "KNOWS", "properties": {}},
            {"source": "a", "target": "b", "type": t, "properties": {}},
        ]})
    };
    fails(
        &db,
        &q,
        row("HATES \"a lot\"".into()),
        "CREATE REL TABLE \"HATES \"\"a lot\"\"\"(FROM __Entity__ TO __Entity__)",
    );
    fails(&db, &q, row("knows".into()), "no relationship from");
    for bad in [serde_json::Value::Null, "".into(), 3.into()] {
        fails(&db, &q, row(bad), "non-empty string");
    }
    assert_eq!(sql(&db, "SELECT count(*) FROM knows"), ["0"]);
    assert_eq!(sql(&db, "SELECT count(*) FROM entity"), ["0"]);
}

#[test]
fn maps_that_a_table_cannot_hold_are_refused() {
    let q = corpus("langchain-neo4j._get_rel_import_query.52");
    let db = declared();
    let row = |t: &str, p: serde_json::Value| serde_json::json!({"data": [{"source": "a", "target": "b", "type": t, "properties": p}]});
    // a key needs a column
    fails(
        &db,
        &q,
        row("LIKES", serde_json::json!({"why": "x"})),
        "ALTER TABLE",
    );
    fails(
        &db,
        &q,
        row("KNOWS", serde_json::json!({"since": "x"})),
        "since",
    );
    // the open graph keeps any key, with the values that Neo4j keeps
    let open = open();
    for p in [
        serde_json::json!({"why": {"a": 1}}),
        serde_json::json!({"why": [1, "a"]}),
        serde_json::json!({"why": [[1]]}),
    ] {
        fails(&open, &q, row("KNOWS", p), "not a map");
    }
    fails(
        &open,
        &q,
        row("KNOWS", serde_json::json!({"a\"b": 1})),
        "quote",
    );
    assert_eq!(sql(&open, "SELECT count(*) FROM humemdb_open_edge"), ["0"]);
    assert_eq!(sql(&db, "SELECT count(*) FROM knows"), ["0"]);
}

#[test]
fn ident_props_match_and_on_match_props_change_what_is_there() {
    let db = declared();
    ok(
        &db,
        "CREATE (:__Entity__ {id: 'a'}), (:__Entity__ {id: 'b'})",
        serde_json::json!({}),
    );
    let q = "MATCH (a:__Entity__ {id: 'a'}), (b:__Entity__ {id: 'b'})
        UNWIND $rows AS row
        CALL apoc.merge.relationship(a, 'KNOWS', {since: row.since, src: row.src},
                                     row.made, b, row.seen) YIELD rel
        RETURN rel.since, rel.note, rel.src";
    let rows = |note: &str, why: &str| {
        serde_json::json!({"rows": [
            {"since": 1, "src": "x", "made": {"note": "made", "ok": true}, "seen": {"note": note, "why": why}},
        ]})
    };
    assert_eq!(ok(&db, q, rows("seen", "w")).len(), 1);
    assert_eq!(sql(&db, KNOWS), ["a b 1 made - 1 x"]);
    ok(&db, q, rows("seen", "w"));
    assert_eq!(sql(&db, KNOWS), ["a b 1 seen w 1 x"]);
    // a key that is in identProps too
    fails(
        &db,
        q,
        serde_json::json!({"rows": [{"since": 1, "src": "x", "made": {"src": "y"}, "seen": {}}]}),
        "identProps",
    );
    fails(
        &db,
        q,
        serde_json::json!({"rows": [{"since": 1, "src": "x", "made": {}, "seen": {"since": 2}}]}),
        "identProps",
    );
    // other values of identProps are another relationship
    ok(
        &db,
        q,
        serde_json::json!({"rows": [{"since": 1, "src": "z", "made": {}, "seen": {}}]}),
    );
    assert_eq!(sql(&db, "SELECT count(*) FROM knows"), ["2"]);
}

#[test]
fn cognee_add_edges_runs_where_one_table_fits() {
    let db = database(
        "CREATE TABLE thing(id TEXT PRIMARY KEY);
         CREATE TABLE contains(k INTEGER PRIMARY KEY, s TEXT REFERENCES thing(id),
            t TEXT REFERENCES thing(id), source_node_id TEXT, target_node_id TEXT,
            edge_object_id TEXT, feedback_weight REAL, created_at INTEGER, updated_at INTEGER);",
        "CREATE PROPERTY GRAPH g VERTEX TABLES (thing LABEL __Node__ PROPERTIES (id))
         EDGE TABLES (contains SOURCE KEY (s) REFERENCES thing (id)
            DESTINATION KEY (t) REFERENCES thing (id) LABEL contains
            PROPERTIES (source_node_id, target_node_id, edge_object_id, feedback_weight,
                        created_at, updated_at))",
    );
    ok(
        &db,
        "CREATE (:__Node__ {id: 'n1'}), (:__Node__ {id: 'n2'})",
        serde_json::json!({}),
    );
    let q = corpus("cognee.add_edges.1306");
    let edges = |id: &str| {
        serde_json::json!({"edges": [{"from_node": "n1", "to_node": "n2",
            "relationship_name": "contains", "properties": {"edge_object_id": id}}]})
    };
    for id in ["r1", "r2"] {
        assert_eq!(ok(&db, &q, edges(id)).len(), 1);
    }
    assert_eq!(
        sql(
            &db,
            "SELECT source_node_id, target_node_id, edge_object_id FROM contains"
        ),
        ["n1 n2 r2"]
    );
}

#[test]
fn several_tables_leave_rel_unread() {
    let db = declared();
    ok(&db, "CREATE (:__Entity__ {id: 'a'})", serde_json::json!({}));
    let q = "MATCH (a:__Entity__), (b:__Entity__)
             CALL apoc.merge.relationship(a, $type, {}, {}, b) YIELD rel";
    for read in [
        "RETURN rel",
        "RETURN type(rel)",
        "RETURN *",
        "SET rel.since = 1",
        "WITH rel RETURN rel",
        "WITH rel AS x RETURN count(x)",
    ] {
        let e = run(
            &db,
            &format!("{q} {read}"),
            serde_json::json!({"type": "KNOWS"}),
        );
        println!("{read}: {e:?}");
        assert!(e.is_err(), "{read}");
    }
    assert_eq!(sql(&db, "SELECT count(*) FROM knows"), ["0"]);
}

#[test]
fn the_open_graph_takes_what_no_table_declares() {
    let q = corpus("langchain-neo4j._get_rel_import_query.52");
    let data = serde_json::json!({"data": [
        {"source": "a", "target": "b", "type": "KNOWS", "properties": {"since": 1}},
        {"source": "a", "target": "b", "type": "it's", "properties": {"n": [1.5]}},
        {"source": "a", "target": "b", "type": "KNOWS", "properties": {"since": 2}},
    ]});
    let db = open();
    ok(&db, &q, data.clone());
    ok(&db, &q, data.clone());
    let edges = "SELECT kind, props FROM humemdb_open_edge ORDER BY eid";
    assert_eq!(
        sql(&db, edges),
        [r#"KNOWS {"since":1}"#, r#"it's {"n":[1.5]}"#]
    );
    // identProps tell relationships of the open graph apart
    let merge = "MATCH (a:__Entity__ {id: 'a'}), (b:__Entity__ {id: 'b'})
        CALL apoc.merge.relationship(a, $type, {w: $w}, {}, b, {hit: true}) YIELD rel
        RETURN type(rel), rel.w, rel.hit";
    for w in [1, 2, 1] {
        ok(&db, merge, serde_json::json!({"type": "SEEN", "w": w}));
    }
    assert_eq!(
        sql(
            &db,
            "SELECT kind, props FROM humemdb_open_edge WHERE kind = 'SEEN' ORDER BY eid"
        ),
        [r#"SEEN {"w":1,"hit":true}"#, r#"SEEN {"w":2}"#]
    );

    // a declared type goes to its table, and every other one to the open graph
    let db = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute(GRAPH, &[]).unwrap();
    ok(&db, &q, data.clone());
    ok(&db, &q, data);
    assert_eq!(sql(&db, KNOWS), ["a b 1 - - - -"]);
    assert_eq!(sql(&db, edges), [r#"it's {"n":[1.5]}"#]);
}

#[test]
fn a_foreign_key_takes_empty_maps_only() {
    let db = database(
        "CREATE TABLE boss(id TEXT PRIMARY KEY);
         CREATE TABLE person(id TEXT PRIMARY KEY, boss TEXT REFERENCES boss(id));",
        "CREATE PROPERTY GRAPH g
         VERTEX TABLES (boss LABEL Boss PROPERTIES (id), person LABEL Person PROPERTIES (id))
         EDGE TABLES (person AS reports SOURCE KEY (id) REFERENCES person (id)
            DESTINATION KEY (boss) REFERENCES boss (id) LABEL REPORTS NO PROPERTIES)",
    );
    ok(
        &db,
        "CREATE (:Person {id: 'p'}), (:Boss {id: 'b'})",
        serde_json::json!({}),
    );
    let q = "MATCH (p:Person), (b:Boss) CALL apoc.merge.relationship(p, $type, {}, {}, b) YIELD rel
             RETURN count(*)";
    for _ in 0..2 {
        ok(&db, q, serde_json::json!({"type": "REPORTS"}));
    }
    assert_eq!(sql(&db, "SELECT boss FROM person"), ["b"]);
    fails(
        &db,
        "MATCH (p:Person), (b:Boss) UNWIND $rows AS row
         CALL apoc.merge.relationship(p, row.type, {}, row.map, b) YIELD rel RETURN count(*)",
        serde_json::json!({"rows": [{"type": "REPORTS", "map": {}}]}),
        "foreign key",
    );
}

#[test]
fn the_form_of_the_call() {
    let db = declared();
    let m = "MATCH (a:__Entity__), (b:__Entity__)";
    for call in [
        "CALL apoc.merge.relationship(a, 'KNOWS', {}, {}, b)",
        "CALL apoc.merge.relationship(a, 'KNOWS', $m, {}, b) YIELD rel",
        "CALL apoc.merge.relationship(a, '', {}, {}, b) YIELD rel",
        "CALL apoc.merge.relationship(a, 'KNOWS', {}, {}) YIELD rel",
        "CALL apoc.merge.relationship(a, 'KNOWS', {}, {}, b) YIELD rel WHERE rel.since = 1",
    ] {
        fails(
            &db,
            &format!("{m} {call} RETURN 1"),
            serde_json::json!({}),
            "apoc.merge.relationship",
        );
    }
    fails(
        &db,
        "CALL apoc.merge.relationship($a, 'KNOWS', {}, {}, $b) YIELD rel",
        serde_json::json!({}),
        "MATCH or MERGE the two nodes first",
    );
}

#[test]
fn a_map_of_on_match_props_sets_keys_of_the_open_graph_as_set_plus_does() {
    let db = open();
    let q = "MERGE (a:P {id: 'a'}) MERGE (b:P {id: 'b'}) WITH a, b
        UNWIND $rows AS row
        CALL apoc.merge.relationship(a, 'T', {id: row.id}, row.made, b, row.seen) YIELD rel
        RETURN rel.id";
    let props = "SELECT props FROM humemdb_open_edge";
    let rows = |seen: serde_json::Value| serde_json::json!({"rows": [{"id": 1, "made": {"a": 1, "gone": null, "b": false}, "seen": seen}]});
    ok(&db, q, rows(serde_json::json!({})));
    assert_eq!(sql(&db, props), [r#"{"a":1,"b":false,"id":1}"#]);
    let counters = db
        .cypher(
            q,
            &[(
                "rows",
                value(rows(serde_json::json!({"a": null, "b": true, "c": [1, 2]}))["rows"].clone()),
            )],
        )
        .unwrap();
    assert_eq!(counters.counters.unwrap().properties_set, 3);
    assert_eq!(sql(&db, props), [r#"{"b":true,"id":1,"c":[1,2]}"#]);
}

const TYPED: &str = "MERGE (a:__Entity__ {id: 'a'}) MERGE (b:__Entity__ {id: 'b'}) WITH a, b
    UNWIND $rows AS row
    CALL apoc.merge.relationship(a, row.type, {since: 1}, {}, b) YIELD rel RETURN count(*)";

#[test]
fn a_table_that_cannot_take_the_call_refuses_its_own_rows_only() {
    let db = declared();
    let rows = |t: &str| serde_json::json!({"rows": [{"type": t}]});
    // `likes` has no property `since`
    ok(&db, TYPED, rows("KNOWS"));
    fails(&db, TYPED, rows("LIKES"), "of the type LIKES");
    assert_eq!(sql(&db, "SELECT count(*) FROM knows"), ["1"]);
    assert_eq!(sql(&db, "SELECT count(*) FROM likes"), ["0"]);

    // a table that only the write refuses: two key columns, and a map of each row
    let db = database(
        &format!(
            "{SCHEMA}
             CREATE TABLE met(s TEXT REFERENCES entity(id), t TEXT REFERENCES entity(id),
                 PRIMARY KEY (s, t));"
        ),
        &GRAPH.replace(
            "EDGE TABLES (",
            "EDGE TABLES (met SOURCE KEY (s) REFERENCES entity (id)
                 DESTINATION KEY (t) REFERENCES entity (id) LABEL MET NO PROPERTIES,",
        ),
    );
    let q = corpus("langchain-neo4j._get_rel_import_query.52");
    let data = |t: &str| serde_json::json!({"data": [{"source": "a", "target": "b", "type": t, "properties": {}}]});
    ok(&db, &q, data("KNOWS"));
    fails(&db, &q, data("MET"), "of the type MET");
    assert_eq!(sql(&db, "SELECT count(*) FROM knows"), ["1"]);
}

#[test]
fn a_type_is_a_string_and_nothing_that_is_stored_like_one() {
    let db = open();
    let rows = |t: serde_json::Value| serde_json::json!({"rows": [{"type": t}]});
    for t in [
        serde_json::json!(["KNOWS"]),
        serde_json::json!({"a": 1}),
        serde_json::json!(true),
    ] {
        fails(&db, TYPED, rows(t), "non-empty string");
    }
    fails(
        &db,
        "MATCH (a:__Entity__), (b:__Entity__)
         CALL apoc.merge.relationship(a, ['KNOWS'], {}, {}, b) YIELD rel RETURN count(*)",
        serde_json::json!({}),
        "string on every row",
    );
}

#[test]
fn on_match_props_do_not_change_what_identifies_the_relationship() {
    let db = declared();
    fails(
        &db,
        "MATCH (a:__Entity__), (b:__Entity__)
         CALL apoc.merge.relationship(a, 'KNOWS', {since: 1}, {}, b, {since: 2}) YIELD rel
         RETURN count(*)",
        serde_json::json!({}),
        "identProps",
    );
}

#[test]
fn a_later_call_does_not_read_a_type_that_an_earlier_one_changes() {
    let db = declared();
    ok(
        &db,
        "CREATE (:__Entity__ {id: 'a'})-[:KNOWS {note: 'LIKES'}]->(:__Entity__ {id: 'b'})",
        serde_json::json!({}),
    );
    fails(
        &db,
        "MATCH (a:__Entity__ {id: 'a'})-[r:KNOWS]->(b)
         CALL apoc.merge.relationship(a, 'KNOWS', {}, {}, b, {note: 'x'}) YIELD rel AS first
         CALL apoc.merge.relationship(a, r.note, {}, {}, b) YIELD rel RETURN count(*)",
        serde_json::json!({}),
        "after a SET",
    );
}

#[test]
fn a_connection_without_the_open_graph_still_writes_declared_tables() {
    let path = std::env::temp_dir().join(format!("apoc-merge-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Database::open_with(&path, Options::default().with_open_graph(true)).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute(GRAPH, &[]).unwrap();
    ok(&db, "CREATE (:X)-[:Y]->(:X)", serde_json::json!({}));
    drop(db);
    let db = Database::open(&path).unwrap();
    ok(&db, TYPED, serde_json::json!({"rows": [{"type": "KNOWS"}]}));
    fails(
        &db,
        TYPED,
        serde_json::json!({"rows": [{"type": "Y"}]}),
        "open_graph=True",
    );
    drop(db);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn what_a_trigger_changes_in_a_map_is_refused() {
    let db = declared();
    db.execute_batch(
        "CREATE TRIGGER t AFTER INSERT ON knows BEGIN
             UPDATE knows SET why = 'other' WHERE k = new.k; END;",
    )
    .unwrap();
    fails(
        &db,
        "MERGE (a:__Entity__ {id: 'a'}) MERGE (b:__Entity__ {id: 'b'}) WITH a, b
         UNWIND $rows AS row
         CALL apoc.merge.relationship(a, 'KNOWS', {}, row.made, b, row.seen) YIELD rel
         RETURN count(*)",
        serde_json::json!({"rows": [{"made": {"why": "w"}, "seen": {"why": "s"}}]}),
        "does not hold",
    );

    // a JSON true that becomes 1, and a list that becomes its text
    for (made, change) in [
        (serde_json::json!(true), "1"),
        (serde_json::json!([1]), "'[1]'"),
    ] {
        let db = open();
        let q = "MERGE (a:P {id: 'a'}) MERGE (b:P {id: 'b'}) WITH a, b UNWIND $rows AS row
            CALL apoc.merge.relationship(a, 'T', {}, {}, b, row.seen) YIELD rel RETURN count(*)";
        let rows = serde_json::json!({"rows": [{"seen": {"x": made}}]});
        ok(&db, q, rows.clone());
        db.execute_batch(&format!(
            "CREATE TRIGGER t AFTER UPDATE ON humemdb_open_edge
                 WHEN json_type(new.props, '$.x') IN ('true', 'array') BEGIN
                 UPDATE humemdb_open_edge SET props = json_set(props, '$.x', {change})
                 WHERE eid = new.eid; END;"
        ))
        .unwrap();
        fails(&db, q, rows, "does not hold");
    }
}

#[test]
fn a_type_of_the_open_graph_is_not_counted_as_a_property() {
    let db = open();
    let rows = db
        .cypher(
            "MERGE (a:P {id: 'a'}) MERGE (b:P {id: 'b'}) WITH a, b
             CALL apoc.merge.relationship(a, $type, {}, {}, b) YIELD rel RETURN count(*)",
            &[("type", Value::Text("T".to_owned()))],
        )
        .unwrap();
    // the two ids
    assert_eq!(rows.counters.unwrap().properties_set, 2);
}

#[test]
fn a_row_that_creates_nothing_takes_no_map_of_on_create_props() {
    let q = "MERGE (a:__Entity__ {id: 'a'}) MERGE (b:__Entity__ {id: 'b'}) WITH a, b
        UNWIND $rows AS row
        CALL apoc.merge.relationship(a, 'KNOWS', {}, row.made, b) YIELD rel RETURN count(*)";
    let db = declared();
    let rows = |made: serde_json::Value| serde_json::json!({"rows": [{"made": made}]});
    for bad in [serde_json::Value::Null, 1.into()] {
        fails(&db, q, rows(bad), "map on every row");
    }
    ok(&db, q, rows(serde_json::json!({})));
    ok(&db, q, rows(serde_json::Value::Null));
    assert_eq!(sql(&db, "SELECT count(*) FROM knows"), ["1"]);
}
