//! `CALL apoc.meta.data([config]) YIELD label, other, elementType, type, property`, the schema of
//! a declared graph from its mapping (#1285, `docs/research/apoc-writes.md`).

use std::collections::BTreeMap;

use humemdb::{Database, Options, Value};

const SCHEMA: &str = "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER,
        score REAL, active BOOLEAN, born TEXT, seen TEXT, local TEXT, tags JSON, misc,
        photo BLOB, embedding BLOB);
    CREATE TABLE company(id INTEGER PRIMARY KEY, name TEXT, age TEXT);
    CREATE TABLE ghost(id INTEGER PRIMARY KEY);
    CREATE TABLE works(k INTEGER PRIMARY KEY, src INTEGER REFERENCES person(id),
        dst INTEGER REFERENCES company(id), since INTEGER, role TEXT);
    CREATE TABLE owns(k INTEGER PRIMARY KEY, src INTEGER REFERENCES company(id),
        dst INTEGER REFERENCES ghost(id), since TEXT);";

const GRAPH: &str = "CREATE PROPERTY GRAPH g
    VERTEX TABLES (
        person LABEL Person PROPERTIES (name, age, score, active, CAST(born AS DATE) AS born,
                CAST(seen AS TIMESTAMP WITH TIME ZONE) AS seen,
                CAST(local AS TIMESTAMP) AS local, tags, misc, photo, embedding)
            LABEL Party PROPERTIES (name, age, score, active, CAST(born AS DATE) AS born,
                CAST(seen AS TIMESTAMP WITH TIME ZONE) AS seen,
                CAST(local AS TIMESTAMP) AS local, tags, misc, photo, embedding),
        company LABEL Company PROPERTIES (name, age) LABEL Party PROPERTIES (name, age),
        ghost LABEL Ghost PROPERTIES (id))
    EDGE TABLES (
        works SOURCE KEY (src) REFERENCES person (id)
              DESTINATION KEY (dst) REFERENCES company (id)
              LABEL LINKS PROPERTIES (since, role),
        owns SOURCE KEY (src) REFERENCES company (id)
             DESTINATION KEY (dst) REFERENCES ghost (id)
             LABEL LINKS PROPERTIES (since))";

const ALL: &str = "CALL apoc.meta.data() YIELD elementType, label, property, type, other \
                   RETURN elementType, label, property, type, other";

fn declared() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute(GRAPH, &[]).unwrap();
    db.cypher(
        "CREATE VECTOR INDEX person_embedding IF NOT EXISTS FOR (p:Person) ON p.embedding \
         OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
        &[],
    )
    .unwrap();
    db
}

fn text(v: &Value) -> String {
    match v {
        Value::Text(t) => t.clone(),
        other => serde_json::to_string(&json(other)).unwrap(),
    }
}

fn json(v: &Value) -> serde_json::Value {
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Text(t) => t.clone().into(),
        Value::List(items) => items.iter().map(json).collect(),
        Value::Map(m) => m.iter().map(|(k, v)| (k.clone(), json(v))).collect(),
        other => panic!("{other:?}"),
    }
}

fn lines(db: &Database, q: &str, params: &[(&str, Value)]) -> Vec<String> {
    db.cypher(q, params)
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .to_values()
        .iter()
        .map(|r| r.iter().map(text).collect::<Vec<_>>().join(" "))
        .collect()
}

fn refused(db: &Database, q: &str, params: &[(&str, Value)]) -> String {
    let e = db.cypher(q, params).expect_err(q);
    assert_eq!(e.code(), "refused", "{q}: {e}");
    let message = e.to_string();
    assert!(message.contains("read.call.apoc"), "{q}: {message}");
    message
}

#[test]
fn every_type_and_labels_and_types_on_several_tables() {
    let want = [
        r#"node Company LINKS RELATIONSHIP ["Ghost"]"#,
        "node Company age STRING []",
        "node Company name STRING []",
        "node Ghost id INTEGER []",
        r#"node Party LINKS RELATIONSHIP ["Company","Ghost","Party"]"#,
        "node Party active BOOLEAN []",
        "node Party age ANY []",
        "node Party born DATE []",
        "node Party embedding LIST []",
        "node Party local LOCAL_DATE_TIME []",
        "node Party misc ANY []",
        "node Party name STRING []",
        "node Party photo LIST []",
        "node Party score FLOAT []",
        "node Party seen DATE_TIME []",
        "node Party tags ANY []",
        r#"node Person LINKS RELATIONSHIP ["Company","Party"]"#,
        "node Person active BOOLEAN []",
        "node Person age INTEGER []",
        "node Person born DATE []",
        "node Person embedding LIST []",
        "node Person local LOCAL_DATE_TIME []",
        "node Person misc ANY []",
        "node Person name STRING []",
        "node Person photo LIST []",
        "node Person score FLOAT []",
        "node Person seen DATE_TIME []",
        "node Person tags ANY []",
        "relationship LINKS role STRING []",
        "relationship LINKS since ANY []",
    ];
    // no table has a row: the answer comes from the mapping
    let db = declared();
    assert_eq!(lines(&db, ALL, &[]), want);
    assert_eq!(lines(&db, ALL, &[]), want);
}

/// The statements of the corpus that call the procedure, as they are written there.
fn corpus() -> Vec<String> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/research/experiments/agent-cypher/corpus/statements.jsonl"
    );
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|l| l.contains("apoc.meta.data"))
        .map(|l| {
            let record: serde_json::Value = serde_json::from_str(l).unwrap();
            record["statement"].as_str().unwrap().to_owned()
        })
        .collect()
}

#[test]
fn the_six_statements_of_the_corpus() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE company(id INTEGER PRIMARY KEY, name TEXT, size INTEGER);
         CREATE TABLE works(k INTEGER PRIMARY KEY, src INTEGER REFERENCES person(id),
             dst INTEGER REFERENCES company(id), since INTEGER);",
    )
    .unwrap();
    db.execute(
        "CREATE PROPERTY GRAPH g
            VERTEX TABLES (person LABEL Person PROPERTIES (name),
                           company LABEL Company PROPERTIES (name, size))
            EDGE TABLES (works SOURCE KEY (src) REFERENCES person (id)
                               DESTINATION KEY (dst) REFERENCES company (id)
                               LABEL WORKS_AT PROPERTIES (since))",
        &[],
    )
    .unwrap();
    let company = r#"{"labels":"Company","properties":[{"property":"name","type":"STRING"},{"property":"size","type":"INTEGER"}]}"#;
    let person = r#"{"labels":"Person","properties":[{"property":"name","type":"STRING"}]}"#;
    let works = r#"{"properties":[{"property":"since","type":"INTEGER"}],"type":"WORKS_AT"}"#;
    let link = r#"{"end":"Company","start":"Person","type":"WORKS_AT"}"#;
    let statements = corpus();
    assert_eq!(statements.len(), 6);
    let none = Value::List(Vec::new());
    let excluded = Value::List(vec![Value::Text("Company".to_owned())]);
    let config = Value::Map(BTreeMap::from([(
        "sample".to_owned(),
        Value::Integer(1000),
    )]));
    let answers = |excluded: &Value| -> Vec<Vec<String>> {
        statements
            .iter()
            .map(|q| {
                let mut params = vec![("config", config.clone())];
                if q.contains("$EXCLUDED_LABELS") {
                    params.push(("EXCLUDED_LABELS", excluded.clone()));
                }
                lines(&db, q, &params)
            })
            .collect()
    };
    assert_eq!(
        answers(&none),
        [
            vec![company, person],
            vec![works],
            vec![link],
            vec![company, person],
            vec![works],
            vec![link],
        ]
    );
    let without = answers(&excluded);
    assert_eq!(without[3], [person]);
    assert_eq!(without[4], [works]);
    assert!(without[5].is_empty());
}

#[test]
fn names_with_quotes() {
    let db = Database::open_in_memory().unwrap();
    db.execute_batch(r#"CREATE TABLE "o'k" (id INTEGER PRIMARY KEY, "a""b'c,]\d" TEXT)"#)
        .unwrap();
    db.execute(
        r#"CREATE PROPERTY GRAPH g VERTEX TABLES ("o'k" LABEL "L'""x" PROPERTIES ("a""b'c,]\d"))"#,
        &[],
    )
    .unwrap();
    let rows = db
        .cypher(
            "CALL apoc.meta.data() YIELD label, property RETURN label, property",
            &[],
        )
        .unwrap()
        .to_values();
    assert_eq!(
        rows,
        [[
            Value::Text(r#"L'"x"#.to_owned()),
            Value::Text(r#"a"b'c,]\d"#.to_owned())
        ]]
    );
}

#[test]
fn yield_takes_aliases_and_where_and_goes_on() {
    let db = declared();
    assert_eq!(
        lines(
            &db,
            "CALL apoc.meta.data({sample: 10, maxRels: $n}) YIELD label AS l, type, other \
             WHERE type = 'RELATIONSHIP' AND l = 'Person' UNWIND other AS o RETURN l, o",
            &[("n", Value::Integer(1))],
        ),
        ["Person Company", "Person Party"]
    );
    assert_eq!(
        lines(
            &db,
            "CALL apoc.meta.data() YIELD other WITH other WHERE size(other) = 3 RETURN other",
            &[],
        ),
        [r#"["Company","Ghost","Party"]"#]
    );
    // the list stays a list inside another value, and in a subquery
    assert_eq!(
        lines(
            &db,
            "CALL apoc.meta.data() YIELD label, other WHERE 'Ghost' IN other \
             WITH label, other ORDER BY label LIMIT 1 RETURN label, collect(other), {o: other}",
            &[],
        ),
        [r#"Company [["Ghost"]] {"o":["Ghost"]}"#]
    );
}

#[test]
fn a_write_reads_it_too() {
    let db = declared();
    let q = "CALL apoc.meta.data($config) YIELD label WHERE label = 'Ghost' \
             CREATE (:Ghost {id: 7})";
    let bad = Value::Map(BTreeMap::from([("rels".to_owned(), Value::Integer(1))]));
    refused(&db, q, &[("config", bad)]);
    let empty = Value::Map(BTreeMap::new());
    db.cypher(q, &[("config", empty)]).unwrap();
    assert_eq!(
        lines(&db, "MATCH (g:Ghost) RETURN toString(g.id)", &[]),
        ["7"]
    );
    let e = db.read_cypher(q, &[]).unwrap_err();
    assert_eq!(e.code(), "read_only", "{e}");
    // what it yields is written as the text and the list it is
    db.execute_batch("CREATE TABLE audit(id INTEGER PRIMARY KEY, name TEXT, ends JSON)")
        .unwrap();
    db.execute(
        "CREATE OR REPLACE PROPERTY GRAPH h VERTEX TABLES (ghost LABEL Ghost, audit LABEL Audit)",
        &[],
    )
    .unwrap();
    db.cypher(
        "CALL apoc.meta.data() YIELD label, other, property \
         WHERE label = 'Audit' AND property = 'name' CREATE (:Audit {name: label, ends: other})",
        &[],
    )
    .unwrap();
    assert_eq!(
        lines(
            &db,
            "MATCH (a:Audit) RETURN a.name, toString(size(a.ends))",
            &[]
        ),
        ["Audit 0"]
    );
}

#[test]
fn it_is_a_read() {
    let dir = std::env::temp_dir().join(format!("humemdb-meta-data-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let db = Database::open(dir.join("a.db")).unwrap();
    db.execute_batch("CREATE TABLE thing(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    let q = "CALL apoc.meta.data($config) YIELD property RETURN property";
    let config = [("config", Value::Map(BTreeMap::new()))];
    let want = [
        [Value::Text("id".to_owned())],
        [Value::Text("name".to_owned())],
    ];
    assert_eq!(db.read_cypher(q, &config).unwrap().to_values(), want);
    assert_eq!(db.explain(q, &config).unwrap().access, "read");
    db.read_transaction(|t| {
        assert_eq!(t.cypher(q, &config)?.to_values(), want);
        Ok(())
    })
    .unwrap();
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn other_columns_and_config_keys_are_refused() {
    let db = declared();
    for column in [
        "count",
        "unique",
        "index",
        "existence",
        "array",
        "otherLabels",
    ] {
        let q = format!("CALL apoc.meta.data() YIELD {column} RETURN {column}");
        assert!(refused(&db, &q, &[]).contains("yields label, other"), "{q}");
    }
    for config in ["{includeLabels: []}", "{sample: 1 / 0}", "1"] {
        let q = format!("CALL apoc.meta.data({config}) YIELD label RETURN label");
        assert!(refused(&db, &q, &[]).contains("sample and maxRels"), "{q}");
    }
    let q = "CALL apoc.meta.data($config) YIELD label RETURN label";
    for config in [
        Value::Map(BTreeMap::from([("rels".to_owned(), Value::Integer(1))])),
        Value::Text("sample".to_owned()),
        Value::List(Vec::new()),
    ] {
        let m = refused(&db, q, &[("config", config)]);
        assert!(m.contains("sample and maxRels"), "{m}");
    }
    db.cypher(q, &[("config", Value::Null)]).unwrap();
    // the values are not read, so `sample: -1`, APOC's way to switch sampling off, runs
    let off = "CALL apoc.meta.data({sample: -1}) YIELD label RETURN label";
    db.cypher(off, &[]).unwrap();
    for q in [
        "OPTIONAL CALL apoc.meta.data() YIELD label RETURN label",
        "MATCH (g:Ghost) OPTIONAL CALL apoc.meta.data() YIELD label RETURN label",
    ] {
        let e = db.cypher(q, &[]).expect_err(q);
        assert_eq!(e.code(), "refused", "{q}: {e}");
    }
    let e = db
        .cypher("CALL apoc.meta.data() YIELD nope RETURN nope", &[])
        .unwrap_err();
    assert_eq!(e.code(), "syntax", "{e}");
    for q in ["CALL apoc.meta.data()", "CALL apoc.meta.data() YIELD *"] {
        assert!(refused(&db, q, &[]).contains("YIELD label"), "{q}");
    }
    let bare = "CALL apoc.meta.data YIELD label";
    assert!(refused(&db, bare, &[]).contains("write the parentheses"));
    let alone = "CALL apoc.meta.data() YIELD property";
    assert_eq!(
        db.cypher(alone, &[]).unwrap().columns.to_vec(),
        ["property"]
    );
}

#[test]
fn names_kept_in_rows_are_refused() {
    let q = "CALL apoc.meta.data() YIELD label RETURN label";
    for (clause, column, fix) in [
        (
            "DYNAMIC LABEL (kind)",
            "kind",
            r#"SELECT DISTINCT "kind" FROM "thing""#,
        ),
        (
            "DYNAMIC PROPERTIES (props)",
            "props",
            r#"SELECT DISTINCT j.key FROM "thing" AS t, json_each(t."props") AS j"#,
        ),
    ] {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE thing(id INTEGER PRIMARY KEY, kind TEXT, props TEXT);
             INSERT INTO thing VALUES (1, 'A', '{\"x\": 1}');",
        )
        .unwrap();
        db.execute(
            &format!("CREATE PROPERTY GRAPH g VERTEX TABLES (thing LABEL Thing {clause})"),
            &[],
        )
        .unwrap();
        let m = refused(&db, q, &[]);
        assert!(
            m.contains(&format!(
                "the table thing keeps names in its column {column}"
            )),
            "{m}"
        );
        assert!(m.contains(fix), "{m}");
        db.read(fix, &[]).unwrap();
    }
    let open = Database::open_in_memory_with(Options::default().with_open_graph(true)).unwrap();
    assert!(refused(&open, q, &[]).contains("the columns kind and props of humemdb_open_node"));
}

#[cfg(feature = "analytics")]
#[test]
fn it_stays_on_sqlite() {
    use humemdb::Engine;
    let db = declared();
    let q = "CALL apoc.meta.data() YIELD elementType, type \
             RETURN elementType, type, count(*) AS n ORDER BY elementType, type";
    let routed = db.cypher_on(q, &[], Engine::DuckDb).unwrap();
    assert_eq!(routed.engine, Engine::Sqlite, "{}", routed.reason);
    assert_eq!(
        routed.rows.to_values(),
        db.cypher(q, &[]).unwrap().to_values()
    );
}
