//! The routes, the values in both directions, batches, and the schema.

mod common;

use common::{Folder, Server};
use serde_json::{Value as Json, json};

fn rows(server: &Server, path: &str, query: &str, params: Json) -> Json {
    server.ok(path, json!({"query": query, "params": params}))["rows"].clone()
}

#[test]
fn arrow_reads_need_a_token_and_cannot_write() {
    let folder = Folder::new("arrow-read");
    let server = Server::start(&folder.file(), &[]);
    let path = "/v1/sql/arrow";
    let read = r#"{"query":"SELECT 1"}"#;
    assert_eq!(server.send("POST", path, None, &[], read).0, 401);
    assert_eq!(
        server.send("POST", path, Some(common::READ), &[], read).0,
        200
    );
    for token in [common::TOKEN, common::READ] {
        let body = r#"{"query":"CREATE TABLE t(id)","read":false}"#;
        let (status, error) = server.send("POST", path, Some(token), &[], body);
        assert_eq!(
            (status, &error["error"]["code"]),
            (403, &json!("read_only"))
        );
    }
    assert_eq!(
        server
            .sql("SELECT name FROM sqlite_schema WHERE name='t'")
            .1["rows"],
        json!([])
    );
    for body in [
        json!({"query": "SELECT 1", "max_rows": 0}),
        json!({"query": "SELECT zeroblob(1000)", "max_bytes": 100}),
    ] {
        let (status, error) = server.post(path, &body);
        assert_eq!(
            (status, &error["error"]["code"]),
            (413, &json!("too_large"))
        );
    }
}

#[test]
fn import_needs_a_write_token_and_one_set_of_options() {
    let folder = Folder::new("upload");
    let server = Server::start(&folder.file(), &["--request-limit", "128"]);
    let path = "/v1/import?format=csv&table=t&key=id";
    let body = "id,name\n1,Ada\n";
    for (token, status) in [(None, 401), (Some(common::READ), 403)] {
        assert_eq!(server.send("POST", path, token, &[], body).0, status);
    }
    for query in [
        "format=csv&table=t&path=other.csv",
        "format=csv&table=t&table=u",
        "format=csv&table=t&documents=d",
        "table=t",
        "format=xml&table=t",
        "format=csv&node=caf%E9&key=id",
    ] {
        let (status, error) = server.send(
            "POST",
            &format!("/v1/import?{query}"),
            Some(common::TOKEN),
            &[],
            body,
        );
        assert_eq!(status, 400, "{query}: {error}");
        assert!(error["error"]["code"].is_string());
    }
    let (status, error) = server.send("POST", path, Some(common::TOKEN), &[], &body.repeat(20));
    assert_eq!(
        (status, &error["error"]["code"]),
        (413, &json!("too_large"))
    );
    assert_eq!(
        server
            .sql("SELECT name FROM sqlite_schema WHERE name='t'")
            .1["rows"],
        json!([])
    );
    let (status, result) = server.send("POST", path, Some(common::TOKEN), &[], body);
    assert_eq!(status, 200);
    assert_eq!(
        result["columns"],
        json!([["id", "INTEGER"], ["name", "TEXT"]])
    );
    assert_eq!(server.sql("SELECT * FROM t").1["rows"], json!([[1, "Ada"]]));
}

#[test]
fn every_value_round_trips() {
    let folder = Folder::new("values");
    let server = Server::start(&folder.file(), &[]);
    let same = [
        json!(null),
        json!(true),
        json!("text"),
        json!("$not a tag"),
        json!(1),
        json!(1.0),
        json!(-2.5),
        json!(9007199254740992_i64),
        json!({"$int": "9007199254740993"}),
        json!({"$int": "-9223372036854775808"}),
        json!({"$float": "Infinity"}),
        json!({"$float": "-Infinity"}),
        json!({"$bytes": "AAECAw=="}),
        json!([1, 2.0, "three", [null]]),
        json!({"a": 1, "b": {"c": [1.5]}}),
        json!({"$map": {"$int": "5", "plain": 1}}),
        json!({"$map": {"$date": "tomorrow"}}),
        json!({"$date": "2026-12-25"}),
        json!({"$datetime": "2026-12-25T11:00:00+00:00"}),
    ];
    for value in &same {
        let got = rows(&server, "/v1/cypher", "RETURN $v AS v", json!({"v": value}));
        assert_eq!(&got[0][0], value, "Cypher");
    }
    // the forms that are read but written the plain way
    for (sent, got) in [
        (json!({"$int": "5"}), json!(5)),
        (json!({"$float": "1.0"}), json!(1.0)),
        (json!({"$float": "2"}), json!(2.0)),
    ] {
        assert_eq!(
            rows(&server, "/v1/cypher", "RETURN $v AS v", json!({"v": sent}))[0][0],
            got
        );
    }
    // SQL has no lists, booleans, or dates of its own: they are stored as the library stores them
    for (sent, got) in [
        (json!(null), json!(null)),
        (json!(true), json!(1)),
        (json!(1), json!(1)),
        (json!(1.0), json!(1.0)),
        (json!("text"), json!("text")),
        (
            json!({"$int": "9007199254740993"}),
            json!({"$int": "9007199254740993"}),
        ),
        (json!({"$float": "Infinity"}), json!({"$float": "Infinity"})),
        (json!({"$bytes": "AAECAw=="}), json!({"$bytes": "AAECAw=="})),
        (json!({"$vector": [1.0]}), json!({"$bytes": "AACAPw=="})),
        (json!({"$date": "2026-12-25"}), json!("2026-12-25")),
        (
            json!({"$datetime": "2026-12-25T11:00:00Z"}),
            json!("2026-12-25T11:00:00Z"),
        ),
    ] {
        assert_eq!(
            rows(&server, "/v1/sql", "SELECT ?", json!([sent]))[0][0],
            got,
            "SQL {sent}"
        );
    }
    for wrong in [
        json!({"$int": 5}),
        json!({"$int": "a"}),
        json!({"$float": "NaN"}),
        json!({"$bytes": "?"}),
        json!({"$vector": [1e300]}),
        json!({"$vector": ["a"]}),
        json!({"$other": 1}),
        json!({"$int": "1", "x": 1}),
        json!({"$step": 0, "column": "id"}),
    ] {
        let (status, answer) =
            server.post("/v1/sql", &json!({"query": "SELECT ?", "params": [wrong]}));
        assert_eq!(
            (status, &answer["error"]["code"]),
            (400, &json!("invalid")),
            "{wrong}: {answer}"
        );
    }
    let (status, answer) = server.send(
        "POST",
        "/v1/sql",
        Some(common::TOKEN),
        &[],
        r#"{"query": "SELECT ?", "params": [100000000000000000000]}"#,
    );
    assert_eq!(status, 400, "{answer}");
}

#[test]
fn a_float_arrives_to_the_last_bit() {
    let folder = Folder::new("floats");
    let server = Server::start(&folder.file(), &[]);
    // a plain reading of JSON is off by one in the last place for some of these
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    for _ in 0..200 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let f = f64::from_bits(x);
        if !f.is_finite() {
            continue;
        }
        let body =
            format!(r#"{{"query": "SELECT ? = CAST(? AS REAL)", "params": [{f:?}, "{f:?}"]}}"#);
        let (status, answer) = server.send("POST", "/v1/sql", Some(common::TOKEN), &[], &body);
        assert_eq!((status, &answer["rows"]), (200, &json!([[1]])), "{f:?}");
        let got = rows(&server, "/v1/sql", "SELECT ?", json!([f]))[0][0].as_f64();
        assert_eq!(got.map(f64::to_bits), Some(f.to_bits()), "{f:?}");
    }
}

#[test]
fn a_view_of_a_dropped_table_leaves_the_schema_readable() {
    let folder = Folder::new("broken-view");
    let server = Server::start(&folder.file(), &[]);
    for ddl in [
        "CREATE TABLE gone(a)",
        "CREATE TABLE kept(a)",
        "CREATE VIEW v AS SELECT * FROM gone",
        "DROP TABLE gone",
    ] {
        server.ok("/v1/sql", json!({"query": ddl}));
    }
    let (status, schema) = server.get("/v1/schema");
    assert_eq!(status, 200, "{schema}");
    assert_eq!(schema["tables"][0]["columns"][0]["name"], "a", "{schema}");
    assert!(schema["tables"][1]["error"].is_string(), "{schema}");
}

#[test]
fn vector_precision_and_codes_survive_server_restart() {
    let folder = Folder::new("vector-options");
    {
        let server = Server::start(&folder.file(), &[]);
        for ddl in [
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, embedding halfvec(3))",
            "CREATE INDEX docs_v ON docs USING hnsw (embedding halfvec_cosine_ops) WITH (quantization_bits = 4)",
            "INSERT INTO docs VALUES (1, vector16('[0.1, 0.9, 0.0]'))",
        ] {
            server.ok("/v1/sql", json!({"query": ddl}));
        }
    }
    let server = Server::start(&folder.file(), &[]);
    let sql = "SELECT typeof(embedding), length(embedding) FROM docs";
    assert_eq!(server.sql(sql).1["rows"], json!([["blob", 7]]));
    let query = "CREATE VECTOR INDEX docs_v IF NOT EXISTS FOR (d:docs) ON d.embedding OPTIONS {indexConfig: {`vector.quantization.bits`: 4}}";
    server.ok("/v1/cypher", json!({"query": query}));
    let sql =
        "CREATE VECTOR INDEX IF NOT EXISTS docs_v ON docs(embedding) WITH (quantization_bits = 8)";
    assert_ne!(server.sql(sql).0, 200);
}

#[test]
fn vectors_nodes_and_relationships() {
    let folder = Folder::new("graph");
    let server = Server::start(&folder.file(), &[]);
    for ddl in [
        "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE doc(id INTEGER PRIMARY KEY, embedding BLOB)",
    ] {
        server.ok("/v1/sql", json!({"query": ddl}));
    }
    server.ok(
        "/v1/cypher",
        json!({"query": "CREATE REL TABLE knows(FROM person TO person)"}),
    );
    server.ok(
        "/v1/cypher",
        json!({"query":
        "CREATE VECTOR INDEX doc_embedding IF NOT EXISTS FOR (d:doc) ON (d.embedding) \
         OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}"}),
    );
    let made = server.ok(
        "/v1/cypher",
        json!({
            "query": "CREATE (:person {id: 1, name: $name})-[:knows]->(:person {id: 2})",
            "params": {"name": "Ada"},
        }),
    );
    assert_eq!(made["counters"]["nodes_created"], 2, "{made}");
    server.ok(
        "/v1/cypher",
        json!({
            "query": "CREATE (:doc {id: 1, embedding: $e})",
            "params": {"e": {"$vector": [0.1, 0.2]}},
        }),
    );
    let got = rows(
        &server,
        "/v1/cypher",
        "MATCH (d:doc) RETURN d.embedding",
        json!({}),
    );
    assert_eq!(got[0][0], json!({"$vector": [0.1, 0.2]}));
    // a batch passes it on, to SQL and to Cypher
    server.ok(
        "/v1/batch",
        json!({"statements": [
            {"cypher": "MATCH (d:doc {id: 1}) RETURN d.embedding AS e"},
            {"sql": "INSERT INTO doc VALUES (2, ?)", "params": [{"$step": 0, "column": "e"}]},
            {"cypher": "CREATE (:doc {id: 3, embedding: $e})", "params": {"e": {"$step": 0, "column": "e"}}},
        ]}),
    );
    let same = rows(
        &server,
        "/v1/sql",
        "SELECT count(DISTINCT embedding), count(*) FROM doc",
        json!([]),
    );
    assert_eq!(same, json!([[1, 3]]));
    let got = rows(&server, "/v1/sql", "SELECT embedding FROM doc", json!([]));
    assert!(
        got[0][0]["$bytes"].is_string(),
        "SQL gives a vector column back as bytes: {got}"
    );
    let got = rows(
        &server,
        "/v1/cypher",
        "MATCH (a:person)-[r:knows]->(b) RETURN a, r, date('1815-12-10')",
        json!({}),
    );
    assert_eq!(got[0][0]["_labels"], json!(["person"]), "{got}");
    assert_eq!(got[0][0]["name"], "Ada");
    assert_eq!(got[0][1]["_type"], "knows");
    assert_eq!(got[0][2], json!({"$date": "1815-12-10"}));

    let (status, schema) = server.get("/v1/schema");
    assert_eq!(status, 200, "{schema}");
    assert_eq!(schema["labels"], json!(["doc", "person"]), "{schema}");
    assert_eq!(schema["relationship_types"], json!(["knows"]), "{schema}");
    let names: Vec<&str> = schema["tables"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert_eq!(names, ["doc", "knows", "person"], "{schema}");
    assert_eq!(
        schema["tables"][2]["columns"][1],
        json!({"name": "name", "type": "TEXT"})
    );
    assert!(
        schema["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["name"] == "doc_embedding" && i["kind"] == "VECTOR"),
        "{schema}"
    );
}

#[test]
fn a_batch_is_one_transaction() {
    let folder = Folder::new("batch");
    let server = Server::start(&folder.file(), &[]);
    server.ok(
        "/v1/sql",
        json!({"query": "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)"}),
    );
    server.ok(
        "/v1/sql",
        json!({"query": "CREATE TABLE note(person INTEGER, text TEXT)"}),
    );
    let out = server.ok("/v1/batch", json!({"statements": [
        {"sql": "INSERT INTO person(name) VALUES (?) RETURNING id", "params": ["Ada"]},
        {"sql": "INSERT INTO note(person, text) VALUES (?, ?)", "params": [{"$step": 0, "column": "id"}, "likes tea"]},
        {"cypher": "MATCH (p:person {id: $id}) RETURN p.name AS name", "params": {"id": {"$step": 0, "column": "id"}}},
    ]}));
    assert_eq!(out["results"][1]["changes"], 1, "{out}");
    assert_eq!(out["results"][2]["rows"], json!([["Ada"]]), "{out}");

    let count = || rows(&server, "/v1/sql", "SELECT count(*) FROM person", json!([]))[0][0].clone();
    for second in [
        json!({"sql": "SELECT * FROM nowhere"}),
        json!({"sql": "SELECT ?", "params": [{"$step": 0, "column": "nothing"}]}),
        json!({"sql": "SELECT ?", "params": [{"$step": 1, "column": "id"}]}),
        json!({"sql": "COMMIT"}),
        json!({"sql": "SELECT 1", "cypher": "RETURN 1"}),
        json!({}),
    ] {
        let body = json!({"statements": [
            {"sql": "INSERT INTO person(name) VALUES ('Bo') RETURNING id"}, second,
        ]});
        let (status, answer) = server.post("/v1/batch", &body);
        assert_eq!(status, 400, "{body}: {answer}");
        assert!(
            answer["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("statement 1: "),
            "{answer}"
        );
        assert_eq!(count(), 1, "{second}: rolled back");
    }
    // no row in that step is an error
    let (status, answer) = server.post(
        "/v1/batch",
        &json!({"statements": [
            {"sql": "INSERT INTO person(name) VALUES ('Bo')"},
            {"sql": "SELECT id FROM person WHERE name = 'nobody'"},
            {"sql": "SELECT ?", "params": [{"$step": 1, "column": "id"}]},
        ]}),
    );
    assert_eq!(status, 400, "{answer}");
    assert_eq!(count(), 1);
}

#[test]
fn a_wrong_request_says_what_is_wrong() {
    let folder = Folder::new("wrong");
    let server = Server::start(&folder.file(), &["--request-limit", "2000"]);
    for body in [
        "",
        "{",
        "[]",
        r#"{"sql": "SELECT 1"}"#,
        r#"{"query": "SELECT 1", "request_id": "a"}"#,
        r#"{"query": "SELECT 1", "timeout_s": -1}"#,
        r#"{"query": "SELECT 1; SELECT 2"}"#,
        r#"{"query": "SELECT ?", "params": {"a": 1}}"#,
    ] {
        let (status, answer) = server.send("POST", "/v1/sql", Some(common::TOKEN), &[], body);
        assert_eq!(status, 400, "{body}: {answer}");
        assert!(
            answer["error"]["code"].is_string() && answer["error"]["message"].is_string(),
            "{answer}"
        );
        assert!(
            !answer.to_string().contains(folder.0.to_str().unwrap()),
            "{answer}"
        );
    }
    let big = json!({"query": format!("SELECT '{}'", "a".repeat(3000))});
    let (status, answer) = server.post("/v1/sql", &big);
    assert_eq!(
        (status, &answer["error"]["code"]),
        (413, &json!("too_large")),
        "{answer}"
    );
}
