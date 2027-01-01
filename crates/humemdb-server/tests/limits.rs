//! The limits of one request, and a request that says it only reads.

mod common;

use std::time::{Duration, Instant};

use common::{Folder, Server};
use serde_json::{Value as Json, json};

/// Runs without end.
const FOREVER: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) \
                       SELECT count(*) FROM n";

fn started(folder: &Folder, args: &[&str]) -> Server {
    let server = Server::start(&folder.file(), args);
    let made = server.ok(
        "/v1/batch",
        json!({"statements": [
            {"sql": "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)"},
            {"sql": "INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')"},
        ]}),
    );
    assert_eq!(made["results"].as_array().unwrap().len(), 2);
    server
}

fn count(server: &Server) -> Json {
    server.ok("/v1/sql", json!({"query": "SELECT count(*) FROM t"}))["rows"][0][0].clone()
}

#[test]
fn the_time_limit_stops_reads_and_writes() {
    let folder = Folder::new("limit-time");
    let server = started(&folder, &["--time-limit", "1"]);
    let endless_write =
        format!("INSERT INTO t SELECT i + 10, '' FROM ({FOREVER}) JOIN (SELECT 1 AS i)");
    let start = Instant::now();
    for (path, body) in [
        ("/v1/sql", json!({"query": FOREVER})),
        // a request cannot raise the limit
        ("/v1/sql", json!({"query": FOREVER, "timeout_s": 1000})),
        ("/v1/sql", json!({"query": FOREVER, "timeout_s": 0.1})),
        ("/v1/sql", json!({"query": endless_write})),
        (
            "/v1/batch",
            json!({"statements": [{"sql": "INSERT INTO t VALUES (4, '')"}, {"sql": FOREVER}]}),
        ),
    ] {
        let (status, answer) = server.post(path, &body);
        assert_eq!(status, 408, "{body}: {answer}");
        assert_eq!(answer["error"]["code"], "timeout", "{answer}");
    }
    assert!(start.elapsed() < Duration::from_secs(20));
    // nothing of them was saved, and the line of writes moves
    assert_eq!(count(&server), 3);
    server.ok("/v1/sql", json!({"query": "INSERT INTO t VALUES (4, '')"}));
    assert_eq!(count(&server), 4);
    let (status, answer) = server.post("/v1/sql", &json!({"query": "SELECT 1", "timeout_s": 0}));
    assert_eq!((status, &answer["error"]["code"]), (400, &json!("invalid")));
}

#[test]
fn a_long_answer_is_cut_and_says_so() {
    let folder = Folder::new("limit-rows");
    let server = started(&folder, &["--row-limit", "2"]);
    let ask = |path: &str, query: &str, more: Json| {
        let mut body = json!({"query": query});
        body.as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        let answer = server.ok(path, body);
        (
            answer["rows"].as_array().unwrap().len(),
            answer["truncated"] == true,
        )
    };
    let sql = "SELECT * FROM t";
    let cypher = "MATCH (n:t) RETURN n.b";
    for (path, query) in [("/v1/sql", sql), ("/v1/cypher", cypher)] {
        assert_eq!(ask(path, query, json!({})), (2, true));
        assert_eq!(ask(path, query, json!({"max_rows": 100})), (2, true));
        assert_eq!(ask(path, query, json!({"max_rows": 1})), (1, true));
        assert_eq!(ask(path, query, json!({"max_bytes": 1})), (0, true));
    }
    assert_eq!(
        ask("/v1/sql", "SELECT * FROM t LIMIT 2", json!({})),
        (2, false)
    );
    // a write is saved whole
    let insert = "INSERT INTO t VALUES (4, ''), (5, ''), (6, '') RETURNING a";
    assert_eq!(ask("/v1/sql", insert, json!({"max_rows": 1})), (1, true));
    assert_eq!(count(&server), 6);
}

#[test]
fn a_batch_has_one_size_limit() {
    let folder = Folder::new("limit-batch");
    let server = started(&folder, &["--answer-limit", "3000"]);
    let long = json!({"sql": "SELECT ?", "params": ["x".repeat(2000)]});
    let answer = server.ok(
        "/v1/batch",
        json!({"statements": [long, long, {"sql": "SELECT 1"}]}),
    );
    let cut: Vec<bool> = (0..3)
        .map(|i| answer["results"][i]["truncated"] == true)
        .collect();
    assert_eq!(cut, [false, true, false], "{answer}");
}

#[test]
fn the_values_of_steps_have_a_limit_together() {
    let folder = Folder::new("limit-steps");
    let server = started(&folder, &[]);
    let many = |n: usize| {
        json!({"max_bytes": 1_000_000, "statements": [
            {"sql": "SELECT zeroblob(100000) AS b"},
            {"cypher": "RETURN size($l) AS n", "params": {"l": vec![json!({"$step": 0, "column": "b"}); n]}},
        ]})
    };
    let (status, body) = server.post("/v1/batch", &many(5));
    assert_eq!(
        (status, &body["results"][1]["rows"]),
        (200, &json!([[5]])),
        "{body}"
    );
    let (status, body) = server.post("/v1/batch", &many(5000));
    assert_eq!(status, 400, "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("max_bytes"),
        "{body}"
    );
}

#[test]
fn a_step_whose_row_the_limits_cut_says_so() {
    let folder = Folder::new("limit-step");
    let server = started(&folder, &[]);
    let (status, answer) = server.post(
        "/v1/batch",
        &json!({"max_rows": 0, "statements": [
            {"sql": "INSERT INTO t VALUES (4, '') RETURNING a"},
            {"sql": "INSERT INTO t VALUES (?, '')", "params": [{"$step": 0, "column": "a"}]},
        ]}),
    );
    assert_eq!(status, 400, "{answer}");
    assert!(
        answer["error"]["message"]
            .as_str()
            .unwrap()
            .contains("max_rows"),
        "{answer}"
    );
    assert_eq!(count(&server), 3);
}

#[test]
fn a_request_that_says_read_never_writes() {
    let folder = Folder::new("limit-read");
    let server = started(&folder, &[]);
    let insert = "INSERT INTO t VALUES (4, '')";
    for (path, body) in [
        ("/v1/sql", json!({"query": insert, "read": true})),
        (
            "/v1/cypher",
            json!({"query": "MATCH (n:t) DELETE n", "read": true}),
        ),
        (
            "/v1/batch",
            json!({"statements": [{"sql": insert}], "read": true}),
        ),
    ] {
        let (status, answer) = server.post(path, &body);
        assert_eq!(
            (status, &answer["error"]["code"]),
            (403, &json!("read_only")),
            "{answer}"
        );
    }
    assert_eq!(count(&server), 3);
    let read = server.ok(
        "/v1/sql",
        json!({"query": "SELECT count(*) FROM t", "read": true}),
    );
    assert_eq!(read["rows"], json!([[3]]));
}

/// With 1-bit codes a short list misses rows that a long one finds, so the answers of two servers of
/// one file tell whether the option reached the search.
#[test]
fn the_search_list_size_is_an_option_of_the_server() {
    let folder = Folder::new("search-list");
    let vector = |seed: u64| -> String {
        let mut x = (seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let numbers: Vec<f64> = (0..16)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x % 2_000) as f64 / 1_000.0 - 1.0
            })
            .collect();
        json!(numbers).to_string()
    };
    {
        let server = Server::start(&folder.file(), &[]);
        let mut statements = vec![json!({
            "sql": "CREATE TABLE note(id INTEGER PRIMARY KEY, embedding VECTOR(16))"
        })];
        statements.extend((0..600).map(|i| {
            json!({"sql": format!("INSERT INTO note VALUES ({i}, vector_from_json('{}'))", vector(i))})
        }));
        statements.push(json!({
            "sql": "CREATE VECTOR INDEX note_v ON note(embedding) WITH (metric = 'cosine', quantization_bits = 1)"
        }));
        server.ok("/v1/batch", json!({"statements": statements}));
    }
    let answers = |length: &str| -> Vec<Json> {
        let server = Server::start(&folder.file(), &["--search-list-size", length]);
        (600..640)
            .map(|q| {
                let query = format!(
                    "SELECT id FROM note ORDER BY embedding <=> '{}' LIMIT 10",
                    vector(q)
                );
                server.ok("/v1/sql", json!({"query": query}))["rows"].clone()
            })
            .collect()
    };
    assert_ne!(answers("10"), answers("600"));

    for refused in ["0", "10001"] {
        let out = common::program(&["serve", "x.db", "--search-list-size", refused])
            .current_dir(&folder.0)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{said}");
        let named = format!("--search-list-size {refused}");
        assert!(said.contains(&named), "{said}");
    }
}
