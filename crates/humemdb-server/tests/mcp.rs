//! `POST /mcp`: the three tools, the two tokens, what is cut, and two clients on one file.

mod common;

use common::{Folder, READ, Server, TOKEN};
use serde_json::{Value as Json, json};

const HEADERS: [(&str, &str); 2] = [
    ("Content-Type", "application/json"),
    ("Accept", "application/json, text/event-stream"),
];

/// One JSON-RPC request, as a client that keeps no session sends it.
fn rpc(server: &Server, token: &str, method: &str, params: Json) -> Json {
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let (status, answer) = server.send("POST", "/mcp", Some(token), &HEADERS, &body.to_string());
    assert_eq!(status, 200, "{body} -> {answer}");
    answer
}

/// Whether the call failed, and the JSON and the length of its text.
fn call(server: &Server, token: &str, tool: &str, arguments: Json) -> (bool, Json, usize) {
    let answer = rpc(
        server,
        token,
        "tools/call",
        json!({"name": tool, "arguments": arguments}),
    );
    let result = &answer["result"];
    let text = result["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("{answer}"));
    (
        result["isError"].as_bool().unwrap_or_default(),
        serde_json::from_str(text).unwrap(),
        text.chars().count(),
    )
}

fn ok(server: &Server, tool: &str, arguments: Json) -> Json {
    let (failed, out, _) = call(server, TOKEN, tool, arguments.clone());
    assert!(!failed, "{arguments} -> {out}");
    out
}

fn failed(server: &Server, token: &str, tool: &str, arguments: Json) -> Json {
    let (failed, out, _) = call(server, token, tool, arguments.clone());
    assert!(failed, "{arguments} -> {out}");
    out["error"].clone()
}

fn count(server: &Server, table: &str) -> Json {
    let out = ok(
        server,
        "read",
        json!({"sql": format!("SELECT count(*) FROM {table}")}),
    );
    out["rows"][0][0].clone()
}

fn start(name: &str) -> (Folder, Server) {
    let folder = Folder::new(name);
    let server = Server::start(&folder.file(), &[]);
    (folder, server)
}

#[test]
fn the_start_and_the_tools_of_each_token() {
    let (_folder, server) = start("mcp-tools");
    let hello = rpc(
        &server,
        TOKEN,
        "initialize",
        json!({"protocolVersion": "2025-06-18", "capabilities": {},
               "clientInfo": {"name": "test", "version": "1"}}),
    );
    let hello = &hello["result"];
    assert_eq!(hello["serverInfo"]["name"], "humemdb", "{hello}");
    let instructions = hello["instructions"].as_str().unwrap();
    // Some clients display only the first 512 characters.
    assert!(instructions.chars().count() <= 512);
    for word in ["SQL", "Cypher", "`schema`", "`read`"] {
        assert!(instructions.contains(word), "{word}: {instructions}");
    }
    assert!(!instructions.contains("CREATE VIRTUAL TABLE"));
    for (token, names) in [
        (TOKEN, vec!["schema", "read", "write"]),
        (READ, vec!["schema", "read"]),
    ] {
        let answer = rpc(&server, token, "tools/list", json!({}));
        let tools = answer["result"]["tools"].as_array().unwrap();
        let listed: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert_eq!(listed, names);
        for tool in tools {
            assert!(tool["title"].is_string(), "{tool}");
            assert_eq!(
                tool["annotations"]["readOnlyHint"],
                tool["name"] != "write",
                "{tool}"
            );
        }
    }
}

#[test]
fn write_then_read_in_sql_and_cypher() {
    let (_folder, server) = start("mcp-write");
    // Exercise full-text search on an application-defined table.
    ok(
        &server,
        "write",
        json!({"sql": "CREATE VIRTUAL TABLE IF NOT EXISTS memory USING fts5(text, tokenize = 'porter unicode61')"}),
    );
    let out = ok(
        &server,
        "write",
        json!({"sql": "INSERT INTO memory(text) VALUES (?)", "params": ["Ada likes green tea"]}),
    );
    assert_eq!(out["changes"], 1, "{out}");
    let search = json!({
        "sql": "SELECT rowid, text FROM memory WHERE memory MATCH ? ORDER BY rank LIMIT 10",
        "params": ["\"teas\" OR \"nobody\""],
    });
    for token in [TOKEN, READ] {
        let (failed, out, _) = call(&server, token, "read", search.clone());
        assert!(!failed, "{out}");
        assert_eq!(out["rows"], json!([[1, "Ada likes green tea"]]), "{out}");
    }

    ok(
        &server,
        "write",
        json!({"sql": "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)"}),
    );
    ok(
        &server,
        "write",
        json!({"cypher": "CREATE FULLTEXT INDEX note_body IF NOT EXISTS FOR (n:note) ON EACH [n.body]"}),
    );
    let out = ok(
        &server,
        "write",
        json!({"cypher": "CREATE (n:note {id: 1, body: $body})", "params": {"body": "coffee at noon"}}),
    );
    assert_eq!(out["counters"]["nodes_created"], 1, "{out}");
    let out = ok(
        &server,
        "read",
        json!({"cypher": "CALL db.index.fulltext.queryNodes('note_body', $words) YIELD node, score \
                          RETURN node.body AS body", "params": {"words": "coffee"}}),
    );
    assert_eq!(out["rows"], json!([["coffee at noon"]]), "{out}");

    // the schema names both, for both tokens
    for token in [TOKEN, READ] {
        let (failed, out, _) = call(&server, token, "schema", json!({}));
        assert!(!failed, "{out}");
        let text = out.to_string();
        assert!(
            text.contains("memory") && text.contains("FULLTEXT"),
            "{text}"
        );
    }
    // values go both ways as on the other routes
    let value = json!({"$bytes": "aGk="});
    let out = ok(
        &server,
        "read",
        json!({"sql": "SELECT ?, 1.0", "params": [value]}),
    );
    assert_eq!(out["rows"], json!([[value, 1.0]]), "{out}");
}

#[test]
fn the_read_token_writes_nothing() {
    let (_folder, server) = start("mcp-read-token");
    ok(&server, "write", json!({"sql": "CREATE TABLE t(a)"}));
    ok(
        &server,
        "write",
        json!({"sql": "CREATE TABLE person(id INTEGER PRIMARY KEY)"}),
    );
    let writes = [
        json!({"sql": "INSERT INTO t VALUES (1)"}),
        json!({"sql": "INSERT INTO t VALUES (1) RETURNING a"}),
        json!({"sql": "DROP TABLE t"}),
        json!({"sql": "CREATE TABLE u(a)"}),
        json!({"cypher": "CREATE (:person {id: 1})"}),
    ];
    for statement in &writes {
        for tool in ["write", "read"] {
            let error = failed(&server, READ, tool, statement.clone());
            assert_eq!(error["code"], "read_only", "{tool} {statement}: {error}");
        }
        // `read` never writes, whatever the token may do
        let error = failed(&server, TOKEN, "read", statement.clone());
        assert_eq!(error["code"], "read_only", "{error}");
        assert_eq!(error["fix"], "use the write tool", "{error}");
    }
    // one statement in each string, and nothing that reaches another file
    for text in [
        "SELECT 1; DELETE FROM t",
        "COMMIT; DROP TABLE t",
        "COMMIT",
        "PRAGMA query_only = OFF",
        "ATTACH 'other.db' AS other",
    ] {
        for (token, tool) in [(READ, "read"), (TOKEN, "read"), (TOKEN, "write")] {
            failed(&server, token, tool, json!({"sql": text}));
        }
    }
    // a read token is not let in to `write` even for a statement that only reads
    let error = failed(&server, READ, "write", json!({"sql": "SELECT 1"}));
    assert_eq!(error["code"], "read_only", "{error}");
    assert_eq!(count(&server, "t"), 0);
    assert_eq!(count(&server, "person"), 0);
    assert_eq!(count(&server, "sqlite_schema WHERE name = 'u'"), 0);
}

#[test]
fn the_gate_stands_in_front() {
    let (_folder, server) = start("mcp-gate");
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}).to_string();
    let send = |method: &str, token: Option<&str>, extra: &[(&str, &str)]| {
        let headers: Vec<_> = HEADERS.iter().chain(extra).copied().collect();
        server.send(method, "/mcp", token, &headers, &body)
    };
    for token in [None, Some("wrong")] {
        let (status, out) = send("POST", token, &[]);
        assert_eq!(
            (status, &out["error"]["code"]),
            (401, &json!("unauthorized"))
        );
    }
    for header in [
        ("Origin", "http://evil.example"),
        ("Origin", "null"),
        ("Host", "evil.example"),
    ] {
        let (status, out) = send("POST", Some(TOKEN), &[header]);
        assert_eq!((status, &out["error"]["code"]), (403, &json!("forbidden")));
    }
    // the names that the gate takes, the kit takes too
    for headers in [
        [("Host", "localhost:1"), ("Origin", "http://localhost:3000")],
        [("Host", "[::1]:8080"), ("Origin", "http://[::1]:8080")],
        [("Host", "127.0.0.1"), ("Origin", "https://127.0.0.1")],
        [("Host", "LOCALHOST"), ("Origin", "http://LocalHost")],
    ] {
        let (status, out) = send("POST", Some(TOKEN), &headers);
        assert_eq!(status, 200, "{headers:?} {out}");
    }
    // no sessions: there is nothing to GET or DELETE
    for method in ["GET", "DELETE"] {
        let (status, out) = send(method, Some(TOKEN), &[]);
        assert_eq!((status, &out["error"]["code"]), (405, &json!("method")));
    }
}

#[test]
fn an_allowed_name_and_the_request_limit() {
    let folder = Folder::new("mcp-names");
    let server = Server::start(
        &folder.file(),
        &["--allow-host", "db.internal", "--request-limit", "300"],
    );
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}});
    let headers = [
        HEADERS[0],
        HEADERS[1],
        ("Host", "db.internal:443"),
        ("Origin", "https://db.internal"),
    ];
    let (status, out) = server.send("POST", "/mcp", Some(TOKEN), &headers, &body.to_string());
    assert_eq!(status, 200, "{out}");
    let long =
        json!({"jsonrpc": "2.0", "id": 1, "method": "ping", "params": {"x": "a".repeat(400)}});
    let (status, out) = server.send("POST", "/mcp", Some(TOKEN), &HEADERS, &long.to_string());
    assert_eq!((status, &out["error"]["code"]), (413, &json!("too_large")));
    // an integer that would become a float without a word
    let big = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read",
        "arguments":{"sql":"SELECT ?","params":[100000000000000000000]}}}"#;
    let (status, out) = server.send("POST", "/mcp", Some(TOKEN), &HEADERS, big);
    assert_eq!((status, &out["error"]["code"]), (400, &json!("invalid")));
}

#[test]
fn long_answers_are_cut_between_rows() {
    let (_folder, server) = start("mcp-cut");
    let numbers = |n: u32| {
        format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {n}) \
             SELECT i FROM n"
        )
    };
    let out = ok(&server, "read", json!({"sql": numbers(1_000)}));
    assert_eq!(out["rows"].as_array().unwrap().len(), 1_000);
    assert_eq!(out["truncated"], false);
    assert!(out.get("note").is_none(), "{out}");
    let out = ok(&server, "read", json!({"sql": numbers(1_001)}));
    assert_eq!(out["rows"].as_array().unwrap().len(), 1_000);
    assert_eq!(out["truncated"], true);
    assert!(
        out["note"].as_str().unwrap().contains("first 1000 rows"),
        "{out}"
    );

    // by characters, not bytes: each of these is 3 bytes
    let wide = numbers(100).replace("SELECT i FROM n", "SELECT i, ? FROM n");
    let text = "€".repeat(999);
    let (failed, out, length) = call(
        &server,
        TOKEN,
        "read",
        json!({"sql": wide, "params": [text]}),
    );
    assert!(!failed);
    assert!((48_000..=50_000).contains(&length), "{length}");
    assert_eq!(out["truncated"], true);
    for row in out["rows"].as_array().unwrap() {
        assert_eq!(row[1], text.as_str());
    }

    // one row, and one name of a column, that alone are too long
    for statement in [
        json!({"sql": "SELECT ?", "params": ["x".repeat(60_000)]}),
        json!({"sql": format!("SELECT 1 AS \"{}\"", "x".repeat(60_000))}),
    ] {
        let (failed, out, length) = call(&server, TOKEN, "read", statement);
        assert!(!failed && length <= 50_000, "{length}");
        assert_eq!(out["rows"], json!([]));
        assert_eq!(out["truncated"], true);
    }

    // a write is saved whole, and only its answer is cut
    ok(&server, "write", json!({"sql": "CREATE TABLE t(a)"}));
    let insert = format!("INSERT INTO t {} RETURNING a", numbers(1_500));
    let out = ok(&server, "write", json!({"sql": insert}));
    assert_eq!(out["rows"].as_array().unwrap().len(), 1_000, "{out}");
    assert_eq!(out["changes"], 1_500);
    assert!(out["note"].as_str().unwrap().contains("is saved"), "{out}");
    assert_eq!(count(&server, "t"), 1_500);

    // a long error is cut as well
    let (failed, _, length) = call(
        &server,
        TOKEN,
        "read",
        json!({"sql": format!("SELECT {}", "x".repeat(60_000))}),
    );
    assert!(failed && length <= 50_000, "{length}");
}

#[test]
fn a_long_schema_is_cut() {
    let (_folder, server) = start("mcp-schema");
    let columns: Vec<String> = (0..200)
        .map(|i| format!("a_rather_long_column_{i}"))
        .collect();
    for i in 0..10 {
        ok(
            &server,
            "write",
            json!({"sql": format!("CREATE TABLE t{i}({})", columns.join(", "))}),
        );
    }
    let (failed, out, length) = call(&server, TOKEN, "schema", json!({}));
    assert!(!failed && length <= 50_000, "{length}");
    assert_eq!(out["truncated"], true);
    let tables = out["tables"].as_array().unwrap();
    assert!(!tables.is_empty() && tables.len() < 10, "{}", tables.len());
}

#[test]
fn a_failure_is_a_result_with_its_fix() {
    let (_folder, server) = start("mcp-errors");
    ok(
        &server,
        "write",
        json!({"sql": "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)"}),
    );
    let error = failed(
        &server,
        TOKEN,
        "read",
        json!({"cypher": "MATCH (p:person) RETURN [(p)-[:x]->(b) | b]"}),
    );
    assert!(
        error["code"].is_string() && error["message"].is_string() && error["fix"].is_string(),
        "{error}"
    );
    let error = failed(
        &server,
        TOKEN,
        "read",
        json!({"sql": "SELECT * FROM nothing"}),
    );
    assert!(
        error["message"].as_str().unwrap().contains("nothing"),
        "{error}"
    );
    for arguments in [
        json!({}),
        json!({"sql": "SELECT 1", "cypher": "RETURN 1"}),
        json!({"query": "SELECT 1"}),
        json!({"sql": "SELECT ?", "params": {"a": 1}}),
        json!({"sql": "SELECT ?", "params": [{"$step": 0, "column": "a"}]}),
    ] {
        for tool in ["read", "write"] {
            let error = failed(&server, TOKEN, tool, arguments.clone());
            assert_eq!(error["code"], "invalid", "{arguments}: {error}");
        }
    }
    // a tool that is not there is an error of the protocol
    let answer = rpc(
        &server,
        TOKEN,
        "tools/call",
        json!({"name": "drop", "arguments": {}}),
    );
    assert!(answer["error"]["message"].is_string(), "{answer}");
}

#[test]
fn two_clients_write_to_one_file_at_once() {
    let (_folder, server) = start("mcp-two");
    ok(&server, "write", json!({"sql": "CREATE TABLE t(who, i)"}));
    ok(&server, "write", json!({"sql": "CREATE TABLE n(total)"}));
    ok(&server, "write", json!({"sql": "INSERT INTO n VALUES (0)"}));
    std::thread::scope(|threads| {
        for who in ["a", "b"] {
            let server = &server;
            threads.spawn(move || {
                for i in 0..50 {
                    ok(
                        server,
                        "write",
                        json!({"sql": "INSERT INTO t VALUES (?, ?)", "params": [who, i]}),
                    );
                    ok(
                        server,
                        "write",
                        json!({"sql": "UPDATE n SET total = total + 1"}),
                    );
                }
            });
        }
    });
    let out = ok(
        &server,
        "read",
        json!({"sql": "SELECT who, count(DISTINCT i), count(*) FROM t GROUP BY who ORDER BY who"}),
    );
    assert_eq!(out["rows"], json!([["a", 50, 50], ["b", 50, 50]]), "{out}");
    let out = ok(&server, "read", json!({"sql": "SELECT total FROM n"}));
    assert_eq!(out["rows"], json!([[100]]), "{out}");
}
