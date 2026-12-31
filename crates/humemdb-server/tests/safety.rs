//! The token, the read token, `Host`, and `Origin`, on every route.

mod common;

use common::{Folder, READ, Server, TOKEN};
use serde_json::{Value as Json, json};

fn routes() -> Vec<(&'static str, &'static str, String)> {
    let write = "INSERT INTO t VALUES (1)";
    vec![
        ("POST", "/v1/sql", json!({"query": write}).to_string()),
        (
            "POST",
            "/v1/cypher",
            json!({"query": "CREATE (:t {a: 1})"}).to_string(),
        ),
        (
            "POST",
            "/v1/batch",
            json!({"statements": [{"sql": "SELECT 1"}, {"sql": write}]}).to_string(),
        ),
        ("GET", "/v1/schema", String::new()),
        ("POST", "/nothing", String::new()),
        ("DELETE", "/v1/sql", String::new()),
    ]
}

fn count(server: &Server) -> Json {
    server.sql("SELECT count(*) FROM t").1["rows"][0][0].clone()
}

#[test]
fn every_route_needs_a_token() {
    let folder = Folder::new("token");
    let server = Server::start(&folder.file(), &[]);
    assert_eq!(server.sql("CREATE TABLE t(a INTEGER PRIMARY KEY)").0, 200);
    let prefix = &TOKEN[..TOKEN.len() - 1];
    let longer = format!("{TOKEN}x");
    for (method, path, body) in routes() {
        for token in [None, Some("wrong"), Some(""), Some(prefix), Some(&longer)] {
            let (status, answer) = server.send(method, path, token, &[], &body);
            assert_eq!(status, 401, "{method} {path} {token:?}: {answer}");
            assert_eq!(answer["error"]["code"], "unauthorized");
        }
        for header in [TOKEN.to_owned(), format!("Basic {TOKEN}")] {
            let (status, _) = server.send(method, path, None, &[("Authorization", &header)], &body);
            assert_eq!(status, 401, "{method} {path} {header}");
        }
    }
    assert_eq!(count(&server), 0, "nothing was written");
    let (status, answer) = server.send("GET", "/health", None, &[], "");
    assert_eq!((status, answer), (200, json!({"ok": true})));
}

#[test]
fn the_read_token_only_reads() {
    let folder = Folder::new("read");
    let server = Server::start(&folder.file(), &[]);
    assert_eq!(server.sql("CREATE TABLE t(a INTEGER PRIMARY KEY)").0, 200);
    for (method, path, body) in routes() {
        let (status, answer) = server.send(method, path, Some(READ), &[], &body);
        let expected = match path {
            "/v1/schema" => 200,
            "/nothing" => 404,
            _ if method == "DELETE" => 405,
            _ => 403,
        };
        assert_eq!(status, expected, "{method} {path}: {answer}");
        if status == 403 {
            assert_eq!(answer["error"]["code"], "read_only", "{path}: {answer}");
        }
    }
    for write in [
        "UPDATE t SET a = 2",
        "DELETE FROM t",
        "DROP TABLE t",
        "CREATE TABLE u(a)",
        "  /* a comment */ insert into t values (1)",
        "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
        "BEGIN",
        "COMMIT",
        "PRAGMA user_version = 7",
        "VACUUM",
    ] {
        let body = json!({"query": write}).to_string();
        let (status, answer) = server.send("POST", "/v1/sql", Some(READ), &[], &body);
        assert!(status == 403 || status == 400, "{write}: {status} {answer}");
    }
    assert_eq!(count(&server), 0, "nothing was written");
    for (path, body) in [
        ("/v1/sql", json!({"query": "SELECT a FROM t"})),
        ("/v1/cypher", json!({"query": "MATCH (n:t) RETURN n.a"})),
        (
            "/v1/cypher",
            json!({"query": "CALL apoc.meta.data() YIELD label RETURN label"}),
        ),
        ("/v1/batch", json!({"statements": [{"sql": "SELECT 1"}]})),
    ] {
        let (status, answer) = server.send("POST", path, Some(READ), &[], &body.to_string());
        assert_eq!(status, 200, "{path}: {answer}");
    }
}

/// The full token does not reach other files of the machine, nor the settings of the engine.
#[test]
fn no_token_reaches_another_file_or_a_setting() {
    let folder = Folder::new("restricted");
    let server = Server::start(&folder.file(), &[]);
    let other = folder.file().with_file_name("other.db");
    for sql in [
        format!("ATTACH '{}' AS other", other.display()),
        format!("VACUUM INTO '{}'", other.display()),
        "PRAGMA foreign_keys = OFF".into(),
        "PRAGMA journal_mode = DELETE".into(),
        "SELECT load_extension('x')".into(),
        "CREATE TEMP TABLE t(a)".into(),
    ] {
        let (status, answer) = server.sql(&sql);
        assert_eq!(status, 403, "{sql}: {answer}");
        assert_eq!(answer["error"]["code"], "forbidden", "{sql}: {answer}");
    }
    assert!(!other.exists());
    // the code and the advice of the library
    let (status, answer) = server.sql("PRAGMA query_only = ON");
    assert_ne!(status, 200, "{answer}");
    assert!(answer["error"]["fix"].is_string(), "{answer}");
    let (status, answer) = server.sql("SELEC 1");
    assert_eq!((status, &answer["error"]["code"]), (400, &json!("syntax")));
}

#[test]
fn host_and_origin_are_checked() {
    let folder = Folder::new("host");
    let server = Server::start(&folder.file(), &["--allow-host", "memory.internal"]);
    let mut all = routes();
    all.push(("GET", "/health", String::new()));
    for (method, path, body) in &all {
        for headers in [
            [("Host", "evil.example")],
            [("Origin", "http://evil.example")],
            [("Origin", "null")],
        ] {
            let (status, answer) = server.send(method, path, Some(TOKEN), &headers, body);
            assert_eq!(status, 403, "{method} {path} {headers:?}: {answer}");
            assert_eq!(answer["error"]["code"], "forbidden");
        }
    }
    for headers in [
        [("Host", "localhost:9999")],
        [("Host", "[::1]")],
        [("Host", "memory.internal")],
        [("Origin", "http://localhost:3000")],
    ] {
        assert_eq!(
            server.send("GET", "/health", None, &headers, "").0,
            200,
            "{headers:?}"
        );
    }
    // no preflight is answered
    let (status, _) = server.send(
        "OPTIONS",
        "/v1/sql",
        None,
        &[("Origin", "http://localhost")],
        "",
    );
    assert_eq!(status, 401);
}
