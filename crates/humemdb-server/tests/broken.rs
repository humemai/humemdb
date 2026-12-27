//! Broken and random requests on every route: the server answers or closes, never fails inside, tells
//! no token and no folder, and a request with the read token never writes. Then slow clients, a request
//! that is too large, and a full line of writes, beside which the others still get their answers.
//!
//! The requests come from a fixed start number. `HUMEMDB_BROKEN_ROUNDS` runs more of them, and
//! `HUMEMDB_BROKEN_SEED` other ones; a failure prints the request.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::time::Duration;

use common::{Folder, READ, Server, TOKEN, try_send};
use serde_json::{Value as Json, json};

/// Splitmix64: small, and the same everywhere.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }

    fn one<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len())]
    }
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().expect(name))
}

/// A good request of each route.
fn good(address: &str, token: &str) -> Vec<Vec<u8>> {
    let mcp = |method: &str, params: Json| json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let posts = [
        (
            "/v1/sql",
            json!({"query": "SELECT a, b FROM t WHERE a > ?", "params": [1]}),
        ),
        ("/v1/sql", json!({"query": "INSERT INTO t(b) VALUES ('x')"})),
        (
            "/v1/cypher",
            json!({"query": "MATCH (n:t) WHERE n.a = $a RETURN n", "params": {"a": 1}}),
        ),
        (
            "/v1/batch",
            json!({"statements": [
                {"sql": "INSERT INTO t(b) VALUES (?) RETURNING a", "params": ["y"]},
                {"cypher": "MATCH (n:t) WHERE n.a = $a RETURN n.b", "params": {"a": {"$step": 0, "column": "a"}}},
            ]}),
        ),
        (
            "/mcp",
            mcp(
                "tools/call",
                json!({"name": "write", "arguments": {"sql": "DELETE FROM t WHERE a = 1"}}),
            ),
        ),
        (
            "/mcp",
            mcp(
                "tools/call",
                json!({"name": "read", "arguments": {"cypher": "MATCH (n:t) RETURN n"}}),
            ),
        ),
        ("/mcp", mcp("tools/list", json!({}))),
    ];
    let head = |line: &str| {
        format!(
            "{line} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n"
        )
    };
    let mut all: Vec<Vec<u8>> = posts
        .iter()
        .map(|(path, body)| {
            let body = body.to_string();
            format!(
                "{}Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",
                head(&format!("POST {path}")),
                body.len()
            )
            .into_bytes()
        })
        .collect();
    all.push(format!("{}\r\n", head("GET /v1/schema")).into_bytes());
    all.push(format!("{}\r\n", head("GET /health")).into_bytes());
    all
}

/// One to four changes to the bytes of a request.
fn broken(r: &mut Random, mut b: Vec<u8>) -> Vec<u8> {
    const PIECES: [&[u8]; 22] = [
        b"\0",
        b"\xff\xfe",
        b"\r\n",
        b"\r\n\r\n",
        b"\"",
        b"{",
        b"[[[[[[[[",
        b"]",
        b"\\u0000",
        b"\\ud800",
        b"-1",
        b"99999999999999999999",
        b"1e999",
        b"null",
        b"Content-Length: 5\r\n",
        b"Transfer-Encoding: chunked\r\n",
        b"Expect: 100-continue\r\n",
        b"Host: localhost\r\n",
        b"Upgrade: h2c\r\n",
        b"%00%2e%2e/",
        b"$step",
        b"; DROP TABLE t; --",
    ];
    for _ in 0..=r.below(4) {
        let at = r.below(b.len());
        let to = (at + 1 + r.below(24)).min(b.len());
        match r.below(7) {
            0 => b.truncate(at),
            1 => drop(b.drain(at.min(to)..to)),
            2 => {
                let again = b[at.min(to)..to].to_vec();
                b.splice(at..at, again);
            }
            3 => {
                if let Some(x) = b.get_mut(at) {
                    *x = r.next() as u8;
                }
            }
            4 => {
                if let Some(x) = b.get_mut(at) {
                    *x ^= 1 << r.below(8);
                }
            }
            _ => {
                let piece = *r.one(&PIECES);
                b.splice(at..at, piece.iter().copied());
            }
        }
    }
    b
}

/// Any JSON, more often of the names and the forms that the routes read.
fn any_json(r: &mut Random, deep: usize) -> Json {
    const NAMES: [&str; 16] = [
        "query",
        "params",
        "statements",
        "sql",
        "cypher",
        "read",
        "timeout_s",
        "max_rows",
        "max_bytes",
        "$step",
        "$date",
        "$datetime",
        "$blob",
        "$vector",
        "a",
        "",
    ];
    match r.below(if deep == 0 { 7 } else { 10 }) {
        0 => Json::Null,
        1 => (r.below(2) == 0).into(),
        2 => (r.next() as i64).into(),
        3 => json!(f64::from_bits(r.next())),
        4 => (r.below(5) as i64 - 1).into(),
        5 => (*r.one(&NAMES)).into(),
        6 => {
            let language = *r.one(&["sql", "cypher"]);
            statement(r, language).into()
        }
        7 => (0..r.below(4)).map(|_| any_json(r, deep - 1)).collect(),
        _ => Json::Object(
            (0..r.below(4))
                .map(|_| ((*r.one(&NAMES)).to_owned(), any_json(r, deep - 1)))
                .collect(),
        ),
    }
}

/// A statement that runs or is refused for what it does, or words of SQL and Cypher in any order.
fn statement(r: &mut Random, language: &str) -> String {
    const SQL: [&str; 16] = [
        "SELECT * FROM t",
        "SELECT ?, a FROM t WHERE a > 1",
        "SELECT b, count(*) FROM t GROUP BY b",
        "INSERT INTO t(b) VALUES (1)",
        "INSERT INTO t(b) VALUES (?) RETURNING a, b",
        "UPDATE t SET b = ? WHERE a = 2 RETURNING *",
        "DELETE FROM t WHERE a > 100",
        "PRAGMA user_version = 3",
        "ATTACH 'other.db' AS o",
        "VACUUM INTO 'other.db'",
        "SELECT * FROM missing",
        "CREATE TRIGGER g AFTER INSERT ON t BEGIN DELETE FROM t WHERE a = 5; END",
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT count(*) FROM c",
        "SELECT zeroblob(20000000)",
        "SELECT a FROM t; DELETE FROM t",
        "EXPLAIN QUERY PLAN DELETE FROM t",
    ];
    const CYPHER: [&str; 8] = [
        "MATCH (n:t) RETURN n",
        "MATCH (n:t) WHERE n.a = $a RETURN n.b",
        "RETURN $a AS x",
        "UNWIND [1, 2] AS x RETURN x, $a",
        "MATCH (n:t) SET n.b = $a RETURN n",
        "CREATE (n:t {b: 'c'}) RETURN n",
        "MATCH (n:t) WHERE n.a > 100 DELETE n",
        "MATCH (n:missing) RETURN n",
    ];
    const WORDS: [&str; 40] = [
        "SELECT", "FROM", "t", "WHERE", "a", "b", "=", "1", "'x'", "(", ")", "INSERT", "INTO",
        "VALUES", "DELETE", "MATCH", "(n:t)", "RETURN", "n", "n.a", "$a", "?", ",", "*", "-[:r]->",
        "WITH", "AS", "UNION", "NOT", "NULL", "CREATE", "SET", "MERGE", "UNWIND", "[1, 2]", "x",
        ";", "--", "/*", "'",
    ];
    if r.below(3) > 0 {
        let whole = if language == "sql" { &SQL[..] } else { &CYPHER };
        return (*r.one(whole)).into();
    }
    (0..1 + r.below(12))
        .map(|_| *r.one(&WORDS))
        .collect::<Vec<_>>()
        .join(" ")
}

/// A body of the right form around random values.
fn body(r: &mut Random, path: &str) -> Json {
    // mostly what the statement takes, so that it runs
    let ask = |r: &mut Random, language: &str, name: &str| {
        let text = statement(r, language);
        let right = match language {
            "sql" => text.matches('?').map(|_| any_json(r, 1)).collect(),
            _ => json!({"a": any_json(r, 1)}),
        };
        let params = if r.below(5) == 0 {
            any_json(r, 3)
        } else {
            right
        };
        json!({name: text, "params": params, "timeout_s": 0.1})
    };
    match (r.below(5), path) {
        (0, _) => any_json(r, 4),
        (_, "/v1/batch") => {
            let steps: Vec<Json> = (0..r.below(4))
                .map(|_| {
                    let language = *r.one(&["sql", "cypher"]);
                    let mut step = ask(r, language, language);
                    // the time is the whole batch's
                    step.as_object_mut().unwrap().remove("timeout_s");
                    step
                })
                .collect();
            json!({"statements": steps, "timeout_s": 0.1})
        }
        (_, "/mcp") => {
            let tool = *r.one(&["read", "write", "schema", "x"]);
            let language = *r.one(&["sql", "cypher", "x"]);
            let method = *r.one(&["tools/call", "tools/call", "tools/call", "tools/list", "x"]);
            let mut arguments = ask(r, language, language);
            arguments.as_object_mut().unwrap().remove("timeout_s");
            json!({"jsonrpc": "2.0", "id": any_json(r, 1), "method": method, "params":
                {"name": tool, "arguments": arguments}})
        }
        _ => ask(r, path.trim_start_matches("/v1/"), "query"),
    }
}

#[test]
fn an_import_with_bad_options_is_read_before_the_refusal() {
    let folder = Folder::new("bad-options");
    let server = Server::start(&folder.file(), &[]);
    let mut stream = TcpStream::connect(&server.address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    write!(
        stream,
        "POST /v1/import?format=csv&table=t&node=n HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {TOKEN}\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
        server.address,
    )
    .unwrap();
    // The server only sends Continue once it starts reading the body.
    let mut reply = BufReader::new(stream);
    let mut line = String::new();
    reply.read_line(&mut line).unwrap();
    assert_eq!(line, "HTTP/1.1 100 Continue\r\n");
    reply
        .get_mut()
        .write_all(b"5\r\nid\n1\n\r\n0\r\n\r\n")
        .unwrap();
    let mut answer = String::new();
    reply.read_to_string(&mut answer).unwrap();
    assert!(
        answer.contains("HTTP/1.1 400") && answer.contains("exactly one"),
        "{answer}"
    );
    assert_eq!(
        server
            .sql("SELECT name FROM sqlite_schema WHERE name='t'")
            .1["rows"],
        json!([])
    );
}

#[test]
fn an_incomplete_or_oversized_chunked_import_keeps_nothing() {
    let folder = Folder::new("chunked-upload");
    let server = Server::start(&folder.file(), &["--request-limit", "128"]);
    let header = format!(
        "POST /v1/import?format=csv&table=t HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
        server.address,
        common::TOKEN
    );
    // A valid CSV prefix does not make the upload complete.
    let partial = format!("{header}5\r\nid\n1\n\r\n");
    raw(&server.address, partial.as_bytes(), false);
    let large = format!("{partial}80\r\n{}\r\n0\r\n\r\n", "2\n".repeat(64));
    let answer = raw(&server.address, large.as_bytes(), true);
    assert!(answer.starts_with(b"HTTP/1.1 413"));
    assert_eq!(
        server
            .sql("SELECT name FROM sqlite_schema WHERE name='t'")
            .1["rows"],
        json!([])
    );
    let complete = format!("{partial}2\r\n2\n\r\n0\r\n\r\n");
    let answer = raw(&server.address, complete.as_bytes(), true);
    assert!(answer.starts_with(b"HTTP/1.1 200"));
    assert_eq!(server.sql("SELECT * FROM t").1["rows"], json!([[1], [2]]));
}

/// Send the bytes and read what the server says until it closes. Where they may be too few, say that no more
/// come: the server then closes, also without an answer.
fn raw(address: &str, request: &[u8], whole: bool) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).unwrap();
    let long = Some(Duration::from_secs(30));
    stream.set_read_timeout(long).unwrap();
    // a request that is refused early may not be read to its end
    let _ = stream.write_all(request);
    let mut answer = Vec::new();
    if !whole {
        // most have their answer by then
        let short = Some(Duration::from_millis(10));
        stream.set_read_timeout(short).unwrap();
        let mut first = [0; 4096];
        if let Ok(n) = stream.read(&mut first) {
            answer.extend_from_slice(&first[..n]);
        }
        let _ = stream.shutdown(Shutdown::Write);
        stream.set_read_timeout(long).unwrap();
    }
    if let Err(e) = stream.read_to_end(&mut answer) {
        assert!(
            !matches!(
                e.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ),
            "no answer and no close in 30 seconds"
        );
    }
    answer
}

/// What no answer and no line of the log may hold.
fn tells_nothing(folder: &Folder, text: &str) -> Result<(), &'static str> {
    if text.contains(TOKEN) || text.contains(READ) {
        return Err("a token");
    }
    // the last part, which JSON writes as it is on every system
    if text.contains(folder.0.file_name().unwrap().to_str().unwrap()) {
        return Err("the folder of the file");
    }
    Ok(())
}

/// The answer, when nothing is wrong with it.
fn check(folder: &Folder, server: &Server, request: &[u8], whole: bool) -> String {
    let answer = raw(&server.address, request, whole);
    let text = String::from_utf8_lossy(&answer);
    let wrong = tells_nothing(folder, &text).err().or_else(|| {
        let last = text.trim_start_matches("HTTP/1.1 100 Continue\r\n\r\n");
        // "HTTP/1.1 200 OK", or 1.0 to a request that says so
        let status = last.strip_prefix("HTTP/1.").and_then(|t| t.get(2..5));
        // MCP answers 200, with the error as JSON inside JSON
        let inside = ["internal", "corrupt", "io", "open"]
            .iter()
            .any(|code| text.contains(&format!("\\\"code\\\":\\\"{code}\\\"")));
        match status {
            None if last.is_empty() && !whole => None,
            None => Some("an answer that is not HTTP"),
            Some("500") => Some("a failure inside"),
            Some(_) if inside => Some("a failure inside, over MCP"),
            Some(_) => None,
        }
    });
    if let Some(wrong) = wrong {
        panic!(
            "{wrong}\n--- {}\n--- {text}",
            String::from_utf8_lossy(request)
        );
    }
    text.into_owned()
}

/// Whether a statement ran and gave its rows; in an answer of MCP the JSON is text inside JSON.
fn ran(answer: &str) -> bool {
    answer.get(9..12) == Some("200")
        && (answer.contains("\"rows\":[") || answer.contains("\\\"rows\\\":["))
}

fn state(server: &Server) -> Json {
    let tables = "SELECT group_concat(name) FROM sqlite_schema";
    json!([
        server
            .sql("SELECT count(*), sum(a), group_concat(b) FROM t")
            .1["rows"],
        server.sql(tables).1["rows"],
        server.sql("PRAGMA user_version").1["rows"],
    ])
}

#[test]
fn a_broken_request_breaks_nothing() {
    let rounds = number("HUMEMDB_BROKEN_ROUNDS", 1_000);
    let mut r = Random(number("HUMEMDB_BROKEN_SEED", 1));
    let folder = Folder::new("broken");
    let mut server = Server::start(
        &folder.file(),
        &["--time-limit", "2", "--answer-limit", "1000000"],
    );
    assert_eq!(
        server.sql("CREATE TABLE t(a INTEGER PRIMARY KEY, b)").0,
        200
    );
    assert_eq!(server.sql("INSERT INTO t(b) VALUES ('p'), ('q')").0, 200);
    let before = state(&server);
    // the read token first: whatever it sends, the data stays as it was
    for token in [READ, TOKEN] {
        let good = good(&server.address, token);
        for request in &good {
            let answer = check(&folder, &server, request, true);
            let good = answer.get(9..12) == Some("200") && !answer.contains("\"isError\":true");
            assert!(good || token == READ, "{answer}");
        }
        for _ in 0..rounds {
            let request = r.one(&good).clone();
            let request = broken(&mut r, request);
            check(&folder, &server, &request, false);
        }
        let mut done = 0;
        for _ in 0..rounds {
            let path = *r.one(&["/v1/sql", "/v1/cypher", "/v1/batch", "/mcp"]);
            let body = body(&mut r, path).to_string();
            let request = format!(
                "POST {path} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\
                 Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n\
                 Content-Length: {}\r\n\r\n{body}",
                server.address,
                body.len()
            );
            done += u64::from(ran(&check(&folder, &server, request.as_bytes(), true)));
        }
        // else the statements would not reach the engine
        assert!(done > rounds / 20, "{done} of {rounds} were done");
        if token == READ {
            assert_eq!(state(&server), before, "the read token wrote");
        }
    }
    assert_eq!(
        server.sql("PRAGMA integrity_check").1["rows"],
        json!([["ok"]])
    );
    assert!(!folder.file().with_file_name("other.db").exists());
    assert!(server.child.try_wait().unwrap().is_none(), "it still runs");
    let log = server.end();
    assert_eq!(tells_nothing(&folder, &log), Ok(()), "{log}");
    assert!(!log.contains("panicked"), "{log}");
}

/// A hundred clients that send half a request and wait, one that sends too much, and more writers than the line
/// holds: reads, `/health`, and the writes that have a place still get their answers.
#[test]
fn slow_and_greedy_clients_do_not_hold_the_others() {
    let folder = Folder::new("greedy");
    let server = Server::start(
        &folder.file(),
        &["--request-limit", "100000", "--write-wait", "60"],
    );
    assert_eq!(server.sql("CREATE TABLE t(a INTEGER PRIMARY KEY)").0, 200);
    let slow: Vec<TcpStream> = (0..100)
        .map(|i| {
            let mut s = TcpStream::connect(&server.address).unwrap();
            let head = format!(
                "POST /v1/sql HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: 90000\r\n\r\n{{"
            );
            // some stop inside the head, some inside the body
            let end = if i % 2 == 0 { head.len() } else { head.len() / 2 };
            s.write_all(&head.as_bytes()[..end]).unwrap();
            s
        })
        .collect();
    let large = json!({"query": "SELECT 1", "params": ["x".repeat(1_000_000)]});
    let (status, answer) = server.post("/v1/sql", &large);
    assert_eq!(
        (status, &answer["error"]["code"]),
        (413, &json!("too_large"))
    );
    let long = json!({"query":
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20000000) \
         INSERT INTO t SELECT -count(*) FROM c"})
    .to_string();
    let address = &server.address;
    let write = |body: &str| try_send(address, "POST", "/v1/sql", Some(TOKEN), &[], body).unwrap();
    std::thread::scope(|scope| {
        let first = scope.spawn(|| write(&long));
        // until it runs: a write that does not wait says so by its place in the line
        std::thread::sleep(Duration::from_millis(300));
        let write = &write;
        let writers: Vec<_> = (1..=100)
            .map(|key| {
                let body = json!({"query": "INSERT INTO t VALUES (?)", "params": [key]});
                scope.spawn(move || (key, write(&body.to_string())))
            })
            .collect();
        let mut beside = 0;
        while !first.is_finished() {
            assert_eq!(server.sql("SELECT 1").0, 200);
            assert_eq!(server.get("/health").0, 200);
            beside += usize::from(!first.is_finished());
        }
        assert!(beside > 0, "the reads waited for the write");
        assert_eq!(first.join().unwrap().0, 200);
        let answers: Vec<_> = writers.into_iter().map(|w| w.join().unwrap()).collect();
        let (written, refused): (Vec<_>, Vec<_>) = answers.iter().partition(|(_, a)| a.0 == 200);
        for (_, (status, answer)) in &refused {
            assert_eq!(
                (*status, &answer["error"]["code"]),
                (503, &json!("busy")),
                "{answer}"
            );
        }
        assert!(written.len() >= 64, "{} of a line of 64", written.len());
        assert!(!refused.is_empty(), "the line took more than its 64 places");
        // each answered write is there, and no refused one; the long write stored a number below 0
        let keys: Vec<_> = written.iter().map(|(key, _)| json!([key])).collect();
        assert_eq!(
            server.sql("SELECT a FROM t WHERE a > 0 ORDER BY a").1["rows"],
            json!(keys)
        );
        assert_eq!(
            server.sql("SELECT count(*) FROM t WHERE a < 0").1["rows"],
            json!([[1]])
        );
    });
    drop(slow);
}
