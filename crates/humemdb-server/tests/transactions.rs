//! Transactions that stay open between requests, through the HTTP gate, with a second caller beside them.

mod common;

use common::{Folder, READ, Server, TOKEN};
use serde_json::{Value as Json, json};

const BEGIN: &str = "/v1/transaction/begin";
const SQL: &str = "/v1/transaction/sql";
const COMMIT: &str = "/v1/transaction/commit";
const ROLLBACK: &str = "/v1/transaction/rollback";

fn post(server: &Server, token: &str, path: &str, body: Json) -> (u16, Json) {
    server.send("POST", path, Some(token), &[], &body.to_string())
}

#[test]
fn same_snapshot_across_sql_and_cypher_while_writes_continue() {
    let folder = Folder::new("snapshot");
    let server = Server::start(&folder.file(), &[]);
    assert_eq!(
        server
            .sql("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)")
            .0,
        200
    );
    assert_eq!(
        post(&server, READ, BEGIN, json!({"read_only": false})).0,
        403
    );
    assert_eq!(server.post(BEGIN, &json!({})).0, 400);
    for (token, other, end) in [(READ, TOKEN, COMMIT), (TOKEN, READ, ROLLBACK)] {
        let (status, opened) = post(&server, token, BEGIN, json!({"read_only": true}));
        assert_eq!(status, 200);
        let id = &opened["transaction"];
        assert_eq!(id.as_str().unwrap().len(), 64);
        let statement = |query: &str| json!({"transaction": id, "statement": {"query": query}});
        let count = statement("SELECT count(*) FROM person");
        let before = server.sql("SELECT count(*) FROM person").1["rows"].clone();
        assert_eq!(server.sql("INSERT INTO person(name) VALUES ('Ada')").0, 200);
        assert_eq!(post(&server, other, SQL, count.clone()).0, 404);
        let close = json!({"transaction": id});
        assert_eq!(post(&server, other, end, close.clone()).0, 404);
        let (status, result) = post(&server, token, SQL, count.clone());
        assert_eq!((status, &result["rows"]), (200, &before));
        let (status, result) = post(
            &server,
            token,
            "/v1/transaction/cypher",
            statement("MATCH (p:person) RETURN count(*) AS n"),
        );
        assert_eq!((status, &result["rows"]), (200, &before));
        for write in [
            "DELETE FROM person",
            "INSERT INTO person(name) VALUES ('Bob')",
        ] {
            let (status, error) = post(&server, token, SQL, statement(write));
            assert_eq!(
                (status, &error["error"]["code"]),
                (403, &json!("read_only"))
            );
        }
        let (status, _) = post(
            &server,
            token,
            "/v1/transaction/cypher",
            statement("CREATE (:person {name: 'Bob'})"),
        );
        assert_eq!(status, 403);
        assert_eq!(
            post(
                &server,
                token,
                SQL,
                json!({"statement": {"query": "DELETE FROM person"}})
            )
            .0,
            400
        );
        assert_eq!(
            post(
                &server,
                token,
                SQL,
                json!({"transaction": id, "statement": {"query": "SELECT 1", "max_rows": 0}})
            )
            .1["truncated"],
            true
        );
        assert_eq!(
            post(&server, token, end, close.clone()),
            (200, json!({"ended": true}))
        );
        assert_eq!(post(&server, token, SQL, count).0, 404);
        assert_eq!(post(&server, token, end, close).0, 404);
    }
    assert_eq!(
        server.sql("SELECT name FROM person ORDER BY id").1["rows"],
        json!([["Ada"], ["Ada"]])
    );
}

#[test]
fn readers_are_bounded_and_abandoned_snapshots_are_reclaimed() {
    let folder = Folder::new("abandoned");
    let mut server = Server::start(&folder.file(), &[]);
    let start = json!({"read_only": true});
    let mut ids = Vec::new();
    for _ in 0..8 {
        ids.push(server.ok(BEGIN, start.clone())["transaction"].clone());
    }
    assert_eq!(server.post(BEGIN, &start).0, 503);
    assert_eq!(server.sql("SELECT 1").0, 200);
    std::thread::sleep(std::time::Duration::from_secs(11));
    let fresh = server.ok(BEGIN, start);
    assert!(!ids.contains(&fresh["transaction"]));
    for id in ids {
        assert_eq!(server.post(ROLLBACK, &json!({"transaction": id})).0, 404);
    }
    #[cfg(unix)]
    {
        server.signal("TERM");
        assert!(server.wait().success());
    }
}

const CYPHER: &str = "/v1/transaction/cypher";

fn begin_write(server: &Server) -> String {
    server.ok(BEGIN, json!({"read_only": false}))["transaction"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn run(server: &Server, id: &str, query: &str) -> (u16, Json) {
    server.post(
        SQL,
        &json!({"transaction": id, "statement": {"query": query}}),
    )
}

fn end(server: &Server, path: &str, id: &str) -> (u16, Json) {
    server.post(path, &json!({"transaction": id}))
}

fn code(answer: &(u16, Json)) -> (u16, &str) {
    (
        answer.0,
        answer.1["error"]["code"].as_str().unwrap_or_default(),
    )
}

fn names(server: &Server) -> Json {
    server.sql("SELECT name FROM person ORDER BY id").1["rows"].clone()
}

fn people(name: &str, args: &[&str]) -> (Folder, Server) {
    let folder = Folder::new(name);
    let server = Server::start(&folder.file(), args);
    let made = server.sql("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)");
    assert_eq!(made.0, 200);
    (folder, server)
}

#[test]
fn a_write_sees_itself_and_no_one_else_does_until_it_commits() {
    let (_folder, server) = people("write", &[]);
    let opened = server.ok(BEGIN, json!({"read_only": false}));
    assert_eq!(opened["idle_timeout_s"], 5);
    assert_eq!(opened["timeout_s"], 30);
    let id = opened["transaction"].as_str().unwrap();
    assert_eq!(
        run(&server, id, "INSERT INTO person(name) VALUES ('Ada')").0,
        200
    );
    let n = run(&server, id, "SELECT count(*) FROM person");
    assert_eq!(n.1["rows"], json!([[1]]));
    let cypher = server.post(
        CYPHER,
        &json!({"transaction": id, "statement": {"query": "CREATE (:person {name: 'Bob'})"}}),
    );
    assert_eq!(cypher.0, 200, "{cypher:?}");
    // readers go on beside it
    assert_eq!(names(&server), json!([]));
    assert_eq!(server.get("/v1/schema").0, 200);
    assert_eq!(server.send("GET", "/health", None, &[], "").0, 200);
    // as on a file, `read` is not taken where the transaction can write
    let read = server.post(
        SQL,
        &json!({"transaction": id, "statement": {"query": "SELECT 1", "read": true}}),
    );
    assert_eq!(code(&read), (400, "misuse"));
    // the statements of one executemany: all, or none, and the earlier writes stay
    let batch = |names: [Json; 2]| {
        let statements = names.map(
            |n| json!({"sql": "INSERT INTO person(id, name) VALUES (?, ?)", "params": [n, "x"]}),
        );
        server.post(
            "/v1/transaction/batch",
            &json!({"transaction": id, "batch": {"statements": statements}}),
        )
    };
    assert_eq!(code(&batch([json!(10), json!(10)])), (400, "constraint"));
    assert_eq!(batch([json!(10), json!(11)]).1["results"][1]["changes"], 1);
    assert_eq!(end(&server, COMMIT, id), (200, json!({"ended": true})));
    assert_eq!(names(&server), json!([["Ada"], ["Bob"], ["x"], ["x"]]));
    // a lost reply: asked again it answers the same, and writes nothing twice
    assert_eq!(end(&server, COMMIT, id), (200, json!({"ended": true})));
    assert_eq!(names(&server).as_array().unwrap().len(), 4);
    assert_eq!(code(&end(&server, ROLLBACK, id)), (400, "misuse"));
    assert_eq!(code(&run(&server, id, "SELECT 1")), (400, "misuse"));
}

#[test]
fn a_write_belongs_to_the_token_that_began_it() {
    let (_folder, server) = people("owner", &[]);
    let refused = post(&server, READ, BEGIN, json!({"read_only": false}));
    assert_eq!(code(&refused), (403, "read_only"));
    let id = begin_write(&server);
    let close = json!({"transaction": id});
    let statement = json!({"transaction": id, "statement": {"query": "SELECT 1"}});
    assert_eq!(post(&server, READ, SQL, statement).0, 404);
    assert_eq!(post(&server, READ, COMMIT, close.clone()).0, 404);
    assert_eq!(post(&server, READ, ROLLBACK, close.clone()).0, 404);
    assert_eq!(
        run(&server, &id, "INSERT INTO person(name) VALUES ('Ada')").0,
        200
    );
    assert_eq!(end(&server, ROLLBACK, &id).0, 200);
    assert_eq!(end(&server, ROLLBACK, &id).0, 200);
    assert_eq!(code(&end(&server, COMMIT, &id)), (400, "rolled_back"));
    assert_eq!(post(&server, READ, COMMIT, close).0, 404);
    let unknown = end(&server, COMMIT, "0000");
    assert_eq!(code(&unknown), (404, "not_found"));
    assert_eq!(names(&server), json!([]));
}

#[test]
fn another_writer_waits_and_gets_busy() {
    let (_folder, server) = people("contend", &["--write-wait", "1"]);
    let id = begin_write(&server);
    assert_eq!(
        run(&server, &id, "INSERT INTO person(name) VALUES ('Ada')").0,
        200
    );
    let insert = "INSERT INTO person(name) VALUES ('Bob')";
    assert_eq!(code(&server.sql(insert)), (503, "busy"));
    let second = server.post(BEGIN, &json!({"read_only": false}));
    assert_eq!(code(&second), (503, "busy"));
    let cypher = server.post(
        "/v1/cypher",
        &json!({"query": "CREATE (:person {name: 'Bob'})"}),
    );
    assert_eq!(code(&cypher), (503, "busy"));
    assert_eq!(names(&server), json!([]));
    assert_eq!(end(&server, COMMIT, &id).0, 200);
    assert_eq!(server.sql(insert).0, 200);
    assert_eq!(names(&server), json!([["Ada"], ["Bob"]]));
}

#[test]
fn an_abandoned_write_is_rolled_back_and_lets_a_waiting_writer_in() {
    let (_folder, server) = people(
        "expiry",
        &["--write-wait", "20", "--transaction-idle-limit", "1"],
    );
    let id = begin_write(&server);
    assert_eq!(
        run(&server, &id, "INSERT INTO person(name) VALUES ('Ada')").0,
        200
    );
    // it waits in the line until the server ends the abandoned one
    assert_eq!(server.sql("INSERT INTO person(name) VALUES ('Bob')").0, 200);
    assert_eq!(names(&server), json!([["Bob"]]));
    let next = run(&server, &id, "INSERT INTO person(name) VALUES ('Cy')");
    assert_eq!(code(&next), (400, "rolled_back"));
    assert_eq!(code(&end(&server, COMMIT, &id)), (400, "rolled_back"));
    assert_eq!(names(&server), json!([["Bob"]]));
}

#[test]
fn activity_cannot_keep_a_write_past_its_total_time() {
    let (_folder, server) = people("lifetime", &["--transaction-time-limit", "1"]);
    let opened = server.ok(BEGIN, json!({"read_only": false}));
    assert_eq!(opened["timeout_s"], 1);
    let id = opened["transaction"].as_str().unwrap();
    assert_eq!(
        run(&server, id, "INSERT INTO person(name) VALUES ('Ada')").0,
        200
    );
    let began = std::time::Instant::now();
    let over = loop {
        let answer = run(&server, id, "SELECT 1");
        if answer.0 != 200 {
            break answer;
        }
        assert!(began.elapsed().as_secs() < 30, "it did not end");
        std::thread::sleep(std::time::Duration::from_millis(100));
    };
    assert_eq!(code(&over), (400, "rolled_back"));
    assert_eq!(names(&server), json!([]));
}

#[test]
fn a_client_that_goes_away_in_the_middle_of_a_statement_is_rolled_back() {
    let (_folder, server) = people(
        "disconnect",
        &["--write-wait", "20", "--transaction-idle-limit", "1"],
    );
    let id = begin_write(&server);
    let body = json!({"transaction": id, "statement": {"query": "INSERT INTO person(name) VALUES ('Ada')"}})
        .to_string();
    let request = format!(
        "POST {SQL} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: {}\r\n\r\n{body}",
        server.address,
        body.len()
    );
    let mut stream = std::net::TcpStream::connect(&server.address).unwrap();
    std::io::Write::write_all(&mut stream, request.as_bytes()).unwrap();
    drop(stream);
    assert_eq!(server.sql("INSERT INTO person(name) VALUES ('Bob')").0, 200);
    assert_eq!(names(&server), json!([["Bob"]]));
    assert_eq!(code(&end(&server, COMMIT, &id)), (400, "rolled_back"));
}

#[cfg(unix)]
#[test]
fn a_stop_rolls_an_open_write_back() {
    let (folder, mut server) = people("stop", &["--transaction-idle-limit", "60"]);
    let id = begin_write(&server);
    assert_eq!(
        run(&server, &id, "INSERT INTO person(name) VALUES ('Ada')").0,
        200
    );
    server.signal("TERM");
    assert!(server.wait().success());
    let again = Server::start(&folder.file(), &[]);
    assert_eq!(names(&again), json!([]));
    assert_eq!(again.sql("INSERT INTO person(name) VALUES ('Bob')").0, 200);
    assert_eq!(code(&end(&again, COMMIT, &id)), (404, "not_found"));
}
