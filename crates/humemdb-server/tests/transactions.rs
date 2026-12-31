//! Interactive snapshots through the HTTP gate, with a second caller writing between reads.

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
    assert_eq!(server.post(BEGIN, &json!({"read_only": false})).0, 403);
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
