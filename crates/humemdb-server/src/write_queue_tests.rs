//! Exercise the real HTTP routes beside an uncommitted write. The test owns the
//! transaction so that a fast machine cannot commit it early (#1178, #1188).

#[path = "../tests/common/http.rs"]
mod http;

use std::io::Write;
use std::net::TcpStream;
use std::sync::{Arc, atomic::AtomicBool, mpsc};
use std::time::Duration;

use humemdb::Database;
use serde_json::{Value as Json, json};

use crate::{api, auth, cli, engine};

const TOKEN: &str = "write-token";
const DEADLINE: Duration = Duration::from_secs(30);
const HOLD_LIMIT: Duration = Duration::from_secs(120);

fn post(address: &str, body: Json) -> (u16, Json) {
    http::try_send(
        address,
        "POST",
        "/v1/sql",
        Some(TOKEN),
        &[],
        &body.to_string(),
    )
    .unwrap()
}

fn sql(address: &str, query: &str) -> (u16, Json) {
    post(address, json!({"query": query}))
}

fn check_reads(address: &str) {
    let (status, answer) = sql(address, "SELECT count(*) FROM t");
    assert_eq!((status, &answer["rows"]), (200, &json!([[0]])), "{answer}");
    let health = http::try_send(address, "GET", "/health", None, &[], "").unwrap();
    assert_eq!(health.0, 200, "{health:?}");
}

fn with_writer(wait: Duration, check: impl FnOnce(&str, mpsc::Sender<()>) -> Vec<[i32; 1]>) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("memory.db");
    let config = cli::parse(vec![
        file.display().to_string(),
        "--write-wait".into(),
        wait.as_secs().to_string(),
        // A deliberately held writer must not trip the health probe's stuck-write limit.
        "--time-limit".into(),
        HOLD_LIMIT.as_secs().to_string(),
        "--request-limit".into(),
        "100000".into(),
    ])
    .unwrap()
    .unwrap();
    let token = dir.path().join("token");
    let read = dir.path().join("read");
    std::fs::write(&token, TOKEN).unwrap();
    std::fs::write(&read, "read-token").unwrap();
    let tokens = auth::Tokens::load(Some(&token), Some(&read)).unwrap().0;
    let db = Database::open_with(
        &file,
        engine::options(config.durability, Arc::new(AtomicBool::new(false))),
    )
    .unwrap();
    db.execute("CREATE TABLE t(a INTEGER PRIMARY KEY)", &[])
        .unwrap();
    let server = Arc::new(api::Server::new(db, tokens, &config));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let listener = runtime.block_on(crate::listen("127.0.0.1:0")).unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let router = api::router(server.clone());
    let accept = runtime.spawn(async move { axum::serve(listener, router).await.unwrap() });

    let (started, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let first = runtime.spawn(async move {
        server
            .write(move |s| {
                let tx = s.db.begin().unwrap();
                tx.execute("INSERT INTO t VALUES (-1)", &[]).unwrap();
                started.send(()).unwrap();
                resume.recv_timeout(HOLD_LIMIT).unwrap();
                tx.commit().unwrap();
                Ok(())
            })
            .await
    });
    ready.recv_timeout(DEADLINE).unwrap();
    let mut rows = check(&address, release);
    runtime.block_on(first).unwrap().unwrap();
    // Include the held write and every accepted key, but no refused write.
    rows.insert(0, [-1]);
    let (status, answer) = sql(&address, "SELECT a FROM t ORDER BY a");
    assert_eq!((status, &answer["rows"]), (200, &json!(rows)), "{answer}");
    accept.abort();
}

#[test]
fn writes_wait_in_a_line_and_then_say_busy() {
    with_writer(Duration::from_secs(1), |address, release| {
        let (status, answer) = sql(address, "INSERT INTO t VALUES (2)");
        assert_eq!(
            (status, &answer["error"]["code"]),
            (503, &json!("busy")),
            "{answer}"
        );
        assert!(
            answer["error"]["message"]
                .as_str()
                .unwrap()
                .contains("did not end in time"),
            "{answer}"
        );
        check_reads(address);
        release.send(()).unwrap();
        vec![]
    });
}

#[test]
fn slow_and_greedy_clients_do_not_hold_the_others() {
    // Both socket ends are in this process. Leave room for SQLite and the
    // other tests even with a soft limit of 256 file descriptors.
    const WRITERS: usize = 80;
    const WAITING: usize = 64;
    with_writer(HOLD_LIMIT + DEADLINE, |address, release| {
        let slow: Vec<_> = (0..16).map(|i| {
            let mut s = TcpStream::connect(address).unwrap();
            let head = format!(
                "POST /v1/sql HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: 90000\r\n\r\n{{"
            );
            let end = if i % 2 == 0 { head.len() } else { head.len() / 2 };
            s.write_all(&head.as_bytes()[..end]).unwrap();
            s
        }).collect();
        let (status, answer) = post(
            address,
            json!({"query": "SELECT 1", "params": ["x".repeat(1_000_000)]}),
        );
        assert_eq!(
            (status, &answer["error"]["code"]),
            (413, &json!("too_large"))
        );
        // Drop the release sender before joining blocked clients on a panic.
        let rows = std::thread::scope(move |scope| {
            let (send, results) = mpsc::channel();
            for key in 1..=WRITERS as i32 {
                let send = send.clone();
                scope.spawn(move || {
                    let result = post(
                        address,
                        json!({"query": "INSERT INTO t VALUES (?)", "params": [key]}),
                    );
                    send.send((key, result)).unwrap();
                });
            }
            drop(send);
            // While the writer is held, only the clients beyond the 64 waiting places can finish.
            for _ in WAITING..WRITERS {
                let (_, (status, answer)) = results.recv_timeout(DEADLINE).unwrap();
                assert_eq!(
                    (status, &answer["error"]["code"]),
                    (503, &json!("busy")),
                    "{answer}"
                );
                assert!(
                    answer["error"]["message"]
                        .as_str()
                        .unwrap()
                        .contains("too many writes wait"),
                    "{answer}"
                );
            }
            check_reads(address);
            release.send(()).unwrap();
            let mut keys = Vec::new();
            for (key, (status, answer)) in results {
                assert_eq!(status, 200, "{answer}");
                keys.push(key);
            }
            assert_eq!(keys.len(), WAITING);
            keys.sort_unstable();
            keys.into_iter().map(|k| [k]).collect()
        });
        drop(slow);
        rows
    });
}
