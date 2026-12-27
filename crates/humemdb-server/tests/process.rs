//! Start and stop, the line of writes, the second server, the command line, and a kill.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use common::{Folder, Server, TOKEN, program, try_send};
use humemdb::{Database, Value};
use serde_json::json;

/// A write that runs for as long as it takes SQLite to count to `n`.
fn slow(n: u64) -> serde_json::Value {
    json!({"query": format!(
        "INSERT INTO t WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {n}) \
         SELECT count(*) FROM c"
    )})
}

fn stored(folder: &Folder) -> usize {
    let db = Database::open(folder.file()).unwrap();
    db.query("SELECT a FROM t", &[]).unwrap().len()
}

fn with_table(folder: &Folder, args: &[&str]) -> Server {
    let server = Server::start(&folder.file(), args);
    server.ok("/v1/sql", json!({"query": "CREATE TABLE t(a)"}));
    server
}

#[cfg(unix)]
#[test]
fn a_signal_finishes_the_running_write_and_closes_the_file() {
    for signal in ["INT", "TERM"] {
        let folder = Folder::new(&format!("stop-{signal}"));
        let mut server = with_table(&folder, &[]);
        std::thread::scope(|scope| {
            let write = scope.spawn(|| server.post("/v1/sql", &slow(5_000_000)));
            std::thread::sleep(Duration::from_millis(300));
            server.signal(signal);
            let (status, answer) = write.join().unwrap();
            assert_eq!(status, 200, "{answer}");
        });
        assert!(server.wait().success());
        assert!(
            !folder.0.join("memory.db-wal").exists(),
            "the file was closed"
        );
        assert!(!folder.0.join("memory.db-server-lock-owner").exists());
        assert_eq!(stored(&folder), 1);
    }
}

#[cfg(unix)]
#[test]
fn a_second_signal_rolls_the_running_write_back() {
    let folder = Folder::new("stop-twice");
    let mut server = with_table(&folder, &[]);
    std::thread::scope(|scope| {
        let address = server.address.clone();
        let write = scope.spawn(move || {
            try_send(
                &address,
                "POST",
                "/v1/sql",
                Some(TOKEN),
                &[],
                &slow(2_000_000_000).to_string(),
            )
        });
        std::thread::sleep(Duration::from_millis(300));
        server.signal("TERM");
        std::thread::sleep(Duration::from_millis(300));
        server.signal("TERM");
        // the answer may or may not leave before the process ends
        if let Ok((status, answer)) = write.join().unwrap() {
            assert_ne!(status, 200, "{answer}");
        }
    });
    assert_eq!(server.wait().code(), Some(1));
    assert_eq!(stored(&folder), 0);
}

#[cfg(unix)]
#[test]
fn a_half_sent_request_does_not_hold_the_stop() {
    use std::io::Write;
    let folder = Folder::new("half");
    let mut server = with_table(&folder, &[]);
    let mut half = std::net::TcpStream::connect(&server.address).unwrap();
    write!(
        half,
        "POST /v1/sql HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: 100\r\n\r\n{{"
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(100));
    server.signal("TERM");
    assert!(server.wait().success());
}

#[test]
fn writes_wait_in_a_line_and_then_say_busy() {
    let folder = Folder::new("busy");
    // a slow machine needs more than the 30 seconds of the default limit for the first write
    let server = with_table(&folder, &["--write-wait", "1", "--time-limit", "600"]);
    std::thread::scope(|scope| {
        let first = scope.spawn(|| server.post("/v1/sql", &slow(10_000_000)));
        std::thread::sleep(Duration::from_millis(300));
        let (status, answer) = server.sql("INSERT INTO t VALUES (2)");
        assert_eq!(
            (status, &answer["error"]["code"]),
            (503, &json!("busy")),
            "{answer}"
        );
        // reads and /health go on beside the write
        assert_eq!(server.sql("SELECT 1").0, 200);
        assert_eq!(server.get("/health").0, 200);
        let (status, answer) = first.join().unwrap();
        assert_eq!(status, 200, "{answer}");
    });
    assert_eq!(server.sql("SELECT count(*) FROM t").1["rows"], json!([[1]]));
}

/// Long reads of some callers leave a connection for the short read of another, also on a machine with few cores.
#[test]
fn a_short_read_does_not_wait_for_long_ones() {
    let folder = Folder::new("long-reads");
    let server = with_table(&folder, &["--time-limit", "600"]);
    let ended = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let (status, answer) = server.sql(
                    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5000000) SELECT count(*) FROM n",
                );
                ended.fetch_add(1, Ordering::SeqCst);
                assert_eq!(status, 200, "{answer}");
            });
        }
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(server.sql("SELECT 1").0, 200);
        assert_eq!(ended.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn a_second_server_on_the_file_names_the_first() {
    let folder = Folder::new("second");
    let server = with_table(&folder, &[]);
    let mut files = vec![folder.file()];
    #[cfg(unix)]
    {
        let link = folder.0.join("link.db");
        std::os::unix::fs::symlink(folder.file(), &link).unwrap();
        files.push(link);
    }
    for file in files {
        let second = program(&["serve", file.to_str().unwrap(), "--listen", "127.0.0.1:0"])
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&second.stderr);
        assert_eq!(second.status.code(), Some(1), "{said}");
        assert!(said.contains(&server.address), "{said}");
        assert!(!said.contains("new token"), "{said}");
    }
    #[cfg(unix)]
    {
        let link = folder.0.join("hard.db");
        std::fs::hard_link(folder.file(), &link).unwrap();
        let second = program(&["serve", link.to_str().unwrap(), "--listen", "127.0.0.1:0"])
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&second.stderr);
        assert_eq!(second.status.code(), Some(1), "{said}");
        assert!(said.contains("hard link"), "{said}");
    }
}

#[cfg(unix)]
#[test]
fn a_link_to_a_file_that_is_not_there_yet_is_that_file() {
    let folder = Folder::new("dangling");
    let link = folder.0.join("link.db");
    std::os::unix::fs::symlink(folder.file(), &link).unwrap();
    let serve = |file: &std::path::Path| {
        let mut p = program(&["serve", file.to_str().unwrap(), "--listen", "127.0.0.1:0"]);
        p.stderr(std::process::Stdio::piped());
        p
    };
    let mut first = serve(&link).spawn().unwrap();
    let owner = folder.0.join(format!(
        "{}-server-lock-owner",
        folder.file().file_name().unwrap().to_str().unwrap()
    ));
    let start = std::time::Instant::now();
    while !owner.exists() && start.elapsed().as_secs() < 30 {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let second = serve(&folder.file()).output().unwrap();
    first.kill().unwrap();
    first.wait().unwrap();
    let said = String::from_utf8_lossy(&second.stderr);
    assert_eq!(second.status.code(), Some(1), "{said}");
    assert!(said.contains("has a server already"), "{said}");
}

#[test]
fn a_statement_on_a_file_named_serve_starts_no_server() {
    let folder = Folder::new("named");
    let refused = |args: &[&str]| {
        let out = program(args).current_dir(&folder.0).output().unwrap();
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert_eq!(out.status.code(), Some(2), "{args:?}: {said}");
        assert!(said.contains("./serve"), "{args:?}: {said}");
    };
    // no file named serve yet: the command would have made it
    refused(&["serve", "SELECT 1"]);
    refused(&["serve", "VACUUM"]);
    refused(&["serve", "  select * from t"]);
    refused(&["serve"]);
    refused(&["serve", "-"]);
    refused(&["serve", "--cypher", "RETURN 1"]);
    refused(&["serve", "memory.db", "SELECT 1"]);
    assert_eq!(
        std::fs::read_dir(&folder.0).unwrap().count(),
        0,
        "nothing was made"
    );
    std::fs::write(folder.0.join("serve"), b"").unwrap();
    refused(&["serve", "memory.db"]);
    refused(&["serve", "users"]);
    assert_eq!(
        std::fs::read_dir(&folder.0).unwrap().count(),
        1,
        "nothing was made"
    );
}

#[test]
fn a_new_token_is_printed_when_none_is_given() {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;
    let folder = Folder::new("new-token");
    let mut child = program(&[
        "serve",
        folder.file().to_str().unwrap(),
        "--listen",
        "127.0.0.1:0",
    ])
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let first = lines.next().unwrap().unwrap();
    let second = lines.next().unwrap().unwrap();
    let token = first.rsplit(' ').next().unwrap();
    let address = second.split_once(" on http://").unwrap().1;
    let answer = try_send(address, "GET", "/v1/schema", Some(token), &[], "");
    child.kill().unwrap();
    child.wait().unwrap();
    assert_eq!(token.len(), 64, "{first}");
    assert_eq!(answer.unwrap().0, 200);
}

#[test]
fn a_kill_in_the_middle_of_writes_loses_no_answered_write() {
    let folder = Folder::new("kill");
    let mut server = with_table(&folder, &[]);
    let address = server.address.clone();
    let stop = AtomicBool::new(false);
    let answered: Vec<i64> = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..4)
            .map(|writer| {
                let (address, stop) = (&address, &stop);
                scope.spawn(move || {
                    let mut answered = Vec::new();
                    for i in 0.. {
                        let id = writer * 1_000_000 + i;
                        let body = json!({"query": "INSERT INTO t VALUES (?)", "params": [id]});
                        match try_send(
                            address,
                            "POST",
                            "/v1/sql",
                            Some(TOKEN),
                            &[],
                            &body.to_string(),
                        ) {
                            Ok((200, _)) => answered.push(id),
                            _ => break,
                        }
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                    }
                    answered
                })
            })
            .collect();
        std::thread::sleep(Duration::from_secs(1));
        server.child.kill().unwrap();
        stop.store(true, Ordering::Relaxed);
        writers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    });
    server.wait();
    assert!(!answered.is_empty());
    let db = Database::open(folder.file()).unwrap();
    for id in &answered {
        let found = db
            .query("SELECT 1 FROM t WHERE a = ?", &[Value::Integer(*id)])
            .unwrap();
        assert_eq!(found.len(), 1, "{id} was answered and is gone");
    }
    drop(db);
    // and the next server starts on the file
    Server::start(&folder.file(), &[]);
}
