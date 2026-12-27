//! A server program on a free port of the local machine, and the little of HTTP that the tests
//! need. Each test stops its own server.

#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};

pub const TOKEN: &str = "write-token";
pub const READ: &str = "read-token";

pub struct Folder(pub PathBuf);

impl Folder {
    pub fn new(name: &str) -> Folder {
        let path =
            Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Folder(path)
    }

    pub fn file(&self) -> PathBuf {
        self.0.join("memory.db")
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn program(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_humemdb"));
    command
        .args(args)
        .env_remove("HUMEMDB_TOKEN")
        .env_remove("HUMEMDB_READ_TOKEN")
        .env_remove("HUMEMDB_ALLOW_HOST")
        .stdin(Stdio::null());
    command
}

pub struct Server {
    pub child: Child,
    pub address: String,
    /// What the server printed after its first line.
    log: Arc<Mutex<String>>,
    reader: Option<std::thread::JoinHandle<()>>,
}

impl Server {
    pub fn start(file: &Path, args: &[&str]) -> Server {
        let mut command = program(&["serve", file.to_str().unwrap(), "--listen", "127.0.0.1:0"]);
        command
            .args(args)
            // a relative path in a statement is one in the folder of the test
            .current_dir(file.parent().unwrap())
            .env("HUMEMDB_TOKEN", TOKEN)
            .env("HUMEMDB_READ_TOKEN", READ)
            .stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let line = lines.next().expect("a first line").unwrap();
        let address = line
            .split_once(" on http://")
            .unwrap_or_else(|| panic!("{line}"))
            .1
            .to_owned();
        // the pipe stays open and empty for the rest of the server's life
        let log = Arc::new(Mutex::new(String::new()));
        let kept = log.clone();
        let reader = std::thread::spawn(move || {
            for line in lines.map_while(Result::ok) {
                let mut kept = kept.lock().unwrap();
                kept.push_str(&line);
                kept.push('\n');
            }
        });
        Server {
            child,
            address,
            log,
            reader: Some(reader),
        }
    }

    pub fn post(&self, path: &str, body: &Json) -> (u16, Json) {
        self.send("POST", path, Some(TOKEN), &[], &body.to_string())
    }

    pub fn get(&self, path: &str) -> (u16, Json) {
        self.send("GET", path, Some(TOKEN), &[], "")
    }

    pub fn sql(&self, query: &str) -> (u16, Json) {
        self.post("/v1/sql", &json!({"query": query}))
    }

    pub fn ok(&self, path: &str, body: Json) -> Json {
        let (status, answer) = self.post(path, &body);
        assert_eq!(status, 200, "{body} -> {answer}");
        answer
    }

    /// `headers` may give `Host`; else it is the address.
    pub fn send(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (u16, Json) {
        try_send(&self.address, method, path, token, headers, body).expect("an answer")
    }

    #[cfg(unix)]
    pub fn signal(&self, name: &str) {
        let done = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(done.success());
    }

    /// End the server at once, and give all that it printed after its first line.
    pub fn end(&mut self) -> String {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.reader.take().unwrap().join().unwrap();
        self.log.lock().unwrap().clone()
    }

    pub fn wait(&mut self) -> ExitStatus {
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "the server did not stop"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn try_send(
    address: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    headers: &[(&str, &str)],
    body: &str,
) -> std::io::Result<(u16, Json)> {
    let mut request = format!("{method} {path} HTTP/1.1\r\nConnection: close\r\n");
    if !headers.iter().any(|h| h.0.eq_ignore_ascii_case("host")) {
        request += &format!("Host: {address}\r\n");
    }
    if let Some(token) = token {
        request += &format!("Authorization: Bearer {token}\r\n");
    }
    for (name, value) in headers {
        request += &format!("{name}: {value}\r\n");
    }
    request += &format!("Content-Length: {}\r\n\r\n", body.len());
    let mut stream = TcpStream::connect(address)?;
    stream.set_read_timeout(Some(Duration::from_secs(120)))?;
    stream.write_all(request.as_bytes())?;
    // a request that is refused early may not be read to its end
    let _ = stream.write_all(body.as_bytes());
    let mut answer = Vec::new();
    let read = stream.read_to_end(&mut answer);
    let text = String::from_utf8_lossy(&answer);
    let Some((head, body)) = text.split_once("\r\n\r\n") else {
        read?;
        return Err(std::io::Error::other("no answer"));
    };
    assert!(
        !head.to_ascii_lowercase().contains("access-control-"),
        "no CORS headers: {head}"
    );
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    Ok((status, serde_json::from_str(body).unwrap_or(Json::Null)))
}
