//! The cost of the network layer (#1004): the same statements sent to `humemdb serve` and run on the
//! embedded library, with 1 to 64 callers at once, and what the others see while callers misbehave.
//!
//! ```text
//! cargo run --release -p humemdb-server --example load -- SERVER_PROGRAM FOLDER [SECONDS]
//! ```
//!
//! One line of JSON for each measurement on standard output. A caller sends its next statement when
//! the answer to the last one is there. The callers run on the same machine as the server.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use humemdb::{Database, Options, Value};
use serde_json::{Value as Json, json};

const TOKEN: &str = "load";
const ROWS: u64 = 100_000;

/// One kept-open connection.
struct Client {
    stream: BufReader<TcpStream>,
}

impl Client {
    fn new(address: &str) -> std::io::Result<Client> {
        let stream = TcpStream::connect(address)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(60)))?;
        Ok(Client {
            stream: BufReader::new(stream),
        })
    }

    fn post(&mut self, route: &str, body: &Json) -> std::io::Result<(u16, Vec<u8>)> {
        let body = body.to_string();
        let request = format!(
            "POST {route} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len()
        );
        self.stream.get_mut().write_all(request.as_bytes())?;
        let (mut status, mut length, mut line) = (0, 0, String::new());
        loop {
            line.clear();
            if self.stream.read_line(&mut line)? == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            let head = line.trim_end();
            if head.is_empty() {
                break;
            }
            if let Some(rest) = head.strip_prefix("HTTP/1.1 ") {
                status = rest[..3].parse().unwrap();
            } else if let Some((name, value)) = head.split_once(": ")
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.parse().unwrap();
            }
        }
        let mut answer = vec![0; length];
        self.stream.read_exact(&mut answer)?;
        Ok((status, answer))
    }
}

/// What a caller does, the same on both sides.
#[derive(Clone, Copy, PartialEq)]
enum Work {
    /// One row by its key.
    Key,
    /// The best ten of a full-text search.
    Search,
    /// One row written, in a transaction of its own.
    Write,
    /// Nine reads by key, then one write.
    Mixed,
}

const WORKS: [(Work, &str); 4] = [
    (Work::Key, "read by key"),
    (Work::Search, "full-text search"),
    (Work::Write, "write one row"),
    (Work::Mixed, "9 reads by key, 1 write"),
];

const WORDS: [&str; 16] = [
    "tea", "train", "river", "garden", "music", "paper", "winter", "bread", "window", "harbor",
    "copper", "lemon", "market", "silver", "forest", "candle",
];

fn text(i: u64) -> String {
    let word = |k: u64| WORDS[(i.wrapping_mul(k) >> 3) as usize % WORDS.len()];
    format!(
        "note {i}: {} {} {} near the {}",
        word(0x9E37_79B9),
        word(0x85EB_CA6B),
        word(0xC2B2_AE35),
        word(0x27D4_EB2F)
    )
}

fn statement(work: Work, i: u64) -> (&'static str, Vec<Value>) {
    let key = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
    match work {
        Work::Mixed if i % 10 == 9 => statement(Work::Write, i),
        Work::Key | Work::Mixed => (
            "SELECT id, text FROM note WHERE id = ?",
            vec![Value::Integer((key % ROWS + 1) as i64)],
        ),
        Work::Search => (
            "SELECT rowid, text FROM note_text WHERE note_text MATCH ? ORDER BY rank LIMIT 10",
            vec![Value::Text(format!(
                "{} {} {}",
                WORDS[key as usize % 16],
                WORDS[(key >> 4) as usize % 16],
                WORDS[(key >> 8) as usize % 16]
            ))],
        ),
        Work::Write => (
            "INSERT INTO written(text) VALUES (?)",
            vec![Value::Text(text(i))],
        ),
    }
}

fn request(work: Work, i: u64) -> Json {
    let (query, params) = statement(work, i);
    let params: Vec<Json> = params
        .into_iter()
        .map(|v| match v {
            Value::Integer(n) => n.into(),
            Value::Text(s) => s.into(),
            _ => unreachable!(),
        })
        .collect();
    json!({"query": query, "params": params})
}

fn fill(file: &Path) {
    let db = Database::open(file).unwrap();
    db.execute_batch(
        "CREATE TABLE note(id INTEGER PRIMARY KEY, text TEXT); \
         CREATE TABLE written(id INTEGER PRIMARY KEY, text TEXT); \
         CREATE VIRTUAL TABLE note_text USING fts5(text)",
    )
    .unwrap();
    db.transaction(|tx| {
        for i in 1..=ROWS {
            let (id, text) = (Value::Integer(i as i64), Value::Text(text(i)));
            tx.query(
                "INSERT INTO note VALUES (?, ?)",
                &[id.clone(), text.clone()],
            )?;
            tx.query(
                "INSERT INTO note_text(rowid, text) VALUES (?, ?)",
                &[id, text],
            )?;
        }
        Ok(())
    })
    .unwrap();
}

struct Server {
    child: Child,
    address: String,
}

impl Server {
    fn start(program: &str, file: &Path) -> Server {
        let mut child = Command::new(program)
            .args(["serve", file.to_str().unwrap(), "--listen", "127.0.0.1:0"])
            .env("HUMEMDB_TOKEN", TOKEN)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let line = lines.next().unwrap().unwrap();
        let address = line.split_once(" on http://").expect(&line).1.to_owned();
        std::thread::spawn(move || lines.for_each(drop));
        Server { child, address }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// CPU seconds and MB in memory (Linux).
fn used(process: &str) -> (f64, f64) {
    let read =
        |name: &str| std::fs::read_to_string(format!("/proc/{process}/{name}")).unwrap_or_default();
    let stat = read("stat");
    let ticks: f64 = stat
        .rsplit(')')
        .next()
        .unwrap_or_default()
        .split_whitespace()
        .skip(11)
        .take(2)
        .filter_map(|t| t.parse::<f64>().ok())
        .sum();
    let memory = read("status")
        .lines()
        .find_map(|l| {
            l.strip_prefix("VmRSS:")?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
        .unwrap_or(0.0);
    (ticks / 100.0, memory / 1024.0)
}

/// Sets it when it goes, also when a caller has panicked, so that the threads beside it end too.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Run `callers` threads for `time`. `one` makes a caller, which runs statement `i`. Gives the
/// statements per second, the time of each, sorted, and the CPU seconds of `process`.
fn load<C: FnMut(u64)>(
    process: &str,
    callers: usize,
    time: Duration,
    one: impl Fn() -> C + Sync,
) -> (f64, Vec<f64>, f64) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    let (start, before) = (Instant::now(), used(process).0);
    let mut times: Vec<f64> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..callers)
            .map(|_| {
                scope.spawn(|| {
                    let mut call = one();
                    let mut times = Vec::new();
                    while !stop.load(Ordering::Relaxed) {
                        let i = NEXT.fetch_add(1, Ordering::Relaxed);
                        let from = Instant::now();
                        call(i);
                        times.push(from.elapsed().as_secs_f64() * 1e3);
                    }
                    times
                })
            })
            .collect();
        std::thread::sleep(time);
        stop.store(true, Ordering::Relaxed);
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect()
    });
    let (seconds, cpu) = (start.elapsed().as_secs_f64(), used(process).0 - before);
    times.sort_by(f64::total_cmp);
    (times.len() as f64 / seconds, times, cpu)
}

fn at(times: &[f64], part: f64) -> f64 {
    let i = ((times.len() as f64 * part) as usize).min(times.len().saturating_sub(1));
    (times.get(i).copied().unwrap_or(f64::NAN) * 1e4).round() / 1e4
}

fn client(address: &str, work: Work) -> impl FnMut(u64) {
    let mut client = Client::new(address).unwrap();
    move |i| {
        let (status, answer) = client.post("/v1/sql", &request(work, i)).unwrap();
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&answer));
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [program, folder, rest @ ..] = &args[..] else {
        panic!("load SERVER_PROGRAM FOLDER [SECONDS]");
    };
    let time = Duration::from_secs(rest.first().map_or(5, |s| s.parse().unwrap()));
    let readers = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(4, 16));
    let folder = Path::new(folder);
    std::fs::create_dir_all(folder).unwrap();
    let file = folder.join("load.db");
    assert!(!file.exists(), "{} is there already", file.display());
    fill(&file);
    let say = |side: &str, name: &str, callers: usize, more: Json, times: &[f64], rate: f64| {
        let mut line = json!({
            "side": side, "work": name, "callers": callers, "per_s": rate.round(),
            "p50_ms": at(times, 0.5), "p99_ms": at(times, 0.99), "max_ms": at(times, 1.0),
        });
        line.as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        println!("{line}");
    };
    for (work, name) in WORKS {
        for callers in [1, 4, 16, 64] {
            let server = Server::start(program, &file);
            let process = server.child.id().to_string();
            let (rate, times, cpu) =
                load(&process, callers, time, || client(&server.address, work));
            let more = json!({
                "cpu_ms_each": (cpu * 1e6 / times.len() as f64).round() / 1e3,
                "memory_mb": used(&process).1.round(),
            });
            say("server", name, callers, more, &times, rate);
            drop(server);
            // as many readers as the server has
            let mut options = Options::default();
            options.readers = readers;
            let db = Database::open_with(&file, options).unwrap();
            let (rate, times, cpu) = load("self", callers, time, || {
                let db = &db;
                move |i| {
                    let (sql, params) = statement(work, i);
                    let rows = db.query(sql, &params).unwrap();
                    std::hint::black_box(rows.len());
                }
            });
            // no memory: this process also holds the times
            let more = json!({
                "cpu_ms_each": (cpu * 1e6 / times.len() as f64).round() / 1e3,
            });
            say("embedded", name, callers, more, &times, rate);
        }
    }
    trouble(program, &file, time, &say);
}

/// Prints a line: side, work, callers, more fields, the times, and how many per second.
type Say = dyn Fn(&str, &str, usize, Json, &[f64], f64);

/// Four callers read by key and one writes, while others misbehave.
fn trouble(program: &str, file: &Path, time: Duration, say: &Say) {
    type Bad = fn(&str, &AtomicBool);
    let troubles: [(&str, usize, Bad); 5] = [
        ("nothing", 0, |_, _| {}),
        ("half-sent requests", 200, |address, stop| {
            let mut stream = TcpStream::connect(address).unwrap();
            let _ = stream.write_all(b"POST /v1/sql HTTP/1.1\r\nHost: localhost\r\n");
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(50));
            }
        }),
        ("requests of 9 MiB", 4, |address, stop| {
            let body = json!({"query": "SELECT length(?)", "params": ["x".repeat(9 << 20)]});
            let mut client = Client::new(address).unwrap();
            while !stop.load(Ordering::Relaxed) {
                let _ = client.post("/v1/sql", &body);
            }
        }),
        ("writers that wait", 200, |address, stop| {
            let mut client = Client::new(address).unwrap();
            while !stop.load(Ordering::Relaxed) {
                // 200, or 503 once 64 wait
                let _ = client.post("/v1/sql", &request(Work::Write, 1));
            }
        }),
        ("reads of all rows", 8, |address, stop| {
            let body = json!({"query": "SELECT count(DISTINCT substr(text, 6)) FROM note"});
            let mut client = Client::new(address).unwrap();
            while !stop.load(Ordering::Relaxed) {
                let _ = client.post("/v1/sql", &body);
            }
        }),
    ];
    for (name, how_many, bad) in troubles {
        let server = Server::start(program, file);
        let stop = AtomicBool::new(false);
        let (refused, writes) = (AtomicU64::new(0), AtomicU64::new(0));
        std::thread::scope(|scope| {
            let stopping = Stop(&stop);
            for _ in 0..how_many {
                scope.spawn(|| bad(&server.address, &stop));
            }
            scope.spawn(|| {
                let mut client = Client::new(&server.address).unwrap();
                while !stop.load(Ordering::Relaxed) {
                    match client.post("/v1/sql", &request(Work::Write, 2)).unwrap().0 {
                        200 => writes.fetch_add(1, Ordering::Relaxed),
                        503 => refused.fetch_add(1, Ordering::Relaxed),
                        other => panic!("{other}"),
                    };
                }
            });
            let process = server.child.id().to_string();
            let (rate, times, _) = load(&process, 4, time, || client(&server.address, Work::Key));
            drop(stopping);
            let more = json!({
                "beside": name, "writes": writes.load(Ordering::Relaxed),
                "writes_refused": refused.load(Ordering::Relaxed),
                "memory_mb": used(&process).1.round(),
            });
            say("server", "read by key, one writer", 4, more, &times, rate);
        });
    }
}
