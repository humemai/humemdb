//! The arguments of `humemdb serve`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use humemdb::Durability;

use crate::engine::Limits;

pub const USAGE: &str = "\
usage: humemdb serve FILE [options]

Serves FILE over HTTP with JSON. Ctrl-C or SIGTERM finishes the running write and stops; a second
one stops that write too, which is then rolled back.

  --listen ADDRESS:PORT   where to listen (default 127.0.0.1:8080)
  --allow-host NAME       a Host name to accept besides localhost, 127.0.0.1, and [::1]; repeat for
                          more (or HUMEMDB_ALLOW_HOST, separated by commas)
  --token-file PATH       read the token from a file (else HUMEMDB_TOKEN, else a new one is printed)
  --read-token-file PATH  read the read-only token from a file (else HUMEMDB_READ_TOKEN, else none)
  --durability MODE       relaxed (default) or strict
  --search-list-size N    the candidates a vector search takes from its index; fewer reads less and
                          can find fewer of the right rows; at most 10000 (default 200, or 3 * k if
                          that is more)
  --time-limit SECONDS    the longest one request may run (default 30)
  --row-limit ROWS        the most rows of an answer (default 10000)
  --request-limit BYTES   the largest request (default 10485760)
  --answer-limit BYTES    the largest answer (default 33554432)
  --write-wait SECONDS    how long a write waits for the writes before it (default 5)
  --transaction-idle-limit SECONDS
                          the longest a transaction that writes may wait for its next request
                          before it is rolled back (default 5)
  --transaction-time-limit SECONDS
                          the longest a transaction that writes may stay open (default 30)

A file that is named serve is written ./serve.";

#[derive(Debug)]
pub struct Config {
    pub file: PathBuf,
    pub listen: String,
    pub allow_hosts: Vec<String>,
    pub token_file: Option<PathBuf>,
    pub read_token_file: Option<PathBuf>,
    pub durability: Durability,
    pub search_list_size: Option<u32>,
    pub limits: Limits,
    pub request_limit: usize,
    pub write_wait: Duration,
    /// Of a transaction that writes and stays open between requests.
    pub transaction_idle: Duration,
    pub transaction_time: Duration,
}

/// `None` for `--help`.
pub fn parse(args: Vec<String>) -> Result<Option<Config>, String> {
    let mut file = None;
    let mut c = Config {
        file: PathBuf::new(),
        listen: "127.0.0.1:8080".to_owned(),
        allow_hosts: std::env::var("HUMEMDB_ALLOW_HOST")
            .unwrap_or_default()
            .split(',')
            .map(|h| h.trim().to_owned())
            .filter(|h| !h.is_empty())
            .collect(),
        token_file: None,
        read_token_file: None,
        durability: Durability::default(),
        search_list_size: None,
        limits: Limits::default(),
        request_limit: 10 << 20,
        write_wait: Duration::from_secs(5),
        transaction_idle: Duration::from_secs(5),
        transaction_time: Duration::from_secs(30),
    };
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        if !arg.starts_with('-') {
            if file.replace(arg).is_some() {
                return Err(one_file("serve takes one FILE"));
            }
            continue;
        }
        if arg == "-h" || arg == "--help" {
            return Ok(None);
        }
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) => (n.to_owned(), Some(v.to_owned())),
            None => (arg, None),
        };
        let mut value = || {
            inline
                .clone()
                .or_else(|| args.next())
                .ok_or_else(|| format!("{name} needs a value"))
        };
        let number = |v: String| {
            v.parse::<u32>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| format!("{name} {v}: write a whole number above 0"))
        };
        match name.as_str() {
            "--listen" => c.listen = value()?,
            "--allow-host" => c.allow_hosts.push(value()?),
            "--token-file" => c.token_file = Some(value()?.into()),
            "--read-token-file" => c.read_token_file = Some(value()?.into()),
            "--durability" => {
                c.durability = match value()?.as_str() {
                    "relaxed" => Durability::Relaxed,
                    "strict" => Durability::Strict,
                    other => {
                        return Err(format!("--durability {other}: write relaxed or strict"));
                    }
                }
            }
            "--search-list-size" => {
                let n = number(value()?)?;
                if n > humemdb::MAX_SEARCH_LIST_SIZE {
                    let max = humemdb::MAX_SEARCH_LIST_SIZE;
                    return Err(format!("{name} {n}: write at most {max}"));
                }
                c.search_list_size = Some(n);
            }
            "--time-limit" => c.limits.time = Duration::from_secs(number(value()?)?.into()),
            "--row-limit" => c.limits.rows = number(value()?)? as usize,
            "--request-limit" => c.request_limit = number(value()?)? as usize,
            "--answer-limit" => c.limits.bytes = number(value()?)? as usize,
            "--write-wait" => c.write_wait = Duration::from_secs(number(value()?)?.into()),
            "--transaction-idle-limit" => {
                c.transaction_idle = Duration::from_secs(number(value()?)?.into());
            }
            "--transaction-time-limit" => {
                c.transaction_time = Duration::from_secs(number(value()?)?.into());
            }
            _ => return Err(one_file(&format!("serve has no option {name}"))),
        }
    }
    let Some(file) = file else {
        return Err(one_file("serve needs a FILE"));
    };
    check_file(&file)?;
    c.file = file.into();
    Ok(Some(c))
}

/// `serve` used to be a possible file name of `humemdb FILE STATEMENT`: every error that such a
/// command line can reach says what to write instead.
fn one_file(what: &str) -> String {
    format!(
        "{what}. `serve` starts the server: humemdb serve FILE. To run a statement on a file that \
         is named serve, write ./serve"
    )
}

/// Refuse what was `humemdb FILE STATEMENT` on a file named `serve`, such as
/// `humemdb serve "SELECT 1"`: it must not start a server.
fn check_file(file: &str) -> Result<(), String> {
    let serve = Path::new("serve");
    if serve.is_file() && std::fs::canonicalize(file).ok() != std::fs::canonicalize(serve).ok() {
        return Err(one_file(&format!(
            "there is a file named serve here, so `serve {file}` could be a statement on it"
        )));
    }
    if file == ":memory:" {
        return Err("serve needs a file: a database in memory has nothing to share".to_owned());
    }
    let first = file
        .split(|c: char| !c.is_ascii_alphabetic())
        .find(|w| !w.is_empty())
        .unwrap_or_default()
        .to_ascii_uppercase();
    let statement = matches!(
        first.as_str(),
        "ALTER"
            | "ANALYZE"
            | "BEGIN"
            | "CREATE"
            | "DELETE"
            | "DROP"
            | "EXPLAIN"
            | "INSERT"
            | "MATCH"
            | "MERGE"
            | "PRAGMA"
            | "REINDEX"
            | "REPLACE"
            | "RETURN"
            | "SELECT"
            | "UNWIND"
            | "UPDATE"
            | "VACUUM"
            | "VALUES"
            | "WITH"
    );
    let words = file.contains(char::is_whitespace) || file.eq_ignore_ascii_case(&first);
    if file == "-" || (statement && words && !Path::new(file).exists()) {
        return Err(one_file(&format!("{file:?} looks like a statement")));
    }
    Ok(())
}
