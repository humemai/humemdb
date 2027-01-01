//! `humemdb serve FILE`: HTTP with JSON over one HumemDB file, so that several programs share it.
//! It is a process of its own. The design is `docs/research/server-design.md`.

mod api;
mod arrow;
#[doc(hidden)]
pub mod arrow_out;
mod auth;
mod cli;
mod engine;
mod import;
mod ipc;
mod mcp;
mod schema;
mod signals;
mod transactions;
mod values;
#[cfg(test)]
mod write_queue_tests;

use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use humemdb::Database;
use tokio::net::{TcpListener, TcpSocket};

#[doc(hidden)]
pub use arrow::ArrowRows;
pub use cli::USAGE;

/// How long a stop waits for the answers to leave, once no call runs.
const LAST_ANSWERS: Duration = Duration::from_secs(1);

/// The most new connections that wait to be taken. The system may have a lower limit of its own.
const CONNECTIONS_THAT_WAIT: u32 = 1024;

/// `humemdb serve` with the arguments after `serve`. It returns when the server has stopped, with
/// the exit code of the process.
pub fn run(args: Vec<String>) -> u8 {
    let config = match cli::parse(args) {
        Ok(Some(config)) => config,
        Ok(None) => {
            println!("{USAGE}");
            return 0;
        }
        Err(message) => {
            eprintln!("humemdb serve: {message}");
            return 2;
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build();
    let out = runtime
        .map_err(|e| e.to_string())
        .and_then(|runtime| runtime.block_on(serve(config)));
    match out {
        Ok(false) => 0,
        Ok(true) => 1,
        Err(message) => {
            eprintln!("humemdb serve: {message}");
            1
        }
    }
}

/// Serve until a signal. `true` when a second signal stopped a statement.
async fn serve(config: cli::Config) -> Result<bool, String> {
    let (tokens, new_token) = auth::Tokens::load(
        config.token_file.as_deref(),
        config.read_token_file.as_deref(),
    )?;
    // from here on a signal waits for the file to be closed
    let mut signals = signals::Signals::new().map_err(|e| format!("signals: {e}"))?;
    let force = Arc::new(AtomicBool::new(false));
    // before the database is opened, so that a second server has changed nothing in it
    let alone = Arc::new(Alone::take(&config.file)?);
    let db = Database::open_with(
        &config.file,
        engine::options(config.durability, force.clone())
            .with_search_list_size(config.search_list_size),
    )
    .map_err(|e| e.to_string())?;
    // A slow HTTP client or a background task may still hold the database after serve returns.
    db.keep_until_closed(alone.clone());
    let listener = listen(&config.listen)
        .await
        .map_err(|e| format!("cannot listen on {}: {e}", config.listen))?;
    let address = listener.local_addr().map_err(|e| e.to_string())?;
    alone.say(&format!(
        "process {} on http://{address}",
        std::process::id()
    ));
    let server = Arc::new(api::Server::new(db, tokens, &config));
    tokio::spawn(transactions::reap(server.clone()));
    if let Some(token) = new_token {
        eprintln!("humemdb serve: a new token (set HUMEMDB_TOKEN to keep one): {token}");
    }
    eprintln!(
        "humemdb serve: {} on http://{address}",
        config.file.display()
    );

    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let mut accept = tokio::spawn(
        axum::serve(listener, api::router(server.clone()))
            .with_graceful_shutdown(async move {
                let _ = stopped.wait_for(|s| *s).await;
            })
            .into_future(),
    );
    signals.next().await;
    // no new write starts, the running one finishes, then the file is closed
    eprintln!("humemdb serve: stopping; a second signal stops what runs");
    server.stopping.store(true, Ordering::SeqCst);
    server.line.close();
    let _ = stop.send(true);
    let drained = async {
        {
            let _drained = server.jobs.write().await;
            server.transactions.clear();
        }
        // a client that reads slowly, or has sent half a request, does not hold the file open
        let _ = tokio::time::timeout(LAST_ANSWERS, &mut accept).await;
    };
    tokio::pin!(drained);
    tokio::select! {
        () = &mut drained => {}
        () = signals.next() => {
            force.store(true, Ordering::SeqCst);
            drained.await;
        }
    }
    Ok(force.load(Ordering::SeqCst))
}

/// `TcpListener::bind` with a longer queue of connections that are not taken yet. That one holds 128:
/// when 200 callers came at once, the system dropped some, and they tried again a second later.
async fn listen(address: &str) -> std::io::Result<TcpListener> {
    let mut out = Err(std::io::ErrorKind::AddrNotAvailable.into());
    for address in tokio::net::lookup_host(address).await? {
        let socket = if address.is_ipv4() {
            TcpSocket::new_v4()
        } else {
            TcpSocket::new_v6()
        };
        out = socket.and_then(|socket| {
            // a server that starts again at once gets its port; on Windows the option lets others share it
            #[cfg(unix)]
            socket.set_reuseaddr(true)?;
            socket.bind(address)?;
            socket.listen(CONNECTIONS_THAT_WAIT)
        });
        if out.is_ok() {
            break;
        }
    }
    out
}

/// The one server of a file: a lock beside it, and who holds it.
struct Alone {
    _lock: File,
    who: PathBuf,
}

impl Alone {
    fn take(file: &Path) -> Result<Alone, String> {
        // the file has to be there to have one name, also through a symlink
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(file)
            .map_err(|e| format!("{}: {e}", file.display()))?;
        let real = std::fs::canonicalize(file).map_err(|e| format!("{}: {e}", file.display()))?;
        // through a second name (a hard link) the file would have other lock and log files
        #[cfg(unix)]
        if std::fs::metadata(&real).is_ok_and(|m| std::os::unix::fs::MetadataExt::nlink(&m) > 1) {
            return Err(format!(
                "{} has more than one name (a hard link), and SQLite would keep a log for each: \
                 serve a copy, or remove the other names",
                file.display()
            ));
        }
        let beside = |end: &str| {
            let mut name = real.clone().into_os_string();
            name.push(end);
            PathBuf::from(name)
        };
        // Windows lets no one read a locked file, so who holds it is in a second one
        let (path, who) = (beside("-server-lock"), beside("-server-lock-owner"));
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                let first = std::fs::read_to_string(&who).unwrap_or_default();
                return Err(format!(
                    "{} has a server already{}{first}: one server serves one file",
                    file.display(),
                    if first.is_empty() { "" } else { ": " },
                ));
            }
            Err(TryLockError::Error(e)) => return Err(format!("{}: {e}", path.display())),
        }
        let _ = std::fs::remove_file(&who);
        Ok(Alone { _lock: lock, who })
    }

    fn say(&self, who: &str) {
        let _ = std::fs::write(&self.who, who);
    }
}

impl Drop for Alone {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.who);
    }
}
