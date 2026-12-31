//! Every call into the engine. The safe read (#997), the limits of one call (#998), and the codes
//! of errors (#999) are the engine's; this module is the one place that asks for them.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use humemdb::{
    Database, Durability, Error, LimitsScope, Options, OwnedTransaction, Progress, Rows,
    Transaction, Value,
};

/// The limits of one request. A request may only lower the operator's.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub time: Duration,
    pub rows: usize,
    pub bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            time: Duration::from_secs(30),
            rows: 10_000,
            bytes: 32 << 20,
        }
    }
}

impl Limits {
    /// Hold the limits on this thread, for one request. The time counts from here.
    pub fn enter(&self) -> LimitsScope {
        let mut limits = humemdb::Limits::default();
        limits.time = Some(self.time);
        limits.rows = Some(self.rows);
        limits.bytes = Some(self.bytes);
        limits.enter()
    }

    /// What is left of them for a second run, after a first one that began at `start`.
    pub fn after(self, start: Instant) -> Limits {
        Limits {
            time: self.time.saturating_sub(start.elapsed()),
            ..self
        }
    }
}

/// One statement with its parameters.
pub enum Query {
    Sql(String, Vec<Value>),
    Cypher(String, Vec<(String, Value)>),
}

/// The options of the server's database: no statement reaches another file, loads an extension, or
/// changes a setting that the other callers see ([`Options::restricted`]). `stop` stops the
/// statements that run, so that they are rolled back.
pub fn options(durability: Durability, stop: Arc<AtomicBool>) -> Options {
    let mut options = Options::default().with_durability(durability);
    options.restricted = true;
    // more than the cores of a small machine: where long reads hold every connection, a short one waits until one of them ends, and
    // with a connection of its own it shares the cores with them
    options.readers = 16;
    options.progress = Some(Progress {
        every: 1_000,
        check: Arc::new(move || {
            stop.load(Ordering::Relaxed)
                || CANCEL
                    .with_borrow(|flag| flag.as_ref().is_some_and(|f| f.load(Ordering::Relaxed)))
        }),
    });
    options
}

/// Run one statement in a transaction.
pub fn run(tx: &Transaction<'_>, query: &Query) -> Result<Rows, Error> {
    match query {
        Query::Sql(text, params) => tx.query(text, params),
        Query::Cypher(text, params) => tx.cypher(text, &by_name(params)),
    }
}

thread_local! {
    // The engine calls Progress on the thread running the read. A concurrent rollback
    // signals just this statement, leaving unrelated calls and cleanup alone.
    static CANCEL: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

/// One statement on a snapshot that survives the HTTP request.
pub fn run_owned(
    tx: &OwnedTransaction,
    query: &Query,
    cancel: Arc<AtomicBool>,
) -> Result<Rows, Error> {
    // a rollback can come between two statements of a batch, and short ones may never ask Progress
    if cancel.load(Ordering::Relaxed) {
        return Err(Error::Rollback("the transaction was rolled back".into()));
    }
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CANCEL.replace(None);
        }
    }
    CANCEL.replace(Some(cancel));
    let _reset = Reset;
    match query {
        Query::Sql(text, params) => tx.query(text, params),
        Query::Cypher(text, params) => tx.cypher(text, &by_name(params)),
    }
}

/// One statement as its own transaction, on the writer.
pub fn write(db: &Database, query: &Query, limits: &Limits) -> Result<Rows, Error> {
    let _limits = limits.enter();
    match query {
        Query::Sql(text, params) => db.query(text, params),
        Query::Cypher(text, params) => db.cypher(text, &by_name(params)),
    }
}

/// One statement that can never write, on SQLite or DuckDB. [`writes`] tells the error of a
/// statement that would.
pub fn read(db: &Database, query: &Query, limits: &Limits) -> Result<Rows, Error> {
    let _limits = limits.enter();
    match query {
        Query::Sql(text, params) => db.read(text, params),
        Query::Cypher(text, params) => db.read_cypher(text, &by_name(params)),
    }
}

/// Several reads that see one state of the data and can never write, stopped after `time`: what
/// the server asks for itself.
pub fn snapshot<T>(
    db: &Database,
    time: Duration,
    f: impl FnOnce(&Transaction<'_>) -> Result<T, Error>,
) -> Result<T, Error> {
    let mut limits = humemdb::Limits::default();
    limits.time = Some(time);
    limits.run(|| db.read_transaction(f))
}

fn by_name(params: &[(String, Value)]) -> Vec<(&str, Value)> {
    params
        .iter()
        .map(|(name, value)| (name.as_str(), value.clone()))
        .collect()
}

pub fn writes(e: &Error) -> bool {
    matches!(e, Error::ReadOnly(_))
}

/// The stable code, the message, and the advice of an error.
pub fn error_parts(e: &Error) -> (&'static str, String, Option<String>) {
    (e.code(), e.to_string(), e.fix().map(str::to_owned))
}
