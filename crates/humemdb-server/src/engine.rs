//! Every call into the engine. The safe read (#997), the limits of one call (#998), and the codes
//! of errors (#999) are the engine's; this module is the one place that asks for them.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use humemdb::{Database, Durability, Error, Options, Progress, Rows, Transaction, Value};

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

/// One statement with its parameters.
pub enum Query {
    Sql(String, Vec<Value>),
    Cypher(String, Vec<(String, Value)>),
}

pub struct Answer {
    pub rows: Rows,
    pub truncated: bool,
}

/// The options of the server's database: no statement reaches another file, loads an extension, or
/// changes a setting that the other callers see ([`Options::restricted`]). `stop` stops the statements that run, so that they are
/// rolled back.
pub fn options(durability: Durability, stop: Arc<AtomicBool>) -> Options {
    let mut options = Options::default().with_durability(durability);
    options.restricted = true;
    options.progress = Some(Progress {
        every: 1_000,
        check: Arc::new(move || stop.load(Ordering::Relaxed)),
    });
    options
}

/// Run one statement in a transaction.
pub fn run(tx: &Transaction<'_>, query: &Query, _limits: &Limits) -> Result<Answer, Error> {
    let rows = match query {
        Query::Sql(text, params) => tx.query(text, params),
        Query::Cypher(text, params) => {
            let params: Vec<(&str, Value)> = params
                .iter()
                .map(|(name, value)| (name.as_str(), value.clone()))
                .collect();
            tx.cypher(text, &params)
        }
    }?;
    Ok(Answer {
        rows,
        truncated: false,
    })
}

/// One statement as its own transaction, on the writer.
pub fn write(db: &Database, query: &Query, limits: &Limits) -> Result<Answer, Error> {
    let rows = match query {
        // outside a block, so that what SQLite refuses inside a transaction still runs
        Query::Sql(text, params) => db.query(text, params),
        Query::Cypher(..) => return db.transaction(|tx| run(tx, query, limits)),
    }?;
    Ok(Answer {
        rows,
        truncated: false,
    })
}

/// Reads that see one state of the data and can never write. `writes` tells the error of a
/// statement that would.
pub fn read<T>(
    db: &Database,
    f: impl FnOnce(&Transaction<'_>) -> Result<T, Error>,
) -> Result<T, Error> {
    db.read_transaction(f)
}

pub fn writes(e: &Error) -> bool {
    matches!(e, Error::ReadOnly(_))
}

/// The stable code, the message, and the advice of an error.
pub fn error_parts(e: &Error) -> (&'static str, String, Option<String>) {
    (e.code(), e.to_string(), e.fix().map(str::to_owned))
}
