//! The error of every call.

use std::fmt;

thread_local! {
    /// Why the authorizer refused the last statement it refused on this thread: what SQLite's
    /// own "not authorized" means. It runs on the thread that prepares or steps the statement.
    static REFUSED: std::cell::RefCell<Option<Error>> = const { std::cell::RefCell::new(None) };
}

/// The authorizer refuses a statement: `why` is the error of the call.
pub(crate) fn refuse(why: Error) {
    REFUSED.with(|r| *r.borrow_mut() = Some(why));
}

/// Whether `e` is SQLite saying that the authorizer refused.
fn not_authorized(e: &rusqlite::Error) -> bool {
    matches!(e, rusqlite::Error::SqliteFailure(f, m)
        if f.code == rusqlite::ErrorCode::AuthorizationForStatementDenied
            || m.as_deref().is_some_and(|m| m.starts_with("not authorized to use function")))
        || matches!(e, rusqlite::Error::SqlInputError { error, msg, .. }
            if error.code == rusqlite::ErrorCode::AuthorizationForStatementDenied
                || msg.starts_with("not authorized to use function"))
}

pub use humemdb_cypher::Message;

/// What went wrong. Every error has a stable [`Error::code`] and, where there is one, its advice
/// as [`Error::fix`]. A refusal carries the fix that `humemdb-cypher` names: the table, mapping
/// entry, or option that would make the statement work.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// SQLite raised it, for SQL or for the SQL a Cypher statement compiled to.
    Sqlite(rusqlite::Error),
    /// A Cypher statement that does not parse, or whose names or meaning are wrong.
    Cypher(humemdb_cypher::Error),
    /// Not supported yet: `feature` is the row of the support matrix
    /// (`docs/research/cypher-support-matrix.csv`) and `fix` what would make it work.
    Refused { feature: String, fix: String },
    /// The statement raised the error Neo4j raises for it: `code` is Neo4j's code
    /// (`Neo.ClientError.Statement.SyntaxError`), and `message` says why.
    Statement { code: String, message: String },
    /// The statement reads a parameter that was not given.
    ParameterMissing(String),
    /// The SQLite library is older than the floor ([`crate::SQLITE_FLOOR`]).
    SqliteTooOld { version: String },
    /// The file could not be set up as a HumemDB database.
    Open(Message),
    /// A compiled program with a step or check this version cannot run.
    Program(String),
    /// A call the handle cannot take where it was made, with the fix: a statement on the
    /// `Database` from inside its own transaction block, SQL that leaves a transaction open
    /// outside a block, a transaction or savepoint statement inside one, or a PRAGMA that would
    /// break the one writer beside read-only connections.
    Misuse(Message),
    /// A call waited for the writer while one transaction block held it for longer than
    /// [`crate::BUSY_TIMEOUT`], as SQLite's busy timeout ends a wait for another connection's
    /// lock; the text names the fix.
    Busy(Message),
    /// A page of the file failed its checksum: the file is damaged (bad storage, or a write by a
    /// program that does not keep the checksums), and what was read is not to be trusted. The
    /// text names the fix.
    Corrupt(Message),
    /// A read ([`crate::Database::read`], a read-only transaction) was given a statement that is
    /// not one.
    ReadOnly(Message),
    /// The database was opened with [`crate::Options::restricted`], which does not take this
    /// statement, or it calls `fts3_tokenizer()`, which no database takes.
    Forbidden(Message),
    /// The call ran past the time limit of [`crate::Limits`] and was stopped.
    Timeout(Message),
    /// For a transaction block to return when it wants its transaction rolled back; the text
    /// is the caller's reason. HumemDB returns it for a block whose transaction SQLite rolled
    /// back by itself: for each later statement in the block, and for its commit.
    Rollback(Message),
    /// A result holds more text or bytes than a [`crate::Rows`] can address (4 GiB); the text
    /// names the fix.
    ResultTooLarge(Message),
    /// A file that an import reads, or a row of it, cannot be imported; the text names the
    /// line and the fix (#751).
    Data(Message),
}

/// What a checksum fault says to do (#343).
const CHECKSUM_WHY: &str = "a page of the database file failed its checksum, so the file was \
changed by something other than HumemDB. ";
const CHECKSUM_FIX: &str = "Restore a backup. If another SQLite program wrote the \
file (the data is then fine), run humemdb::repair_checksums(path) in Rust or \
humemdb.repair_checksums(path) in Python on the closed file to write the checksums again";

/// What an error that FTS5 raises for the text of a query says to do (#1007).
const SEARCH_TEXT_FIX: &str = "If this is the search text of a full-text search, FTS5 read it as \
its query language. To search for it as plain words, use MATCH fts_text(?) in SQL, or pass \
humemdb.fts_text(text) (Python) or humemdb::fts_text(text) (Rust) as the parameter of a Cypher \
search";

/// What `malformed JSON` says to do (#1026).
const JSON_TEXT_FIX: &str = "If Cypher read this from a column declared JSON, a row holds text \
that is not JSON, which SQL wrote: find it with SELECT * FROM <table> WHERE <column> IS NOT \
NULL AND NOT json_valid(<column>)";

/// What a foreign key that stops a write says to do.
const FOREIGN_KEY_FIX: &str = "the row refers to a row that does not exist, or the row to \
delete or change is still referred to. Write the referenced row first, or delete the referring \
rows first. Foreign keys are enforced (PRAGMA foreign_keys = ON) and an existing file with rows \
that break one still opens and reads";

/// The advice that HumemDB adds to an error of SQLite's, where it has some.
fn sqlite_fix(e: &rusqlite::Error) -> Option<&'static str> {
    match e {
        rusqlite::Error::SqliteFailure(c, _)
            if c.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY =>
        {
            Some(FOREIGN_KEY_FIX)
        }
        rusqlite::Error::SqliteFailure(_, Some(m)) if m == "malformed JSON" => Some(JSON_TEXT_FIX),
        e if from_search_text(e) => Some(SEARCH_TEXT_FIX),
        _ => None,
    }
}

/// Where the advice starts in an error that arrives as text: one that a function or a trigger
/// raised through SQLite, or a check of a Cypher program. A statement of the advice stands after
/// a colon and ends the message. One that ends here with a space or a bracket goes on there; the
/// others are whole, so that a table named `update items` is not taken for `update it`.
const CARRIED_FIXES: &[&str] = &[
    // the vector functions and the vector index
    "write it with ",
    "write the float32 vector, or ",
    "drop the index and create it again",
    "write the vector with vector_from_json(",
    "write finite numbers, ",
    "pass a JSON array, ",
    "pass a JSON array of numbers as text",
    "bind the query vector as ",
    "bind a float32 blob or a JSON array",
    "the query vector must have ",
    "use 'cosine', 'l2', 'ip' or 'hamming'",
    "scale the vector, ",
    "rename that table or view",
    // the functions and checks of Cypher
    "delete them in the statement, or use DETACH DELETE",
    "start the lower bound at 0, ",
    "rewrite the value as a list of numbers",
    "write it as ",
    "pass bytes",
    "pass bytes, or ",
    "pass a list of ",
    // other functions, parameters, and the analytical copy
    "write fts_text(",
    "update it",
    "declare the column with a type ",
    "call again",
    // what a full-text or vector search needs
    "build it with ",
    "create it, as in ",
    "call humemdb_vector::register ",
];

/// The advice that ends an error which arrives as text, where it has some.
fn carried_fix(message: &str) -> Option<&str> {
    // the last one, since a name or a value in the message may hold the words of another
    let ends = CARRIED_FIXES.iter().filter_map(|start| {
        let at = message.rfind(start)?;
        let goes_on = start.ends_with([' ', '(']);
        (message[..at].ends_with(": ") && (goes_on || message[at..].len() == start.len()))
            .then_some(at)
    });
    ends.max().map(|at| &message[at..])
}

/// [`carried_fix`] of an error that a function or a trigger raised. The other constraints name what the
/// user made, such as a `CHECK`.
fn raised_fix(e: &rusqlite::Error) -> Option<&str> {
    let rusqlite::Error::SqliteFailure(code, Some(m)) = e else {
        return None;
    };
    let raised = code.code != rusqlite::ErrorCode::ConstraintViolation
        || code.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER;
    raised.then(|| carried_fix(m)).flatten()
}

/// Every code that [`Error::code`] gives. A code stays; the text of an error may change.
pub const ERROR_CODES: [&str; 18] = [
    "busy",
    "constraint",
    "corrupt",
    "data",
    "forbidden",
    "internal",
    "interrupted",
    "invalid",
    "io",
    "misuse",
    "open",
    "parameter",
    "read_only",
    "refused",
    "rolled_back",
    "syntax",
    "timeout",
    "too_large",
];

/// The code of an error by the code that Neo4j raises for it.
fn by_neo4j_code(code: &str) -> &'static str {
    let ends = |k: &str| code.ends_with(k);
    if code.contains(".Schema.Constraint") {
        "constraint"
    } else if ends("ParameterMissing") {
        "parameter"
    } else if ends("TypeError") || ends("ArgumentError") || ends("ArithmeticError") {
        "data"
    } else if ends("SyntaxError") {
        "syntax"
    } else if code == "DuckDB" || code == "InternalError" {
        // a failure of an engine, not of the statement
        "internal"
    } else {
        "invalid"
    }
}

/// Whether SQLite (or FTS5, for the text of a query) says with `m` that a text does not parse.
/// By the start of `m`, because a name in it is the caller's (`no such table: syntax error`).
fn is_syntax(m: &str) -> bool {
    (m.starts_with("near \"") && m.ends_with("\": syntax error"))
        || [
            "syntax error after column name",
            "fts5: syntax error near",
            "incomplete input",
            "unrecognized token",
            "unterminated string",
        ]
        .iter()
        .any(|start| m.starts_with(start))
}

/// The code of an error of SQLite's, or of `rusqlite`'s own.
fn sqlite_code(e: &rusqlite::Error) -> &'static str {
    use rusqlite::Error as E;
    use rusqlite::ffi;
    let (failure, message) = match e {
        E::SqliteFailure(f, m) => (f, m.as_deref()),
        E::SqlInputError { error, msg, .. } => (error, Some(msg.as_str())),
        E::MultipleStatement | E::ExecuteReturnedResults | E::InvalidQuery => return "misuse",
        E::InvalidParameterCount(..) | E::InvalidParameterName(_) => return "parameter",
        _ => return "data",
    };
    match failure.extended_code.get() & 0xff {
        ffi::SQLITE_BUSY | ffi::SQLITE_LOCKED | ffi::SQLITE_SCHEMA => "busy",
        ffi::SQLITE_ABORT => "rolled_back",
        ffi::SQLITE_READONLY => "read_only",
        ffi::SQLITE_INTERRUPT => "interrupted",
        ffi::SQLITE_PERM
        | ffi::SQLITE_IOERR
        | ffi::SQLITE_FULL
        | ffi::SQLITE_NOLFS
        | ffi::SQLITE_PROTOCOL => "io",
        ffi::SQLITE_CORRUPT | ffi::SQLITE_NOTADB | ffi::SQLITE_FORMAT => "corrupt",
        ffi::SQLITE_CANTOPEN => "open",
        ffi::SQLITE_TOOBIG => "too_large",
        ffi::SQLITE_CONSTRAINT | ffi::SQLITE_MISMATCH => "constraint",
        ffi::SQLITE_MISUSE => "misuse",
        ffi::SQLITE_RANGE => "parameter",
        ffi::SQLITE_ERROR => match message {
            Some("malformed JSON") => "data",
            Some(m) if is_syntax(m) => "syntax",
            _ => "invalid",
        },
        _ => "internal",
    }
}

impl Error {
    /// A short code for what went wrong, one of [`ERROR_CODES`], for a program to act on.
    pub fn code(&self) -> &'static str {
        use humemdb_cypher::Error as C;
        match self {
            Error::Sqlite(e) => sqlite_code(e),
            Error::Cypher(C::Syntax(_)) => "syntax",
            Error::Cypher(C::Unsupported(_)) | Error::Refused { .. } => "refused",
            Error::Cypher(C::Semantic(e)) => by_neo4j_code(e.code),
            Error::Cypher(C::Mapping(_)) => "invalid",
            Error::Statement { code, .. } => by_neo4j_code(code),
            Error::ParameterMissing(_) => "parameter",
            Error::SqliteTooOld { .. } | Error::Open(_) => "open",
            Error::Program(_) => "internal",
            Error::Misuse(_) => "misuse",
            Error::ReadOnly(_) => "read_only",
            Error::Forbidden(_) => "forbidden",
            Error::Timeout(_) => "timeout",
            Error::Busy(_) => "busy",
            Error::Corrupt(_) => "corrupt",
            Error::Rollback(_) => "rolled_back",
            Error::ResultTooLarge(_) => "too_large",
            Error::Data(_) => "data",
        }
    }

    /// What to do about it, where HumemDB has advice apart from the reason: the form to write
    /// instead, or the step to take. The text of the error holds it too.
    pub fn fix(&self) -> Option<&str> {
        match self {
            Error::Sqlite(e) => sqlite_fix(e).or_else(|| raised_fix(e)),
            Error::Refused { fix, .. } => Some(fix.as_str()).filter(|f| !f.is_empty()),
            Error::Open(m)
            | Error::Misuse(m)
            | Error::ReadOnly(m)
            | Error::Forbidden(m)
            | Error::Timeout(m)
            | Error::Busy(m)
            | Error::Corrupt(m)
            | Error::Rollback(m)
            | Error::ResultTooLarge(m)
            | Error::Data(m) => m.fix(),
            Error::Cypher(humemdb_cypher::Error::Semantic(e)) => e.message.fix(),
            Error::Statement { message, .. } => carried_fix(message),
            Error::Cypher(_)
            | Error::ParameterMissing(_)
            | Error::SqliteTooOld { .. }
            | Error::Program(_) => None,
        }
    }
}

/// Whether FTS5 may have raised `e` for the text of a query. It does so while the statement runs,
/// so the error has no place in the SQL, as most errors of preparing one have (`SqlInputError`).
/// Not all: `UPDATE t SET nobody = 1` has none, which is why the advice starts with "if".
/// `no such column` is what FTS5 says for `up-to-date` and `date: today`; a qualified name is
/// never one of those.
fn from_search_text(e: &rusqlite::Error) -> bool {
    let rusqlite::Error::SqliteFailure(c, Some(m)) = e else {
        return false;
    };
    c.extended_code.get() == rusqlite::ffi::SQLITE_ERROR
        && (m.starts_with("fts5: syntax error")
            || m.starts_with("unknown special query")
            || m.starts_with("unterminated string")
            || m.starts_with("expected integer, got")
            || m.strip_prefix("no such column: ")
                .is_some_and(|name| !name.contains('.')))
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Sqlite(e) if sqlite_fix(e) == Some(FOREIGN_KEY_FIX) => {
                write!(f, "SQLite: {e}: {FOREIGN_KEY_FIX}")
            }
            Error::Sqlite(e) if sqlite_fix(e).is_some() => {
                write!(f, "SQLite: {e}. {}", sqlite_fix(e).unwrap_or_default())
            }
            Error::Sqlite(e) => write!(f, "SQLite: {e}"),
            Error::Cypher(e) => write!(f, "Cypher: {e}"),
            Error::Refused { feature, fix } if fix.is_empty() => {
                write!(f, "not supported yet ({feature})")
            }
            Error::Refused { feature, fix } => write!(f, "not supported yet ({feature}): {fix}"),
            Error::Statement { code, message } => write!(f, "{code}: {message}"),
            Error::ParameterMissing(name) => {
                write!(
                    f,
                    "Neo.ClientError.Statement.ParameterMissing: expected parameter ${name}"
                )
            }
            Error::SqliteTooOld { version } => write!(
                f,
                "SQLite {version} is older than 3.51.3, whose WAL-reset fix HumemDB needs"
            ),
            Error::Open(e) => write!(f, "open: {e}"),
            Error::Program(e) => write!(f, "program: {e}"),
            Error::Misuse(e) => write!(f, "misuse: {e}"),
            Error::ReadOnly(e) => write!(f, "read only: {e}"),
            Error::Forbidden(e) => write!(f, "forbidden: {e}"),
            Error::Timeout(e) => write!(f, "timeout: {e}"),
            Error::Busy(e) => write!(f, "busy: {e}"),
            Error::Corrupt(e) => write!(f, "damaged file: {e}"),
            Error::Rollback(reason) => write!(f, "rolled back: {reason}"),
            Error::ResultTooLarge(e) => write!(f, "result too large: {e}"),
            Error::Data(e) => write!(f, "bad data: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Sqlite(e) => Some(e),
            Error::Cypher(e) => Some(e),
            _ => None,
        }
    }
}

impl Error {
    pub(crate) fn timeout() -> Error {
        Error::Timeout(Message::with_fix(
            "the call ran past its time limit and was stopped: ",
            "give it more time, or make the statement read or write less",
        ))
    }
}

impl From<rusqlite::Error> for Error {
    /// An error that a function of `humemdb_cypher::functions` raised is Neo4j's error, or a
    /// refusal.
    fn from(e: rusqlite::Error) -> Self {
        // the time limit stops a statement, and ends a wait for another process's lock
        if let rusqlite::Error::SqliteFailure(f, _) = &e
            && (f.code == rusqlite::ErrorCode::OperationInterrupted && crate::limits::fired()
                || f.code == rusqlite::ErrorCode::DatabaseBusy && crate::limits::expired())
        {
            return Error::timeout();
        }
        if not_authorized(&e)
            && let Some(why) = REFUSED.with(|r| r.borrow_mut().take())
        {
            return why;
        }
        if let rusqlite::Error::SqliteFailure(f, _) = &e
            && (f.extended_code.get() == rusqlite::ffi::SQLITE_IOERR_DATA
                // a virtual table that read a page that failed its checksum while it was being
                // made reports only that it could not be made (full-text and vector indexes)
                || (f.code == rusqlite::ErrorCode::Unknown && crate::checksum_fault_seen()))
        {
            return Error::Corrupt(Message::with_fix(CHECKSUM_WHY, CHECKSUM_FIX));
        }
        if let rusqlite::Error::SqliteFailure(_, Some(m)) = &e
            && let Some((code, message)) = humemdb_cypher::functions::raised(m)
        {
            return match code.strip_prefix(humemdb_cypher::REFUSAL_PREFIX) {
                Some(feature) => Error::Refused {
                    feature: feature.into(),
                    fix: message.into(),
                },
                None => Error::Statement {
                    code: code.into(),
                    message: message.into(),
                },
            };
        }
        Error::Sqlite(e)
    }
}

impl From<humemdb_cypher::Error> for Error {
    fn from(e: humemdb_cypher::Error) -> Self {
        match e {
            humemdb_cypher::Error::Unsupported(u) => Error::Refused {
                feature: u.feature.to_owned(),
                fix: u.fix.unwrap_or_default().into_owned(),
            },
            e => Error::Cypher(e),
        }
    }
}

impl From<humemdb_cypher::mapping::MappingError> for Error {
    fn from(e: humemdb_cypher::mapping::MappingError) -> Self {
        Error::Cypher(e.into())
    }
}
