//! The error of every call.

use std::fmt;

/// What went wrong. A refusal carries the fix that `humemdb-cypher` names: the table, mapping
/// entry, or option that would make the statement work. Unstable: #19 settles the error kinds
/// that the bindings share.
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
    Open(String),
    /// A compiled program with a step or check this version cannot run.
    Program(String),
    /// A call the handle cannot take where it was made, with the fix: a statement on the
    /// `Database` from inside its own transaction block, SQL that leaves a transaction open
    /// outside a block, a transaction or savepoint statement inside one, or a PRAGMA that would
    /// break the one writer beside read-only connections.
    Misuse(String),
    /// A call waited for the writer while one transaction block held it for longer than
    /// [`crate::BUSY_TIMEOUT`], as SQLite's busy timeout ends a wait for another connection's
    /// lock; the text names the fix.
    Busy(String),
    /// A page of the file failed its checksum: the file is damaged (bad storage, or a write by a
    /// program that does not keep the checksums), and what was read is not to be trusted. The
    /// text names the fix.
    Corrupt(String),
    /// For a transaction block to return when it wants its transaction rolled back; the text
    /// is the caller's reason. HumemDB returns it for a block whose transaction SQLite rolled
    /// back by itself: for each later statement in the block, and for its commit.
    Rollback(String),
    /// A result holds more text or bytes than a [`crate::Rows`] can address (4 GiB); the text
    /// names the fix.
    ResultTooLarge(String),
    /// A file that an import reads, or a row of it, cannot be imported; the text names the
    /// line and the fix (#751).
    Data(String),
}

/// What a checksum fault says to do (#343).
const CHECKSUM_FIX: &str = "a page of the database file failed its checksum, so the file was \
changed by something other than HumemDB. Restore a backup. If another SQLite program wrote the \
file (the data is then fine), run humemdb::repair_checksums(path) in Rust or \
humemdb.repair_checksums(path) in Python on the closed file to write the checksums again";

/// What an error that FTS5 raises for the text of a query says to do (#1007).
const SEARCH_TEXT_FIX: &str = "If this is the search text of a full-text search, FTS5 read it as \
its query language. To search for it as plain words, use MATCH fts_text(?) in SQL, or pass \
humemdb.fts_text(text) (Python) or humemdb::fts_text(text) (Rust) as the parameter of a Cypher \
search";

/// What `malformed JSON` says to do (#1026).
const JSON_TEXT_FIX: &str = "If Cypher read this from a column declared JSON, a row holds text \
that is not JSON, which SQL wrote: find it with SELECT rowid, * FROM <table> WHERE <column> IS NOT \
NULL AND NOT json_valid(<column>)";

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
            Error::Sqlite(rusqlite::Error::SqliteFailure(c, _))
                if c.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY =>
            {
                let Error::Sqlite(e) = self else {
                    unreachable!()
                };
                write!(
                    f,
                    "SQLite: {e}: the row refers to a row that does not exist, or the row to \
                     delete or change is still referred to. Write the referenced row first, or \
                     delete the referring rows first. Foreign keys are enforced (PRAGMA \
                     foreign_keys = ON) and an existing file with rows that break one still \
                     opens and reads"
                )
            }
            Error::Sqlite(e @ rusqlite::Error::SqliteFailure(_, Some(m)))
                if m == "malformed JSON" =>
            {
                write!(f, "SQLite: {e}. {JSON_TEXT_FIX}")
            }
            Error::Sqlite(e) if from_search_text(e) => {
                write!(f, "SQLite: {e}. {SEARCH_TEXT_FIX}")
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

impl From<rusqlite::Error> for Error {
    /// An error that a function of `humemdb_cypher::functions` raised is Neo4j's error, or a
    /// refusal.
    fn from(e: rusqlite::Error) -> Self {
        if let rusqlite::Error::SqliteFailure(f, _) = &e
            && (f.extended_code.get() == rusqlite::ffi::SQLITE_IOERR_DATA
                // a virtual table that read a page that failed its checksum while it was being
                // made reports only that it could not be made (full-text and vector indexes)
                || (f.code == rusqlite::ErrorCode::Unknown && crate::checksum_fault_seen()))
        {
            return Error::Corrupt(CHECKSUM_FIX.to_owned());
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
