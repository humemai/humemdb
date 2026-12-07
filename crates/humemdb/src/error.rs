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
}

/// What a checksum fault says to do (#343).
const CHECKSUM_FIX: &str = "a page of the database file failed its checksum, so the file was \
changed by something other than HumemDB. Restore a backup. If another SQLite program wrote the \
file (the data is then fine), run PRAGMA checksum_verification = OFF; VACUUM; PRAGMA \
checksum_verification = ON; on a HumemDB connection (one statement at a time) to write the \
checksums again";

/// What a page that is not the one the page map holds says to do (#418).
const NOT_THE_LAST_WRITE_FIX: &str = "a page of the database file is not the one that the last \
write left: it is a page from an older state (a disk or a restore of single pages lost a write), \
or it was written to another place. Restore a backup, as a whole file with the page map beside it \
(the file that ends in -pages). If the database file is right and the page map is the one that is \
wrong (copied from another time), build it again with Database::build_page_map in Rust or \
humemdb.build_page_map in Python, which reads every page and checks its checksum";

/// What a file with checksums and no page map, or with no entry for a page, says to do (#418).
const NO_PAGE_MAP_FIX: &str = "the database file has page checksums and no page map (the file \
beside it that ends in -pages) or the map has no entry for a page, so a page from an older state \
could not be found out. Back up and restore the database file with its page map, or build the map \
once with Database::build_page_map in Rust or humemdb.build_page_map in Python (close every other \
connection first: it reads every page and checks its checksum)";

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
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
        if let rusqlite::Error::SqliteFailure(f, _) = &e {
            let seen = crate::checksum_fault_seen();
            if f.extended_code == rusqlite::ffi::SQLITE_IOERR_DATA
                // a virtual table that read a page that failed its checksum while it was being
                // made reports only that it could not be made (full-text and vector indexes)
                || (f.code == rusqlite::ErrorCode::Unknown && seen.is_some())
            {
                return Error::Corrupt(
                    match seen {
                        Some(crate::PageFault::NotTheLastWrite) => NOT_THE_LAST_WRITE_FIX,
                        Some(crate::PageFault::NoPageMap) => NO_PAGE_MAP_FIX,
                        _ => CHECKSUM_FIX,
                    }
                    .to_owned(),
                );
            }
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
