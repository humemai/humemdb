//! HumemDB: an embedded database for agent memory, over one SQLite file.
//!
//! **Early release. Everything here is unstable and will change without notice**: the public API
//! follows the connection model decided in [#19](https://github.com/humemai/humemdb/issues/19)
//! (model A), on the minimal base of [#21](https://github.com/humemai/humemdb/issues/21).
//!
//! A [`Database`] is one file, or one database in memory, and the only handle on it: cheap to
//! clone and shared between threads, it owns the one writer connection, a small pool of
//! read-only connections, and the cache of compiled programs. SQL (SQLite's dialect) runs with
//! [`Database::execute`] and [`Database::query`], and Cypher with [`Database::cypher`]. Outside
//! a transaction, each call is its own transaction: a read runs on a reader beside the writer
//! (on a file), anything else on the writer. A read that depends on the writer's own connection
//! (its temp tables or attached databases, or `last_insert_rowid()`) runs on the writer, so a
//! read answers the same on a file as in memory; see [`Database::query`] and, for PRAGMAs,
//! [`Database::execute`]. [`Database::transaction`] runs a closure on the
//! writer in one transaction that SQL and Cypher share, committed when the closure returns `Ok`
//! and rolled back when it returns `Err` or panics; the [`Transaction`] it hands the closure
//! reads the transaction's own writes. [`Database::begin`] begins the same transaction as an
//! [`OwnedTransaction`] value, for a binding that cannot pass a closure (Python's
//! `with conn.transaction():`).
//!
//! HumemDB always runs its own bundled SQLite (3.55.0), with FTS5 built in, so
//! keyword and vector search never load an extension. Cypher compiles with `humemdb-cypher`
//! against the mapping read from the database (inferred from its tables, or declared at open,
//! plus the record of what HumemDB's schema commands created), and compiled programs are cached
//! per statement text and mapping version.
//!
//! Open one `Database` per file in a process and share it by cloning: a second handle on the
//! same file is a second writer, which waits on SQLite's lock. Do not open the same file with
//! another SQLite library in the same process: on Linux the two libraries drop each other's
//! file locks, and a commit can be lost (`docs/research/analytics-path.md`).
//!
//! ```
//! use humemdb::{Database, Value};
//!
//! let db = Database::open_in_memory()?;
//! db.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)", &[])?;
//! db.transaction(|tx| {
//!     tx.execute("INSERT INTO person VALUES (?1, ?2)", &[1.into(), "Ada".into()])?;
//!     // Cypher sees the transaction's own SQL writes
//!     let rows = tx.cypher(
//!         "MATCH (p:person) WHERE p.id = $id RETURN p.name AS name",
//!         &[("id", 1.into())],
//!     )?;
//!     assert_eq!(rows.to_values(), vec![vec![Value::from("Ada")]]);
//!     Ok(())
//! })?;
//! let count = db.query("SELECT count(*) FROM person", &[])?;
//! assert_eq!(count.to_values(), vec![vec![Value::from(1)]]);
//! # Ok::<(), humemdb::Error>(())
//! ```

mod advise;
#[cfg(feature = "analytics")]
mod analytics;
mod cache;
mod catalog;
#[cfg(feature = "analytics")]
mod copy_life;
#[cfg(feature = "analytics")]
mod copy_mode;
#[cfg(feature = "analytics")]
mod cypher_route;
mod direct;
mod error;
#[cfg(feature = "analytics")]
mod exact_sum;
mod fileid;
#[cfg(feature = "analytics")]
mod fork_safe;
mod fts;
mod import;
mod limits;
#[cfg(feature = "analytics")]
#[doc(hidden)]
pub use copy_life::copy_threads;
/// A DuckDB database with the exact aggregates registered, for the cost kit `bench/exact-sum-cost` only.
#[cfg(feature = "analytics")]
#[doc(hidden)]
pub use exact_sum::Duck as BenchDuck;
#[cfg(feature = "failpoints")]
pub mod failpoints;
#[cfg(not(feature = "failpoints"))]
mod failpoints;
#[cfg(feature = "analytics")]
mod routing;
mod rows;
#[cfg(all(feature = "analytics", target_os = "linux"))]
mod shared_ptr_locks;
mod statements;
mod value;
mod vector_column;
mod vector_sql;
#[cfg(feature = "analytics")]
mod worth;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use humemdb_cypher::graph_ddl;
use humemdb_cypher::mapping;
use humemdb_cypher::resolve::Notice;
use humemdb_cypher::write::{self, CARRIED, GONE, HELD};
use humemdb_cypher::{
    Access, CheckedValue, Dialect, ParameterCheck, Program, REFUSAL_PREFIX, Step, Unkept,
};
use humemdb_vector::Tuning;
use rusqlite::hooks::{AuthContext, Authorization};
use rusqlite::types::ValueRef;

#[cfg(feature = "analytics")]
#[doc(hidden)]
pub use analytics::CopyWork;
pub use cache::CacheStats;
use cache::{Cache, MappingVersion};
pub use error::{ERROR_CODES, Error, Message};
pub use fts::fts_text;
pub use humemdb_cypher::mapping::Mapping;
/// The Cypher type of a result column, from the compiled program ([`Rows::types`]).
pub use humemdb_cypher::resolve::Type;
/// What a Cypher write changed, as Neo4j counts it ([`Rows::counters`]).
pub use humemdb_cypher::write::Counters;
#[doc(hidden)]
pub use import::ImportArgs;
#[doc(hidden)]
pub use import::{ColumnType, RowSource};
pub use import::{Format, ImportOptions, Imported, Kind as ImportKind, OnConflict};
pub use limits::{Limits, LimitsScope};
#[cfg(feature = "analytics")]
pub use routing::{Engine, Routed};
pub use rows::{CellRef, Row, Rows};
pub use value::{Entity, Value};

/// The code of a constraint that a write would break, as Neo4j names it.
const CONSTRAINT_FAILED: &str = "Neo.ClientError.Schema.ConstraintValidationFailed";

/// The Rust blocks of the documentation pages (`docs/`), compiled and run as doctests (#220).
#[cfg(doctest)]
mod documentation_pages {
    #[doc = include_str!("../../../docs/quickstart-rust.md")]
    struct QuickstartRust;
}

/// The crate name.
pub const NAME: &str = "humemdb";

/// The oldest SQLite HumemDB opens a file with: 3.51.3 fixed the WAL-reset bug that can corrupt
/// a database (`docs/research/concurrency-and-durability.md`, "Version floor"). The bundled
/// SQLite is newer; the check guards a build against another library.
pub const SQLITE_FLOOR: i32 = 3_051_003;

/// How long a connection waits for a lock held by another connection before it fails
/// (`docs/research/concurrency-and-durability.md`), and how long a call waits for the writer
/// while one transaction block holds it before it fails with [`Error::Busy`].
pub const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// What a call that the caller's [`Progress`] check stopped fails with: SQLite's `SQLITE_INTERRUPT`.
pub(crate) fn interrupted() -> Error {
    if limits::fired() {
        return Error::timeout();
    }
    Error::Sqlite(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_INTERRUPT),
        Some("interrupted".to_owned()),
    ))
}

/// Asked by SQLite while a statement runs: whether the time of the call ([`Limits`]), or the time
/// that the router gave the statement, is up.
fn time_is_up() -> bool {
    limits::stop_now() || routed_time_is_up()
}

#[cfg(feature = "analytics")]
use routing::time_is_up as routed_time_is_up;

/// Without DuckDB there is no router to give a statement a time.
#[cfg(not(feature = "analytics"))]
fn routed_time_is_up() -> bool {
    false
}

/// Whether the caller's check stopped what failed with `e`.
fn is_interrupt(e: &Error) -> bool {
    matches!(e, Error::Timeout(_))
        || matches!(e, Error::Sqlite(rusqlite::Error::SqliteFailure(f, _)) if f.code == rusqlite::ErrorCode::OperationInterrupted)
}

/// A check that SQLite makes while a statement runs, for a caller that must be able to stop it
/// (a Python binding that has to see Ctrl-C, #161): `check` is called every `every` instructions of
/// the statement's virtual machine, on the thread that runs it, and a `true` stops the statement
/// with an error (SQLite's `SQLITE_INTERRUPT`). It must be quick and must not call back into the
/// database. With the feature `analytics`, an `every` above 10,000 is counted over the statements of a connection.
///
/// Outside a transaction, and for `COMMIT` and `ROLLBACK`, a kept statement counts from zero at each run, so that it
/// is not reported as interrupted after it committed: a loop of runs shorter than `every` is never stopped there, and
/// the caller looks at its own deadline between calls.
///
/// SQLite calls it for its own statements. A read on the DuckDB copy (feature `analytics`) runs on a thread of its
/// own meanwhile, and the calling thread calls `check` every 5 ms, so a `true` stops that read with the same error;
/// of the catch-up that a read makes before it runs, only the wait for its turn to write is stopped.
/// The build of the graph of a vector index does not call it.
#[derive(Clone)]
pub struct Progress {
    pub every: i32,
    pub check: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl std::fmt::Debug for Progress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Progress")
            .field("every", &self.every)
            .finish_non_exhaustive()
    }
}

/// The caller's check, made to note a yes on the thread that asked: the automatic choice runs statements whose errors
/// it answers by leaving the read to SQLite, and a check may say yes only once (Python's `PyErr_CheckSignals`).
#[cfg(feature = "analytics")]
fn noting_stops(p: Progress) -> Progress {
    Progress {
        every: p.every,
        check: Arc::new(move || {
            let stop = (p.check)();
            if stop {
                routing::note(Some(routing::Note::Stopped));
            }
            stop
        }),
    }
}

/// Settings of [`Database::open_with`]. Unstable.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Options {
    /// The most compiled programs kept (#131); 0 keeps none.
    pub cache_entries: usize,
    /// A mapping to use in place of the one inferred from the tables. The record of what
    /// HumemDB's schema commands created is still read from the database and added to it. Held
    /// by the handle only: storing the mapping in the file is not built yet.
    pub mapping: Option<Mapping>,
    /// The most read-only connections that run reads beside the writer, opened when first
    /// needed (#13). 0 runs every read on the writer. A database in memory has none.
    /// With the cargo feature `analytics`, a background build of the DuckDB copy reads on one
    /// reader connection for its whole length: with 0 readers no automatic build starts (reads stay
    /// on SQLite; a forced read builds the copy on the call), and with 1 reader that reader is
    /// lent to the build, so reads that need a reader wait for it or run on the writer.
    pub readers: usize,
    /// A check made while statements run, which can stop them ([`Progress`]).
    pub progress: Option<Progress>,
    /// A vector search with a filter compares the 8-bit code of every row that the filter selects,
    /// when they are this many or fewer, and walks the graph of the index otherwise, which misses
    /// more of them. In an index of more than a million rows the number grows with the root of the
    /// rows: ten times the rows, 3.2 times the number. A search without a filter walks the graph
    /// whenever there is one. The default is 40,000.
    pub search_scan_up_to: i64,
    /// How many of the candidates that the graph finds a vector search rescores, that is, reads
    /// from the table and ranks by their vectors. `None`, the default: candidates are read, the
    /// nearest by their codes first, until the next ones stop changing the answer. `Some(0)`:
    /// off, the codes pick the `k` rows, and only those are read, for their distances. `Some(n)`:
    /// `n * k` candidates, with no early stop, and the walk of the index is made long enough to
    /// return them; under a selective filter it can find fewer. A search that compares every
    /// row, as one does where `n * k` is a quarter of the rows or more, is exact.
    /// Added in 0.12.0.
    pub search_oversampling: Option<u32>,
    /// A file that HumemDB creates keeps an 8-byte checksum on every page, and every page read
    /// from the file is verified; a page that fails is [`Error::Corrupt`] and never an answer
    /// (#343). `false` creates a file without them. A file that exists is opened as it is: see
    /// [`Database::enable_checksums`].
    pub checksums: bool,
    /// What a commit promises on a file after a power cut ([`Durability`]); relaxed by default
    /// (#434). A database in memory has no file to lose.
    pub durability: Durability,
    /// Allow Cypher writes that use labels, relationship types, and properties that nobody
    /// declared (#752). They go to two tables that HumemDB owns, made when the database is
    /// opened with this on. Off by default: such a write is refused.
    pub open_graph: bool,
    /// Keep a DuckDB copy and run a read on it when that pays (cargo feature `analytics`; without it there is no
    /// DuckDB whatever this says). On by default. With it off every read runs on SQLite, no copy is built, DuckDB is
    /// never started, and opening a file that has a copy's triggers and change log drops them (only a build with the
    /// feature does: one without it leaves them as they are). From 0.7.0.
    pub duckdb: bool,
    /// The most memory, in bytes, that DuckDB takes for the analytical copy; `None` is DuckDB's
    /// own default, 80% of the machine's memory. SQLite's memory is not counted. Added in 0.9.0.
    pub duckdb_memory: Option<u64>,
    /// For a database that callers who are not trusted send statements to: every connection
    /// refuses `ATTACH`, `DETACH`, `VACUUM`, loading extensions, temporary tables, views, and
    /// triggers, and every PRAGMA outside a short list ([`Error::Forbidden`]), so that no
    /// statement reaches another file or changes what other callers see. SQLite's authorizer
    /// decides, not the text. The tables that a full-text index keeps its data in take no direct
    /// write, and a value or a stored row has at most 128 MiB in SQLite. Off by default. Added in 0.9.0.
    pub restricted: bool,
}

/// What a commit promises about a power cut or an operating system crash, the two classes of
/// MMDBBench (#17). A process crash loses no acknowledged commit in either class: the write-ahead
/// log is in the operating system's cache by then. A file is never corrupt by a power cut in
/// either class. A reader sees the same rows in both. The default is relaxed (#434), what
/// established SQLite users set for a file in WAL mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Durability {
    /// `synchronous=FULL`, and `fullfsync=ON` on macOS: a commit returns after the log is on the
    /// device, so nothing acknowledged is lost as far as the device honours the sync. About 1
    /// sync per commit; the median commit took 0.2 to 0.3 ms on a runner disk (#17). An explicit
    /// setting.
    Strict,
    /// `synchronous=NORMAL`, the default: the log is synced at a checkpoint and not at each
    /// commit, so a power cut or an operating system crash may lose the commits since the last
    /// sync of the log, and the file is never corrupt by it. A process crash loses nothing. The
    /// median commit took 0.011 ms on the same disk (#17).
    #[default]
    Relaxed,
}

impl Durability {
    /// `"strict"` or `"relaxed"`, as the Python binding writes it.
    pub fn name(self) -> &'static str {
        match self {
            Durability::Strict => "strict",
            Durability::Relaxed => "relaxed",
        }
    }

    /// The SQLite statements that set it on a connection to a file.
    fn pragmas(self) -> &'static str {
        match self {
            Durability::Strict if cfg!(target_os = "macos") => {
                "PRAGMA synchronous = FULL; PRAGMA fullfsync = ON; PRAGMA checkpoint_fullfsync = ON"
            }
            Durability::Strict => "PRAGMA synchronous = FULL",
            Durability::Relaxed => "PRAGMA synchronous = NORMAL",
        }
    }
}

impl Default for Options {
    fn default() -> Self {
        Options {
            cache_entries: 256,
            mapping: None,
            readers: 4,
            progress: None,
            search_scan_up_to: humemdb_vector::COMPARE_UP_TO as i64,
            search_oversampling: None,
            checksums: true,
            durability: Durability::Relaxed,
            open_graph: false,
            duckdb: true,
            duckdb_memory: None,
            restricted: false,
        }
    }
}

impl Options {
    /// These options, with a filtered vector search that compares the code of every row where the
    /// filter selects `rows` or fewer, and walks the graph of the index for more.
    #[must_use]
    pub fn with_search_scan_up_to(mut self, rows: i64) -> Options {
        self.search_scan_up_to = rows;
        self
    }

    /// These options, with another number of rescored candidates for each row of a vector search
    /// ([`Options::search_oversampling`]).
    #[must_use]
    pub fn with_search_oversampling(mut self, per_row: Option<u32>) -> Options {
        self.search_oversampling = per_row;
        self
    }

    /// `search_scan_up_to` and `search_oversampling` as the vector index takes them.
    fn tuning(&self) -> Tuning {
        Tuning {
            compare_up_to: usize::try_from(self.search_scan_up_to.max(0)).unwrap_or(usize::MAX),
            oversampling: self
                .search_oversampling
                .map(|n| usize::try_from(n).unwrap_or(usize::MAX)),
            ..Tuning::default()
        }
    }

    /// These options, with page checksums on or off for a file that HumemDB creates.
    #[must_use]
    pub fn with_checksums(mut self, on: bool) -> Options {
        self.checksums = on;
        self
    }

    /// These options, with the open graph on or off (see [`Options::open_graph`]).
    #[must_use]
    pub fn with_open_graph(mut self, on: bool) -> Options {
        self.open_graph = on;
        self
    }

    /// These options, with the DuckDB copy on or off (see [`Options::duckdb`]).
    #[must_use]
    pub fn with_duckdb(mut self, on: bool) -> Options {
        self.duckdb = on;
        self
    }

    /// These options, with this durability class for a file ([`Durability`]).
    #[must_use]
    pub fn with_durability(mut self, durability: Durability) -> Options {
        self.durability = durability;
        self
    }

    /// The defaults, with this declared mapping.
    pub fn with_mapping(mapping: Mapping) -> Options {
        Options {
            mapping: Some(mapping),
            ..Options::default()
        }
    }
}

/// What a Cypher statement would do, as [`Database::explain`] compiles it. Nothing was run, so
/// nothing was written and no value of a parameter was read: only their names and types.
#[derive(Debug, Clone, PartialEq, Default)]
#[non_exhaustive]
pub struct Explain {
    /// `read`, `write`, or `schema`.
    pub access: String,
    /// The parameters the statement reads, sorted. `date()`, `datetime()`, `localdatetime()`, and
    /// `timestamp()` are not among them: the runner reads the clock.
    pub parameters: Vec<String>,
    /// The name and the Cypher type of each column of the result.
    pub columns: Vec<(String, String)>,
    /// The program, step by step, in the order it runs.
    pub steps: Vec<ExplainStep>,
    /// What the result's notices would say that the compiler and the catalog know before the
    /// statement runs: names that the mapping does not have, column defaults that show as
    /// properties, and the `ON DELETE` actions of tables outside the graph that a delete may
    /// start (their work is not part of the statement).
    pub notices: Vec<String>,
    /// The full-text indexes the statement searches, one line each, such as `fulltext index
    /// notes_text (tokenizer porter unicode61)`: the tokenizer, read from the catalog, decides
    /// which words match (`porter` stems `running` to `run`, `trigram` does not).
    pub searches: Vec<String>,
}

/// One step of an [`Explain`].
#[derive(Debug, Clone, PartialEq, Default)]
#[non_exhaustive]
pub struct ExplainStep {
    /// `query`, `choose` (the plan of a filtered vector search that the rows selected pick), `execute`, `check`, `guard`, `notice`, `create`, `set`, `merge`, or `delete`.
    pub kind: String,
    /// For a write: the tables it changes.
    pub tables: Vec<String>,
    /// The SQL of the step, where it is one statement or a few (`delete` joins its statements
    /// with `;`). A `create`, `set`, or `merge` writes row by row with statements that depend
    /// on the held rows, and has none here.
    pub sql: Option<String>,
    /// The names of the parameters its SQL binds.
    pub parameters: Vec<String>,
}

/// One database: a file, or a database in memory that lives as long as a clone of this handle.
/// Cheap to clone and shared between threads. It owns the one writer connection and a pool of
/// read-only connections; callers never get a SQLite connection.
#[derive(Clone)]
pub struct Database {
    shared: Arc<Shared>,
}

struct Shared {
    /// The file, or the `memdb` URI of a database in memory.
    target: String,
    path: Option<PathBuf>,
    /// The file that the first connection opened: every later connection of the pool opens
    /// the path without creating it and refuses another file there.
    file_id: OnceLock<FileId>,
    declared: Option<Mapping>,
    /// This connection may write names that are not declared (#752).
    open_graph: bool,
    /// [`Options::duckdb`].
    duckdb: bool,
    programs: Mutex<Cache>,
    mapping: Mutex<Option<(MappingVersion, Arc<Mapping>)>>,
    /// The notice of an inferred mapping that lacks traversal indexes (#510), told once.
    traversal: Mutex<TraversalNotice>,
    /// Whether `traversal` holds a notice that no statement has carried yet.
    traversal_pending: AtomicBool,
    /// The names that the mapping last read, by any connection, says the open graph could hold
    /// rows of under a declared label or type ([`catalog::watched`]), and a count that changes
    /// with them, so that a connection that has not read the mapping itself watches them too.
    watched: Mutex<Vec<(bool, String)>>,
    watched_gen: AtomicU64,
    /// Version of the index estimates read into the shared Cypher mapping.
    statistics_gen: AtomicU64,
    /// The single writer: a pool of at most one connection.
    writer: Pool,
    readers: Pool,
    /// The read-only connections of the read-only transactions ([`Database::begin_read`]): apart
    /// from `readers`, so that a block that lasts never leaves a read waiting for a reader.
    snapshots: Pool,
    /// The transaction block that holds the writer: a call on the `Database` from its thread
    /// that needs the writer would wait for itself.
    holder: Mutex<Option<Hold>>,
    /// The number of the next transaction block.
    blocks: AtomicU64,
    /// The first thread that ran a statement on this handle (a number from [`thread_token`]),
    /// 0 before any (#713).
    first_thread: AtomicU64,
    /// A second thread ran a statement: set for good, and reads leave the writer.
    shared_by_threads: AtomicBool,
    /// The writer's `foreign_keys` setting, which every connection takes before it runs (#176).
    foreign_keys: AtomicBool,
    /// The analytical copy this process has open (#22).
    #[cfg(feature = "analytics")]
    analytics: analytics::State,
    /// The savings that the copy would have given if it had been fresh (`worth.rs`, #688).
    #[cfg(feature = "analytics")]
    missed: worth::Missed,
    /// The texts that the automatic choice has judged, and the ones it remembers as staying on SQLite (#616).
    #[cfg(feature = "analytics")]
    judged: routing::Memo,
    /// A database in memory lives while a connection to it is open: this one.
    _keep: Option<Mutex<rusqlite::Connection>>,
    /// What [`Database::keep_until_closed`] was given. The last field, so that it is dropped after every
    /// connection above is closed.
    held: OnceLock<Arc<dyn std::any::Any + Send + Sync>>,
}

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database")
            .field("target", &self.shared.target)
            .field("readers", &self.shared.readers.max)
            .finish_non_exhaustive()
    }
}

/// What is told of the traversal indexes of an inferred mapping (#510): the notice that waits for
/// the next statement, and the one told last, so that one mapping gives one notice.
#[derive(Default)]
struct TraversalNotice {
    pending: Option<String>,
    told: Option<String>,
}

/// A number for the calling thread, from 1, the same for the life of the thread.
fn thread_token() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    thread_local! {
        static TOKEN: u64 = NEXT.fetch_add(1, Ordering::Relaxed);
    }
    TOKEN.with(|t| *t)
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The locks of this library that all databases of the process share, from [`lock_for_fork`].
#[doc(hidden)]
pub struct ForkLocks {
    #[cfg(feature = "analytics")]
    _copy_threads: MutexGuard<'static, Vec<std::sync::Arc<copy_life::Live>>>,
    /// Comes after the list above: the order is at [`exact_sum`]'s lock.
    #[cfg(feature = "analytics")]
    _duckdb: exact_sum::ForkEntry,
    /// A thread that holds it takes none of the others.
    _vectors: humemdb_vector::ForkLock,
    /// Last: the C++ library's, which DuckDB takes under any of the above. Only in a process that has used DuckDB: these
    /// are the locks of every C++ library in it, and one of those may use them in a fork handler of its own.
    #[cfg(all(feature = "analytics", target_os = "linux"))]
    _shared_ptrs: Option<shared_ptr_locks::AllLocks>,
}

/// For a binding whose process calls `fork`: take these locks before it, and drop them after it, in the parent and
/// in the child, with no other call of this library on the thread in between (from `pthread_atfork`'s handlers,
/// say). A child that inherits one locked by a thread it does not have waits for it for ever.
#[doc(hidden)]
pub fn lock_for_fork() -> ForkLocks {
    #[cfg(feature = "analytics")]
    let _copy_threads = copy_life::lock_list();
    #[cfg(feature = "analytics")]
    let _duckdb = exact_sum::fork_entry();
    ForkLocks {
        _vectors: humemdb_vector::lock_for_fork(),
        #[cfg(all(feature = "analytics", target_os = "linux"))]
        _shared_ptrs: _duckdb.then(shared_ptr_locks::lock_all),
        #[cfg(feature = "analytics")]
        _copy_threads,
        #[cfg(feature = "analytics")]
        _duckdb,
    }
}

/// For a binding whose process calls `fork`, when it is loaded: run the library's one-time set up now. A child
/// forked while another thread is inside one of these inherits it unfinished and waits for it for ever (#866), and no
/// lock of [`lock_for_fork`] covers them. What fails here fails again, with its error, at the first open.
#[doc(hidden)]
pub fn init_for_fork() {
    let _ = check_floor().and_then(|()| register_cksumvfs());
    #[cfg(feature = "analytics")]
    {
        std::sync::LazyLock::force(&analytics::STATE_ROW);
        routing::shadow_mode();
    }
}

static CONFIGURED: std::sync::Once = std::sync::Once::new();

/// Whether this library has set SQLite up, which is when a first database was opened, or at [`init_for_fork`]:
/// before that, SQLite has not started and has no mutex that a thread could hold.
pub fn sqlite_started() -> bool {
    CONFIGURED.is_completed()
}

/// Set SQLite up once, before its first use (a later `sqlite3_config` is refused, so it is a
/// no-op in a process whose SQLite already runs). Memory statistics off: with them SQLite takes
/// one global mutex on every allocation, and a child of `os.fork()` inherits that mutex locked
/// when another thread of the parent was allocating at the fork, so that its first `connect()`
/// waited for ever. Nothing here reads the statistics.
#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
fn configure_sqlite() {
    CONFIGURED.call_once(|| {
        // SAFETY: `sqlite3_config` takes the option and its int argument; called before the
        // first connection of this process, as SQLite requires, or refused with an error code.
        let _ = unsafe {
            rusqlite::ffi::sqlite3_config(
                rusqlite::ffi::SQLITE_CONFIG_MEMSTATUS,
                0 as std::ffi::c_int,
            )
        };
    });
}

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
fn configure_sqlite() {}

pub use fileid::{FileId, file_identity, replaced as file_replaced};

fn check_floor() -> Result<()> {
    configure_sqlite();
    if rusqlite::version_number() < SQLITE_FLOOR {
        return Err(Error::SqliteTooOld {
            version: rusqlite::version().to_owned(),
        });
    }
    Ok(())
}

/// What the first word of a SQL text says about the statement, read once per call: every call
/// asks, and the text of a trivial one is a few bytes (#161).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    /// `SELECT`, `WITH`, or `VALUES`: a query that a read-only connection can answer when SQLite
    /// says the statement does not write ([`rusqlite::Statement::readonly`]). A `PRAGMA` is not
    /// one: it may set the connection.
    Read,
    /// `INSERT`, `UPDATE`, `DELETE`, or `REPLACE`, the statements whose changed rows
    /// [`Rows::changes`] counts (as Python's `sqlite3` counts them).
    Change,
    Other,
}

/// `text` without the byte-order mark it may start with, as a file read as text can (#1031).
/// SQLite reads one as a blank, but the code that reads a first word, and Cypher, do not: the
/// public entries that take a SQL or Cypher text drop it with this, before anything reads the
/// text. For the Python package too; not part of the API.
#[doc(hidden)]
pub fn without_mark(text: &str) -> &str {
    text.strip_prefix('\u{feff}').unwrap_or(text)
}

/// `sql` without a byte-order mark at its start, and with pgvector's distance operators (`<=>`,
/// `<->`, `<#>`) rewritten to `vector_distance`, or the refusal that names the fix (#566).
fn pgvector(sql: &str) -> Result<std::borrow::Cow<'_, str>> {
    // SQLite reads a text up to its first NUL and drops the rest: a statement would run cut short
    if sql.contains('\0') {
        return Err(Error::Misuse(crate::Message::with_fix(
            "the SQL text contains a NUL character: ",
            "remove it (SQLite would read the text only \
             up to it)",
        )));
    }
    let sql = without_mark(sql);
    vector_sql::duckdb_join_hint(sql).map_err(Error::Misuse)?;
    vector_sql::pgvector_operators(sql).map_err(Error::Misuse)
}

/// The statement from its first word on, past blanks and comments.
fn after_comments(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        sql = if let Some(line) = sql.strip_prefix("--") {
            line.split_once('\n').map_or("", |(_, rest)| rest)
        } else if let Some(block) = sql.strip_prefix("/*") {
            block.split_once("*/").map_or("", |(_, rest)| rest)
        } else {
            return sql;
        };
    }
}

/// The [`Kind`] of a text: its first word (ASCII letters, after white space), ignoring case. It
/// allocates nothing and looks at the word once.
fn sql_kind(sql: &str) -> Kind {
    let sql = sql.trim_start().as_bytes();
    let len = sql.iter().take_while(|c| c.is_ascii_alphabetic()).count();
    if !(4..=7).contains(&len) {
        return Kind::Other;
    }
    let mut word = [0u8; 7];
    for (to, from) in word.iter_mut().zip(&sql[..len]) {
        *to = from.to_ascii_lowercase();
    }
    match &word[..len] {
        b"select" | b"with" | b"values" => Kind::Read,
        b"insert" | b"update" | b"delete" | b"replace" => Kind::Change,
        _ => Kind::Other,
    }
}

impl Database {
    /// Open the file, creating it when it does not exist, in WAL mode with foreign keys on. The
    /// writer opens now; the readers open when reads first need them.
    ///
    /// The name is a path, never a SQLite URI: a name that starts with `file:` is refused with
    /// [`Error::Open`] (#179), since SQLite would read it as a URI, open another file than
    /// the path says, and take its parameters (`?mode=ro`, `?vfs=`). Pass the plain path.
    pub fn open(path: impl AsRef<Path>) -> Result<Database> {
        Database::open_with(path, Options::default())
    }

    /// A new database in memory, gone when the last clone of the handle is dropped. Its
    /// journal stays in memory (no WAL), and every call runs on the writer.
    pub fn open_in_memory() -> Result<Database> {
        Database::open_in_memory_with(Options::default())
    }

    pub fn open_with(path: impl AsRef<Path>, options: Options) -> Result<Database> {
        check_floor()?;
        if options.duckdb_memory == Some(0) {
            return Err(Error::Misuse(Message::with_fix(
                "duckdb_memory is 0 bytes: ",
                "leave it out for DuckDB's own limit, or give a number of bytes",
            )));
        }
        let path = path.as_ref().to_path_buf();
        let target = path
            .to_str()
            .ok_or_else(|| Error::Open(format!("{} is not UTF-8", path.display()).into()))?
            .to_owned();
        refuse_uri(&target)?;
        // made absolute once: the pool opens more connections later, and a program that changes
        // its working folder in between must not move the database
        let path = std::path::absolute(&path).unwrap_or(path);
        let target = path
            .to_str()
            .ok_or_else(|| Error::Open(format!("{} is not UTF-8", path.display()).into()))?
            .to_owned();
        let open_graph = options.open_graph;
        let db = Database::new(target, Some(path), None, options);
        // usually the main thread, whose end is the end of the process (#777)
        #[cfg(feature = "analytics")]
        copy_life::watch_end();
        // open the writer: it sets the file up (WAL is kept in the file)
        drop(db.writer_lease()?);
        if open_graph {
            // not a caller's statement: the thread that runs the first one is not this one's
            let lease = db.writer_lease()?;
            lease.execute_batch_with(&db.shared, humemdb_cypher::open_graph::DDL)?;
        }
        // a failure leaves the log as it is, and the database opens all the same
        #[cfg(feature = "analytics")]
        let _ = db.drop_stray_capture();
        // another handle can grow the log before the caller's first call, which measures it again (#849)
        #[cfg(feature = "analytics")]
        db.writer_lease()?.log_limit.set(NOT_MEASURED);
        Ok(db)
    }

    /// Whether the file keeps and verifies a checksum on each page (#343): true for a file that
    /// HumemDB created with the default [`Options`]. A database in memory has none.
    pub fn checksums(&self) -> Result<bool> {
        let conn = self.writer()?;
        // no row at all: the checksum VFS is not under this connection
        let on: rusqlite::Result<String> =
            conn.conn
                .query_row("PRAGMA checksum_verification", [], |r| r.get(0));
        match on {
            Ok(v) => Ok(v == "1"),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Give a file that has no page checksums (created before them, or with
    /// [`Options::with_checksums`] off) a checksum on every page, as the file of a new
    /// database has: set the reserved bytes of each page to 8 and `VACUUM`, which rewrites the
    /// file, so it needs room for a second copy, and the call takes a while on a large file. Run
    /// it with no other statement running on this `Database`: every connection is closed and
    /// opened again afterwards. Other programs that write the file must keep the checksums too (see
    /// the page "Other SQLite programs" of the documentation). A file that already has them is
    /// left alone.
    pub fn enable_checksums(&self) -> Result<()> {
        if self.shared.path.is_none() {
            return Err(Error::Misuse(
                "a database in memory has no file to put checksums in".into(),
            ));
        }
        if self.checksums()? {
            return Ok(());
        }
        {
            let conn = self.writer()?;
            set_reserve_bytes(&conn.conn, 8)?;
            conn.own(|| conn.conn.execute_batch("VACUUM"))?;
        }
        self.shared.writer.drain();
        self.shared.readers.drain();
        self.shared.snapshots.drain();
        if !self.checksums()? {
            return Err(Error::Open(
                "the file has no checksums after VACUUM: it was rewritten with another page \
                 size or its reserved bytes did not change"
                    .into(),
            ));
        }
        Ok(())
    }

    pub fn open_in_memory_with(options: Options) -> Result<Database> {
        check_floor()?;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        // a memdb database whose name starts with '/' is shared by the connections of this
        // process that open the same name, with SQLite's ordinary locking
        let target = format!(
            "file:/humemdb-{}-{}?vfs=memdb",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let keep = open_sqlite(
            &target,
            false,
            false,
            false,
            Durability::default(),
            options.tuning(),
        )?;
        let open_graph = options.open_graph;
        let db = Database::new(target, None, Some(keep), options);
        drop(db.writer_lease()?);
        if open_graph {
            // not a caller's statement: the thread that runs the first one is not this one's
            let lease = db.writer_lease()?;
            lease.execute_batch_with(&db.shared, humemdb_cypher::open_graph::DDL)?;
        }
        Ok(db)
    }

    fn new(
        target: String,
        path: Option<PathBuf>,
        keep: Option<rusqlite::Connection>,
        options: Options,
    ) -> Database {
        #[cfg(feature = "analytics")]
        let options = {
            let mut o = options;
            o.progress = o.progress.map(noting_stops);
            o
        };
        // in memory there is no WAL, so a reader would wait on the writer's lock: none
        let readers = if path.is_some() { options.readers } else { 0 };
        let tuning = options.tuning();
        Database {
            shared: Arc::new(Shared {
                target,
                path,
                file_id: OnceLock::new(),
                declared: options.mapping,
                open_graph: options.open_graph,
                duckdb: options.duckdb,
                traversal: Mutex::new(TraversalNotice::default()),
                traversal_pending: AtomicBool::new(false),
                watched: Mutex::new(Vec::new()),
                watched_gen: AtomicU64::new(0),
                statistics_gen: AtomicU64::new(0),
                programs: Mutex::new(Cache::new(options.cache_entries)),
                mapping: Mutex::new(None),
                writer: Pool::new(
                    1,
                    false,
                    options.progress.clone(),
                    options.checksums,
                    options.durability,
                    tuning,
                    options.restricted,
                ),
                readers: Pool::new(
                    readers,
                    true,
                    options.progress.clone(),
                    options.checksums,
                    options.durability,
                    tuning,
                    options.restricted,
                ),
                snapshots: Pool {
                    // as many blocks at once as wanted, and no more kept idle than readers
                    keep: readers,
                    ..Pool::new(
                        usize::MAX,
                        true,
                        options.progress,
                        options.checksums,
                        options.durability,
                        tuning,
                        options.restricted,
                    )
                },
                holder: Mutex::new(None),
                blocks: AtomicU64::new(0),
                first_thread: AtomicU64::new(0),
                shared_by_threads: AtomicBool::new(false),
                foreign_keys: AtomicBool::new(true),
                #[cfg(feature = "analytics")]
                analytics: analytics::State::with_memory(options.duckdb_memory),
                #[cfg(feature = "analytics")]
                missed: worth::Missed::default(),
                #[cfg(feature = "analytics")]
                judged: routing::Memo::default(),
                _keep: keep.map(Mutex::new),
                held: OnceLock::new(),
            }),
        }
    }

    /// The identity (device and inode, or the platform's equivalent) of the file as it was
    /// opened, `None` in memory.
    pub fn file_id(&self) -> Option<FileId> {
        self.shared.file_id.get().copied()
    }

    /// The file, or `None` in memory.
    pub fn path(&self) -> Option<&Path> {
        self.shared.path.as_deref()
    }

    /// Run one SQL statement that returns no rows, on the writer, as its own transaction; the
    /// number of rows it changed.
    ///
    /// A PRAGMA runs on the writer and sets its connection only (`cache_size`, for example),
    /// with these exceptions (#176): `foreign_keys` is taken by every connection of the
    /// `Database` before its next statement, since it changes what a query means; and
    /// `query_only` on, `locking_mode = EXCLUSIVE`, and on a file a `journal_mode` other than
    /// WAL fail with [`Error::Misuse`], since they would break the one writer beside read-only
    /// connections. The same holds in [`Database::execute_batch`], [`Database::query`], and a
    /// block.
    pub fn execute(&self, sql: &str, params: &[Value]) -> Result<usize> {
        let sql = &*pgvector(sql)?;
        self.on_writer(|c| c.execute_with(&self.shared, sql, params))
    }

    /// Run SQL statements separated by semicolons, without parameters, on the writer. A
    /// transaction the text begins must end in the same text.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        let sql = &*pgvector(sql)?;
        self.on_writer(|c| c.execute_batch_with(&self.shared, sql))
    }

    /// Run one SQL query; its rows as SQLite stored them. A `SELECT`, `WITH`, or `VALUES` that
    /// does not write runs on a reader and sees the last commit; any other statement runs on
    /// the writer as its own transaction.
    ///
    /// A read runs on the writer instead when a reader would answer it differently (#176):
    /// while the writer's connection has temp tables, views, triggers, or indexes, or attached
    /// databases (from the statement that creates one until none is left), and when the
    /// statement calls `last_insert_rowid()`, `changes()`, or `total_changes()`. So a read
    /// answers on a file as it does in memory, where every call runs on the writer. From the
    /// thread inside a block, such a read fails with [`Error::Misuse`]: run it in the block.
    ///
    /// With the cargo feature `analytics` a read may run on the DuckDB copy instead, when its
    /// answer is certain to be SQLite's and the predicted saving of that read is larger than the wait to catch
    /// up with the changes pending (a read never waits for a catch-up it does not repay: the savings it misses add up, and when they pass
    /// the wait the catch-up runs in the background); the caller never names an engine. `Database::query_routed`
    /// says which engine ran and why.
    pub fn query(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        #[cfg(feature = "analytics")]
        if self.shared.duckdb {
            return Ok(self.query_routed(sql, params)?.rows);
        }
        self.query_sqlite(sql, params)
    }

    /// Run one SQL query that can never write: a `SELECT`, `WITH`, or `VALUES` that only
    /// reads, `EXPLAIN QUERY PLAN` of one, or a PRAGMA that only reads. Anything else is
    /// [`Error::ReadOnly`] and does not run. `last_insert_rowid()`, `changes()`, and
    /// `total_changes()` are asked of the connection that writes. Several reads that must see one
    /// state go in a [read-only transaction](Database::read_transaction), which takes neither
    /// these three nor a PRAGMA. As [`Database::query`], it may run on the DuckDB copy, which
    /// HumemDB then may make or bring up to date: that writes tables of its own, never the caller's.
    /// Added in 0.9.0.
    pub fn read(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        #[cfg(feature = "analytics")]
        if self.shared.duckdb && sql_kind(after_comments(sql)) == Kind::Read {
            return Ok(self.route(sql, params, true, true)?.rows);
        }
        self.read_sqlite(sql, params)
    }

    /// [`Database::read`] on SQLite.
    pub(crate) fn read_sqlite(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        let sql = &*pgvector(sql)?;
        let start = after_comments(sql);
        if first_word(sql).as_deref() == Some("PRAGMA") {
            // one that describes the schema or checks the file says the same on every
            // connection; a setting is each connection's own, so the writer is asked
            let name = pragma_name(start);
            if PRAGMAS_WITH_ARGUMENT[..10]
                .iter()
                .any(|p| name.eq_ignore_ascii_case(p))
            {
                return self.on_read_connection(|c| c.read_harmless(sql, params));
            }
            return self.on_writer(|c| c.without_writes(|| c.read_harmless(sql, params)));
        }
        // refused by its first word, without waiting for a connection
        if sql_kind(start) != Kind::Read
            && !explains_a_read(start)
            && first_word(sql).is_some_and(|w| STATEMENT_WORDS.contains(&w.as_str()))
        {
            return Err(read_only_refusal());
        }
        let mut own_state = false;
        let read = self.on_read_connection(|conn| {
            // what a vector index is, and the search in it, are read in one state; the pool ends
            // the transaction as it takes the connection back
            if !conn.writer && vector_sql::mentions(sql) {
                conn.conn.execute_batch("BEGIN")?;
            }
            conn.seen.state.store(false, Ordering::Relaxed);
            let read = Transaction {
                conn,
                shared: &self.shared,
            }
            .read(sql, params);
            own_state = read.is_err()
                && (sql_kind(start) == Kind::Read || explains_a_read(start))
                && conn.seen.state.load(Ordering::Relaxed);
            read
        });
        // changes() and last_insert_rowid() are the writer's: a reader has none of its own
        if own_state {
            return self.on_writer(|c| c.without_writes(|| c.read_harmless(sql, params)));
        }
        read
    }

    /// Run one Cypher statement that can never write: a statement that would is
    /// [`Error::ReadOnly`] and does not run. Added in 0.9.0.
    pub fn read_cypher(&self, query: &str, params: &[(&str, Value)]) -> Result<Rows> {
        self.cypher_as(query, params, true)
    }

    /// Run `f` on a connection for a read: a reader, which cannot write, or the writer when a
    /// reader would answer otherwise (a database in memory, temporary objects), with writes
    /// switched off around `f`.
    fn on_read_connection<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        if !self.writer_has_local()
            && !self.writer_has_counter()
            && let Some(reader) = self.reader()?
        {
            return f(&reader);
        }
        self.on_writer(|c| c.without_writes(|| f(c)))
    }

    /// [`Database::query`] on SQLite, whatever the features.
    pub(crate) fn query_sqlite(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        // PostgreSQL's vector operators become SQLite's form on every SQLite path (#611)
        let sql = &*pgvector(sql)?;
        let kind = sql_kind(sql);
        let vector = vector_sql::mentions(sql);
        let plain_read =
            kind == Kind::Read && !vector && !self.writer_has_local() && !self.writer_has_counter();
        // A vector search written as SQL runs on a reader once a second thread uses the handle, as
        // `Database::read` runs it: on the writer, the searches of all threads would wait in turn
        // (#1318). One thread alone keeps the writer and its warm cache.
        if vector
            && sql_kind(after_comments(sql)) == Kind::Read
            && !self.solo()
            && !self.writer_has_local()
            && !self.writer_has_counter()
            && let Some(reader) = self.reader()?
            && let Some(found) = reader.search_on_reader(&self.shared, sql, params)?
        {
            return Ok(found);
        }
        // While one thread uses the handle, its idle writer answers a plain read (#713). Every
        // commit empties the page cache of a reader (SQLite drops what it cached when another
        // connection committed), so a reader reads its pages again from the log and the file and
        // checks each page's checksum, while the writer's cache holds what it wrote and read.
        // The read is checked as on a reader: a statement that is not read only, or that reads
        // the connection's own state, is run as a statement of the writer, as it always was.
        // (not with a time limit, which the wait for a connection looks at)
        if plain_read
            && !limits::timed()
            && self.solo()
            && let Some(conn) = self.shared.writer.try_get()
        {
            conn.take_settings(&self.shared)?;
            // SQLite considers SELECT from pragma_optimize read-only even
            // when the virtual table runs ANALYZE while stepping the query.
            let result = conn.read_checked(sql, kind, params);
            conn.publish_statistics(&self.shared);
            if let Some(found) = result? {
                return Ok(found);
            }
            return self.finish_on_writer(conn, |c| c.query_with(&self.shared, sql, kind, params));
        }
        if plain_read
            && let Some(reader) = self.reader()?
            && let Some(found) = reader.read_checked(sql, kind, params)?
        {
            return Ok(found);
        }
        self.on_writer(|c| c.query_with(&self.shared, sql, kind, params))
    }

    /// The declared type of each column of a SQL statement in its table (SQLite's
    /// `sqlite3_column_decltype`), `None` for an expression: the statement is prepared and not
    /// run. [`Rows`] does not carry them, since reading them took more than the rest of a
    /// lookup (#161).
    pub fn declared_types(&self, sql: &str) -> Result<Vec<Option<String>>> {
        let sql = &*pgvector(sql)?;
        if sql_kind(sql) == Kind::Read
            && !self.writer_has_local()
            && !self.writer_has_counter()
            && let Some(reader) = self.reader()?
        {
            return reader.declared_types(sql);
        }
        self.on_writer(|c| c.declared_types(sql))
    }

    /// The graph mapping now in force, written as the standard `CREATE PROPERTY GRAPH` (#444):
    /// the mapping inferred from the tables, with the graph that a `CREATE PROPERTY GRAPH`
    /// statement stored on top, so an agent reads what Cypher will see and can run the text back
    /// to pin it. The name is the stored graph's, or `inferred` when none is stored.
    pub fn property_graph(&self) -> Result<String> {
        self.on_writer(|c| c.property_graph_ddl(&self.shared))
    }

    /// Run one Cypher statement, a read, a write (`CREATE` of nodes), or a schema command,
    /// with its parameters by name, as its own transaction. A write takes the write lock
    /// before it reads (`BEGIN IMMEDIATE`), and leaves the graph Neo4j would or changes
    /// nothing ([`Rows::counters`]). A parameter has the Cypher type of its [`Value`]: pass a date or a
    /// datetime as [`Value::Date`] or [`Value::DateTime`] to compare it with a mapped date or
    /// datetime column, since [`Value::Text`] is a string, which never equals one. It compiles with `humemdb-cypher` against the mapping read from the
    /// database; a read runs on a reader, a write and a schema command on the writer. A read
    /// runs on the writer while its connection has temp objects or attached databases, as [`Database::query`].
    pub fn cypher(&self, query: &str, params: &[(&str, Value)]) -> Result<Rows> {
        self.cypher_as(query, params, false)
    }

    /// [`Database::cypher`], or with `read` [`Database::read_cypher`].
    fn cypher_as(&self, query: &str, params: &[(&str, Value)], read: bool) -> Result<Rows> {
        let query = without_mark(query);
        let sh = &*self.shared;
        let mut prior = None;
        #[cfg(feature = "analytics")]
        let mut heavy = None;
        // the read starts here: what a statement before it noted on this thread is not its own
        #[cfg(feature = "analytics")]
        routing::note(None);
        if !self.writer_has_local()
            && let Some(reader) = self.reader()?
        {
            match reader.cypher(sh, query, params, true, None)? {
                Ran::Rows(rows) => return Ok(rows),
                Ran::NotRead(..) if read => return Err(read_only_refusal()),
                // compiled on the reader: the writer runs it when its mapping is the same
                Ran::NotRead(version, program) => prior = Some((version, program)),
                // the statement for the router is made while the reader is held, and the reader is
                // given back before the router asks for one
                #[cfg(feature = "analytics")]
                Ran::Heavy(version, program) => {
                    let input = reader.route_input(&program, params)?;
                    heavy = Some((version, program, input));
                }
            }
        }
        #[cfg(feature = "analytics")]
        if let Some((version, program, input)) = heavy {
            return Ok(self
                .cypher_heavy(query, params, version, program, input, true)?
                .rows);
        }
        self.on_writer(|c| {
            if !read {
                return c.cypher(sh, query, params, false, prior)?.rows();
            }
            c.without_writes(|| {
                // no router from here: the read runs on this connection, however large
                #[cfg(feature = "analytics")]
                let off = c.route_off.replace(true);
                let ran = c.cypher(sh, query, params, true, None);
                #[cfg(feature = "analytics")]
                c.route_off.set(off);
                match ran? {
                    Ran::NotRead(..) => Err(read_only_refusal()),
                    ran => ran.rows(),
                }
            })
        })
    }

    /// What a Cypher statement would do, without running it: its steps and SQL, the result
    /// columns, and the notices that are known before it runs, among them the `ON DELETE`
    /// actions of tables outside the graph that a delete may start. It reads the catalog and
    /// writes nothing. A statement that cannot run fails as it does in [`Database::cypher`].
    pub fn explain(&self, query: &str, params: &[(&str, Value)]) -> Result<Explain> {
        let query = without_mark(query);
        let sh = &*self.shared;
        self.on_writer(|c| c.explain(sh, query, params))
    }

    /// Run `f` on the writer in one transaction that SQL and Cypher share (`BEGIN IMMEDIATE`):
    /// committed when `f` returns `Ok`, rolled back when it returns `Err` or panics. Other
    /// writes wait for it; reads on the `Database` go on beside it and see the last commit.
    /// Inside `f`, run statements on the [`Transaction`]: a call on the `Database` that needs
    /// the writer fails with [`Error::Misuse`] instead of waiting for itself.
    ///
    /// The transaction is the block's: `BEGIN`, `COMMIT`, `END`, `ROLLBACK` (also
    /// `ROLLBACK TO`), `SAVEPOINT`, and `RELEASE` in SQL run on the [`Transaction`] fail with
    /// [`Error::Misuse`] before they run, and the block goes on (#202). Return `Ok` to commit,
    /// or `Err` to roll back. In a batch, the statements before the refused one have run in the
    /// block, and none after it runs.
    ///
    /// When SQLite rolls the transaction back by itself inside the block (a conflict clause
    /// such as `INSERT OR ROLLBACK`, or an error such as a full disk), the block is over: every
    /// later statement in it returns [`Error::Rollback`] without running, and so does this call
    /// when `f` returns `Ok`. Nothing runs or commits outside the transaction.
    pub fn transaction<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let conn = self.writer()?;
        conn.begin(&self.shared)?;
        // dropped before `conn`, whose drop rolls back a transaction still open
        let _holder = Holder::set(&self.shared);
        let value = f(&Transaction {
            conn: &conn,
            shared: &self.shared,
        })?;
        conn.commit_block(&self.shared)?;
        #[cfg(feature = "analytics")]
        self.note_writes(&conn);
        Ok(value)
    }

    /// Import a CSV, JSON Lines, or JSON array file (#751), in a transaction of its own: all the
    /// rows, or none. See [`ImportOptions`]. The file is read by this call and never by a
    /// statement.
    pub fn import_file(&self, path: impl AsRef<Path>, options: &ImportOptions) -> Result<Imported> {
        let tx = self.begin()?;
        let out = tx.import_file(path, options)?;
        tx.commit()?;
        Ok(out)
    }

    /// Import the contents of a private, seekable file with an explicit format, as one write.
    #[doc(hidden)]
    pub fn import_upload(&self, file: &std::fs::File, options: &ImportOptions) -> Result<Imported> {
        self.transaction(|tx| import::import_upload(tx, file, options))
    }

    /// [`Database::import_file`] of rows that the caller holds in typed columns (the Arrow data
    /// of the Python package, #943).
    #[doc(hidden)]
    pub fn import_rows(
        &self,
        rows: &mut dyn RowSource,
        options: &ImportOptions,
    ) -> Result<Imported> {
        let tx = self.begin()?;
        let out = tx.import_rows(rows, options)?;
        tx.commit()?;
        Ok(out)
    }

    /// Begin a transaction that owns the writer until [`OwnedTransaction::commit`] or
    /// [`OwnedTransaction::rollback`], or until it is dropped, which rolls back: the same
    /// transaction as [`Database::transaction`], for a caller that cannot pass a closure, such as
    /// Python's `with conn.transaction():`. Prefer the closure in Rust. Until it ends, a call on
    /// the `Database` that needs the writer fails with [`Error::Misuse`] on the thread that
    /// holds the transaction: the one that began it, or the last one that ran a statement in
    /// it, since the value may move to another thread. On other threads such a call waits, and
    /// fails with [`Error::Busy`] when the transaction holds the writer for longer than
    /// [`BUSY_TIMEOUT`] of its wait.
    pub fn begin(&self) -> Result<OwnedTransaction> {
        let conn = self.writer()?.into_inner();
        let hold = Hold::new(&self.shared);
        // dropped on an error below, it goes back to the pool
        let tx = OwnedTransaction {
            db: self.clone(),
            conn: Some(conn),
            block: hold.block,
        };
        tx.conn().begin(&self.shared)?;
        *lock(&self.shared.holder) = Some(hold);
        Ok(tx)
    }

    /// Run `f` in one read-only transaction: every SQL and Cypher read in it sees the database as
    /// it was when the block began, also while this or another process commits. It runs on a
    /// read-only connection of its own and never holds the write lock, so writers go on. A write
    /// in it fails with [`Error::ReadOnly`], and every read in it runs on SQLite, not on the DuckDB
    /// copy. While it is open, SQLite cannot restart the WAL file, so a long one lets that file
    /// grow. It needs a database in a file.
    pub fn read_transaction<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let conn = self.read_snapshot()?;
        // the drop of `conn` rolls back, which ends a read
        f(&Transaction {
            conn: &conn,
            shared: &self.shared,
        })
    }

    /// [`Database::read_transaction`] for a caller that cannot pass a closure, such as Python's
    /// `with conn.transaction(read_only=True):`. It ends at [`OwnedTransaction::commit`],
    /// [`OwnedTransaction::rollback`], or its drop.
    pub fn begin_read(&self) -> Result<OwnedTransaction> {
        let conn = self.read_snapshot()?.into_inner();
        Ok(OwnedTransaction {
            db: self.clone(),
            conn: Some(conn),
            // no [`Hold`]: it does not hold the writer
            block: u64::MAX,
        })
    }

    /// A read-only connection in a read transaction that has its snapshot.
    fn read_snapshot(&self) -> Result<Lease<'_>> {
        let sh = &*self.shared;
        if sh.path.is_none() {
            return Err(Error::Misuse(crate::Message::with_fix(
                "a read-only transaction needs a database in a file: a database in memory has no \
                 WAL, so no connection can keep one state while another writes. ",
                "Use a transaction \
                 that can write instead",
            )));
        }
        if self.writer_has_local() {
            return Err(Error::Misuse(crate::Message::with_fix(
                "a read-only transaction runs on a connection of its own, which does not see the \
                 temp tables, views, and attached databases of this handle: ",
                "drop or detach them \
                 first, or use a transaction that can write",
            )));
        }
        self.solo();
        let conn = sh.snapshots.get(&sh.target, true, &sh.file_id, None)?;
        conn.take_settings(sh)?;
        conn.begin_read(sh)?;
        Ok(conn)
    }

    /// The analytical copy's entry point (#22, feature `analytics`), for the tests and the smoke
    /// of the crate only: not part of the API. It runs one DuckDB query, in DuckDB's dialect, over
    /// the copy after bringing it up to date with every committed transaction. Users do not call
    /// it: they write SQLite's dialect, and a later slice routes a query to the copy after
    /// translating it so that it keeps SQLite's meaning (#11, #49).
    #[cfg(feature = "analytics")]
    #[doc(hidden)]
    pub fn analytical_internal(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        self.analytical(sql, params)
    }

    /// Keep `tag` until this database is closed for good: after the last clone is gone (a statement, a
    /// transaction, and a background copy build each hold one) and its SQLite connections are closed. The
    /// Python binding counts the holders of the tag to tell which files a forked child must not open
    /// (#880). Only the first call counts.
    #[doc(hidden)]
    pub fn keep_until_closed(&self, tag: Arc<dyn std::any::Any + Send + Sync>) {
        let _ = self.shared.held.set(tag);
    }

    /// The engine that runs the read `sql` when the DuckDB copy is asked for, "duckdb" or "sqlite", and why: for the
    /// tests of a Python wheel (#839), which is always built with the feature `analytics`; a Rust build may be built without it. Not part of the API.
    #[doc(hidden)]
    pub fn engine_on_copy(&self, sql: &str) -> Result<(&'static str, String)> {
        #[cfg(feature = "analytics")]
        {
            let routed = self.query_on(sql, &[], Engine::DuckDb)?;
            let engine = match routed.engine {
                Engine::DuckDb => "duckdb",
                Engine::Sqlite => "sqlite",
            };
            Ok((engine, routed.reason.into_owned()))
        }
        #[cfg(not(feature = "analytics"))]
        {
            let _ = sql;
            Ok(("sqlite", "this build has no DuckDB".into()))
        }
    }

    /// The counts of the program cache, shared by every clone of the handle.
    pub fn cache_stats(&self) -> CacheStats {
        lock(&self.shared.programs).stats()
    }

    /// Note that the calling thread runs a statement. True while it is the only thread that has
    /// run one on this handle: then the writer is idle whenever a statement starts, and a read
    /// can take its warm page cache (#713). The first statement of a second thread, a read or a
    /// write, ends that for good, so a read never waits for another thread's write, apart from
    /// one read that was running when the second thread first appeared. Opening the handle is
    /// not a statement, and neither is what the thread that builds the DuckDB copy runs: counting
    /// it would send every later read of the caller to a reader for good (#916). A read takes the
    /// writer only when it is idle, so it does not wait for that thread.
    fn solo(&self) -> bool {
        let sh = &*self.shared;
        if sh.shared_by_threads.load(Ordering::Relaxed) {
            return false;
        }
        #[cfg(feature = "analytics")]
        if copy_life::on_worker() {
            return false;
        }
        let me = thread_token();
        let first = sh.first_thread.load(Ordering::Relaxed);
        if first == me
            || (first == 0
                && sh
                    .first_thread
                    .compare_exchange(0, me, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok())
        {
            return true;
        }
        sh.shared_by_threads.store(true, Ordering::Relaxed);
        false
    }

    fn writer(&self) -> Result<Lease<'_>> {
        self.solo();
        self.writer_lease()
    }

    /// [`Database::writer`] for a call that is not a statement of the caller's.
    fn writer_lease(&self) -> Result<Lease<'_>> {
        let sh = &*self.shared;
        self.refuse_in_own_block()?;
        let conn = sh
            .writer
            .get(&sh.target, sh.path.is_some(), &sh.file_id, Some(&sh.holder))?;
        conn.take_settings(sh)?;
        Ok(conn)
    }

    /// [`Database::writer_lease`] for a write of the DuckDB copy, which has the next turn ([`Pool::get_next`]): a
    /// caller that writes again and again would else keep it waiting without end. It waits until `deadline` at most,
    /// and ends early when the caller's check, or the close of the database on the copy's thread, says to stop.
    #[cfg(feature = "analytics")]
    fn writer_next(&self, deadline: Instant) -> Result<Lease<'_>> {
        self.solo();
        let sh = &*self.shared;
        self.refuse_in_own_block()?;
        let stop = || self.copy_wait_stopped();
        let turn = Turn {
            deadline,
            stop: &stop,
        };
        let conn = sh
            .writer
            .get_next(&sh.target, sh.path.is_some(), &sh.file_id, turn)?;
        conn.take_settings(sh)?;
        Ok(conn)
    }

    fn refuse_in_own_block(&self) -> Result<()> {
        if self.shared.held_by_this_thread() {
            return Err(Error::Misuse(crate::Message::with_fix(
                "this thread holds the writer in an open transaction block: ",
                "run the statement \
                 on the block's Transaction",
            )));
        }
        Ok(())
    }

    fn reader(&self) -> Result<Option<Lease<'_>>> {
        self.solo();
        let sh = &*self.shared;
        if sh.readers.max == 0 {
            return Ok(None);
        }
        let conn = sh.readers.get(&sh.target, true, &sh.file_id, None)?;
        conn.take_settings(sh)?;
        Ok(Some(conn))
    }

    /// Whether a statement set `case_sensitive_like` on the writer ([`Seen::case_like`]).
    #[cfg(feature = "analytics")]
    fn writer_has_case_like(&self) -> bool {
        self.shared
            .writer
            .seen
            .as_ref()
            .is_some_and(|s| s.case_like.load(Ordering::Relaxed))
    }

    /// Whether the writer's connection may have temp objects or attached databases, which a
    /// reader does not see.
    fn writer_has_local(&self) -> bool {
        self.shared
            .writer
            .seen
            .as_ref()
            .is_some_and(|s| s.local.load(Ordering::Relaxed))
    }

    /// Whether a reader could answer a SQL read of `sqlite_sequence` otherwise than the writer ([`TEMP_COUNTER`]).
    fn writer_has_counter(&self) -> bool {
        self.shared
            .writer
            .seen
            .as_ref()
            .is_some_and(|s| s.counter.load(Ordering::Relaxed))
    }

    /// Run a call on the writer as its own transaction: a transaction that the call began and
    /// left open is rolled back.
    fn on_writer<T>(&self, run: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let conn = self.writer()?;
        self.finish_on_writer(conn, run)
    }

    /// [`Database::on_writer`] with the next turn ([`Database::writer_next`]).
    #[cfg(feature = "analytics")]
    fn on_writer_next<T>(&self, run: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let conn = self.writer_next(Instant::now() + BUSY_TIMEOUT)?;
        self.finish_on_writer(conn, run)
    }

    /// [`Database::on_writer`] on a writer already taken.
    fn finish_on_writer<T>(
        &self,
        conn: Lease<'_>,
        run: impl FnOnce(&Connection) -> Result<T>,
    ) -> Result<T> {
        let out = run(&conn);
        conn.after_write(&self.shared);
        if conn.in_transaction() {
            // A script can commit ANALYZE before leaving a later BEGIN open.
            let analyzed = conn.seen.analyzed.load(Ordering::Relaxed);
            let undone = conn.rollback();
            if analyzed {
                self.shared.statistics_gen.fetch_add(1, Ordering::Release);
            }
            out?;
            undone?;
            return Err(Error::Misuse(crate::Message::with_fix(
                "the statement began a transaction and did not end it, so it was rolled back: \
                 ",
                "run a transaction with Database::transaction",
            )));
        }
        // outside a transaction only: the log it reads holds what is committed
        #[cfg(feature = "analytics")]
        self.note_writes(&conn);
        out
    }
}

/// The handle of a [`Database::transaction`] block: SQL and Cypher on the writer, inside the
/// block's transaction, which they read and write.
pub struct Transaction<'a> {
    conn: &'a Connection,
    shared: &'a Shared,
}

impl std::fmt::Debug for Transaction<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transaction")
            .field("target", &self.shared.target)
            .finish_non_exhaustive()
    }
}

impl Transaction<'_> {
    /// The statement with pgvector's operators rewritten, once the block is known to be open: an ended
    /// block reports [`Error::Rollback`] before any text of the statement is read.
    fn pgvector<'s>(&self, sql: &'s str) -> Result<std::borrow::Cow<'s, str>> {
        self.conn.block_open()?;
        pgvector(sql)
    }

    /// Refuse, in a read-only transaction, what writes.
    fn writable(&self) -> Result<()> {
        if self.conn.writer {
            return Ok(());
        }
        Err(read_only_refusal())
    }

    /// A query of a read-only transaction: a `SELECT`, `WITH`, or `VALUES` that only reads.
    fn read(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        let start = after_comments(sql);
        let kind = sql_kind(start);
        let asked = if vector_sql::mentions(sql) && (kind == Kind::Read || explains_a_read(start)) {
            self.conn.vector_search(self.shared, sql)?
        } else {
            None
        };
        if explains_a_read(start) {
            let sql = asked.as_deref().unwrap_or(sql);
            if let Some(rows) = self.conn.read_checked(sql, Kind::Other, params)? {
                return Ok(rows);
            }
        } else if first_word(sql).is_some_and(|w| !STATEMENT_WORDS.contains(&w.as_str())) {
            // no statement begins so: SQLite's own error, from a text that cannot be a PRAGMA
            self.conn.prepare_as(sql, Kind::Other)?;
        } else if kind == Kind::Read {
            let sql = asked.as_deref().unwrap_or(sql);
            if let Some(rows) = self.conn.read_checked(sql, kind, params)? {
                return Ok(rows);
            }
        }
        Err(read_only_refusal())
    }

    /// Run one SQL statement that returns no rows; the number of rows it changed.
    pub fn execute(&self, sql: &str, params: &[Value]) -> Result<usize> {
        self.writable()?;
        let sql = &*self.pgvector(sql)?;
        self.sql(sql, || self.conn.execute_with(self.shared, sql, params))
    }

    /// Run SQL statements separated by semicolons, without parameters. A transaction
    /// statement among them is refused, as [`Database::transaction`] says.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        self.writable()?;
        let sql = &*self.pgvector(sql)?;
        self.sql(sql, || self.conn.execute_batch_with(self.shared, sql))
    }

    /// Run one SQL query; its rows as SQLite stored them, with the transaction's own writes.
    pub fn query(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        let sql = &*self.pgvector(sql)?;
        self.sql(sql, || {
            if !self.conn.writer {
                return self.read(sql, params);
            }
            self.conn
                .query_with(self.shared, sql, sql_kind(sql), params)
        })
    }

    /// Run one SQL statement once for each of `batch` (the parameters of one row each), and give
    /// the rows changed, summed, and the last rowid inserted, as `executemany` reports them. Rows
    /// the statement returns are not kept. It is [`Transaction::query`] for each item in turn,
    /// stopping at the first error, except that an `INSERT`, `UPDATE`, `DELETE`, or `REPLACE`
    /// that returns no columns is looked up and checked once for the whole batch (#579).
    pub fn query_many(
        &self,
        sql: &str,
        batch: &[Vec<Value>],
    ) -> Result<(Option<u64>, Option<i64>)> {
        if batch.is_empty() {
            return Ok((None, None));
        }
        let sql = &*self.pgvector(sql)?;
        if sql_kind(sql) != Kind::Change {
            let (mut changes, mut last) = (None, None);
            for params in batch {
                let rows = self.query(sql, params)?;
                if let Some(n) = rows.changes {
                    changes = Some(changes.unwrap_or(0) + n);
                }
                last = rows.last_insert_rowid.or(last);
            }
            return Ok((changes, last));
        }
        self.writable()?;
        self.sql(sql, || self.conn.change_many(sql, batch))
    }

    /// Import a file in the transaction, under a savepoint: a failed import undoes only itself
    /// ([`Database::import_file`]).
    pub fn import_file(&self, path: impl AsRef<Path>, options: &ImportOptions) -> Result<Imported> {
        self.writable()?;
        import::import_file(self, path.as_ref(), options)
    }

    /// [`Database::import_rows`] in the transaction, under a savepoint.
    #[doc(hidden)]
    pub fn import_rows(
        &self,
        rows: &mut dyn RowSource,
        options: &ImportOptions,
    ) -> Result<Imported> {
        self.writable()?;
        import::import_rows(self, rows, options)
    }

    /// Look for what the caller's [`Progress`] check would stop (a Ctrl-C), where no statement
    /// runs for it to be called: an error that stops the call when it says so. For the import,
    /// whose first pass reads the file with no SQL.
    #[doc(hidden)]
    pub fn poll_progress(&self) -> Result<()> {
        self.conn.poll_progress()
    }

    /// The type of the vectors of an index, for the import.
    fn vector_type(&self, index: &str) -> Result<humemdb_vector::VectorType> {
        self.conn.vector_type(index)
    }

    /// Start a savepoint for one call that runs [`Transaction::query_many`] in several parts,
    /// so that [`Transaction::end_call`] can undo the call and leave the block's earlier
    /// writes. For the Python package's `executemany`, which inserts in chunks (#750).
    #[doc(hidden)]
    pub fn begin_call(&self) -> Result<()> {
        self.writable()?;
        self.conn.block_open()?;
        self.conn.execute_batch("SAVEPOINT humemdb_call")?;
        Ok(())
    }

    /// End the savepoint of [`Transaction::begin_call`]: keep its writes, or undo them. After
    /// SQLite rolled the whole transaction back by itself there is nothing left to end.
    #[doc(hidden)]
    pub fn end_call(&self, keep: bool) -> Result<()> {
        if !self.conn.in_transaction() {
            return Ok(());
        }
        let sql = if keep {
            "RELEASE humemdb_call"
        } else {
            "ROLLBACK TO humemdb_call; RELEASE humemdb_call"
        };
        // on SQLite's connection: the undo of a call that the time limit stopped is not stopped
        self.conn.conn.execute_batch(sql)?;
        if !keep {
            // a rollback can bring back or remove a temp table or an attached database
            self.conn.seen.recheck.store(true, Ordering::Relaxed);
            self.conn.after_write(self.shared);
        }
        Ok(())
    }

    /// The declared types of a statement's columns, as [`Database::declared_types`].
    pub fn declared_types(&self, sql: &str) -> Result<Vec<Option<String>>> {
        let sql = &*self.pgvector(sql)?;
        // preparing a PRAGMA can already set it
        if sql_kind(after_comments(sql)) != Kind::Read {
            self.writable()?;
        }
        self.sql(sql, || self.conn.declared_types(sql))
    }

    /// The graph mapping now in force, as [`Database::property_graph`].
    pub fn property_graph(&self) -> Result<String> {
        self.conn.property_graph_ddl(self.shared)
    }

    /// Run one Cypher statement in the transaction, under a savepoint that a failure rolls
    /// back: a failed statement leaves the transaction and its earlier writes in place.
    pub fn cypher(&self, query: &str, params: &[(&str, Value)]) -> Result<Rows> {
        let query = without_mark(query);
        self.statement(None, query, || {
            let read_only = !self.conn.writer;
            match self
                .conn
                .cypher(self.shared, query, params, read_only, None)?
            {
                Ran::NotRead(..) if read_only => Err(read_only_refusal()),
                ran => ran.rows(),
            }
        })
    }

    /// What a Cypher statement would do in the transaction, as [`Database::explain`].
    pub fn explain(&self, query: &str, params: &[(&str, Value)]) -> Result<Explain> {
        self.conn.explain(self.shared, without_mark(query), params)
    }

    /// Whether the block's transaction is still open: `false` once SQLite rolled it back by
    /// itself, after which every statement returns [`Error::Rollback`] without running.
    pub fn is_open(&self) -> bool {
        self.conn.ended.borrow().is_none() && self.conn.in_transaction()
    }

    /// Run the caller's SQL as a statement of the block: the authorizer refuses the
    /// transaction statements that SQLite prepares while it runs (#202). The block's own
    /// `BEGIN`, `COMMIT`, and `ROLLBACK`, and the savepoints of its Cypher, are prepared
    /// outside this.
    fn sql<T>(&self, sql: &str, run: impl FnOnce() -> Result<T>) -> Result<T> {
        self.statement(Some(sql), sql, || {
            let _caller = CallerSql::mark(&self.conn.seen.caller_in_block);
            run()
        })
    }

    /// Run a statement of the block. In a block whose transaction is gone it does not run. After
    /// it ran, whether it succeeded or failed, the transaction must still be open: when SQLite
    /// rolled it back by itself (a conflict clause such as `INSERT OR ROLLBACK`, or an error
    /// such as a full disk), the block is over from here on, and nothing after it runs outside
    /// the transaction.
    ///
    /// `sql` is the SQL that it runs, `None` for Cypher, which `text` then is.
    fn statement<T>(
        &self,
        sql: Option<&str>,
        text: &str,
        run: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.conn.block_open()?;
        limits::begin_call();
        let out = limits::check().and_then(|()| {
            failpoints::hit("tx.statement")?;
            run()
        });
        self.conn.after_write(self.shared);
        // a write that the time limit stops, also before it starts or between the statements of
        // a script, takes the block's transaction with it
        if matches!(&out, Err(e) if e.code() == "timeout")
            && self.conn.writer
            && self.conn.in_transaction()
            && !sql.is_some_and(|sql| self.conn.only_reads(sql))
        {
            let _ = self.conn.rollback();
        }
        if self.conn.in_transaction() {
            return out;
        }
        self.conn.end_block_at(text);
        // a statement that failed keeps its own error (the conflict, the full disk)
        let value = out?;
        // no statement is known to succeed and leave no transaction; if one did, say so
        self.conn.block_open()?;
        Ok(value)
    }
}

/// Sets a flag of the connection's [`Seen`] until dropped, also by a panic: the SQL it
/// prepares is the caller's, inside a block (whose own rollback must not be refused), or a
/// Cypher write's.
struct CallerSql<'a>(&'a AtomicBool);

impl<'a> CallerSql<'a> {
    fn mark(flag: &'a AtomicBool) -> CallerSql<'a> {
        flag.store(true, Ordering::Relaxed);
        CallerSql(flag)
    }
}

impl Drop for CallerSql<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// A transaction from [`Database::begin`] that owns the writer and a clone of the handle, so
/// that it can outlive the call that began it. It runs SQL and Cypher as [`Transaction`] does,
/// and it is `Send`: it may end on another thread than the one that began it.
pub struct OwnedTransaction {
    /// A handle of its own, so that a block that is the last of them closes the database (`Drop for Database`).
    db: Database,
    /// The writer, taken out of its pool; `None` only inside `drop`.
    conn: Option<Box<Connection>>,
    /// Its number in [`Shared::holder`].
    block: u64,
}

impl std::fmt::Debug for OwnedTransaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedTransaction")
            .field("target", &self.db.shared.target)
            .finish_non_exhaustive()
    }
}

impl OwnedTransaction {
    fn conn(&self) -> &Connection {
        self.conn
            .as_ref()
            .expect("held until the transaction is dropped")
    }

    fn tx(&self) -> Transaction<'_> {
        Transaction {
            conn: self.conn(),
            shared: &self.db.shared,
        }
    }

    /// The transaction for a statement of this thread, which holds it from now on: the Misuse
    /// check follows the value to the thread that uses it.
    fn held(&self) -> Transaction<'_> {
        // A held connection skips Pool::get. This thread may have served a different
        // request since the last statement, including one that hit a damaged page.
        clear_checksum_fault();
        if let Some(h) = lock(&self.db.shared.holder)
            .as_mut()
            .filter(|h| h.block == self.block)
        {
            h.thread = Some(std::thread::current().id());
        }
        self.tx()
    }

    /// No thread holds the transaction until its next statement, for the server, whose requests
    /// share threads: a call on the [`Database`] that needs the writer then waits on this thread
    /// as on any other.
    #[doc(hidden)]
    pub fn leave_thread(&self) {
        if let Some(h) = lock(&self.db.shared.holder)
            .as_mut()
            .filter(|h| h.block == self.block)
        {
            h.thread = None;
        }
    }

    /// Run one SQL statement that returns no rows; the number of rows it changed.
    pub fn execute(&self, sql: &str, params: &[Value]) -> Result<usize> {
        self.held().execute(sql, params)
    }

    /// Run SQL statements separated by semicolons, without parameters.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        self.held().execute_batch(sql)
    }

    /// Run one SQL query; its rows as SQLite stored them, with the transaction's own writes.
    pub fn query(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        self.held().query(sql, params)
    }

    /// Run one statement for each of `batch`, as [`Transaction::query_many`].
    pub fn query_many(
        &self,
        sql: &str,
        batch: &[Vec<Value>],
    ) -> Result<(Option<u64>, Option<i64>)> {
        self.held().query_many(sql, batch)
    }

    /// Import a file in the transaction, as [`Transaction::import_file`].
    pub fn import_file(&self, path: impl AsRef<Path>, options: &ImportOptions) -> Result<Imported> {
        self.tx().writable()?;
        import::import_file(self, path.as_ref(), options)
    }

    /// [`Database::import_rows`] in the transaction, under a savepoint.
    #[doc(hidden)]
    pub fn import_rows(
        &self,
        rows: &mut dyn RowSource,
        options: &ImportOptions,
    ) -> Result<Imported> {
        self.tx().writable()?;
        import::import_rows(self, rows, options)
    }

    /// Look for an interrupt, as [`Transaction::poll_progress`].
    #[doc(hidden)]
    pub fn poll_progress(&self) -> Result<()> {
        self.held().poll_progress()
    }

    /// As [`Transaction::vector_type`].
    fn vector_type(&self, index: &str) -> Result<humemdb_vector::VectorType> {
        self.held().vector_type(index)
    }

    /// Start the savepoint of a call, as [`Transaction::begin_call`].
    #[doc(hidden)]
    pub fn begin_call(&self) -> Result<()> {
        self.held().begin_call()
    }

    /// End the savepoint of a call, as [`Transaction::end_call`].
    #[doc(hidden)]
    pub fn end_call(&self, keep: bool) -> Result<()> {
        self.held().end_call(keep)
    }

    /// The declared types of a statement's columns, as [`Database::declared_types`].
    pub fn declared_types(&self, sql: &str) -> Result<Vec<Option<String>>> {
        self.held().declared_types(sql)
    }

    /// The graph mapping now in force, as [`Database::property_graph`].
    pub fn property_graph(&self) -> Result<String> {
        self.held().property_graph()
    }

    /// Run one Cypher statement in the transaction, as [`Transaction::cypher`].
    pub fn cypher(&self, query: &str, params: &[(&str, Value)]) -> Result<Rows> {
        self.held().cypher(query, params)
    }

    /// What a Cypher statement would do in the transaction, as [`Database::explain`].
    pub fn explain(&self, query: &str, params: &[(&str, Value)]) -> Result<Explain> {
        self.held().explain(query, params)
    }

    /// Whether this is a read-only transaction ([`Database::begin_read`]).
    #[doc(hidden)]
    pub fn is_read_only(&self) -> bool {
        !self.conn().writer
    }

    /// Whether the transaction is still open, as [`Transaction::is_open`].
    pub fn is_open(&self) -> bool {
        self.tx().is_open()
    }

    /// Commit, and give the writer back. A failed commit rolls back. When SQLite rolled the
    /// transaction back by itself (see [`Database::transaction`]), nothing is committed and
    /// this returns [`Error::Rollback`].
    pub fn commit(self) -> Result<()> {
        self.conn().commit_block(&self.db.shared)?;
        #[cfg(feature = "analytics")]
        self.db.note_writes(self.conn());
        Ok(())
    }

    /// Roll back, and give the writer back; `Ok` too when SQLite already rolled it back.
    pub fn rollback(self) -> Result<()> {
        let conn = self.conn();
        if conn.in_transaction() {
            conn.rollback()?;
        }
        Ok(())
    }
}

impl Drop for OwnedTransaction {
    fn drop(&mut self) {
        // the mark goes first: once the writer is back, another thread may take it and mark
        // itself
        let mut holder = lock(&self.db.shared.holder);
        if holder.is_some_and(|h| h.block == self.block) {
            *holder = None;
        }
        drop(holder);
        let pool = match &self.conn {
            Some(c) if !c.writer => &self.db.shared.snapshots,
            _ => &self.db.shared.writer,
        };
        pool.put(self.conn.take());
    }
}

impl Shared {
    /// Whether a transaction block that this thread runs holds the writer. The thread is asked for
    /// only when a block holds it: `thread::current` clones and drops an `Arc` on every call
    /// otherwise (#347).
    fn held_by_this_thread(&self) -> bool {
        lock(&self.holder).is_some_and(|h| h.thread == Some(std::thread::current().id()))
    }
}

/// The transaction block that holds the writer: its number, and the thread that holds it.
#[derive(Debug, Clone, Copy)]
struct Hold {
    block: u64,
    /// `None` between the calls of a transaction that no thread holds.
    thread: Option<ThreadId>,
}

impl Hold {
    /// A new block, held by this thread.
    fn new(sh: &Shared) -> Hold {
        Hold {
            block: sh.blocks.fetch_add(1, Ordering::Relaxed),
            thread: Some(std::thread::current().id()),
        }
    }
}

/// Marks the writer as held by the block of [`Database::transaction`] on this thread, until
/// dropped. Its [`Transaction`] is not `Send`, so the block stays on this thread.
struct Holder<'a>(&'a Mutex<Option<Hold>>);

impl<'a> Holder<'a> {
    fn set(sh: &'a Shared) -> Holder<'a> {
        *lock(&sh.holder) = Some(Hold::new(sh));
        Holder(&sh.holder)
    }
}

impl Drop for Holder<'_> {
    fn drop(&mut self) {
        *lock(self.0) = None;
    }
}

/// Connections of one kind, the writer or the readers, lent out one caller at a time: at most
/// `max` open, each opened when first needed. A caller waits when all are lent.
struct Pool {
    idle: Mutex<Idle>,
    /// For the callers that have the next turn ([`Pool::get_next`]); the others wait in [`Idle::line`].
    freed: Condvar,
    max: usize,
    /// The most connections kept idle: a returned one past that is closed.
    keep: usize,
    readonly: bool,
    /// For the writer: what its authorizer saw, kept across a reopen.
    seen: Option<Arc<Seen>>,
    progress: Option<Progress>,
    /// A new file gets page checksums.
    checksums: bool,
    durability: Durability,
    /// [`Options::search_scan_up_to`].
    tuning: Tuning,
    /// [`Options::restricted`].
    restricted: bool,
}

/// How long [`Pool::get_next`] waits, and what else ends its wait.
#[cfg_attr(not(feature = "analytics"), allow(dead_code))]
struct Turn<'a> {
    deadline: Instant,
    stop: &'a dyn Fn() -> bool,
}

/// How often a wait for [`Pool::get_next`] asks whether to stop.
const TURN_TICK: Duration = Duration::from_millis(5);

struct Idle {
    /// Boxed: a connection is lent and given back on every call, and a move of the connection itself (a few hundred bytes) was 8 percent of a trivial call (#161).
    #[allow(clippy::vec_box)]
    // the box is the point: the connection is moved in and out on every call
    conns: Vec<Box<Connection>>,
    open: usize,
    /// The callers that wait, the first to come in front, each with what wakes it. One that wakes and finds nothing keeps its place.
    line: VecDeque<Arc<Condvar>>,
    /// Callers that have the next turn, before the line ([`Pool::get_next`]).
    next: usize,
    /// Of `conns`, how many are kept for the front of the line ([`FAIR`]), and when the last one was.
    kept: usize,
    kept_at: Option<Instant>,
}

/// A caller that gives a connection back and asks again at once takes it before a waiting one has woken, which is fast, and could go on
/// for as long as it calls. So once in this time a connection that comes back is kept for the front of the line.
const FAIR: Duration = Duration::from_micros(500);

impl Idle {
    /// A connection for the caller with this place in the line, which leaves the line with it, or for one that has just come. What is kept
    /// is only for the front of the line, and for a caller that is `next`.
    fn take(&mut self, place: Option<&Arc<Condvar>>, next: bool) -> Option<Box<Connection>> {
        if self.conns.is_empty() {
            return None;
        }
        let kept =
            place.is_some_and(|p| self.line.iter().take(self.kept).any(|w| Arc::ptr_eq(w, p)));
        if !next && !kept && self.conns.len() <= self.kept {
            return None;
        }
        let conn = self.conns.pop();
        self.kept = (self.kept - usize::from(kept)).min(self.conns.len());
        self.leave(place);
        conn
    }

    /// Take a caller out of the line.
    fn leave(&mut self, place: Option<&Arc<Condvar>>) {
        if let Some(at) = place.and_then(|p| self.line.iter().position(|w| Arc::ptr_eq(w, p))) {
            self.line.remove(at);
            self.kept = self.kept.min(self.line.len());
        }
    }

    /// Keep one of the idle connections for the front of the line, where it is time to.
    fn keep(&mut self) {
        if self.line.len() > self.kept && self.conns.len() > self.kept {
            let now = Instant::now();
            if self.kept_at.is_none_or(|at| now.duration_since(at) >= FAIR) {
                self.kept += 1;
                self.kept_at = Some(now);
            }
        }
    }
}

impl Pool {
    fn new(
        max: usize,
        readonly: bool,
        progress: Option<Progress>,
        checksums: bool,
        durability: Durability,
        tuning: Tuning,
        restricted: bool,
    ) -> Pool {
        Pool {
            idle: Mutex::new(Idle {
                conns: Vec::new(),
                open: 0,
                line: VecDeque::new(),
                next: 0,
                kept: 0,
                kept_at: None,
            }),
            freed: Condvar::new(),
            max,
            keep: max,
            readonly,
            seen: (!readonly).then(Arc::default),
            progress,
            checksums,
            durability,
            tuning,
            restricted,
        }
    }

    /// Close the connections that are idle: after the file's page layout changed, a connection
    /// that was open before reads it wrongly.
    fn drain(&self) {
        let mut idle = lock(&self.idle);
        let n = idle.conns.len();
        idle.conns.clear();
        idle.kept = 0;
        idle.open -= n;
    }

    /// A connection, opened when none is idle and fewer than `max` are open, or the next one
    /// given back. With `held`, the writer's [`Shared::holder`], the wait ends with
    /// [`Error::Busy`] when one transaction block holds the writer for [`BUSY_TIMEOUT`] of it,
    /// so that a thread that waits for a block it holds itself, or that the block waits for,
    /// gets an error and not a wait without end.
    fn get(
        &self,
        target: &str,
        file: bool,
        identity: &OnceLock<FileId>,
        held: Option<&Mutex<Option<Hold>>>,
    ) -> Result<Lease<'_>> {
        self.get_in(target, file, identity, held, None)
    }

    /// [`Pool::get`] for a write of the DuckDB copy: it goes before the calls of [`Pool::get`] that wait, and before
    /// those that ask later (a thread that gives a connection back and asks again at once would else take it before the
    /// waiter has woken). Unlike them it gives up at `turn`'s deadline, whatever holds the connection, or when `turn`
    /// says to stop.
    #[cfg(feature = "analytics")]
    fn get_next(
        &self,
        target: &str,
        file: bool,
        identity: &OnceLock<FileId>,
        turn: Turn<'_>,
    ) -> Result<Lease<'_>> {
        lock(&self.idle).next += 1;
        let out = self.get_in(target, file, identity, None, Some(turn));
        let mut idle = lock(&self.idle);
        idle.next -= 1;
        self.wake(idle);
        out
    }

    /// Wake those who can go on: the callers that have the next turn, or one of the line for each connection that is idle or may be
    /// opened. A wake-up is a system call whether or not anyone waits, so there is none for an empty line (#161).
    fn wake(&self, idle: MutexGuard<'_, Idle>) {
        if idle.next > 0 {
            drop(idle);
            self.freed.notify_all();
            return;
        }
        let free = idle.conns.len() + self.max.saturating_sub(idle.open);
        for other in idle.line.iter().take(free).skip(1) {
            other.notify_one();
        }
        let first = idle.line.front().filter(|_| free > 0).cloned();
        drop(idle);
        if let Some(first) = first {
            first.notify_one();
        }
    }

    fn get_in(
        &self,
        target: &str,
        file: bool,
        identity: &OnceLock<FileId>,
        held: Option<&Mutex<Option<Hold>>>,
        turn: Option<Turn<'_>>,
    ) -> Result<Lease<'_>> {
        limits::begin_call();
        let mut idle = lock(&self.idle);
        // the block that held the writer when this began to wait for it, and since when
        let mut waited: Option<(u64, Instant)> = None;
        // its place in the line, from the first wait on
        let mut place: Option<Arc<Condvar>> = None;
        loop {
            // and ends the wait when the call's time is up ([`Limits::time`])
            if let Err(e) = limits::check() {
                // the wake-up that ended this wait may be the only one for a free connection
                idle.leave(place.as_ref());
                self.wake(idle);
                return Err(e);
            }
            let left_of_call = limits::left().unwrap_or(Duration::MAX);
            if (turn.is_some() || idle.next == 0)
                && let Some(conn) = idle.take(place.as_ref(), turn.is_some())
            {
                drop(idle);
                clear_checksum_fault();
                let lease = Lease {
                    pool: self,
                    slot: Some(conn),
                };
                lease.wait_no_longer()?;
                return Ok(lease);
            }
            if idle.open < self.max {
                idle.open += 1;
                idle.leave(place.as_ref());
                drop(idle);
                clear_checksum_fault();
                return match Connection::open_checked(
                    target,
                    file,
                    identity,
                    self.readonly,
                    self.seen.clone(),
                    self.progress.as_ref(),
                    self.checksums,
                    self.durability,
                    self.tuning,
                    self.restricted,
                ) {
                    Ok(conn) => {
                        let lease = Lease {
                            pool: self,
                            slot: Some(Box::new(conn)),
                        };
                        lease.wait_no_longer()?;
                        Ok(lease)
                    }
                    Err(e) => {
                        let mut idle = lock(&self.idle);
                        idle.open -= 1;
                        self.wake(idle);
                        Err(e)
                    }
                };
            }
            if let Some(turn) = &turn {
                // asked without the pool's lock: the caller's check is its own code
                drop(idle);
                if (turn.stop)() {
                    return Err(interrupted());
                }
                let left = turn.deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(Error::Busy("the writer stayed busy".into()));
                }
                idle = lock(&self.idle);
                if idle.conns.is_empty() {
                    idle = self
                        .freed
                        .wait_timeout(idle, left.min(TURN_TICK).min(left_of_call))
                        .unwrap_or_else(PoisonError::into_inner)
                        .0;
                }
                continue;
            }
            let bell = place.get_or_insert_with(|| {
                let bell = Arc::new(Condvar::new());
                idle.line.push_back(bell.clone());
                bell
            });
            let Some(held) = held else {
                idle = match limits::left() {
                    None => bell.wait(idle).unwrap_or_else(PoisonError::into_inner),
                    Some(left) => {
                        bell.wait_timeout(idle, left)
                            .unwrap_or_else(PoisonError::into_inner)
                            .0
                    }
                };
                continue;
            };
            let now = Instant::now();
            let block = lock(held).map(|h| h.block);
            waited = match (block, waited) {
                (Some(b), Some((w, since))) if b == w => {
                    if now.duration_since(since) >= BUSY_TIMEOUT {
                        idle.leave(place.as_ref());
                        self.wake(idle);
                        return Err(Error::Busy(crate::Message::with_fix(
                            format!(
                                "the writer is held by an open transaction block, which did not end \
                             in {} s: ",
                                BUSY_TIMEOUT.as_secs()
                            ),
                            "end the block (commit or roll back), or run this statement \
                             in it",
                        )));
                    }
                    Some((w, since))
                }
                (Some(b), _) => Some((b, now)),
                (None, _) => None,
            };
            let left = waited.map_or(BUSY_TIMEOUT, |(_, since)| {
                BUSY_TIMEOUT.saturating_sub(now.duration_since(since))
            });
            idle = bell
                .wait_timeout(idle, left.min(left_of_call).max(Duration::from_millis(1)))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// The connection when it is idle, without waiting and without opening one: the writer, when
    /// no call and no transaction block holds it and no one waits for it. A caller that waits
    /// has the next turn, so a loop of reads cannot keep a write waiting.
    fn try_get(&self) -> Option<Lease<'_>> {
        let mut idle = lock(&self.idle);
        if idle.next > 0 || !idle.line.is_empty() {
            return None;
        }
        let conn = idle.take(None, false)?;
        drop(idle);
        clear_checksum_fault();
        Some(Lease {
            pool: self,
            slot: Some(conn),
        })
    }

    /// Take back a lent connection: it rolls back a transaction left open (an error or a
    /// panic) and goes back to the pool, or is closed when the rollback fails. `None` is a
    /// connection that was lost.
    fn put(&self, conn: Option<Box<Connection>>) {
        let conn = conn.filter(|c| !c.in_transaction() || c.rollback().is_ok());
        let conn = conn.filter(|c| c.wait_as_before().is_ok());
        let mut idle = lock(&self.idle);
        let surplus = match conn {
            Some(c) if idle.conns.len() < self.keep => {
                idle.conns.push(c);
                None
            }
            lost_or_surplus => {
                idle.open -= 1;
                lost_or_surplus
            }
        };
        idle.keep();
        self.wake(idle);
        // closed with the pool unlocked
        drop(surplus);
    }
}

/// A connection lent by a [`Pool`]. Dropped, it rolls back a transaction left open (an error
/// or a panic) and goes back to the pool, or is closed when the rollback fails.
struct Lease<'a> {
    pool: &'a Pool,
    slot: Option<Box<Connection>>,
}

impl std::ops::Deref for Lease<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.slot.as_ref().expect("held until the lease is dropped")
    }
}

impl Lease<'_> {
    /// The connection, still counted as lent: whoever takes it gives it back with
    /// [`Pool::put`].
    fn into_inner(self) -> Box<Connection> {
        let mut lease = std::mem::ManuallyDrop::new(self);
        lease.slot.take().expect("held until the lease is dropped")
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        self.pool.put(self.slot.take());
    }
}

thread_local! {
    /// A page failed its checksum on this thread since the last call began: SQLite logs it as
    /// result code `SQLITE_IOERR_DATA`, and some layers above it (the virtual tables) turn the
    /// code into a plain error, which [`Error`] then names for what it is.
    static CHECKSUM_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether a page failed its checksum on this thread since the last call began.
pub(crate) fn checksum_fault_seen() -> bool {
    CHECKSUM_FAULT.with(std::cell::Cell::get)
}

fn clear_checksum_fault() {
    CHECKSUM_FAULT.with(|f| f.set(false));
}

/// The log callback of SQLite, set before the first connection: notes a checksum fault.
#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
unsafe extern "C" fn note_log(
    _arg: *mut std::ffi::c_void,
    code: std::ffi::c_int,
    _message: *const std::ffi::c_char,
) {
    if code == rusqlite::ffi::SQLITE_IOERR_DATA {
        CHECKSUM_FAULT.with(|f| f.set(true));
    }
}

/// Make the checksum VFS (`cksumvfs/cksumvfs.c`, built in by build.rs) the default VFS of the
/// process, once. It wraps the VFS that was the default, passes every file but a database file
/// through, and keeps and verifies the checksum of each page of a database file whose header says
/// that 8 bytes of each page are reserved (#343).
#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
fn register_cksumvfs() -> Result<()> {
    use std::ffi::{c_char, c_int};
    use std::sync::OnceLock;
    unsafe extern "C" {
        fn sqlite3_register_cksumvfs(unused: *const c_char) -> c_int;
    }
    static REGISTERED: OnceLock<c_int> = OnceLock::new();
    // SAFETY: the function registers a VFS and an auto extension with SQLite, which is
    // initialised by the first connection; called once, before the first file is opened. The log
    // callback is set before SQLite is initialised, or not at all (a process whose SQLite is
    // already running keeps its own: the checksum fault is then named by its result code only).
    let rc = *REGISTERED.get_or_init(|| unsafe {
        let _ = rusqlite::ffi::sqlite3_config(
            rusqlite::ffi::SQLITE_CONFIG_LOG,
            note_log as unsafe extern "C" fn(*mut std::ffi::c_void, c_int, *const c_char),
            std::ptr::null_mut::<std::ffi::c_void>(),
        );
        sqlite3_register_cksumvfs(std::ptr::null())
    });
    if rc != rusqlite::ffi::SQLITE_OK {
        return Err(Error::Open(
            format!("the checksum VFS did not register (SQLite result code {rc})").into(),
        ));
    }
    Ok(())
}

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
fn register_cksumvfs() -> Result<()> {
    Ok(())
}

/// Set the bytes that SQLite reserves at the end of each page of the main database (the header's
/// byte 20): 8 is the checksum. On a file with data, `VACUUM` rewrites the pages to match.
fn set_reserve_bytes(conn: &rusqlite::Connection, n: i32) -> Result<()> {
    let mut n = n;
    // SAFETY: the handle is open and owned by `conn` on this thread; the argument is an int that
    // the call reads and writes.
    let rc = unsafe {
        rusqlite::ffi::sqlite3_file_control(
            conn.handle(),
            c"main".as_ptr(),
            rusqlite::ffi::SQLITE_FCNTL_RESERVE_BYTES,
            (&raw mut n).cast(),
        )
    };
    if rc != rusqlite::ffi::SQLITE_OK {
        return Err(Error::Open(
            format!("SQLite did not set the reserve bytes of the file (result code {rc})").into(),
        ));
    }
    Ok(())
}

/// [`Step::CreateVectorIndex`].
fn make_vector_index(
    conn: &rusqlite::Connection,
    new: &humemdb_cypher::NewVectorIndex,
) -> rusqlite::Result<()> {
    if humemdb_vector::has_index(conn, &new.index)? {
        return Ok(());
    }
    let metric = match new.similarity {
        humemdb_cypher::mapping::Similarity::Cosine => humemdb_vector::Metric::Cosine,
        humemdb_cypher::mapping::Similarity::Euclidean => humemdb_vector::Metric::L2,
    };
    let vectors = humemdb_vector::Vectors {
        dimensions: new.dimensions.and_then(|d| usize::try_from(d).ok()),
        vector_type: new.vector_type,
    };
    let bits = humemdb_vector::CodeBits::try_from(new.quantization_bits)?;
    match &new.keys {
        None => humemdb_vector::create_index_with_bits(
            conn,
            &new.index,
            &new.table,
            &new.column,
            vectors,
            metric,
            bits,
        ),
        Some((table, column)) => humemdb_vector::create_index_over_keys_with_bits(
            conn,
            &new.index,
            &new.table,
            humemdb_vector::Keys { table, column },
            &new.column,
            vectors,
            metric,
            bits,
        ),
    }
}

/// The refusal of a name that SQLite would read as a URI (#179): HumemDB takes paths.
fn refuse_uri(name: &str) -> Result<()> {
    // SQLite compares the prefix case-sensitively (`sqlite3ParseUri`)
    if name.starts_with("file:") {
        return Err(Error::Open(crate::Message::with_fix(
            format!(
                "{name}: a name that starts with `file:` is a SQLite URI, and HumemDB takes a path: \
             "
            ),
            format!(
                "pass the plain path (for a file whose name starts with `file:`, write `./{name}`)"
            ),
        )));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static LIST_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Register the functions that the SQL of a Cypher program calls (`humemdb_cypher::functions`).
fn register_functions(conn: &rusqlite::Connection) -> Result<()> {
    vector_column::register(conn)?;
    use humemdb_cypher::functions::{Arg, FUNCTIONS, JSON_IN, JsonInList, Out};
    use rusqlite::functions::FunctionFlags;
    use rusqlite::types::{Value as S, ValueRef};

    let flags = FunctionFlags::SQLITE_UTF8
        | FunctionFlags::SQLITE_DETERMINISTIC
        | FunctionFlags::SQLITE_INNOCUOUS;
    for f in FUNCTIONS {
        let call = f.call;
        conn.create_scalar_function(f.name, f.sqlite_arity(), flags, move |ctx| {
            let args: Vec<Arg<'_>> = (0..ctx.len())
                .map(|i| match ctx.get_raw(i) {
                    ValueRef::Null => Arg::Null,
                    ValueRef::Integer(i) => Arg::Integer(i),
                    ValueRef::Real(r) => Arg::Real(r),
                    ValueRef::Text(t) => Arg::sql_text(f.name, t),
                    ValueRef::Blob(b) => Arg::Blob(b),
                })
                .collect();
            let result = if f.name == JSON_IN
                && let [
                    subject,
                    Arg::Text(list),
                    mode @ (Arg::Integer(_) | Arg::Null),
                ] = args.as_slice()
            {
                let written = !matches!(mode, Arg::Null);
                let cached = ctx.get_or_create_aux(1, |_| {
                    #[cfg(test)]
                    LIST_DECODES.set(LIST_DECODES.get() + 1);
                    Ok::<_, rusqlite::Error>(JsonInList::prepare(list, written))
                })?;
                match cached.as_ref() {
                    Some(items) if items.matches_encoding(written) => items.contains(*subject),
                    _ => {
                        #[cfg(test)]
                        LIST_DECODES.set(LIST_DECODES.get() + 1);
                        call(&args)
                    }
                }
            } else {
                call(&args)
            };
            match result {
                Ok(Out::Null) => Ok(S::Null),
                Ok(Out::Integer(i)) => Ok(S::Integer(i)),
                Ok(Out::Real(r)) => Ok(S::Real(r)),
                Ok(Out::Text(t)) => Ok(S::Text(t)),
                Ok(Out::Blob(b)) => Ok(S::Blob(b)),
                Err(e) => Err(rusqlite::Error::UserFunctionError(e.to_string().into())),
            }
        })?;
    }
    conn.create_collation(humemdb_cypher::functions::ANY_DEPTH, |_, _| {
        std::cmp::Ordering::Equal
    })?;
    fts::register(conn)?;
    humemdb_cypher::dijkstra::register(conn)?;
    Ok(())
}

/// The slots of SQLite's lookaside allocator for one connection. The default is about a hundred
/// slots, and a prepared statement of a few joins keeps a dozen of them for as long as it stays
/// prepared. A connection that keeps statements (the cache holds up to 128 of them, and a Cypher
/// program has two or three) used them all, and from then on a call that needs one lookaside
/// allocation (every SQL lookup needs one) went to `malloc` and `free` instead: 300 instructions
/// more than the same call on a connection with few statements (#347). The slots are touched when
/// they are set up, so this costs about 0.6 MB of memory for each connection.
const LOOKASIDE_SLOT_BYTES: std::ffi::c_int = 1200;
const LOOKASIDE_SLOTS: std::ffi::c_int = 512;

/// Give `conn` a lookaside of [`LOOKASIDE_SLOTS`] slots. A failure leaves the default one.
fn set_lookaside(conn: &rusqlite::Connection) {
    // SAFETY: the handle is the open connection's, no statement is prepared on it yet, and a null
    // buffer asks SQLite to allocate (and free) the memory itself.
    unsafe {
        rusqlite::ffi::sqlite3_db_config(
            conn.handle(),
            rusqlite::ffi::SQLITE_DBCONFIG_LOOKASIDE,
            std::ptr::null_mut::<std::ffi::c_void>(),
            LOOKASIDE_SLOT_BYTES,
            LOOKASIDE_SLOTS,
        );
    }
}

fn open_sqlite(
    target: &str,
    file: bool,
    create: bool,
    checksums: bool,
    durability: Durability,
    tuning: Tuning,
) -> Result<rusqlite::Connection> {
    let opened = open_sqlite_at(target, file, create, checksums, durability, tuning);
    match opened {
        Err(Error::Sqlite(e)) if file => Err(unwritable_folder(target, e)),
        other => other,
    }
}

fn open_sqlite_at(
    target: &str,
    file: bool,
    create: bool,
    checksums: bool,
    durability: Durability,
    tuning: Tuning,
) -> Result<rusqlite::Connection> {
    use rusqlite::OpenFlags;
    if file {
        register_cksumvfs()?;
    }
    // A file is a path: the URI flag is left out. The bundled SQLite is built with
    // SQLITE_USE_URI, which reads a `file:` name as a URI whatever the flag says, so
    // `refuse_uri` is what keeps a name a path. A database in memory is a `memdb` URI.
    let flags = if file {
        let open = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        // only the first open of a database creates its file
        if create {
            open | OpenFlags::SQLITE_OPEN_CREATE
        } else {
            open
        }
    } else {
        OpenFlags::default()
    };
    let conn = rusqlite::Connection::open_with_flags(target, flags)?;
    set_lookaside(&conn);
    if !file {
        // A database in memory is a `memdb` file to SQLite, whose pages are copied into the
        // page cache when read. The default cache (2 MB) evicts and copies again on a random
        // read of a table that is larger; a plain `:memory:` database never evicts. The cache
        // grows only with what is read (#161).
        conn.execute_batch("PRAGMA cache_size = -131072")?;
    }
    humemdb_vector::register_tuned(&conn, tuning)?;
    register_functions(&conn)?;
    vector_sql::register(&conn)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.execute_batch("PRAGMA foreign_keys = ON")?;
    // SQLite fires the delete triggers of a row that `INSERT OR REPLACE` removes only with this
    // on, and the triggers of a search index need them to take the old row out (#243)
    conn.execute_batch("PRAGMA recursive_triggers = ON")?;
    // SQLite's own default leaves the bytes of a deleted row in the file until the space is used
    // again. A caller can turn this off with the same pragma.
    conn.execute_batch("PRAGMA secure_delete = ON")?;
    if file {
        // a file that does not exist yet keeps a checksum on each page from its first write
        if checksums {
            let pages: i64 = conn.query_row("PRAGMA page_count", [], |r| r.get(0))?;
            if pages == 0 {
                set_reserve_bytes(&conn, 8)?;
            }
        }
        let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::Open(
                format!("{target}: the journal mode is {mode}, and HumemDB needs WAL").into(),
            ));
        }
        // set on every connection, since SQLite keeps it per connection and its own default
        // depends on how it was built
        conn.execute_batch(durability.pragmas())?;
        // The settings of other SQLite users in WAL mode (`docs/research/concurrency-and-durability.md`,
        // "Defaults of other SQLite users"): the log file is cut back to 64 MiB (`LOG_LIMIT`) after a
        // checkpoint, and a page cache of 32 MiB per connection (SQLite's own is 2 MiB). Neither
        // changes an answer. Memory-mapped reads stay off: the checksum VFS refuses them anyway
        // (`cksmFetch`), and an I/O error under mmap is a signal that ends the process.
        conn.execute_batch(&format!(
            "PRAGMA journal_size_limit = {LOG_LIMIT}; PRAGMA cache_size = -32768; PRAGMA mmap_size = 0; \
             PRAGMA wal_autocheckpoint = {CHECKPOINT_PAGES}"
        ))?;
    }
    Ok(conn)
}

/// The pages in the log after which a commit also copies the log into the database file. SQLite's own default is 1,000;
/// with 4,000 fewer commits pay for that copy (#911).
const CHECKPOINT_PAGES: i64 = 4_000;

/// The size that SQLite cuts the log file back to when the log restarts.
const LOG_LIMIT: i64 = 64 << 20;

/// The most that one restart of the log cuts off a file that grew while the copy was set up (#849). The write that
/// restarts the log pays for the cut, and the time grows with the bytes cut.
#[cfg(feature = "analytics")]
const LOG_CUT: i64 = 128 << 20;

/// `Connection::log_limit` of a writer that has not measured the log file yet: no limit that `log_limit` returns,
/// so the first `take_settings` computes one. The file can be large from the start, left by a crash or grown
/// through another handle (#849).
#[cfg(feature = "analytics")]
const NOT_MEASURED: i64 = 0;

/// The `journal_size_limit` for a connection that writes: none (-1, SQLite's own default) while the copy is set up,
/// and after that at most `LOG_CUT` under the size of the log file, down to `LOG_LIMIT` (#849).
#[cfg(feature = "analytics")]
fn log_limit(conn: &rusqlite::Connection, keeps_log: bool) -> i64 {
    if keeps_log {
        return -1;
    }
    // SQLite's own name of the file, with symbolic links resolved, as the log is named after it
    // an empty name (a temporary database) has no log file: "-wal" would be a file of the current folder
    let bytes = conn
        .path()
        .filter(|file| !file.is_empty())
        .and_then(|file| std::fs::metadata(format!("{file}-wal")).ok())
        .map_or(0, |m| m.len() as i64);
    (bytes - LOG_CUT).max(LOG_LIMIT)
}

/// The error of opening a file that SQLite cannot write beside: a WAL database is read through
/// its `-wal` and `-shm` files, which SQLite creates next to it, so a folder that cannot be
/// written holds a database that cannot be read either, unless both files are there already
/// (#819). Any other error stays itself.
fn unwritable_folder(target: &str, e: rusqlite::Error) -> Error {
    if let rusqlite::Error::SqliteFailure(f, _) = &e
        && f.code == rusqlite::ErrorCode::ReadOnly
    {
        return Error::Open(crate::Message::with_fix(
            format!(
                "{target} cannot be opened: SQLite must write the files `{target}-wal` and \
             `{target}-shm` beside it to read a WAL database, and the folder (or the file) is \
             read-only. "
            ),
            "Make the folder writable, or close every program that has the database open \
             and copy it, with its `-wal` file, to a folder that is",
        ));
    }
    Error::from(e)
}

/// Write the page checksums of a file again, for a file that something other than HumemDB
/// wrote (a restore by Litestream, the `sqlite3` shell, a copy tool) and that
/// [`Database::open`] now refuses with a checksum error (#472). It is the step that error names.
///
/// The file is opened without the page check, so it opens even when its first page fails. It
/// must pass `PRAGMA integrity_check` first, or the call refuses it and changes nothing:
/// this does not repair damage, it only writes new checksums over pages that are whole. Then
/// every page is rewritten (`VACUUM`, which needs room for a second copy), the log is moved
/// into the file, and the file is read once more with the check on. No other connection may
/// use the file meanwhile. A file that is not in this state needs a backup, not this call.
pub fn repair_checksums(path: impl AsRef<Path>) -> Result<()> {
    check_floor()?;
    let path = path.as_ref();
    let target = path
        .to_str()
        .ok_or_else(|| Error::Open(format!("{} is not UTF-8", path.display()).into()))?;
    refuse_uri(target)?;
    if !path.is_file() {
        return Err(Error::Open(format!("{target} is not a file").into()));
    }
    register_cksumvfs()?;
    let open = |flags: rusqlite::OpenFlags| -> Result<rusqlite::Connection> {
        let conn = rusqlite::Connection::open_with_flags(
            target,
            flags | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        humemdb_vector::register(&conn, humemdb_vector::COMPARE_UP_TO)?;
        register_functions(&conn)?;
        conn.execute_batch("PRAGMA checksum_verification = OFF")?;
        Ok(conn)
    };
    let integrity = |conn: &rusqlite::Connection| -> Result<Vec<String>> {
        let mut st = conn.prepare("PRAGMA integrity_check")?;
        let rows = st.query_map([], |r| r.get::<_, String>(0))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    };
    // The check runs on a read-only connection: a writable one that is dropped on a refusal
    // would checkpoint the log of a crashed writer into the file on close, and the checksum VFS
    // would write checksums over it, so "nothing was changed" would be false.
    {
        let probe = open(rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let found = integrity(&probe)?;
        if found != ["ok"] {
            return Err(Error::Corrupt(crate::Message::with_fix(
                format!(
                    "{target} fails PRAGMA integrity_check ({}), so new checksums would hide the damage and nothing was changed: ",
                    found.iter().take(3).cloned().collect::<Vec<_>>().join("; ")
                ),
                "restore a backup",
            )));
        }
    }
    let conn = open(rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    set_reserve_bytes(&conn, 8)?;
    conn.execute_batch("VACUUM")?;
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
    conn.execute_batch("PRAGMA checksum_verification = ON")?;
    let on: String = conn.query_row("PRAGMA checksum_verification", [], |r| r.get(0))?;
    if on != "1" {
        return Err(Error::Open(
            "the file has no checksums after VACUUM: it was rewritten with another page size or its reserved bytes did not change"
                .into(),
        ));
    }
    let after = integrity(&conn)?;
    if after != ["ok"] {
        return Err(Error::Corrupt(format!(
            "{target} fails PRAGMA integrity_check with the page check on after the rewrite ({})",
            after.iter().take(3).cloned().collect::<Vec<_>>().join("; ")
        ).into()));
    }
    Ok(())
}

/// The statements of a text, each with its closing semicolon, cut where SQLite says that a
/// statement is complete (`sqlite3_complete`, which knows that a trigger's body has semicolons
/// inside). A tail that is not complete (a syntax error, or no semicolon) stays one part for
/// SQLite to run and refuse.
///
/// One pass over the bytes, in time linear in the text: the same small state machine as
/// `sqlite3_complete` (its table, its tokens: strings and quoted names, `[..]`, comments, and
/// the `CREATE [TEMP] TRIGGER ... END;` body), run once instead of from the start of the
/// statement at each `;`, which took quadratic time for a text with many `;` in a string (#819).
///
/// It differs from `sqlite3_complete` in two places, both as SQLite's tokenizer reads a text: a
/// byte-order mark where a token begins is a blank (to `sqlite3_complete` it is part of the word
/// that follows, so it does not see the trigger in `\u{feff}CREATE TRIGGER`), and a variable
/// takes its `(...)` with it (`$a(;)` is one token, so its `;` ends no statement). Tests hold the
/// two equal on the scripts of the suite without these, and show both differences.
fn statements_of(sql: &str) -> Vec<&str> {
    let mut parts = cut_statements(sql);
    // a part of comments and blanks only is not a statement
    parts.retain(|p| first_word(p).is_some());
    parts
}

/// Every part that [`statements_of`] cuts, also one that is no statement.
fn cut_statements(sql: &str) -> Vec<&str> {
    // the states and tokens of sqlite3_complete (complete.c)
    const TRANS: [[u8; 8]; 8] = [
        // ;  WS OTHER EXPLAIN CREATE TEMP TRIGGER END
        [1, 0, 2, 3, 4, 2, 2, 2], // 0 invalid
        [1, 1, 2, 3, 4, 2, 2, 2], // 1 start
        [1, 2, 2, 2, 2, 2, 2, 2], // 2 normal
        [1, 3, 3, 2, 4, 2, 2, 2], // 3 explain
        [1, 4, 2, 2, 2, 4, 5, 2], // 4 create
        [6, 5, 5, 5, 5, 5, 5, 5], // 5 trigger
        [6, 6, 5, 5, 5, 5, 5, 7], // 6 semi
        [1, 7, 5, 5, 5, 5, 5, 5], // 7 end
    ];
    const SEMI: usize = 0;
    const WS: usize = 1;
    const OTHER: usize = 2;
    const EXPLAIN: usize = 3;
    const CREATE: usize = 4;
    const TEMP: usize = 5;
    const TRIGGER: usize = 6;
    const END: usize = 7;
    // a letter, a digit, `_`, `$`, or a byte of a multi-byte character
    let id_char = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80;
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut parts = Vec::new();
    let (mut start, mut i, mut state) = (0, 0, 1);
    // the first byte of the one that closes a quote, comment, or bracket, or `n` when none does
    let find = |from: usize, close: &[u8]| -> usize {
        bytes[from..]
            .windows(close.len())
            .position(|w| w == close)
            .map_or(n, |at| from + at)
    };
    'scan: while i < n {
        let c = bytes[i];
        let token = match c {
            b';' => SEMI,
            b' ' | b'\t' | b'\n' | b'\r' | 0x0c => WS,
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let end = find(i + 2, b"*/");
                if end == n {
                    break 'scan;
                }
                i = end + 1;
                WS
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                let end = find(i, b"\n");
                if end == n {
                    break 'scan;
                }
                i = end;
                WS
            }
            b'[' | b'`' | b'"' | b'\'' => {
                let close = if c == b'[' { b']' } else { c };
                let end = find(i + 1, &[close]);
                if end == n {
                    break 'scan;
                }
                i = end;
                OTHER
            }
            // a byte-order mark where a token begins is a blank to SQLite
            0xef if bytes[i..].starts_with("\u{feff}".as_bytes()) => {
                i += 2;
                WS
            }
            // a variable takes its `(...)` with it, whatever that holds (`$a(;)` is one token)
            b'$' | b'@' | b':' | b'#' => {
                let mut named = false;
                while i + 1 < n {
                    match bytes[i + 1] {
                        c if id_char(c) => (named, i) = (true, i + 1),
                        b':' if bytes.get(i + 2) == Some(&b':') => i += 2,
                        b'(' if named => {
                            let space = |c: &u8| c.is_ascii_whitespace() || *c == 0x0b;
                            i += 1;
                            while i + 1 < n && !space(&bytes[i + 1]) && bytes[i + 1] != b')' {
                                i += 1;
                            }
                            if bytes.get(i + 1) == Some(&b')') {
                                i += 1;
                            }
                            break;
                        }
                        _ => break,
                    }
                }
                OTHER
            }
            c if id_char(c) => {
                let mut end = i + 1;
                while end < n && id_char(bytes[end]) {
                    end += 1;
                }
                let word = &bytes[i..end];
                i = end - 1;
                let is = |w: &str| word.eq_ignore_ascii_case(w.as_bytes());
                if is("create") {
                    CREATE
                } else if is("trigger") {
                    TRIGGER
                } else if is("temp") || is("temporary") {
                    TEMP
                } else if is("end") {
                    END
                } else if is("explain") {
                    EXPLAIN
                } else {
                    OTHER
                }
            }
            _ => OTHER,
        };
        state = TRANS[state][token] as usize;
        if token == SEMI && state == 1 {
            parts.push(&sql[start..=i]);
            start = i + 1;
        }
        i += 1;
    }
    if !sql[start..].trim().is_empty() {
        parts.push(&sql[start..]);
    }
    parts
}

/// `sql` past the blanks, comments, and `;` it starts with.
fn past_blanks(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start_matches([' ', '\t', '\n', '\r', '\x0c', ';', '\u{feff}']);
        sql = if let Some(line) = sql.strip_prefix("--") {
            line.split_once('\n').map_or("", |(_, rest)| rest)
        } else if let Some(block) = sql.strip_prefix("/*") {
            block.split_once("*/").map_or("", |(_, rest)| rest)
        } else {
            return sql;
        };
    }
}

/// Refuse a text with a second statement before SQLite prepares any of it, for a text that runs
/// as one statement. `rusqlite` finds a second one by preparing the rest of the text, and SQLite
/// applies some PRAGMAs while it prepares them, so the refused call would change the setting
/// (#1024).
fn one_statement(sql: &str) -> rusqlite::Result<()> {
    // nearly every text has no `;`, or one at its end. What follows the first `;` may be inside
    // quoted text, so only blanks and more `;` there end the question
    let ends = |b: u8| matches!(b, b';' | b' ' | b'\t' | b'\n' | b'\r' | 0x0c);
    match sql.find(';') {
        Some(at) if !sql[at + 1..].bytes().all(ends) => {}
        _ => return Ok(()),
    }
    let sql = past_blanks(sql);
    match cut_statements(sql).first() {
        Some(first) if !past_blanks(&sql[first.len()..]).is_empty() => {
            Err(rusqlite::Error::MultipleStatement)
        }
        _ => Ok(()),
    }
}

/// The word that says what a statement writes: its first word, or for a `WITH` the first
/// `INSERT`, `REPLACE`, `UPDATE`, or `DELETE` outside brackets, quotes, and comments (the
/// statement after the common table expressions). `None` for a read: a `SELECT` or `VALUES` that
/// comes first ends the search, since `replace(...)` in it is a function.
fn writing_word(sql: &str) -> Option<String> {
    let b = sql.as_bytes();
    let (mut i, mut depth) = (0, 0usize);
    let skip = |from: usize, close: &[u8]| -> usize {
        b[from..]
            .windows(close.len())
            .position(|w| w == close)
            .map_or(b.len(), |at| from + at + close.len() - 1)
    };
    let first = first_word(sql)?;
    if first != "WITH" {
        return Some(first);
    }
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => i = skip(i + 1, &[b[i]]),
            b'[' => i = skip(i + 1, b"]"),
            b'-' if b.get(i + 1) == Some(&b'-') => i = skip(i, b"\n"),
            b'/' if b.get(i + 1) == Some(&b'*') => i = skip(i + 2, b"*/"),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            c if depth == 0 && c.is_ascii_alphabetic() => {
                let end = b[i..]
                    .iter()
                    .position(|c| !(c.is_ascii_alphanumeric() || *c == b'_'))
                    .map_or(b.len(), |n| i + n);
                let word = sql[i..end].to_ascii_uppercase();
                if matches!(word.as_str(), "INSERT" | "REPLACE" | "UPDATE" | "DELETE") {
                    return Some(word);
                }
                if matches!(word.as_str(), "SELECT" | "VALUES") {
                    return None;
                }
                i = end - 1;
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// The first word of a statement, in upper case, after blanks and comments.
fn first_word(part: &str) -> Option<String> {
    let mut rest = part;
    loop {
        rest = rest.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
        if let Some(r) = rest.strip_prefix("--") {
            rest = r.split_once('\n').map_or("", |(_, tail)| tail);
        } else if let Some(r) = rest.strip_prefix("/*") {
            rest = r.split_once("*/").map_or("", |(_, tail)| tail);
        } else {
            break;
        }
    }
    let word: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect();
    (!word.is_empty()).then(|| word.to_ascii_uppercase())
}

/// Whether a statement controls transactions, or is one that SQLite refuses inside one.
fn controls_transactions(part: &str) -> bool {
    matches!(
        first_word(part).as_deref(),
        Some(
            "BEGIN"
                | "COMMIT"
                | "END"
                | "ROLLBACK"
                | "SAVEPOINT"
                | "RELEASE"
                | "VACUUM"
                | "PRAGMA"
                | "ATTACH"
                | "DETACH"
        )
    )
}

/// The declared type of each column of a prepared statement. Reading them costs about 70 ns a
/// column, more than the rest of a one-row lookup, so [`Rows`] does not carry them (#161).
fn declared(st: &rusqlite::Statement<'_>) -> Vec<Option<String>> {
    st.columns()
        .map(|c| c.decl_type().map(str::to_owned))
        .collect()
}

/// A schema statement that HumemDB runs itself takes no parameters, and says so as SQLite does.
fn no_parameters(params: &[Value]) -> Result<()> {
    match params.len() {
        0 => Ok(()),
        n => Err(Error::from(rusqlite::Error::InvalidParameterCount(n, 0))),
    }
}

/// A SQL placeholder takes one scalar, as in every SQL driver (`sqlite3` refuses a list too). A
/// list or a map bound as text would make `IN (?)` match nothing without an error (#544), so it
/// is refused with the fix named. Cypher parameters are not checked here: a list is a value there.
fn check_sql_params(params: &[Value]) -> Result<()> {
    for (i, v) in params.iter().enumerate() {
        let what = match v {
            Value::List(_) => "a list",
            Value::Map(_) | Value::Entity(_) => "a map",
            _ => continue,
        };
        return Err(Error::Misuse(crate::Message::with_fix(
            format!(
                "SQL parameter {} is {what}, but a ? placeholder takes one scalar: ",
                i + 1
            ),
            "for IN, write one \
             ? per item (`IN (?, ?, ?)`) and pass the items; for a whole list as one value, pass \
             its JSON text and read it with `IN (SELECT value FROM json_each(?))`",
        )));
    }
    Ok(())
}

/// The rows of a prepared query, as SQLite stored them.
fn rows(st: &mut statements::Held<'_>, params: &[Value]) -> Result<Rows> {
    check_sql_params(params)?;
    let before = st.column_names();
    let prepared = st.get_status(rusqlite::StatementStatus::RePrepare);
    let mut found = st.query(rusqlite::params_from_iter(params.iter()))?;
    let mut next = found.next()?;
    let Some(first) = next else {
        drop(found);
        return Ok(Rows::with_columns(st.column_names()));
    };
    // the first step prepares the statement again when the schema has changed since the last run: the names and
    // the number of columns are then those of the new statement (#739)
    let now: &rusqlite::Statement<'_> = first.as_ref();
    let columns = if now.get_status(rusqlite::StatementStatus::RePrepare) == prepared {
        before
    } else {
        now.column_names().map(str::to_owned).collect()
    };
    let n = columns.len();
    let only_reads = now.readonly();
    let mut out = Rows::with_columns(columns);
    while let Some(r) = next {
        for i in 0..n {
            out.push_sql(r.get_ref(i)?)?;
        }
        if !out.end_row()? && only_reads {
            break;
        }
        next = found.next()?;
    }
    Ok(out)
}

/// What a Cypher call on a connection gave: rows, or, on a reader, a program that is not a read,
/// for the writer to run. `Rows` is the common case and holds its buffers by value: boxing it
/// would add an allocation to every Cypher call (#161).
#[allow(clippy::large_enum_variant)]
enum Ran {
    Rows(Rows),
    NotRead(MappingVersion, Arc<Program>),
    /// A read that could be heavy (`Program::scan`), not run: `Database::cypher` asks the router
    /// for the copy first (#49).
    #[cfg(feature = "analytics")]
    Heavy(MappingVersion, Arc<Program>),
}

impl Ran {
    fn rows(self) -> Result<Rows> {
        match self {
            Ran::Rows(rows) => Ok(rows),
            Ran::NotRead(..) => Err(Error::Program("a write was not run".into())),
            #[cfg(feature = "analytics")]
            Ran::Heavy(..) => Err(Error::Program("a read for the router was not run".into())),
        }
    }
}

/// SQL and Cypher on one SQLite connection, in its transactions: what the writer and the
/// readers are made of. Used by one thread at a time (`rusqlite`'s connection is `Send`, not
/// `Sync`), lent out by a [`Pool`].
struct Connection {
    /// The prepared statements of `conn`. Declared first, so that they are finalized before the
    /// connection closes ([`statements::Statements::take`]).
    statements: statements::Statements,
    /// HumemDB's own transaction and savepoint statements, prepared once (#713). A cache of their own, which no
    /// caller's text is looked up in: the authorizer refuses a `COMMIT` or `SAVEPOINT` in a block while SQLite
    /// prepares it, so a caller's statement must never find one of these prepared. Declared before `conn` too.
    control: statements::Statements,
    conn: rusqlite::Connection,
    /// The mapping version when the open transaction started, when known. A program compiled
    /// in a transaction that has changed the schema is not cached: a rollback takes the change
    /// back, and the next change would reuse the same schema version.
    txn_start: Cell<Option<MappingVersion>>,
    /// In a transaction block whose transaction SQLite rolled back by itself: how, with the
    /// start of the statement. Cleared when the next block begins.
    ended: RefCell<Option<String>>,
    /// What the authorizer saw while SQLite prepared statements here.
    seen: Arc<Seen>,
    /// SQLite's wait for a lock was shortened to the call's time.
    short_wait: Cell<Option<Duration>>,
    /// The writer, not a reader.
    writer: bool,
    /// Read-only transactions pin the statistics version before their first read.
    snapshot: Cell<Option<u64>>,
    /// The check that stops a statement ([`Options::progress`]), for work that runs none.
    progress: Option<Progress>,
    /// This connection's `foreign_keys` setting.
    foreign_keys: Cell<bool>,
    /// The `journal_size_limit` that HumemDB last set here: -1 while the copy is set up, then steps down to
    /// `LOG_LIMIT`; `NOT_MEASURED` on a file's connection until the first `take_settings` (#849).
    #[cfg(feature = "analytics")]
    log_limit: Cell<i64>,
    /// A write runs in a transaction of its own, which no later statement can add to.
    own_write: Cell<bool>,
    /// The text of the last program-cache key made here, kept so that a call makes its key in
    /// memory that is already there (#347).
    key_buf: RefCell<String>,
    /// A read that could be heavy runs here, not through the router (#49): set while the router's
    /// fallback runs it.
    #[cfg(feature = "analytics")]
    route_off: Cell<bool>,
    /// The statement that the last `Step::Query` of `run` used: what [`statements::Statements::mark`]
    /// had written down for it, and its count of times SQLite prepared it again, read after the
    /// rows were read (#347).
    last_query: Cell<Option<(Option<statements::Checked>, i32)>>,
    /// The names that the mapping last read for this connection could find rows of in the open
    /// graph under (see [`catalog::watched`]); empty for a file with no open graph.
    watched: RefCell<Vec<(bool, String)>>,
    /// The [`Shared::watched_gen`] that `watched` was copied at.
    watched_gen: Cell<u64>,
    /// What [`Connection::held_hash`] last measured: the schema version, `data_version`, and this
    /// connection's `total_changes` it was measured at, and the hash.
    held_seen: Cell<(i64, i64, i64, u64)>,
}

/// The most statements that a connection keeps prepared: the size of the cache of Python's
/// `sqlite3` (the statements of a program, and a caller's SQL, stay prepared; rusqlite's own is
/// 16).
const STATEMENTS: usize = 128;

/// `BEGIN IMMEDIATE`, `COMMIT`, `ROLLBACK`, and the savepoint of a Cypher program and its release.
const CONTROL_STATEMENTS: usize = 5;

/// What a connection's authorizer saw while SQLite prepared statements on it (#176).
#[derive(Default)]
struct Seen {
    /// The authorizer noted something on the statement SQLite is preparing (any field below,
    /// or a refusal): a cached run of it would not note it again.
    touched: AtomicBool,
    /// The connection may have temp objects or attached databases: set by a statement that
    /// creates or drops one, until a recheck finds none.
    local: AtomicBool,
    /// A statement created or dropped one since the last recheck.
    recheck: AtomicBool,
    /// The last recheck found [`TEMP_COUNTER`].
    counter: AtomicBool,
    /// The last statement prepared calls a function that reads the connection's own state.
    state: AtomicBool,
    /// A Cypher write is running, whose temporary table of held rows is HumemDB's own: it
    /// does not send reads to the writer.
    writing: AtomicBool,
    /// A statement set `foreign_keys`.
    foreign_keys: AtomicBool,
    /// A statement may have refreshed the index estimates.
    analyzed: AtomicBool,
    /// A statement set `case_sensitive_like`, which changes what `LIKE` means on this connection alone: reads
    /// with a `LIKE` then stay on SQLite (`routing.rs`).
    #[cfg(feature = "analytics")]
    case_like: AtomicBool,
    /// The caller set `journal_size_limit` on the writer: it stays as they set it.
    #[cfg(feature = "analytics")]
    log_limit: AtomicBool,
    /// HumemDB's own statement runs, which [`Options::restricted`] does not hold back.
    own: AtomicBool,
    /// A read that never writes prepares a PRAGMA: one that changes something is refused.
    reading: AtomicBool,
    /// SQLite is preparing the caller's SQL inside a transaction block ([`CallerSql`]).
    caller_in_block: AtomicBool,
}

/// The fix for a transaction statement in the SQL of a block (#202).
const IN_BLOCK_WHY: &str = "BEGIN, COMMIT, END, ROLLBACK, SAVEPOINT, and RELEASE are \
     refused in a transaction block, which begins and ends its own transaction: ";

/// The fix for a transaction statement in the SQL of a block (#202).
const IN_BLOCK_FIX: &str = "take the \
     statement out, and end the block to commit or roll back (return Ok or Err from \
     Database::transaction, or call OwnedTransaction::commit or OwnedTransaction::rollback; \
     in Python, leave the `with` block, or raise an exception in it)";

/// The words that a statement of SQLite begins with.
const STATEMENT_WORDS: [&str; 23] = [
    "ALTER",
    "ANALYZE",
    "ATTACH",
    "BEGIN",
    "COMMIT",
    "CREATE",
    "DELETE",
    "DETACH",
    "DROP",
    "END",
    "EXPLAIN",
    "INSERT",
    "PRAGMA",
    "REINDEX",
    "RELEASE",
    "REPLACE",
    "ROLLBACK",
    "SAVEPOINT",
    "SELECT",
    "UPDATE",
    "VACUUM",
    "VALUES",
    "WITH",
];

/// Whether a text is `EXPLAIN QUERY PLAN` of a `SELECT`, `WITH`, or `VALUES`.
fn explains_a_read(sql: &str) -> bool {
    let mut rest = sql;
    for word in ["explain", "query", "plan"] {
        rest = after_comments(rest);
        let len = rest.bytes().take_while(u8::is_ascii_alphabetic).count();
        if !rest[..len].eq_ignore_ascii_case(word) {
            return false;
        }
        rest = &rest[len..];
    }
    sql_kind(after_comments(rest)) == Kind::Read
}

fn read_only_refusal() -> Error {
    Error::ReadOnly(Message::with_fix(READ_ONLY_WHY, READ_ONLY_FIX))
}

/// Why a read-only transaction refused a statement, and what to do then.
const READ_ONLY_WHY: &str = "a read cannot write: it takes SELECT, \
     WITH, and VALUES statements that only read, EXPLAIN QUERY PLAN of them, and Cypher reads, \
     and this is none of these (a read-only transaction also refuses last_insert_rowid(), \
     changes(), and total_changes()). ";
const READ_ONLY_FIX: &str = "Write with execute or cypher, outside a read-only transaction";

/// The functions whose answer is state of the connection that runs them.
const STATE_FUNCTIONS: [&str; 3] = ["last_insert_rowid", "changes", "total_changes"];

/// Whether the writer's connection has temp objects or attached databases.
const LOCAL_OBJECTS: &str = "SELECT EXISTS (SELECT 1 FROM temp.sqlite_schema \
     WHERE name NOT IN ('humemdb_held', 'humemdb_gone', 'humemdb_carried', 'sqlite_sequence')) \
     OR EXISTS (SELECT 1 FROM pragma_database_list WHERE name NOT IN ('main', 'temp'))";

/// Whether the writer's connection has `temp.sqlite_sequence`, which SQLite keeps after the last temporary table with
/// `AUTOINCREMENT` is dropped. It is not one of the [`LOCAL_OBJECTS`], which keep the copy and Cypher away; SQL reads
/// stay on the writer, where the name `sqlite_sequence` means this table (#951).
const TEMP_COUNTER: &str =
    "SELECT EXISTS (SELECT 1 FROM temp.sqlite_schema WHERE name = 'sqlite_sequence')";

/// The authorizer of a connection, called while SQLite prepares a statement: it notes what
/// makes the writer's connection differ from a reader's, on the writer it denies the PRAGMAs
/// that would break the one writer beside read-only connections, and in the caller's SQL inside
/// a block it denies the transaction statements.
fn authorize(
    seen: &Seen,
    writer: bool,
    file: bool,
    restricted: bool,
    ctx: AuthContext<'_>,
) -> Authorization {
    use rusqlite::hooks::AuthAction as A;
    // it reads and sets addresses of this program's memory, and SQLite takes it where its argument is a parameter
    if let A::Function { function_name } = ctx.action
        && function_name.eq_ignore_ascii_case("fts3_tokenizer")
    {
        error::refuse(Error::Forbidden(Message::with_fix(
            "HumemDB does not take fts3_tokenizer(): ",
            "name one of SQLite's own tokenizers in CREATE VIRTUAL TABLE, as in tokenize=porter",
        )));
        return Authorization::Deny;
    }
    if restricted
        && !seen.own.load(Ordering::Relaxed)
        && let Some(why) = forbidden(seen, &ctx)
    {
        error::refuse(Error::Forbidden(why));
        return Authorization::Deny;
    }
    if let A::Pragma {
        pragma_name,
        pragma_value,
    } = ctx.action
        && seen.reading.load(Ordering::Relaxed)
        && !seen.own.load(Ordering::Relaxed)
        && !reads_pragma(pragma_name, pragma_value)
    {
        error::refuse(read_only_refusal());
        return Authorization::Deny;
    }
    let local = |seen: &Seen| {
        seen.touched.store(true, Ordering::Relaxed);
        seen.local.store(true, Ordering::Relaxed);
        seen.recheck.store(true, Ordering::Relaxed);
    };
    match ctx.action {
        A::CreateTempTable { table_name } | A::DropTempTable { table_name }
            if (table_name == HELD || table_name == GONE || table_name == CARRIED)
                && seen.writing.load(Ordering::Relaxed) => {}
        // the index of its primary key
        A::CreateTempIndex { table_name, .. }
            if table_name == GONE && seen.writing.load(Ordering::Relaxed) => {}
        A::CreateTempIndex { .. }
        | A::CreateTempTable { .. }
        | A::CreateTempTrigger { .. }
        | A::CreateTempView { .. }
        | A::DropTempIndex { .. }
        | A::DropTempTable { .. }
        | A::DropTempTrigger { .. }
        | A::DropTempView { .. }
        | A::Attach { .. }
        | A::Detach { .. } => local(seen),
        // ATTACH ?1 and DETACH ?1: a bound name is not known while the statement is prepared
        A::Unknown { code, .. }
            if code == rusqlite::ffi::SQLITE_ATTACH || code == rusqlite::ffi::SQLITE_DETACH =>
        {
            local(seen)
        }
        // CREATE TABLE temp.t, without the word TEMP, and a virtual table there
        A::CreateTable { .. }
        | A::CreateView { .. }
        | A::CreateVtable { .. }
        | A::DropVtable { .. }
            if ctx.database_name == Some("temp") =>
        {
            local(seen)
        }
        A::AlterTable {
            database_name: "temp",
            ..
        } => local(seen),
        A::Analyze { .. }
        | A::Insert {
            table_name: "sqlite_stat1",
        }
        | A::Delete {
            table_name: "sqlite_stat1",
        }
        | A::Update {
            table_name: "sqlite_stat1",
            ..
        } if writer => {
            seen.touched.store(true, Ordering::Relaxed);
            seen.analyzed.store(true, Ordering::Relaxed);
        }
        A::Function { function_name }
            if STATE_FUNCTIONS
                .iter()
                .any(|f| function_name.eq_ignore_ascii_case(f)) =>
        {
            seen.touched.store(true, Ordering::Relaxed);
            seen.state.store(true, Ordering::Relaxed)
        }
        A::Pragma {
            pragma_name,
            pragma_value: Some(value),
        } if writer && !seen.own.load(Ordering::Relaxed) => {
            seen.touched.store(true, Ordering::Relaxed);
            if let Some(fix) = refused_pragma(pragma_name, value, file) {
                error::refuse(Error::Misuse(fix));
                return Authorization::Deny;
            }
            #[cfg(feature = "analytics")]
            if pragma_name.eq_ignore_ascii_case("case_sensitive_like") {
                seen.case_like.store(true, Ordering::Relaxed);
            }
            if pragma_name.eq_ignore_ascii_case("foreign_keys") {
                seen.foreign_keys.store(true, Ordering::Relaxed);
            }
            #[cfg(feature = "analytics")]
            // `temp.` and an attached database have limits of their own
            if pragma_name.eq_ignore_ascii_case("journal_size_limit")
                && ctx
                    .database_name
                    .is_none_or(|d| d.eq_ignore_ascii_case("main"))
            {
                seen.log_limit.store(true, Ordering::Relaxed);
            }
        }
        A::Transaction { .. } | A::Savepoint { .. }
            if seen.caller_in_block.load(Ordering::Relaxed) =>
        {
            seen.touched.store(true, Ordering::Relaxed);
            error::refuse(Error::Misuse(Message::with_fix(IN_BLOCK_WHY, IN_BLOCK_FIX)));
            return Authorization::Deny;
        }
        _ => {}
    }
    Authorization::Allow
}

/// The most bytes of one value, and of one stored row, in a [restricted](Options::restricted) database; SQLite's own limit of
/// a billion lets one small statement take that much memory.
const LONGEST_RESTRICTED: i32 = 128 << 20;

/// What SQLite recommends for statements of others (<https://www.sqlite.org/security.html>), on every connection of a
/// restricted database, also the ones that only HumemDB writes on: a trigger of a caller's may run there.
fn defend(conn: &rusqlite::Connection) -> Result<()> {
    conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
    conn.set_limit(
        rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH,
        LONGEST_RESTRICTED,
    )?;
    Ok(())
}

/// The PRAGMAs that a [restricted](Options::restricted) database takes with any argument: they
/// read what the argument names, or write a number of the caller's in this file.
const PRAGMAS_WITH_ARGUMENT: [&str; 13] = [
    "table_info",
    "table_xinfo",
    "table_list",
    "index_list",
    "index_info",
    "index_xinfo",
    "foreign_key_list",
    "foreign_key_check",
    "integrity_check",
    "quick_check",
    "user_version",
    "defer_foreign_keys",
    "wal_checkpoint",
];

/// The PRAGMAs that a restricted database takes without an argument, which only reads them.
const PRAGMAS_TO_READ: [&str; 18] = [
    "application_id",
    "busy_timeout",
    "cache_size",
    "checksum_verification",
    "data_version",
    "encoding",
    "foreign_keys",
    "freelist_count",
    "journal_mode",
    // the vector index reads it on the connection that searches or writes
    "locking_mode",
    "max_page_count",
    "module_list",
    "page_count",
    "page_size",
    "recursive_triggers",
    "schema_version",
    "secure_delete",
    "synchronous",
];

/// The name in a `PRAGMA [schema.]name ...` statement, which starts at `sql`; empty where it is quoted.
fn pragma_name(sql: &str) -> &str {
    let word = |s: &str| {
        s.find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(s.len())
    };
    let rest = after_comments(&sql[word(sql)..]);
    let (name, rest) = rest.split_at(word(rest));
    match after_comments(rest).strip_prefix('.') {
        Some(rest) => {
            let rest = after_comments(rest);
            &rest[..word(rest)]
        }
        None => name,
    }
}

/// Whether a PRAGMA only reads: one that describes the schema or checks the file, or a setting
/// asked without a value.
fn reads_pragma(name: &str, value: Option<&str>) -> bool {
    let listed = |list: &[&str]| list.iter().any(|p| name.eq_ignore_ascii_case(p));
    // the first ten of them describe or check; the rest of the list writes
    listed(&PRAGMAS_WITH_ARGUMENT[..10])
        || value.is_none() && (listed(&PRAGMAS_TO_READ) || listed(&["user_version"]))
}

/// Why a [restricted](Options::restricted) database refuses what SQLite is about to do, `None`
/// when it takes it.
fn forbidden(seen: &Seen, ctx: &AuthContext<'_>) -> Option<Message> {
    use rusqlite::ffi::{SQLITE_ATTACH, SQLITE_DETACH};
    use rusqlite::hooks::AuthAction as A;
    let listed = |list: &[&str], name: &str| list.iter().any(|p| name.eq_ignore_ascii_case(p));
    let file = || {
        Some(Message::with_fix(
            "a restricted database reaches no other file, so ATTACH, DETACH, and VACUUM are \
             refused: ",
            "run it on the file opened without restricted",
        ))
    };
    let temporary = || {
        Some(Message::with_fix(
            "a restricted database takes no temporary tables, views, or triggers, which would \
             change what other callers see: ",
            "create it without TEMP",
        ))
    };
    // the temporary tables that a Cypher write of HumemDB's makes for itself
    let held = |table: &str| {
        (table == HELD || table == GONE || table == CARRIED) && seen.writing.load(Ordering::Relaxed)
    };
    match ctx.action {
        A::Attach { .. } | A::Detach { .. } => file(),
        A::Unknown { code, .. } if code == SQLITE_ATTACH || code == SQLITE_DETACH => file(),
        A::CreateTempTable { table_name } | A::DropTempTable { table_name } if held(table_name) => {
            None
        }
        A::CreateTempIndex { table_name, .. } if held(table_name) => None,
        A::CreateTempIndex { .. }
        | A::CreateTempTable { .. }
        | A::CreateTempTrigger { .. }
        | A::CreateTempView { .. }
        | A::DropTempIndex { .. }
        | A::DropTempTable { .. }
        | A::DropTempTrigger { .. }
        | A::DropTempView { .. } => temporary(),
        // CREATE TABLE temp.t, without the word TEMP
        A::CreateTable { .. } | A::CreateView { .. } if ctx.database_name == Some("temp") => {
            temporary()
        }
        // a rename would give a table of HumemDB's own the name of one of the file's
        A::AlterTable {
            database_name: "temp",
            ..
        } => temporary(),
        A::CreateVtable { .. } | A::DropVtable { .. } if ctx.database_name == Some("temp") => {
            temporary()
        }
        A::Function { function_name } if function_name.eq_ignore_ascii_case("load_extension") => {
            Some("a restricted database loads no extension".into())
        }
        // outside a transaction it would hold for the next one, which may be another caller's
        A::Pragma {
            pragma_name,
            pragma_value: Some(_),
        } if pragma_name.eq_ignore_ascii_case("defer_foreign_keys")
            && !seen.caller_in_block.load(Ordering::Relaxed) =>
        {
            Some(Message::with_fix(
                "PRAGMA defer_foreign_keys holds until a transaction ends: ",
                "set it as a statement of the transaction that it is for",
            ))
        }
        A::Pragma {
            pragma_name,
            pragma_value,
        } if !(listed(&PRAGMAS_WITH_ARGUMENT, pragma_name)
            || pragma_value.is_none() && listed(&PRAGMAS_TO_READ, pragma_name)) =>
        {
            Some(Message::with_fix(
                format!(
                    "PRAGMA {pragma_name} is not one that a restricted database takes, or not with \
                     a value: "
                ),
                format!(
                    "it takes {} with or without one, and reads {}",
                    PRAGMAS_WITH_ARGUMENT.join(", "),
                    PRAGMAS_TO_READ.join(", ")
                ),
            ))
        }
        _ => None,
    }
}

/// The fix for a PRAGMA that would break the one writer beside read-only connections.
fn refused_pragma(name: &str, value: &str, file: bool) -> Option<Message> {
    let v = value.trim().to_ascii_lowercase();
    let off = matches!(v.as_str(), "0" | "off" | "false" | "no");
    if name.eq_ignore_ascii_case("query_only") && !off {
        return Some(Message::with_fix(
            "PRAGMA query_only would make HumemDB's one writer refuse every write: reads \
             already run on read-only connections, so ",
            "leave it off",
        ));
    }
    if name.eq_ignore_ascii_case("locking_mode") && v == "exclusive" {
        return Some(Message::with_fix(
            "PRAGMA locking_mode = EXCLUSIVE would lock the read-only connections out of the \
             file, and HumemDB runs reads beside the writer: ",
            "keep the locking mode NORMAL",
        ));
    }
    if file && name.eq_ignore_ascii_case("journal_mode") && v != "wal" {
        return Some(Message::with_fix(
            format!(
                "PRAGMA journal_mode = {value} would take the file out of WAL mode, which HumemDB \
                 needs to run reads beside the writer: "
            ),
            "keep WAL",
        ));
    }
    None
}

impl Connection {
    /// A connection with the vector functions, foreign keys on, a busy timeout of
    /// [`BUSY_TIMEOUT`], and the authorizer of [`authorize`]; a reader refuses writes
    /// (`query_only`). The writer passes its pool's [`Seen`].
    #[allow(clippy::too_many_arguments)]
    fn open_checked(
        target: &str,
        file: bool,
        identity: &OnceLock<FileId>,
        readonly: bool,
        seen: Option<Arc<Seen>>,
        progress: Option<&Progress>,
        checksums: bool,
        durability: Durability,
        tuning: Tuning,
        restricted: bool,
    ) -> Result<Connection> {
        if !file {
            return Connection::open(
                target, false, true, readonly, seen, progress, checksums, durability, tuning,
                restricted,
            );
        }
        let path = Path::new(target);
        let want = identity.get().copied();
        // the file that the first connection opened must still be the one at the path, before
        // and after this open
        if want.is_some() && file_identity(path) != want {
            return Err(fileid::replaced(path));
        }
        let conn = Connection::open(
            target,
            true,
            want.is_none(),
            readonly,
            seen,
            progress,
            checksums,
            durability,
            tuning,
            restricted,
        )?;
        match want {
            Some(w) if file_identity(path) != Some(w) => Err(fileid::replaced(path)),
            Some(_) => Ok(conn),
            None => {
                if let Some(id) = file_identity(path) {
                    let _ = identity.set(id);
                }
                Ok(conn)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn open(
        target: &str,
        file: bool,
        create: bool,
        readonly: bool,
        seen: Option<Arc<Seen>>,
        progress: Option<&Progress>,
        checksums: bool,
        durability: Durability,
        tuning: Tuning,
        restricted: bool,
    ) -> Result<Connection> {
        let mut conn = open_sqlite(target, file, create, checksums, durability, tuning)?;
        if readonly {
            conn.execute_batch("PRAGMA query_only = ON")?;
        }
        if restricted {
            defend(&conn)?;
        }
        let writer = seen.is_some();
        let seen = seen.unwrap_or_default();
        // a new connection has no temp objects or attached databases
        seen.local.store(false, Ordering::Relaxed);
        seen.recheck.store(false, Ordering::Relaxed);
        seen.counter.store(false, Ordering::Relaxed);
        #[cfg(feature = "analytics")]
        seen.log_limit.store(false, Ordering::Relaxed);
        let hook = seen.clone();
        conn.authorizer(Some(move |ctx: AuthContext<'_>| {
            authorize(&hook, writer, file, restricted, ctx)
        }))?;
        // the same size as the cache of Python's `sqlite3`: the statements of a program, and a
        // caller's SQL, stay prepared (rusqlite's own is 16)
        conn.set_prepared_statement_cache_capacity(STATEMENTS);
        // the caller's check comes first: a stop that it asked for is an error, and never the end of a time limit
        match progress {
            // SQLite takes zero or less as no check at all
            Some(p) if p.every > 0 => {
                let check = p.check.clone();
                // the clocks are looked at more often than a caller with a long `every` asks for its check, and
                // less often than one with a short: a rollback after the time was up is not stopped too
                let asked = i64::from(p.every);
                let every = p.every.min(limits::LIMIT_EVERY_MAX);
                let (mut to_check, mut to_look) = (0i64, 0i64);
                let look = move || {
                    to_check += i64::from(every);
                    to_look += i64::from(every);
                    if to_check >= asked {
                        to_check -= asked;
                        if check() {
                            return true;
                        }
                    }
                    if to_look < i64::from(limits::LIMIT_EVERY) {
                        return false;
                    }
                    to_look = 0;
                    time_is_up()
                };
                conn.progress_handler(every, Some(look))?;
            }
            _ => conn.progress_handler(limits::LIMIT_EVERY, Some(time_is_up))?,
        }
        // from the commit of a write on, no time limit stops the call (#998)
        conn.commit_hook(Some(|| {
            limits::committed();
            false
        }))?;
        Ok(Connection {
            statements: statements::Statements::new(STATEMENTS),
            control: statements::Statements::new(CONTROL_STATEMENTS),
            conn,
            txn_start: Cell::new(None),
            ended: RefCell::new(None),
            seen,
            writer,
            snapshot: Cell::new(None),
            progress: progress.cloned(),
            short_wait: Cell::new(None),
            foreign_keys: Cell::new(true),
            #[cfg(feature = "analytics")]
            log_limit: Cell::new(if file { NOT_MEASURED } else { LOG_LIMIT }),
            own_write: Cell::new(false),
            key_buf: RefCell::new(String::new()),
            #[cfg(feature = "analytics")]
            route_off: Cell::new(false),
            last_query: Cell::new(None),
            watched: RefCell::new(Vec::new()),
            watched_gen: Cell::new(0),
            held_seen: Cell::new((-1, -1, -1, 0)),
        })
    }

    /// Let SQLite wait for another process's lock no longer than the call has ([`Limits::time`]).
    fn wait_no_longer(&self) -> Result<()> {
        if let Some(left) = limits::left() {
            // a little more than is left: SQLite counts its sleeps, and a wait that gave up
            // must be one whose time is up
            let wait = left + Duration::from_millis(5);
            let before: i64 =
                self.own(|| self.conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0)))?;
            let before = Duration::from_millis(before.max(0) as u64);
            if wait < before {
                self.conn.busy_timeout(wait)?;
                self.short_wait.set(Some(before));
            }
        }
        Ok(())
    }

    fn wait_as_before(&self) -> Result<()> {
        if let Some(before) = self.short_wait.take() {
            self.conn.busy_timeout(before)?;
        }
        Ok(())
    }

    /// Run a statement of HumemDB's own that sets what a [restricted](Options::restricted)
    /// database does not let a caller set.
    fn own<T>(&self, run: impl FnOnce() -> T) -> T {
        let was = self.seen.own.swap(true, Ordering::Relaxed);
        let out = run();
        self.seen.own.store(was, Ordering::Relaxed);
        out
    }

    /// Run `f` with writes switched off on the writer (`PRAGMA query_only`, as a reader has
    /// it). A transaction block's writer is not here: this is for a call of its own.
    fn without_writes<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        // also after an ON that was interrupted, which SQLite has applied already, and a panic
        struct Back<'a>(&'a Connection);
        impl Drop for Back<'_> {
            fn drop(&mut self) {
                let off = "PRAGMA query_only = OFF";
                // SQLite applies it while it prepares, so an interrupt of the step leaves it off
                let _ = self.0.own(|| self.0.conn.execute_batch(off));
            }
        }
        let _back = Back(self);
        self.own(|| self.conn.execute_batch("PRAGMA query_only = ON"))?;
        f()
    }

    /// Take the settings that every connection of the `Database` shares: `foreign_keys`, and on the writer the log's
    /// size limit, which depends on the copy.
    fn take_settings(&self, sh: &Shared) -> Result<()> {
        let on = sh.foreign_keys.load(Ordering::Relaxed);
        if self.foreign_keys.get() != on {
            self.own(|| {
                self.conn.execute_batch(if on {
                    "PRAGMA foreign_keys = ON"
                } else {
                    "PRAGMA foreign_keys = OFF"
                })
            })?;
            self.foreign_keys.set(on);
        }
        // The commit that restarts the log cuts its file back to the limit, and the time grows with the bytes cut: after
        // a background build of the copy that was one write of 0.2 s or more (#849). While the copy is set up, nothing
        // is cut. After it is given up, the limit follows the file down, so that each restart of the log cuts
        // `LOG_CUT` at most.
        #[cfg(feature = "analytics")]
        if self.writer && !self.seen.log_limit.load(Ordering::Relaxed) {
            let keeps = sh.analytics.keeps_log();
            let limit = if keeps || self.log_limit.get() != LOG_LIMIT {
                log_limit(&self.conn, keeps)
            } else {
                LOG_LIMIT
            };
            if self.log_limit.get() != limit {
                let set = self.own(|| {
                    self.conn
                        .execute_batch(&format!("PRAGMA journal_size_limit = {limit}"))
                });
                // the authorizer saw this one too, also when it then failed (a stop by `Progress`)
                self.seen.log_limit.store(false, Ordering::Relaxed);
                set?;
                self.log_limit.set(limit);
            }
        }
        Ok(())
    }

    /// ANALYZE writes the statistics inside the transaction. Readers must
    /// keep the previous version until the new estimates are visible.
    fn publish_statistics(&self, sh: &Shared) {
        if self.seen.analyzed.load(Ordering::Relaxed) {
            if self.in_transaction() {
                self.txn_start.set(None);
                return;
            }
            self.seen.analyzed.store(false, Ordering::Relaxed);
            sh.statistics_gen.fetch_add(1, Ordering::Release);
        }
    }

    /// After a statement on the writer: the recheck of its temp objects and attached databases
    /// when a statement created or dropped one, and its `foreign_keys` setting, for every
    /// connection, when a statement set it.
    fn after_write(&self, sh: &Shared) {
        if !self.writer {
            return;
        }
        self.publish_statistics(sh);
        let ask = |sql: &str| -> rusqlite::Result<bool> {
            self.own(|| {
                self.statements
                    .take(&self.conn, sql)?
                    .query_row([], |r| r.get(0))
            })
        };
        if self.seen.recheck.swap(false, Ordering::Relaxed) {
            // kept when the recheck fails: a read on the writer is right either way
            let local = ask(LOCAL_OBJECTS).unwrap_or(true);
            self.seen.local.store(local, Ordering::Relaxed);
            let counter = ask(TEMP_COUNTER).unwrap_or(true);
            self.seen.counter.store(counter, Ordering::Relaxed);
        }
        if self.seen.foreign_keys.swap(false, Ordering::Relaxed)
            && let Ok(on) = ask("PRAGMA foreign_keys")
        {
            self.foreign_keys.set(on);
            sh.foreign_keys.store(on, Ordering::Relaxed);
        }
    }

    /// SQLite's error for the failure of `sql`, and for SQLite's tokenizer error for
    /// PostgreSQL's `x::date` cast of a value that is not a vector says the SQLite form (#618).
    fn sql_error_of(&self, sql: &str, e: rusqlite::Error) -> Error {
        let tokenizer = match &e {
            rusqlite::Error::SqliteFailure(_, Some(m))
            | rusqlite::Error::SqlInputError { msg: m, .. } => {
                // only the cast's own colon: another rejected token keeps SQLite's error
                m.starts_with("unrecognized token: \":")
            }
            _ => false,
        };
        match (tokenizer, vector_sql::cast_hint(sql)) {
            (true, Some(refusal)) => Error::Misuse(refusal),
            _ => Error::from(e),
        }
    }

    /// Whether a SQL entry point hands the statement to the graph schema (#511): `CREATE NODE
    /// TABLE` and `CREATE REL TABLE`, which SQLite does not know, and `ALTER TABLE` or `DROP
    /// TABLE` of a table that they declared.
    fn is_graph_schema(&self, sql: &str) -> bool {
        use humemdb_cypher::graph_schema::Route;
        // DML cannot create or drop an index. In particular a repeated parameterized
        // INSERT should get to the statement cache without tokenizing its values.
        if sql_kind(after_comments(sql)) != Kind::Other {
            return false;
        }
        // (a lookup that fails is made again where the statement runs, which gives its error)
        if vector_sql::is_create_index(sql) || !matches!(self.dropped_search_index(sql), Ok(None)) {
            return true;
        }
        match humemdb_cypher::graph_schema::route(sql) {
            Some(Route::Create) => true,
            Some(Route::OnTable(table)) => {
                catalog::read_declared(&self.conn)
                    .is_ok_and(|d| d.iter().any(|d| d.table.eq_ignore_ascii_case(&table)))
                    || self.indexed_table_change(sql).is_some()
            }
            _ => false,
        }
    }

    /// The vector or full-text index that a `DROP INDEX` names (#1131): SQLite knows it as tables and triggers, not as an index.
    /// An index that SQLite finds by the name takes the statement: an ordinary one, or a temp one where the statement does not
    /// say `main`.
    fn dropped_search_index(&self, sql: &str) -> Result<Option<String>> {
        let Some((name, main)) = vector_sql::dropped_index(sql) else {
            return Ok(None);
        };
        let one = |sql: &str, p: &[&dyn rusqlite::ToSql]| -> Result<Option<String>> {
            match self.conn.query_row(sql, p, |r| r.get(0)) {
                Ok(name) => Ok(Some(name)),
                Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                Err(e) => Err(Error::from(e)),
            }
        };
        let record =
            "SELECT name FROM main.sqlite_schema WHERE type = 'table' AND name = 'humemdb_objects'";
        if one(record, &[])?.is_none() {
            return Ok(None);
        }
        let named = |also: &str| {
            format!(
                "SELECT name FROM main.humemdb_objects WHERE kind IN ('VECTOR', 'FULLTEXT') \
             AND name = ?1 COLLATE NOCASE {also} \
             AND NOT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = 'index' AND name = ?1 COLLATE NOCASE) \
             AND (?2 OR NOT EXISTS (SELECT 1 FROM temp.sqlite_schema WHERE type = 'index' AND name = ?1 COLLATE NOCASE)) \
             ORDER BY name = ?1 DESC LIMIT 1"
            )
        };
        let found = one(&named(""), &[&name, &main])?;
        if let Some(first) = &found
            && *first != name
            && let Some(second) = one(&named("AND name <> ?3"), &[&name, &main, first])?
        {
            return Err(Error::Misuse(Message::with_fix(
                format!("the name {name} fits the indexes {first} and {second}: "),
                "write the name of the one to drop as it stands here",
            )));
        }
        Ok(found)
    }

    /// `DROP TABLE` or `ALTER TABLE ... RENAME` of a table that has a search index (#817): the
    /// change, and the names of its indexes. An index belongs to its table, so the statement takes
    /// the index with it, or lets it follow. A column of a table that `CREATE NODE TABLE` declared
    /// is not renamed here: that statement refuses a column that an index covers.
    fn indexed_table_change(
        &self,
        sql: &str,
    ) -> Option<(humemdb_cypher::graph_schema::TableChange, Vec<String>)> {
        use humemdb_cypher::graph_schema::TableChange;
        let change = humemdb_cypher::graph_schema::table_change(sql)?;
        let table = change.table();
        if matches!(change, TableChange::RenameColumn { .. })
            && catalog::read_declared(&self.conn)
                .is_ok_and(|d| d.iter().any(|d| d.table.eq_ignore_ascii_case(table)))
        {
            return None;
        }
        // a temp table of the name takes the statement, and the indexes are of `main`'s table
        if !humemdb_cypher::graph_schema::names_main(sql) && self.shadowed_by_temp(table).ok()? {
            return None;
        }
        let names = catalog::search_index_names(&self.conn, table).ok()?;
        (!names.is_empty()).then_some((change, names))
    }

    /// Carry out [`Connection::indexed_table_change`] as one unit (#817): `DROP TABLE` drops the
    /// indexes first, `RENAME` makes the record follow the new name. In a caller's transaction
    /// the unit is a savepoint, so a failed step leaves nothing of it.
    fn change_indexed_table(
        &self,
        sh: &Shared,
        sql: &str,
        change: &humemdb_cypher::graph_schema::TableChange,
        names: &[String],
    ) -> Result<()> {
        use humemdb_cypher::graph_schema::TableChange;
        let own = self.conn.is_autocommit();
        let bracket =
            |text: &str| self.internally(|| self.conn.execute_batch(text).map_err(Error::from));
        bracket(if own {
            "BEGIN IMMEDIATE"
        } else {
            "SAVEPOINT humemdb_table_change"
        })?;
        let run = || -> Result<()> {
            match change {
                TableChange::Drop { .. } => {
                    for name in names {
                        let quoted = format!("`{}`", name.replace('`', "``"));
                        self.internally(|| {
                            self.cypher(
                                sh,
                                &format!("DROP INDEX {quoted} IF EXISTS"),
                                &[],
                                false,
                                None,
                            )
                        })?;
                    }
                    self.execute(sql, &[])?;
                }
                TableChange::Rename { table, to } => {
                    self.execute(sql, &[])?;
                    // SQLite moved the triggers of the indexes to the new name; the record names
                    // the table, and the label that the table had as its name
                    self.each_vector_index(names, |index| {
                        humemdb_vector::table_renamed(&self.conn, index, to)
                    })?;
                    self.internally(|| {
                        self.conn
                            .execute(
                                "UPDATE humemdb_objects SET tbl = ?2, \
                                 entity = CASE WHEN lower(entity) = lower(?1) THEN ?2 ELSE entity END \
                                 WHERE lower(tbl) = lower(?1) AND kind IN ('FULLTEXT', 'VECTOR')",
                                [table, to],
                            )
                            .map(|_| ())
                            .map_err(Error::from)
                    })?;
                }
                TableChange::RenameColumn { table, from, to } => {
                    self.execute(sql, &[])?;
                    self.each_vector_index(names, |index| {
                        humemdb_vector::column_renamed(&self.conn, index, from, to)
                    })?;
                    self.internally(|| {
                        self.conn
                            .execute(
                                "UPDATE humemdb_objects SET columns = json_array(?3) \
                                 WHERE lower(tbl) = lower(?1) AND kind = 'VECTOR' \
                                 AND lower(columns ->> 0) = lower(?2)",
                                [table, from, to],
                            )
                            .map(|_| ())
                            .map_err(Error::from)
                    })?;
                }
            }
            Ok(())
        };
        let out = run();
        let end = match (own, out.is_ok()) {
            (true, true) => "COMMIT",
            (true, false) => "ROLLBACK",
            (false, true) => "RELEASE humemdb_table_change",
            (false, false) => "ROLLBACK TO humemdb_table_change; RELEASE humemdb_table_change",
        };
        let ended = bracket(end);
        out?;
        ended
    }

    /// Call `f` with each vector index of `names` by its name in `humemdb-vector`. A full-text index
    /// is none, and another index can have the name that it would get.
    fn each_vector_index(
        &self,
        names: &[String],
        f: impl Fn(&str) -> rusqlite::Result<()>,
    ) -> Result<()> {
        for name in names {
            let index = humemdb_cypher::vector_index_name(name);
            let recorded: bool = self.conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM main.humemdb_objects WHERE name = ?1 \
                 AND kind = 'VECTOR')",
                [name],
                |r| r.get(0),
            )?;
            if recorded && humemdb_vector::has_index(&self.conn, &index)? {
                f(&index)?;
            }
        }
        Ok(())
    }

    /// The mapping now in force: the held one when nothing is open in a transaction.
    fn current_mapping(&self, sh: &Shared) -> Result<Arc<Mapping>> {
        // A writer in a transaction may hold schema changes of its own, and the rows of an open graph are in no version: read
        // anew. A reader of the pool in a transaction holds one state, which the version tells, and keeps the cache.
        if !self.conn.is_autocommit() && (self.writer || sh.open_graph) {
            return Ok(Arc::new(catalog::mapping(
                &self.conn,
                sh.declared.as_ref(),
                sh.open_graph,
            )?));
        }
        let version = self.mapping_version(sh)?;
        let held = lock(&sh.mapping)
            .as_ref()
            .filter(|(v, _)| *v == version)
            .map(|(_, m)| m.clone());
        if let Some(m) = held {
            return Ok(m);
        }
        let m = Arc::new(catalog::mapping(
            &self.conn,
            sh.declared.as_ref(),
            sh.open_graph,
        )?);
        // the notice state is updated before the mapping is published, as `compile` does: the next
        // compile finds this mapping held and would never queue the traversal-index notice
        self.note_traversal(sh, &m)?;
        self.watch(sh, &m);
        let mut held = lock(&sh.mapping);
        // a read-only transaction of an older state leaves the cache to those of the newer one
        let older = self.snapshot.get().is_some()
            && held
                .as_ref()
                .is_some_and(|(v, _)| v.schema > version.schema);
        if !older {
            *held = Some((version, m.clone()));
        }
        Ok(m)
    }

    /// The text of a schema statement to run: the Cypher statement that the SQL
    /// `CREATE VECTOR INDEX name ON table(column)` stands for (#480), or the statement itself.
    fn schema_text(&self, sh: &Shared, sql: &str) -> Result<Option<String>> {
        let Some(parsed) = vector_sql::parse_create_index(sql) else {
            return Ok(Some(sql.to_owned()));
        };
        let mut c = parsed.map_err(Error::Misuse)?;
        // the backfill and the triggers name the table unqualified, which a temp table of the name
        // would take: the index is of `main`'s table, so the statement is refused (#583)
        if self.shadowed_by_temp(&c.table)? {
            return Err(Error::Misuse(crate::Message::with_fix(
                format!(
                    "CREATE VECTOR INDEX {}: a temp table or view named {} hides the table to index: \
                 ",
                    c.name, c.table
                ),
                "drop it, or rename it, and run the statement again",
            )));
        }
        let mapping = self.current_mapping(sh)?;
        // triggers have a namespace of their own, so only tables, views and indexes take a name
        let generated = c.generated_name;
        let name_taken = |name: &str| -> Result<bool> {
            // a generated name compares as PostgreSQL's does, whatever the case, so that
            // `MEMORY_EMBEDDING_IDX1` holds `memory_embedding_idx1` for the next unnamed index
            if mapping.search_index(name).is_some()
                || (generated
                    && mapping
                        .search
                        .iter()
                        .any(|s| s.name.eq_ignore_ascii_case(name)))
            {
                return Ok(true);
            }
            self.conn
                .query_row(
                    "SELECT 1 FROM sqlite_schema WHERE name = ?1 COLLATE NOCASE \
                     AND type IN ('table', 'view', 'index')",
                    [name],
                    |_| Ok(()),
                )
                .map(|()| true)
                .or_else(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => Ok(false),
                    e => Err(Error::from(e)),
                })
        };
        // an unnamed pgvector declaration takes the first free name, as PostgreSQL does: this runs
        // inside the schema write, so two declarations cannot pick the same one (#630)
        if c.generated_name {
            let base = c.name.clone();
            let mut n = 0u32;
            while name_taken(&c.name)? {
                n += 1;
                c.name = format!("{base}{n}");
            }
        }
        // as in PostgreSQL, IF NOT EXISTS with a name that is taken is a no-op whatever the table
        // and column of the statement: nothing is written, not even a key table (a request of
        // other keys would otherwise register an empty one under the live index)
        // triggers have a namespace of their own, so only tables, views and indexes take a name
        // (an index that does not fit its table is no success: it is refused, #817)
        if c.if_not_exists && name_taken(&c.name)? {
            if let Some((why, fix)) = mapping.broken_index_parts(&c.name) {
                return Err(Error::Misuse(Message::with_fix(why, fix)));
            }
            if let Some(requested) = c.quantization_bits
                && let Some(bits) = mapping
                    .search_index(&c.name)
                    .and_then(|s| mapping.search[s].quantization_bits)
                && bits != requested
            {
                return Err(Error::Misuse(Message::with_fix(
                    format!(
                        "index {} uses {bits} bits per dimension, requested {requested}: ",
                        c.name
                    ),
                    "choose another index name or drop the index before changing quantization_bits",
                )));
            }
            return Ok(None);
        }
        // Cypher's statement must say IF NOT EXISTS; SQL's, as in every database, fails when the
        // name is taken
        if !c.if_not_exists && mapping.search_index(&c.name).is_some() {
            return Err(Error::Misuse(crate::Message::with_fix(
                format!(
                    "CREATE VECTOR INDEX: an index named {0} already exists: ",
                    c.name
                ),
                format!(
                    "write CREATE VECTOR \
                 INDEX IF NOT EXISTS {0} ..., or run DROP INDEX {0} first",
                    c.name
                ),
            )));
        }
        // the SQL table and column name what the statement indexes: the table must be one the
        // mapping has (a label of another table is not a table), and the column is resolved to
        // the property that maps it, which is what Cypher names
        let node = mapping
            .nodes
            .iter()
            .find(|n| n.table.eq_ignore_ascii_case(&c.table))
            .ok_or_else(|| {
                Error::Misuse(crate::Message::with_fix(
                    format!(
                        "CREATE VECTOR INDEX {}: there is no table named {}: ",
                        c.name, c.table
                    ),
                    "name a table of this \
                     database",
                ))
            })?;
        let property = node
            .properties
            .iter()
            .find(|p| p.column.eq_ignore_ascii_case(&c.column))
            .ok_or_else(|| {
                Error::Misuse(crate::Message::with_fix(
                    format!(
                        "CREATE VECTOR INDEX {}: the table {} has no column named {}: ",
                        c.name, c.table, c.column
                    ),
                    "name a column \
                     of the table",
                ))
            })?;
        // a label that no other table carries: Cypher's index names one table by its label, and
        // the first label of the table may be shared (#583)
        let label = node
            .labels
            .iter()
            .find(|l| mapping.sources_of(l).count() == 1)
            .or(node.labels.first())
            .cloned()
            .unwrap_or_else(|| node.table.clone());
        let (table, column) = (node.table.clone(), property.column.clone());
        let declared = mapping
            .tables
            .get(&table)
            .and_then(|t| t.columns.iter().find(|f| f.name == column))
            .and_then(|f| humemdb_vector_form::stored_declaration(&f.declared));
        let dimensions = match c.dimensions.or_else(|| declared.map(|(_, n)| n as i64)) {
            Some(d) => d,
            None => {
                let (t, col) = (
                    vector_sql::quote_ident(&table),
                    vector_sql::quote_ident(&column),
                );
                let first: Option<Option<usize>> = self
                    .conn
                    .query_row(
                        &format!("SELECT {col} FROM {t} WHERE typeof({col}) = 'blob' LIMIT 1"),
                        [],
                        |r| Ok(humemdb_vector_form::dimensions(r.get_ref(0)?.as_blob()?)),
                    )
                    .map(Some)
                    .or_else(|e| match e {
                        rusqlite::Error::QueryReturnedNoRows => Ok(None),
                        e => Err(Error::from(e)),
                    })?;
                match first.flatten() {
                    Some(d) => d as i64,
                    None => {
                        return Err(Error::Misuse(crate::Message::with_fix(
                            format!(
                                "CREATE VECTOR INDEX {}: the dimensions are read from the first vector of {}.{}, which has none: ",
                                c.name, table, column
                            ),
                            format!(
                                "add WITH (dimensions = N), as in CREATE VECTOR INDEX {} ON {}({}) WITH (metric = 'cosine', dimensions = 384)",
                                c.name, table, column
                            ),
                        )));
                    }
                }
            }
        };
        Ok(Some(vector_sql::cypher_of(
            &c,
            &label,
            &property.name,
            dimensions,
        )))
    }

    /// A statement that may be a vector search, on this reader: what the index is, and the search
    /// in it, are read in one state (the pool ends the transaction as it takes the connection back).
    /// `None` for a statement that is the writer's to run.
    fn search_on_reader(&self, sh: &Shared, sql: &str, params: &[Value]) -> Result<Option<Rows>> {
        self.conn.execute_batch("BEGIN")?;
        self.seen.state.store(false, Ordering::Relaxed);
        let asked = self.vector_search(sh, sql)?;
        let found = self.read_checked(asked.as_deref().unwrap_or(sql), Kind::Read, params);
        // one that reads what its connection holds: the writer's answer is the right one
        if found.is_err() && self.seen.state.load(Ordering::Relaxed) {
            return Ok(None);
        }
        found
    }

    /// `sql` rewritten to answer a vector search from the index of its column (#480), or `None`
    /// for a statement that is not that shape, or whose column has no index of the metric.
    fn vector_search(&self, sh: &Shared, sql: &str) -> Result<Option<String>> {
        // The shape is recognised first, and the mapping is read only for a statement that has it:
        // a text that merely mentions the function runs as written, whatever state the graph
        // metadata is in. Only "the declared tables no longer fit" (a `Misuse`) leaves such a
        // statement exact, which gives the same rows; an interrupt of the `Progress` check, or any
        // other error, is the call's error.
        let failure: std::cell::RefCell<Option<Error>> = std::cell::RefCell::new(None);
        let mut held = None;
        let found = vector_sql::rewrite(
            sql,
            |table, column, cosine, named| {
                use humemdb_cypher::mapping::{SearchKind, Similarity};
                // read once for all the searches of a statement
                let mapping = match held.take().map_or_else(|| self.current_mapping(sh), Ok) {
                    Ok(m) => held.insert(m).clone(),
                    Err(Error::Misuse(_)) => return None,
                    Err(e) => {
                        *failure.borrow_mut() = Some(e);
                        return None;
                    }
                };
                // a temp table or view of the name shadows the main one, which the rewritten text
                // would filter by the main index's keys: such a statement is the exact scan
                match self.shadowed_by_temp(table) {
                    Ok(false) => {}
                    Ok(true) => return None,
                    Err(e) => {
                        *failure.borrow_mut() = Some(e);
                        return None;
                    }
                }
                let want = if cosine {
                    Similarity::Cosine
                } else {
                    Similarity::Euclidean
                };
                let found = mapping.search.iter().find(|s| {
                    s.kind == SearchKind::Vector(want)
                        && s.table.eq_ignore_ascii_case(table)
                        && s.columns
                            .first()
                            .is_some_and(|c| c.eq_ignore_ascii_case(column))
                })?;
                // an index that does not fit its table answers from the old one: refused (#817)
                if let Some((why, fix)) = mapping.broken_index_parts(&found.name) {
                    *failure.borrow_mut() = Some(Error::Misuse(Message::with_fix(why, fix)));
                    return None;
                }
                let node = mapping
                    .nodes
                    .iter()
                    .find(|n| n.table.eq_ignore_ascii_case(table) && n.key.len() == 1)?;
                for (t, n) in named
                    .iter()
                    .flat_map(|n| n.tables.iter().map(move |t| (t, n)))
                {
                    let has = self
                        .shadowed_by_temp(t)
                        .and_then(|temp| Ok(temp || self.has_column(t, &n.name)?));
                    match has {
                        Ok(false) => {}
                        Ok(true) => return None,
                        Err(e) => {
                            *failure.borrow_mut() = Some(e);
                            return None;
                        }
                    }
                }
                Some(vector_sql::Index {
                    search_table: found.search_table.clone(),
                    key_table: found.key_table.clone(),
                    key_column: node.key[0].clone(),
                    dimensions: mapping
                        .packed(&found.table, &found.columns[0])
                        .and_then(|p| p.dimensions),
                })
            },
            // not from the cache, which does not see that a table has changed since
            |select| self.conn.prepare(select).is_ok(),
            || {
                self.views().unwrap_or_else(|e| {
                    *failure.borrow_mut() = Some(e);
                    Vec::new()
                })
            },
        );
        match failure.take() {
            Some(e) => Err(e),
            None => Ok(found),
        }
    }

    /// The names and texts of the views of all databases of the connection.
    fn views(&self) -> Result<Vec<(String, String)>> {
        let read = || -> rusqlite::Result<Vec<_>> {
            let mut of_all =
                "SELECT name, sql FROM temp.sqlite_master WHERE type = 'view'".to_owned();
            let mut databases = self
                .conn
                .prepare_cached("SELECT name FROM pragma_database_list WHERE name <> 'temp'")?;
            for name in databases.query_map([], |r| r.get::<_, String>(0))? {
                let name = vector_sql::quote_ident(&name?);
                of_all += &format!(
                    " UNION ALL SELECT name, sql FROM {name}.sqlite_master WHERE type = 'view'"
                );
            }
            self.conn
                .prepare_cached(&of_all)?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect()
        };
        // a restricted database does not list its databases for a caller
        self.own(read).map_err(Error::from)
    }

    fn has_column(&self, table: &str, column: &str) -> Result<bool> {
        self.conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM pragma_table_xinfo(?1) WHERE lower(name) = lower(?2))",
                [table, column],
                |r| r.get(0),
            )
            .map_err(Error::from)
    }

    /// Whether a temp table or view has the name, so that an unqualified `table` is not `main`'s.
    fn shadowed_by_temp(&self, table: &str) -> Result<bool> {
        match self.conn.query_row(
            "SELECT 1 FROM temp.sqlite_master WHERE type IN ('table', 'view') AND lower(name) = lower(?1)",
            [table],
            |_| Ok(()),
        ) {
            Ok(()) => Ok(true),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(false),
            Err(e) => Err(Error::from(e)),
        }
    }

    /// Run HumemDB's own steps for a statement: its savepoints and the SQL of its steps are not
    /// the caller's SQL, which the authorizer holds to the caller's transaction (#511).
    fn internally<T>(&self, run: impl FnOnce() -> T) -> T {
        let was = self.seen.caller_in_block.swap(false, Ordering::Relaxed);
        let out = run();
        self.seen.caller_in_block.store(was, Ordering::Relaxed);
        out
    }

    /// Run the schema statement `sql` (see [`Connection::is_graph_schema`]). The SQL `CREATE
    /// VECTOR INDEX` is converted to Cypher against the mapping, which names the table by a label:
    /// the conversion and the run are one write transaction, so that the mapping cannot change
    /// between them (another process could commit a change) and the label still names the table
    /// of the SQL statement (#583). Inside a caller's transaction the caller's snapshot is that.
    fn schema_statement(&self, sh: &Shared, sql: &str) -> Result<Ran> {
        if let Some((change, names)) = self.indexed_table_change(sql) {
            self.change_indexed_table(sh, sql, &change, &names)?;
            return Ok(Ran::Rows(Rows::with_columns(Arc::from(Vec::new()))));
        }
        let drops = vector_sql::dropped_index(sql).is_some();
        let own = (drops || vector_sql::is_create_index(sql)) && self.conn.is_autocommit();
        if own {
            self.conn.execute_batch("BEGIN IMMEDIATE")?;
        }
        let text = if drops {
            // the index can be gone, or SQLite can have one of the name, since the statement was read
            match self.dropped_search_index(sql) {
                Ok(Some(name)) => Ok(Some(format!("DROP INDEX `{}`", name.replace('`', "``")))),
                Ok(None) => self.execute(sql, &[]).map(|_| None),
                Err(e) => Err(e),
            }
        } else {
            self.schema_text(sh, sql)
        };
        let out = text.and_then(|text| match text {
            Some(text) => self.internally(|| self.cypher(sh, &text, &[], false, None)),
            None => Ok(Ran::Rows(Rows::with_columns(Arc::from(Vec::new())))),
        });
        if own && !self.conn.is_autocommit() {
            let end = if out.is_ok() { "COMMIT" } else { "ROLLBACK" };
            let ended = self.conn.execute_batch(end).map_err(Error::from);
            let out = out?;
            ended?;
            return Ok(out);
        }
        out
    }

    /// [`Connection::execute`], or the property graph statement that `sql` is.
    fn execute_with(&self, sh: &Shared, sql: &str, params: &[Value]) -> Result<usize> {
        if sql_kind(sql) == Kind::Other && graph_ddl::is_graph_statement(sql) {
            self.property_graph(sh, sql)?;
            return Ok(0);
        }
        if self.is_graph_schema(sql) {
            no_parameters(params)?;
            self.schema_statement(sh, sql)?;
            return Ok(0);
        }
        self.execute(sql, params)
    }

    /// [`Connection::query_as`], or the property graph statement that `sql` is, which returns no
    /// rows.
    fn query_with(&self, sh: &Shared, sql: &str, kind: Kind, params: &[Value]) -> Result<Rows> {
        if kind == Kind::Other && graph_ddl::is_graph_statement(sql) {
            self.property_graph(sh, sql)?;
            return Ok(Rows::with_columns(Arc::from(Vec::new())));
        }
        if kind == Kind::Other && self.is_graph_schema(sql) {
            no_parameters(params)?;
            return self.schema_statement(sh, sql)?.rows();
        }
        if vector_sql::mentions(sql)
            && (sql_kind(after_comments(sql)) == Kind::Read || explains_a_read(after_comments(sql)))
            && let Some(asked) = self.vector_search(sh, sql)?
        {
            return self.query_as(&asked, kind, params);
        }
        self.query_as(sql, kind, params)
    }

    /// [`Connection::execute_batch`], with the property graph statements among the text run by
    /// HumemDB, since SQLite refuses them. A text that has one runs as one transaction, as a text
    /// of several statements always does.
    fn execute_batch_with(&self, sh: &Shared, sql: &str) -> Result<()> {
        let mut parts = cut_statements(sql);
        // Keep malformed parts for SQLite to diagnose, even after a valid write.
        parts.retain(|p| !past_blanks(p).is_empty());
        // Resolve each statement against the schema left by the preceding one.
        let run = |part: &str| {
            if graph_ddl::is_graph_statement(part) {
                self.property_graph(sh, part)
            } else if self.is_graph_schema(part) {
                // the same path as a single statement: the name of an unnamed index is
                // picked where the statement runs, in the transaction that holds the write
                self.schema_statement(sh, part).map(|_| ())
            } else {
                let prepared = vector_column::rewrite(part)?;
                self.conn
                    .execute_batch(&prepared)
                    .map_err(|e| self.sql_error_of(part, e))
            }
        };
        // A single statement already has SQLite's implicit transaction.
        match parts.as_slice() {
            [] => Ok(()),
            [part] => run(part),
            _ => self.run_script(&parts, run),
        }
    }

    /// Run `CREATE PROPERTY GRAPH` or `DROP PROPERTY GRAPH` (#444): the statement is checked
    /// against the tables first, then stored in the record of the schema commands in the
    /// caller's database ([`humemdb_cypher::mapping::RECORD_TABLE`]), so that the mapping every
    /// connection compiles against is the inferred one with the graph on top. One graph per
    /// database, since a Cypher statement names no graph.
    fn property_graph(&self, sh: &Shared, sql: &str) -> Result<()> {
        let stmt = graph_ddl::parse(sql).map_err(Error::Misuse)?;
        let own = self.conn.is_autocommit();
        if own {
            self.conn.execute_batch("BEGIN IMMEDIATE")?;
        }
        // inside a caller's transaction a failed step must leave nothing of the statement (the
        // graph row, its record) pending in it, so the statement is a savepoint of its own
        let savepoint = |text: &str| {
            // HumemDB's own savepoint, prepared outside the caller's SQL
            let was = self.seen.caller_in_block.swap(false, Ordering::Relaxed);
            let out = self.conn.execute_batch(text).map_err(Error::from);
            self.seen.caller_in_block.store(was, Ordering::Relaxed);
            out
        };
        if !own {
            savepoint("SAVEPOINT humemdb_graph")?;
        }
        let out = self.store_graph(sh, sql, stmt);
        if own {
            let end = if out.is_ok() { "COMMIT" } else { "ROLLBACK" };
            let ended = self.conn.execute_batch(end).map_err(Error::from);
            out?;
            return ended;
        }
        let end = if out.is_ok() {
            "RELEASE humemdb_graph"
        } else {
            "ROLLBACK TO humemdb_graph; RELEASE humemdb_graph"
        };
        let ended = savepoint(end);
        out?;
        ended
    }

    fn store_graph(&self, sh: &Shared, sql: &str, stmt: graph_ddl::Statement) -> Result<()> {
        use graph_ddl::Statement;
        let stored = catalog::read_graphs(&self.conn)?;
        let sqlite = |e: rusqlite::Error| Error::from(e);
        match stmt {
            Statement::Create {
                graph,
                or_replace,
                if_not_exists,
            } => {
                if let Some((name, _)) = stored.first() {
                    let same = name.eq_ignore_ascii_case(&graph.name);
                    if same && if_not_exists {
                        return Ok(());
                    }
                    if !or_replace {
                        return Err(Error::Misuse(if same {
                            Message::with_fix(
                                format!("the property graph {name} exists: "),
                                format!(
                                    "run DROP PROPERTY GRAPH {name} first, or CREATE OR REPLACE \
                                     PROPERTY GRAPH {name} ..."
                                ),
                            )
                        } else {
                            Message::with_fix(
                                format!(
                                    "the database has the property graph {name}, and a database has \
                                     one graph (a Cypher statement names none): "
                                ),
                                format!(
                                    "run DROP PROPERTY GRAPH {name} first, or CREATE OR REPLACE \
                                     PROPERTY GRAPH {} ...",
                                    graph.name
                                ),
                            )
                        }));
                    }
                }
                // checked against the tables before anything is stored: the graph on top of the
                // mapping without the stored one
                let tables = catalog::read_catalog(&self.conn)?;
                let base = catalog::with_declared(
                    &catalog::read_declared(&self.conn)?,
                    &tables,
                    catalog::base_mapping(&tables, sh.declared.as_ref())?,
                )?;
                let resolved = graph_ddl::resolve(&graph, &tables, &base).map_err(Error::Misuse)?;
                self.conn
                    .execute_batch(mapping::RECORD_DDL)
                    .map_err(sqlite)?;
                self.conn
                    .execute(catalog::GRAPH_DELETE, [])
                    .map_err(sqlite)?;
                catalog::traversal_drop(&self.conn)?;
                self.conn
                    .execute(catalog::GRAPH_INSERT, [&graph.name, sql.trim()])
                    .map_err(sqlite)?;
                // the traversal indexes of the mapping (#510), in this transaction: the graph and
                // its indexes are made together or not at all
                for index in catalog::traversal_gap(&self.conn, &tables, &resolved)?.missing {
                    self.conn
                        .execute_batch(&format!("{}; {}", index.record_sql(), index.create_sql()))
                        .map_err(sqlite)?;
                }
            }
            Statement::Drop { name, if_exists } => {
                match stored.first() {
                    Some((have, _)) if have.eq_ignore_ascii_case(&name) => {}
                    Some((have, _)) => {
                        return Err(Error::Misuse(
                            format!(
                                "there is no property graph named {name}; the database has {have}"
                            )
                            .into(),
                        ));
                    }
                    None if if_exists => return Ok(()),
                    None => {
                        return Err(Error::Misuse(
                            format!(
                                "there is no property graph named {name}: nothing to drop (the \
                             mapping is inferred from the tables; read it with \
                             `Database::property_graph`)"
                            )
                            .into(),
                        ));
                    }
                }
                self.conn
                    .execute(catalog::GRAPH_DELETE, [])
                    .map_err(sqlite)?;
                catalog::traversal_drop(&self.conn)?;
                // the traversal indexes of the declared tables (#511) belong to them, not to the graph
                let tables = catalog::read_catalog(&self.conn)?;
                let own = catalog::mapping(&self.conn, sh.declared.as_ref(), sh.open_graph)?;
                let declared = catalog::read_declared(&self.conn)?;
                for index in catalog::traversal_gap(&self.conn, &tables, &own)?.missing {
                    if declared
                        .iter()
                        .any(|d| d.table.eq_ignore_ascii_case(&index.table))
                    {
                        self.conn
                            .execute_batch(&format!(
                                "{}; {}",
                                index.record_sql(),
                                index.create_sql()
                            ))
                            .map_err(sqlite)?;
                    }
                }
            }
        }
        // a program is compiled against a mapping version, which is SQLite's schema version:
        // a change of the record alone leaves it, so a table made and dropped moves it
        self.conn
            .execute_batch("CREATE TABLE humemdb_graph_bump(x); DROP TABLE humemdb_graph_bump")
            .map_err(sqlite)?;
        Ok(())
    }

    /// The mapping now in force, written as `CREATE PROPERTY GRAPH`: the inferred one with the
    /// stored graph on top (#444). The name is the stored graph's, or `graph`.
    fn property_graph_ddl(&self, sh: &Shared) -> Result<String> {
        let tables = catalog::read_catalog(&self.conn)?;
        let mapping = catalog::mapping(&self.conn, sh.declared.as_ref(), sh.open_graph)?;
        let name = catalog::read_graphs(&self.conn)?
            .into_iter()
            .next()
            .map_or_else(|| "inferred".to_owned(), |(n, _)| n);
        Ok(graph_ddl::render(&name, &mapping, &tables))
    }

    fn execute(&self, sql: &str, params: &[Value]) -> Result<usize> {
        check_sql_params(params)?;
        // through the statement cache, as a query is: parsing and planning cost more than a
        // lookup by key (#713)
        let mut st = self.prepare(sql)?;
        st.execute(rusqlite::params_from_iter(params.iter()))
            .map_err(|e| self.sql_error_of(sql, e))
    }

    /// Run the statements of `sql`. Outside a transaction, a text of several statements is one
    /// transaction, so that a failure leaves none of the statements before it (#12); SQLite alone
    /// would commit each as it ran. The statements of the text that control transactions
    /// (`BEGIN`, `COMMIT`, `SAVEPOINT`, ...) or that SQLite refuses inside one (`VACUUM`,
    /// `PRAGMA`, `ATTACH`) are not wrapped: the run before one commits, and the rest runs as
    /// SQLite runs it. Inside a transaction the text runs in it.
    fn execute_batch(&self, sql: &str) -> Result<()> {
        // with a time limit, also inside a transaction, so that the time is looked at between them
        let parts = if self.conn.is_autocommit() || limits::left().is_some() {
            statements_of(sql)
        } else {
            Vec::new()
        };
        if parts.len() < 2 {
            return self
                .conn
                .execute_batch(sql)
                .map_err(|e| self.sql_error_of(sql, e));
        }
        self.run_script(&parts, |part| {
            self.conn
                .execute_batch(part)
                .map_err(|e| self.sql_error_of(sql, e))
        })
    }

    /// Run the statements of a script outside a transaction as one transaction, `BEGIN`ning
    /// before the first and committing after the last, with `step` running each. A statement
    /// that controls transactions or that SQLite refuses inside one ([`controls_transactions`])
    /// ends the transaction before it runs, and the next statement that does not is wrapped
    /// again. A script run inside a transaction is not wrapped. This is the one rule of both
    /// entry points, with and without graph statements.
    fn run_script(&self, parts: &[&str], mut step: impl FnMut(&str) -> Result<()>) -> Result<()> {
        let mut open = false;
        let mut run = || -> Result<()> {
            for part in parts {
                if controls_transactions(part) {
                    if open {
                        open = false;
                        self.conn.execute_batch("COMMIT")?;
                    }
                } else if !open && self.conn.is_autocommit() {
                    self.conn.execute_batch("BEGIN IMMEDIATE")?;
                    open = true;
                }
                limits::check()?;
                step(part)?;
            }
            if open {
                limits::check()?;
                open = false;
                self.conn.execute_batch("COMMIT")?;
            }
            Ok(())
        };
        run().inspect_err(|_| {
            if !self.conn.is_autocommit() && open {
                // SQLite rolls some failures back by itself; the rollback of the rest is ours
                let _ = self.conn.execute_batch("ROLLBACK");
            }
        })
    }

    /// Prepare `sql` through the connection's statement cache, as `sqlite3` and `apsw` do: parsing
    /// and planning a statement costs more than running a lookup with it (#161). The authorizer
    /// runs only when SQLite prepares, so only a statement that it did not note anything on may
    /// stay in the cache: one that a cached run would not note again (a temp object, an
    /// attached database, a PRAGMA, or `last_insert_rowid()`) is dropped after its run, and so
    /// is every statement that is not a query or a change (the refusal of `BEGIN`, `COMMIT`,
    /// and `SAVEPOINT` in a block is the authorizer's too).
    fn prepare(&self, sql: &str) -> Result<statements::Held<'_>> {
        self.prepare_as(sql, sql_kind(sql))
    }

    /// [`Connection::prepare`] for a text whose [`Kind`] is known.
    fn prepare_as(&self, sql: &str, kind: Kind) -> Result<statements::Held<'_>> {
        self.seen.touched.store(false, Ordering::Relaxed);
        let prepared = if kind == Kind::Other {
            vector_column::rewrite(sql)?
        } else {
            std::borrow::Cow::Borrowed(sql)
        };
        let mut st = self
            .statements
            .take(&self.conn, &prepared)
            .map_err(|e| self.sql_error_of(sql, e))?;
        if self.seen.touched.load(Ordering::Relaxed) || kind == Kind::Other {
            st.discard();
        }
        Ok(st)
    }

    /// [`Connection::query`] for a text whose [`Kind`] is known.
    fn query_as(&self, sql: &str, kind: Kind, params: &[Value]) -> Result<Rows> {
        #[cfg(feature = "failpoints")]
        let checkpoint = sql
            .trim_start()
            .get(..21)
            .is_some_and(|p| p.eq_ignore_ascii_case("pragma wal_checkpoint"));
        #[cfg(feature = "failpoints")]
        if checkpoint {
            failpoints::hit("checkpoint.before")?;
        }
        let mut st = self.prepare_as(sql, kind)?;
        let mut out = rows(&mut st, params)?;
        drop(st);
        #[cfg(feature = "failpoints")]
        if checkpoint {
            failpoints::hit("checkpoint.after")?;
        }
        // a `WITH` that ends in a write is a change too: its rows changed and its rowid are reported
        let writes = kind == Kind::Change
            || (kind == Kind::Read
                && first_word(sql).as_deref() == Some("WITH")
                && matches!(
                    writing_word(sql).as_deref(),
                    Some("INSERT" | "REPLACE" | "UPDATE" | "DELETE")
                ));
        if writes {
            out.changes = Some(self.conn.changes());
            out.last_insert_rowid = self.inserted(sql, out.changes);
        }
        Ok(out)
    }

    /// The rowid that an `INSERT` or `REPLACE` that changed rows gave its last row, `None` for any
    /// other statement. SQLite's `last_insert_rowid()` is the last one of the connection, so after
    /// an `UPDATE` or an `INSERT OR IGNORE` that inserted nothing it names a row of an earlier
    /// statement, or of another handle (#819).
    fn inserted(&self, sql: &str, changed: Option<u64>) -> Option<i64> {
        let inserts = matches!(writing_word(sql).as_deref(), Some("INSERT" | "REPLACE"));
        (inserts && changed.is_some_and(|n| n > 0)).then(|| self.conn.last_insert_rowid())
    }

    /// A change statement run for each of `batch` on one prepared statement: the rows changed,
    /// summed, and the last rowid. A statement that returns columns runs item by item through
    /// [`Connection::query_as`], as a loop of calls would. The run stops after the item that
    /// ended the transaction (SQLite rolled it back by itself): the block wrapper reports that.
    fn change_many(&self, sql: &str, batch: &[Vec<Value>]) -> Result<(Option<u64>, Option<i64>)> {
        let mut st = self.prepare_as(sql, Kind::Change)?;
        let (mut changes, mut last) = (None, None);
        if st.column_count() != 0 {
            drop(st);
            for params in batch {
                let rows = self.query_as(sql, Kind::Change, params)?;
                changes = Some(changes.unwrap_or(0) + rows.changes.unwrap_or(0));
                last = rows.last_insert_rowid.or(last);
                if !self.in_transaction() {
                    break;
                }
            }
            return Ok((changes, last));
        }
        for params in batch {
            check_sql_params(params)?;
            let mut found = st.query(rusqlite::params_from_iter(params.iter()))?;
            while found.next()?.is_some() {}
            drop(found);
            let changed = self.conn.changes();
            changes = Some(changes.unwrap_or(0) + changed);
            last = self.inserted(sql, Some(changed)).or(last);
            if !self.in_transaction() {
                break;
            }
        }
        Ok((changes, last))
    }

    /// The declared type of each column of a statement in its table (SQLite's
    /// `sqlite3_column_decltype`), `None` for an expression. It prepares the statement and
    /// does not run it.
    fn declared_types(&self, sql: &str) -> Result<Vec<Option<String>>> {
        let st = self.prepare(sql)?;
        Ok(declared(&st))
    }

    fn vector_type(&self, index: &str) -> Result<humemdb_vector::VectorType> {
        humemdb_vector::vector_type(&self.conn, index).map_err(Error::from)
    }

    /// Ask the caller's check whether to stop, and stop the way SQLite stops a statement.
    fn poll_progress(&self) -> Result<()> {
        limits::check()?;
        match &self.progress {
            Some(p) if (p.check)() => Err(interrupted()),
            _ => Ok(()),
        }
    }

    /// Start a transaction that SQL and Cypher share, taking the write lock at once
    /// (`BEGIN IMMEDIATE`).
    fn begin(&self, sh: &Shared) -> Result<()> {
        self.ended.replace(None);
        self.run_control("BEGIN IMMEDIATE")?;
        failpoints::hit("tx.begin")?;
        self.txn_start.set(Some(self.mapping_version(sh)?));
        Ok(())
    }

    /// Begin a read transaction on a read-only connection and take its snapshot now: `BEGIN`
    /// alone reads nothing, so the state would be that of the first read.
    fn begin_read(&self, sh: &Shared) -> Result<()> {
        self.ended.replace(None);
        self.snapshot
            .set(Some(sh.statistics_gen.load(Ordering::Acquire)));
        self.conn.execute_batch("BEGIN")?;
        // the first read takes the snapshot, and everything below is read in it
        let schema: i64 = self
            .conn
            .query_row("PRAGMA schema_version", [], |r| r.get(0))?;
        // a shared mapping of this schema is this snapshot's when its version is too; else it is
        // read here, so that the Cypher of the block does not read it for each statement
        let known = lock(&sh.mapping)
            .clone()
            .filter(|(v, _)| v.schema == schema);
        self.watch_in_snapshot(known.as_ref().map(|(_, m)| m.as_ref()));
        let mut version = self.mapping_version(sh)?;
        if known.is_none_or(|(v, _)| v != version) {
            match catalog::mapping(&self.conn, sh.declared.as_ref(), sh.open_graph) {
                Ok(m) => {
                    self.note_traversal(sh, &m)?;
                    self.watch(sh, &m);
                    self.watch_in_snapshot(Some(&m));
                    version = self.mapping_version(sh)?;
                    *lock(&sh.mapping) = Some((version, Arc::new(m)));
                }
                Err(e) if is_interrupt(&e) => return Err(e),
                // the statement that needs the mapping says what is wrong with it
                Err(_) => {}
            }
        }
        // the programs compiled here are cached where the version says all of the mapping: not
        // beside an open graph, whose rows also change it
        self.txn_start
            .set((!sh.open_graph && self.watched.borrow().is_empty()).then_some(version));
        Ok(())
    }

    /// The watched names of a read-only transaction are those of its own snapshot, not the
    /// newest shared ones: an older state may lack the open graph that they are looked up in.
    fn watch_in_snapshot(&self, mapping: Option<&Mapping>) {
        self.watched
            .replace(mapping.map(catalog::watched).unwrap_or_default());
        self.held_seen.set((-1, -1, -1, 0));
    }

    /// What [`Database::read`] takes and a read-only transaction does not: a PRAGMA that only
    /// reads, and a query of the connection's own state.
    fn read_harmless(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        // a PRAGMA that changes something is refused by the authorizer while `reading` is set;
        // SQLite calls some that only read, such as journal_mode, not read only
        let pragma = first_word(sql).as_deref() == Some("PRAGMA");
        self.seen.reading.store(true, Ordering::Relaxed);
        let out = self.prepare_as(sql, Kind::Other).and_then(|mut st| {
            if !pragma && !st.readonly() {
                return Err(read_only_refusal());
            }
            rows(&mut st, params)
        });
        self.seen.reading.store(false, Ordering::Relaxed);
        out
    }

    /// A read, when the statement is read only and does not read the connection's own state;
    /// `None` when it is not, and the writer has to run it.
    fn read_checked(&self, sql: &str, kind: Kind, params: &[Value]) -> Result<Option<Rows>> {
        self.seen.state.store(false, Ordering::Relaxed);
        let mut st = self.prepare_as(sql, kind)?;
        if st.readonly() && !self.seen.state.load(Ordering::Relaxed) {
            let found = rows(&mut st, params);
            // a kept statement is prepared again as it runs when the schema has changed: a view
            // may ask for the state of the connection only now
            if !self.seen.state.load(Ordering::Relaxed) {
                return found.map(Some);
            }
        }
        // not a read after all: this statement is not kept
        st.discard();
        Ok(None)
    }

    /// Whether SQLite says of every statement of `sql` that it does not write. `false` where it
    /// cannot say: a text that does not prepare, and a PRAGMA, which preparing can already set.
    fn only_reads(&self, sql: &str) -> bool {
        statements_of(sql).iter().all(|part| {
            first_word(part).as_deref() != Some("PRAGMA")
                && self.conn.prepare(part).is_ok_and(|st| st.readonly())
        })
    }

    /// Record that SQLite rolled the block's transaction back at this statement.
    fn end_block_at(&self, text: &str) {
        let text = text.trim();
        let mut at: String = text.chars().take(80).collect();
        if at.len() < text.len() {
            at.push_str("...");
        }
        let how = format!(
            "SQLite rolled the block's transaction back by itself at the statement `{at}` (a \
             conflict clause such as INSERT OR ROLLBACK, or an error such as a full disk)"
        );
        self.txn_start.set(None);
        self.ended.replace(Some(how));
    }

    /// `Err(Error::Rollback)` in a block whose transaction ended inside it.
    fn block_open(&self) -> Result<()> {
        match &*self.ended.borrow() {
            Some(how) => Err(Error::Rollback(crate::Message::with_fix(
                format!("{how}, so nothing more runs in this block: "),
                "end it and run it again",
            ))),
            None => Ok(()),
        }
    }

    /// Commit a block's transaction; [`Error::Rollback`] when it ended inside the block.
    fn commit_block(&self, sh: &Shared) -> Result<()> {
        self.block_open()?;
        if !self.in_transaction() {
            return Err(Error::Rollback(crate::Message::with_fix(
                "the block's transaction ended inside the block, so it was not committed: ",
                "run \
                 the block again",
            )));
        }
        self.commit()?;
        self.publish_statistics(sh);
        Ok(())
    }

    fn commit(&self) -> Result<()> {
        failpoints::hit("tx.before_commit")?;
        self.run_control("COMMIT")?;
        self.txn_start.set(None);
        failpoints::hit("tx.after_commit")?;
        Ok(())
    }

    fn rollback(&self) -> Result<()> {
        failpoints::hit("tx.before_rollback")?;
        self.run_control("ROLLBACK")?;
        self.seen.analyzed.store(false, Ordering::Relaxed);
        self.txn_start.set(None);
        failpoints::hit("tx.after_rollback")?;
        Ok(())
    }

    fn in_transaction(&self) -> bool {
        !self.conn.is_autocommit()
    }

    /// Run one of HumemDB's own transaction or savepoint statements, prepared once per connection:
    /// `execute_batch` parses the text at every call.
    fn run_control(&self, sql: &str) -> rusqlite::Result<()> {
        let mut st = self.control.take(&self.conn, sql)?;
        // SQLite adds up a prepared statement's steps over its runs, and asks the progress check at each multiple of
        // `Progress::every`: without this, a later `COMMIT` asks after it has committed, and a yes reports a stored
        // transaction as interrupted
        st.reset_status(rusqlite::StatementStatus::VmStep);
        st.execute([]).map(|_| ())
    }

    fn mapping_version(&self, sh: &Shared) -> Result<MappingVersion> {
        // The schema read can fix the SQLite snapshot. Never tag estimates
        // from that snapshot with a newer, concurrently committed ANALYZE.
        let statistics = self
            .snapshot
            .get()
            .unwrap_or_else(|| sh.statistics_gen.load(Ordering::Acquire));
        let schema: i64 = self
            .statements
            .take(&self.conn, "PRAGMA schema_version")?
            .query_row([], |r| r.get(0))?;
        // The setting is kept in `foreign_keys`: `after_write` reads it again after every
        // statement that sets it, so a `PRAGMA foreign_keys` here would answer what the cell
        // already holds, at 0.6 µs per Cypher call (#161). A SELECT over `pragma_schema_version`
        // and `pragma_foreign_keys` cost 0.7 µs more still.
        let foreign_keys = self.foreign_keys.get();
        Ok(MappingVersion {
            schema,
            statistics,
            foreign_keys,
            held: self.held_hash(sh, schema)?,
        })
    }

    /// A hash of the names that a declared table and the open graph both hold rows of, which a
    /// compiled program depends on ([`catalog::mapping`]): SQL on this or another connection may
    /// write such a row with no schema change. A file with nothing to watch pays for a borrow. Else
    /// `data_version` (another connection's commits) and `total_changes` (this one's) tell when to
    /// look again; the lookups are one seek each in the
    /// index on `kind`. What was seen is recorded only outside a transaction, which may be rolled
    /// back.
    fn held_hash(&self, sh: &Shared, schema: i64) -> Result<u64> {
        let now = sh.watched_gen.load(Ordering::Acquire);
        if now != self.watched_gen.get() && self.snapshot.get().is_none() {
            *self.watched.borrow_mut() = lock(&sh.watched).clone();
            self.watched_gen.set(now);
            self.held_seen.set((-1, -1, -1, 0));
        }
        let watched = self.watched.borrow();
        if watched.is_empty() {
            return Ok(0);
        }
        let data: i64 = self
            .statements
            .take(&self.conn, "PRAGMA data_version")?
            .query_row([], |r| r.get(0))?;
        let sig = (schema, data, self.conn.total_changes() as i64);
        let (a, b, c, hash) = self.held_seen.get();
        if (a, b, c) == sig {
            return Ok(hash);
        }
        use std::hash::{Hash, Hasher};
        let held = catalog::held_of(&self.conn, &watched)?;
        let hash = if held.is_empty() {
            0
        } else {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            held.hash(&mut h);
            h.finish()
        };
        if self.conn.is_autocommit() {
            self.held_seen.set((sig.0, sig.1, sig.2, hash));
        }
        Ok(hash)
    }

    /// Tell every connection what a mapping just read says to watch ([`Connection::held_hash`]).
    fn watch(&self, sh: &Shared, mapping: &Mapping) {
        let names = catalog::watched(mapping);
        let mut shared = lock(&sh.watched);
        if *shared != names {
            *shared = names;
            sh.watched_gen.fetch_add(1, Ordering::Release);
        }
    }

    /// Run one Cypher statement on this connection, inside the open transaction if there is
    /// one, under a savepoint that a failure rolls back. With `reads_only`, a program that is
    /// not a read comes back unrun. `prior` is a program compiled on another connection, used
    /// when its mapping version is this connection's.
    fn cypher(
        &self,
        sh: &Shared,
        query: &str,
        params: &[(&str, Value)],
        reads_only: bool,
        prior: Option<(MappingVersion, Arc<Program>)>,
    ) -> Result<Ran> {
        check_params(params)?;
        let mut ran = self.cypher_run(sh, query, params, reads_only, prior)?;
        if sh.traversal_pending.load(Ordering::Relaxed)
            && let Ran::Rows(rows) = &mut ran
            && let Some(text) = lock(&sh.traversal).pending.take()
        {
            sh.traversal_pending.store(false, Ordering::Relaxed);
            rows.notices.push(text);
        }
        Ok(ran)
    }

    /// A mapping that was just read from the tables: its notice, when it lacks traversal indexes
    /// and no graph is stored (#510). The notice waits for the next statement to carry it, and a
    /// mapping that lacks the same indexes does not give it again.
    fn note_traversal(&self, sh: &Shared, mapping: &Mapping) -> Result<()> {
        // the notice is a hint: what cannot be read for it gives none, and no statement fails for it. A stop is not a failure
        // of the hint but the caller's answer
        let text = match catalog::traversal_notice(&self.conn, mapping, sh.declared.as_ref()) {
            Err(e) if is_interrupt(&e) => return Err(e),
            read => read.ok().flatten(),
        };
        let mut told = lock(&sh.traversal);
        match text {
            None => {
                // nothing is lacking now: what waited to be told is stale too
                told.told = None;
                told.pending = None;
                sh.traversal_pending.store(false, Ordering::Relaxed);
            }
            Some(t) if told.told.as_ref() != Some(&t) => {
                told.told = Some(t.clone());
                told.pending = Some(t);
                sh.traversal_pending.store(true, Ordering::Relaxed);
            }
            Some(_) => {}
        }
        Ok(())
    }

    fn cypher_run(
        &self,
        sh: &Shared,
        query: &str,
        params: &[(&str, Value)],
        reads_only: bool,
        prior: Option<(MappingVersion, Arc<Program>)>,
    ) -> Result<Ran> {
        let was_auto = self.conn.is_autocommit();
        if was_auto {
            self.txn_start.set(None);
            // a read that the router left to SQLite is a long one: it runs in a snapshot that the version was read in, and
            // not on the program of before with a check after it, which would throw a run of seconds away and start it
            // again when the copy's triggers come or go meanwhile (#748)
            #[cfg(feature = "analytics")]
            let long = self.route_off.get();
            #[cfg(not(feature = "analytics"))]
            let long = false;
            if prior.is_none()
                && !long
                && let Some(ran) = self.cached_read(sh, query, params, reads_only)?
            {
                return Ok(ran);
            }
        }
        let ran = self.in_savepoint(sh, query, params, was_auto, reads_only, prior)?;
        match ran {
            Ran::NotRead(version, program)
                if !reads_only && was_auto && program.access == Access::Write =>
            {
                self.write_on_its_own(sh, query, params, (version, program))
            }
            ran => Ok(ran),
        }
    }

    /// A read that is one statement, run on the program that was compiled for this text and these
    /// types of parameters, with no savepoint around it and no read of the schema version before
    /// it (#347). The version is read after it, and the rows count only when it is the version
    /// the program was compiled for: the schema version never goes down outside a transaction
    /// of this connection's, so a program of version `v` that is found at `v` afterwards ran
    /// under `v`. In every other case (no program yet, a program that is not one read, an error,
    /// another version) nothing is kept and the call goes on as it always did, which compiles,
    /// runs under a savepoint, and gives the error or the rows.
    fn cached_read(
        &self,
        sh: &Shared,
        query: &str,
        params: &[(&str, Value)],
        reads_only: bool,
    ) -> Result<Option<Ran>> {
        for (name, v) in params {
            value::check_parameter(name, v)?;
        }
        let mut buf = self.key_buf.take();
        let key = cache_key(query, params, &mut buf);
        let counted = self.counts_hits();
        let found =
            lock(&sh.programs).latest(key, counted, sh.statistics_gen.load(Ordering::Acquire));
        self.key_buf.replace(buf);
        let Some((version, program)) = found else {
            return Ok(None);
        };
        let one_read = program.access == Access::ReadOnly
            && matches!(program.steps.as_slice(), [Step::Query { .. }]);
        // a read that could be heavy goes to the router first (one flag of the program, so that a
        // lookup pays nothing, #49)
        #[cfg(feature = "analytics")]
        if one_read && program.scan && reads_only && sh.path.is_some() && !self.route_off.get() {
            // the version of the mapping is checked first, as it is after a run: a program of
            // another version is compiled again
            if self.mapping_version(sh)? == version {
                return Ok(Some(Ran::Heavy(version, program)));
            }
            // the router is on here, so the hit was counted
            lock(&sh.programs).retract_fast_hit();
            return Ok(None);
        }
        #[cfg(not(feature = "analytics"))]
        let _ = reads_only;
        self.last_query.set(None);
        // a read that failed runs again on the long way, which gives its error; a read that the caller's check stopped
        // does not: the check may say yes only once
        let rows = if one_read {
            match self.run(&program, params) {
                Err(e) if is_interrupt(&e) => return Err(e),
                ran => ran.ok(),
            }
        } else {
            None
        };
        if let Some(rows) = rows {
            let last = self.last_query.take();
            // The statement itself says that the schema did not change. SQLite compares the
            // schema cookie it was prepared under with the file's when a run starts, and
            // prepares it again, counting that, when they differ. The statement was checked
            // against this program's version (below) when it was marked, and the count has not
            // moved since, so this run had that cookie: the version of the program. The
            // `foreign_keys` setting is a cell. The statistics version was checked above.
            if let Some((Some(checked), count)) = last
                && checked.schema == version.schema
                && checked.reprepares == count
                && self.foreign_keys.get() == version.foreign_keys
            {
                return Ok(Some(Ran::Rows(rows)));
            }
            // Not marked, or not under this version: read the cookie, as the first run of a
            // statement and the first after a change of schema do. The cookie never goes down
            // outside a transaction, and the program was compiled under `version`, so a cookie
            // that is `version` now is the one the run had; then the statement is marked.
            if self.mapping_version(sh)?.accepts_rows_from(version) {
                if let (Some(Step::Query { sql, .. }), Some((_, count))) =
                    (program.steps.first(), last)
                {
                    self.statements.mark(&self.conn, sql, version.schema, count);
                }
                return Ok(Some(Ran::Rows(rows)));
            }
        }
        if counted {
            lock(&sh.programs).retract_fast_hit();
        }
        Ok(None)
    }

    /// Whether a lookup in the program cache counts as a hit: not when the router handed the read
    /// back to SQLite, because the same call counted it on its way to the router.
    fn counts_hits(&self) -> bool {
        #[cfg(feature = "analytics")]
        {
            !self.route_off.get()
        }
        #[cfg(not(feature = "analytics"))]
        {
            true
        }
    }

    /// Run a write outside a block: its own transaction, which takes the write lock before it
    /// reads (a deferred transaction that has read cannot always take it later, and fails as
    /// busy), committed when the program succeeds. A commit that a deferred foreign key stops
    /// rolls back.
    fn write_on_its_own(
        &self,
        sh: &Shared,
        query: &str,
        params: &[(&str, Value)],
        prior: (MappingVersion, Arc<Program>),
    ) -> Result<Ran> {
        self.begin(sh)?;
        self.own_write.set(true);
        let ran = self.in_savepoint(sh, query, params, false, false, Some(prior));
        self.own_write.set(false);
        let out = ran.and_then(|ran| {
            self.commit().map_err(|e| match e {
                Error::Sqlite(e) if is_constraint(&e) => Error::Statement {
                    code: CONSTRAINT_FAILED.into(),
                    message: format!("at the commit of the statement: {e}"),
                },
                e => e,
            })?;
            Ok(ran)
        });
        if self.in_transaction() {
            let undone = self.rollback();
            let ran = out?;
            undone?;
            return Ok(ran);
        }
        self.txn_start.set(None);
        out
    }

    /// Compile and run under a savepoint that a failure rolls back.
    fn in_savepoint(
        &self,
        sh: &Shared,
        query: &str,
        params: &[(&str, Value)],
        was_auto: bool,
        reads_only: bool,
        prior: Option<(MappingVersion, Arc<Program>)>,
    ) -> Result<Ran> {
        // prepared once: parsing these two for every statement cost about as much as a cached
        // lookup (#161)
        self.run_control("SAVEPOINT humemdb_program")?;
        let out = self.compile_and_run(sh, query, params, was_auto, reads_only, prior);
        let end = match &out {
            Ok(_) => self.run_control("RELEASE humemdb_program"),
            Err(_) => self
                .conn
                .execute_batch("ROLLBACK TO humemdb_program; RELEASE humemdb_program"),
        };
        let ran = out?;
        end?;
        Ok(ran)
    }

    fn compile_and_run(
        &self,
        sh: &Shared,
        query: &str,
        params: &[(&str, Value)],
        was_auto: bool,
        reads_only: bool,
        prior: Option<(MappingVersion, Arc<Program>)>,
    ) -> Result<Ran> {
        // read inside the savepoint, so that the mapping and the program see one snapshot
        let version = self.mapping_version(sh)?;
        // A graph DDL statement may be in the same SQL batch as an uncommitted
        // ANALYZE, before after_write has had a chance to see it.
        let clean = (was_auto || self.txn_start.get() == Some(version))
            && !self.seen.analyzed.load(Ordering::Relaxed);
        // a program is compiled for the types of the values (#166), so the cache keeps one per
        // statement and set of types
        for (name, v) in params {
            value::check_parameter(name, v)?;
        }
        // built only to compile: a call that finds its program in the cache needs the key
        let types = || -> BTreeMap<String, Type> {
            params
                .iter()
                .map(|(n, v)| ((*n).to_owned(), value_type(v)))
                .collect()
        };
        let program = match prior {
            Some((v, p)) if clean && v == version => p,
            _ if clean => {
                // the key is made in the connection's own buffer, taken out while it is used
                let mut buf = self.key_buf.take();
                let key = cache_key(query, params, &mut buf);
                let cached = lock(&sh.programs).get(key, version, self.counts_hits());
                let found = match cached {
                    Some(p) => Ok(p),
                    None => self.compile(sh, query, &types(), version, true).map(|p| {
                        let p = Arc::new(p);
                        // a block of an older state than the shared one leaves the cache to others
                        let older = self.snapshot.get().is_some()
                            && lock(&sh.mapping)
                                .as_ref()
                                .is_some_and(|(v, _)| *v != version);
                        if !older {
                            lock(&sh.programs).insert(key, version, p.clone());
                        }
                        p
                    }),
                };
                self.key_buf.replace(buf);
                found?
            }
            _ => {
                lock(&sh.programs).bypass();
                Arc::new(self.compile(sh, query, &types(), version, false)?)
            }
        };
        // a write begins its own transaction first, when no block has one
        if (reads_only && program.access != Access::ReadOnly)
            || (was_auto && program.access == Access::Write)
        {
            return Ok(Ran::NotRead(version, program));
        }
        #[cfg(feature = "analytics")]
        // inside a transaction the read stays on SQLite: the copy may hold another state
        if program.scan && reads_only && was_auto && sh.path.is_some() && !self.route_off.get() {
            return Ok(Ran::Heavy(version, program));
        }
        Ok(Ran::Rows(self.run(&program, params)?))
    }

    /// The text of a notice of a compiled program. The one for a node table that is written as a relationship type
    /// names the `CREATE PROPERTY GRAPH` that makes it one, which reads the foreign keys of the table (#797).
    fn notice(&self, n: &Notice) -> String {
        match n {
            Notice::NodeLabelAsType { name, table } => {
                node_table_as_type_notice(&self.conn, name, table)
            }
            other => notice(other),
        }
    }

    /// Compile `query` for the types of `params` and describe the program; the steps of kind
    /// `notice` read the catalog only, so they are run to name what they find.
    fn explain(&self, sh: &Shared, query: &str, params: &[(&str, Value)]) -> Result<Explain> {
        check_params(params)?;
        let version = self.mapping_version(sh)?;
        let types = checked_parameter_types(params)?;
        let program = self.compile(sh, query, &types, version, false)?;
        // the warning of the mapping just read is part of what the statement would say; the one
        // that waits for a statement to carry it stays
        // optional: a mapping that cannot be read (a declared table that is gone, which compile
        // recovers from for a DROP TABLE) gives no notice, and explain goes on
        let traversal = catalog::mapping(&self.conn, sh.declared.as_ref(), sh.open_graph)
            .ok()
            .and_then(|m| catalog::traversal_notice(&self.conn, &m, sh.declared.as_ref()).ok())
            .flatten();
        let names = |binds: &[humemdb_cypher::plan::Bind]| -> Vec<String> {
            let mut out: Vec<String> = Vec::new();
            for b in binds {
                if !out.contains(&b.parameter) {
                    out.push(b.parameter.clone());
                }
            }
            out
        };
        let tables = |names: Vec<&String>| -> Vec<String> {
            let mut out: Vec<String> = Vec::new();
            for n in names {
                if !out.contains(n) {
                    out.push(n.clone());
                }
            }
            out
        };
        let mut notices: Vec<String> = program.notes.iter().map(|n| self.notice(n)).collect();
        notices.extend(traversal);
        let mut steps = Vec::new();
        for step in &program.steps {
            let mut out = ExplainStep::default();
            match step {
                Step::Query { sql, binds } => {
                    out.kind = "query".into();
                    out.sql = Some(sql.clone());
                    out.parameters = names(binds);
                }
                Step::Execute { sql, binds } => {
                    out.kind = "execute".into();
                    out.sql = Some(sql.clone());
                    out.parameters = names(binds);
                }
                Step::Check { sql, binds } => {
                    out.kind = "check".into();
                    out.sql = Some(sql.clone());
                    out.parameters = names(binds);
                }
                Step::Guard { sql, .. } => {
                    out.kind = "guard".into();
                    out.sql = Some(sql.clone());
                }
                Step::Notice { sql } => {
                    out.kind = "notice".into();
                    out.sql = Some(sql.clone());
                    let mut st = self.statements.take(&self.conn, sql)?;
                    let mut found = st.query([])?;
                    while let Some(r) = found.next()? {
                        notices.push(r.get(0)?);
                    }
                }
                Step::Create(create) => {
                    out.kind = "create".into();
                    let mut written: Vec<&String> = create.nodes.iter().map(|i| &i.table).collect();
                    written.extend(create.relationships.iter().map(|l| match l {
                        write::Link::Row(i) => &i.table,
                        write::Link::Column(f) => &f.table,
                    }));
                    out.tables = tables(written);
                }
                Step::Set(set) => {
                    out.kind = "set".into();
                    out.tables = tables(set.items.iter().map(|u| &u.table).collect());
                }
                Step::Merge(merge) => {
                    out.kind = "merge".into();
                    out.tables = tables(vec![&merge.table]);
                }
                Step::Delete(delete) => {
                    out.kind = "delete".into();
                    out.tables = tables(delete.removals.iter().map(|r| &r.table).collect());
                    out.sql = Some(
                        delete
                            .removals
                            .iter()
                            .map(|r| r.sql.as_str())
                            .collect::<Vec<_>>()
                            .join(";\n"),
                    );
                }
                other => {
                    out.kind = format!("{other:?}")
                        .split(['(', ' ', '{'])
                        .next()
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                }
            }
            steps.push(out);
        }
        // the parts of a statement that goes on after a write may give one notice twice
        let mut seen = std::collections::BTreeSet::new();
        notices.retain(|n| seen.insert(n.clone()));
        Ok(Explain {
            access: match program.access {
                Access::ReadOnly => "read",
                Access::Write => "write",
                Access::Schema => "schema",
                _ => "other",
            }
            .into(),
            parameters: program
                .parameters
                .iter()
                .filter(|p| !humemdb_cypher::temporal::is_runner_filled(&p.name))
                .map(|p| p.name.clone())
                .collect(),
            columns: program
                .columns
                .iter()
                .map(|c| (c.name.clone(), format!("{:?}", c.ty)))
                .collect(),
            steps,
            notices,
            searches: program.searches.clone(),
        })
    }

    fn compile(
        &self,
        sh: &Shared,
        query: &str,
        types: &BTreeMap<String, Type>,
        version: MappingVersion,
        clean: bool,
    ) -> Result<Program> {
        let load = || -> Result<Arc<Mapping>> {
            if clean && self.snapshot.get().is_none() {
                let held = lock(&sh.mapping)
                    .as_ref()
                    .filter(|(v, _)| *v == version)
                    .map(|(_, m)| m.clone());
                if let Some(m) = held {
                    return Ok(m);
                }
                let m = Arc::new(catalog::mapping(
                    &self.conn,
                    sh.declared.as_ref(),
                    sh.open_graph,
                )?);
                self.note_traversal(sh, &m)?;
                self.watch(sh, &m);
                *lock(&sh.mapping) = Some((version, m.clone()));
                Ok(m)
            } else {
                // not the snapshot a later statement reads: it may be rolled back, so it neither
                // tells nor clears the notice of the one that is held
                if self.snapshot.get().is_some()
                    && let Some((_, m)) = lock(&sh.mapping).as_ref().filter(|(v, _)| *v == version)
                {
                    return Ok(m.clone());
                }
                Ok(Arc::new(catalog::mapping(
                    &self.conn,
                    sh.declared.as_ref(),
                    sh.open_graph,
                )?))
            }
        };
        let route = humemdb_cypher::graph_schema::route(query);
        let mapping = match load() {
            Ok(m) => m,
            // DROP TABLE of a declared table that is gone is the fix that the error names, so it
            // is compiled without the declarations that no longer fit (#511)
            Err(e) => match &route {
                Some(humemdb_cypher::graph_schema::Route::OnTable(_)) => {
                    let catalog = catalog::read_catalog(&self.conn)?;
                    let mut m = catalog::base_mapping(&catalog, sh.declared.as_ref())?;
                    m.record(catalog::read_record(&self.conn)?);
                    Arc::new(m)
                }
                _ => return Err(e),
            },
        };
        if route.is_some() {
            let world = humemdb_cypher::graph_schema::World {
                mapping: &mapping,
                catalog: &catalog::read_catalog(&self.conn)?,
                declared: &catalog::read_declared(&self.conn)?,
            };
            if let Some(program) = humemdb_cypher::graph_schema::compile(query, &world)? {
                return Ok(program);
            }
        }
        Ok(humemdb_cypher::compile_with_types(
            query,
            &mapping,
            Dialect::Sqlite,
            // a node or relationship that is a column comes as typed columns (#268)
            &humemdb_cypher::Options {
                node_columns: true,
                copy_form: cfg!(feature = "analytics") && sh.duckdb,
                ..humemdb_cypher::Options::default()
            },
            types,
        )?)
    }

    /// The values of a run's parameters as the program binds them: the caller's, one clock
    /// reading for a statement that reads the time, and the temporal literals of the statement. The
    /// caller's are not copied (#347): only what the runner fills itself is made here.
    fn collect_params<'a>(
        &self,
        program: &Program,
        params: &'a [(&'a str, Value)],
    ) -> Result<Given<'a>> {
        let mut filled: Vec<(String, Value)> = Vec::new();
        // `datetime()`, `date()`, and the like: one clock reading for the whole statement
        if program
            .parameters
            .iter()
            .any(|p| humemdb_cypher::temporal::is_clock(&p.name))
        {
            let millis: i64 =
                self.conn
                    .query_row(humemdb_cypher::temporal::CLOCK_SQL, [], |r| r.get(0))?;
            let Some(text) = humemdb_cypher::temporal::now_text(millis * 1000) else {
                return Err(Error::Program(
                    "the clock of SQLite is outside the years 0000 to 9999".into(),
                ));
            };
            // the standard form of a datetime starts with the date and time, and ends with +00:00
            filled.push((
                humemdb_cypher::temporal::NOW_DATE.to_owned(),
                Value::Date(text[..10].to_owned()),
            ));
            filled.push((
                humemdb_cypher::temporal::NOW_LOCALDATETIME.to_owned(),
                Value::DateTime(text.trim_end_matches("+00:00").to_owned()),
            ));
            filled.push((
                humemdb_cypher::temporal::NOW_DATETIME.to_owned(),
                Value::DateTime(text),
            ));
            filled.push((
                humemdb_cypher::temporal::NOW_TIMESTAMP.to_owned(),
                Value::Integer(millis),
            ));
        }
        // `datetime('...')` and the like, written in the statement
        for p in &program.parameters {
            if let Some((kind, text)) = humemdb_cypher::temporal::literal(&p.name) {
                let v = if kind == "date" {
                    Value::Date(text.to_owned())
                } else {
                    Value::DateTime(text.to_owned())
                };
                filled.push((p.name.clone(), value::bound(&v).into_owned()));
            }
        }
        Ok(Given {
            params,
            unpacked: Vec::new(),
            filled,
        })
    }

    /// Run a program as `humemdb_cypher::Step` asks of a runner: the parameter checks first,
    /// then the steps in order; a check that returns a row stops it with that row's error.
    fn run(&self, program: &Program, params: &[(&str, Value)]) -> Result<Rows> {
        let mut given = self.collect_params(program, params)?;
        for p in &program.parameters {
            let Some(v) = given.get(&p.name) else {
                return Err(Error::ParameterMissing(p.name.clone()));
            };
            let v = &*v;
            value::check_read_bytes(p, v)?;
            if let Some(check) = &p.check {
                let value = match check {
                    ParameterCheck::NonNegativeInteger => match v {
                        Value::Integer(i) => CheckedValue::Integer(*i),
                        Value::Null => CheckedValue::Null,
                        _ => CheckedValue::Other,
                    },
                    ParameterCheck::MapEntries {
                        list,
                        keys,
                        bytes,
                        vectors,
                        ..
                    } => value::checked_maps(v, *list, keys, bytes, vectors),
                    other => {
                        return Err(Error::Program(format!(
                            "a parameter check this version cannot apply: {other:?}"
                        )));
                    }
                };
                if let Some((code, message)) = check.violation(&p.name, value) {
                    // "pass bytes" would not work where bytes under the key are refused too
                    if let (
                        ParameterCheck::MapEntries { list, bytes, .. },
                        CheckedValue::Maps(Some(Unkept::NotBytes | Unkept::TwoKinds)),
                    ) = (check, value)
                    {
                        value::check_read_bytes(p, &value::with_bytes(v, *list, bytes))?;
                    }
                    return Err(stopped(code, message));
                }
            }
        }
        let mut rows = Rows::with_columns(program.column_names.clone());
        let mut counters = (program.access == Access::Write).then(Counters::default);
        let mut notices: Vec<String> = program.notes.iter().map(|n| self.notice(n)).collect();
        let _writing =
            (program.access == Access::Write).then(|| CallerSql::mark(&self.seen.writing));
        if let Some(d) = &program.direct
            && let Some(done) = self.run_direct(program, d, &given)?
        {
            return Ok(done);
        }
        if let Some(u) = &program.upsert
            && let Some(done) = self.run_upsert(program, u, &given)?
        {
            return Ok(done);
        }
        if let Some(p) = &program.relate
            && let Some(done) = self.run_relate(program, p, &given)?
        {
            return Ok(done);
        }
        // the steps read a map's keys from JSON text: a float32 array under a vector's key goes
        // there as the list of its floats (the paths above take the values as they are)
        let unpacked: Vec<(String, Value)> = program
            .parameters
            .iter()
            .filter_map(|p| match &p.check {
                Some(ParameterCheck::MapEntries { vectors, .. }) if !vectors.is_empty() => {
                    let unpacked = value::unpacked_vectors(&*given.get(&p.name)?, vectors)?;
                    Some((p.name.clone(), unpacked))
                }
                _ => None,
            })
            .collect();
        given.unpacked = unpacked;
        let binds = |b: &[humemdb_cypher::plan::Bind]| bind_values(&given, b);
        for step in &program.steps {
            if program.access == Access::Write {
                failpoints::hit("program.step")?;
            }
            match step {
                Step::Check { sql, binds: b } => {
                    let mut st = self.statements.take(&self.conn, sql)?;
                    let mut found = st.query(rusqlite::params_from_iter(bind_refs(&given, b)))?;
                    if let Some(r) = found.next()? {
                        let code: String = r.get(0)?;
                        let message: String = r.get(1)?;
                        return Err(stopped(code, message));
                    }
                }
                Step::CreateVectorIndex(new) => {
                    make_vector_index(&self.conn, new)?;
                }
                Step::DropVectorIndex { index } => {
                    // an index that lost its tables is still in the record, which this statement
                    // clears; what is left of them goes with it
                    humemdb_vector::drop_remains(&self.conn, index)?;
                }
                Step::Execute { sql, binds: b } => {
                    // one statement is kept prepared between calls (`INSERT` into and `DELETE`
                    // from the held table were parsed again on every call); a text of several
                    // statements runs as a batch
                    let done = match self.statements.take(&self.conn, sql) {
                        Ok(mut st) => st
                            .execute(rusqlite::params_from_iter(bind_refs(&given, b)))
                            .map(drop),
                        Err(rusqlite::Error::MultipleStatement) => {
                            if b.is_empty() {
                                self.conn.execute_batch(sql)
                            } else {
                                self.conn
                                    .execute(sql, rusqlite::params_from_iter(bind_refs(&given, b)))
                                    .map(drop)
                            }
                        }
                        Err(e) => Err(e),
                    };
                    if let Err(e) = done {
                        return Err(schema_error(e, program.access));
                    }
                }
                Step::Query { sql, binds: b } => {
                    let mut st = self.statements.take(&self.conn, sql)?;
                    let mut found = st.query(rusqlite::params_from_iter(bind_refs(&given, b)))?;
                    // the labels of the last node read: the text of a mapped node's labels is the
                    // same in every row, so it is parsed once
                    let mut labels: Option<(Vec<u8>, Arc<[String]>)> = None;
                    // the property names of each entity column, shared by every entity of it
                    let names: Vec<Option<Arc<[String]>>> =
                        if program.columns.iter().any(|c| c.entity.is_some()) {
                            program
                                .columns
                                .iter()
                                .map(|c| {
                                    c.entity.as_ref().map(|e| {
                                        e.properties.iter().map(|(n, _)| n.clone()).collect()
                                    })
                                })
                                .collect()
                        } else {
                            Vec::new()
                        };
                    while let Some(r) = found.next()? {
                        // a node or relationship column takes more than one SQL column
                        let mut at = 0;
                        for (i, c) in program.columns.iter().enumerate() {
                            match (&c.entity, names.get(i)) {
                                (Some(entity), Some(Some(shared))) => {
                                    rows.push_value(read_entity(
                                        r,
                                        at,
                                        entity,
                                        shared,
                                        &mut labels,
                                    )?)?;
                                    at += 1 + entity.properties.len();
                                }
                                _ => {
                                    push_decoded(&mut rows, r.get_ref(at)?, &c.ty)?;
                                    at += 1;
                                }
                            }
                        }
                        // a read stops where a limit cuts it; a write runs to its end
                        if !rows.end_row()? && program.access == Access::ReadOnly {
                            break;
                        }
                    }
                    drop(found);
                    self.last_query.set(Some((
                        st.checked(),
                        st.get_status(rusqlite::StatementStatus::RePrepare),
                    )));
                }
                Step::Hold { columns } => {
                    write::hold(&mut WriteHost(&self.conn), columns)
                        .map_err(|e| schema_error(e, program.access))?;
                }
                Step::Carry { columns } => {
                    write::hold_carried(&mut WriteHost(&self.conn), columns)
                        .map_err(|e| schema_error(e, program.access))?;
                }
                Step::Gone { columns } => {
                    write::hold_gone(&mut WriteHost(&self.conn), columns)
                        .map_err(|e| schema_error(e, program.access))?;
                }
                Step::Create(create) => {
                    let done =
                        write::create(&mut WriteHost(&self.conn), create).map_err(write_error)?;
                    if let Some(c) = &mut counters {
                        c.nodes_created += done.counters.nodes_created;
                        c.relationships_created += done.counters.relationships_created;
                        c.properties_set += done.counters.properties_set;
                    }
                    notices.extend(done.notices);
                }
                Step::Merge(merge) => {
                    let done = write::merge(&mut WriteHost(&self.conn), merge, &binds)
                        .map_err(write_error)?;
                    if let Some(c) = &mut counters {
                        c.nodes_created += done.counters.nodes_created;
                        c.relationships_created += done.counters.relationships_created;
                        c.properties_set += done.counters.properties_set;
                    }
                    notices.extend(done.notices);
                }
                Step::Set(set) => {
                    let done =
                        write::set(&mut WriteHost(&self.conn), set, &binds).map_err(write_error)?;
                    if let Some(c) = &mut counters {
                        c.properties_set += done.properties_set;
                    }
                }
                Step::Delete(delete) => {
                    let done =
                        write::delete(&mut WriteHost(&self.conn), delete).map_err(write_error)?;
                    if let Some(c) = &mut counters {
                        c.nodes_deleted += done.nodes_deleted;
                        c.relationships_deleted += done.relationships_deleted;
                    }
                }
                Step::Guard { sql, feature, fix } => {
                    let mut st = self.statements.take(&self.conn, sql)?;
                    let mut found = st.query([])?;
                    if let Some(r) = found.next()? {
                        // in a block of the caller's, a later statement could repair this
                        return Err(if self.own_write.get() {
                            stopped(r.get(0)?, r.get(1)?)
                        } else {
                            Error::Refused {
                                feature: (*feature).to_owned(),
                                fix: fix.clone(),
                            }
                        });
                    }
                }
                Step::Notice { sql } => {
                    let mut st = self.statements.take(&self.conn, sql)?;
                    let mut found = st.query([])?;
                    while let Some(r) = found.next()? {
                        // two parts of a statement may each name one trigger (#939)
                        let notice: String = r.get(0)?;
                        if !notices.contains(&notice) {
                            notices.push(notice);
                        }
                    }
                }
                other => {
                    return Err(Error::Program(format!(
                        "a step this version cannot run: {other:?}"
                    )));
                }
            }
        }
        rows.notices = notices;
        rows.counters = counters;
        rows.types = Some(program.column_types.clone());
        Ok(rows)
    }
}

/// The values of a run's parameters by name: the caller's, which are read in place, and the few
/// that the runner fills (a clock reading, the literals of the statement).
struct Given<'a> {
    params: &'a [(&'a str, Value)],
    /// Parameters that are bound in another form than the caller gave.
    unpacked: Vec<(String, Value)>,
    filled: Vec<(String, Value)>,
}

impl Given<'_> {
    /// The value a name binds, as the program binds it: the first of the caller's, else a
    /// filled one.
    fn get(&self, name: &str) -> Option<std::borrow::Cow<'_, Value>> {
        if let Some((_, v)) = self.unpacked.iter().find(|(n, _)| n == name) {
            return Some(std::borrow::Cow::Borrowed(v));
        }
        match self.params.iter().find(|(n, _)| *n == name) {
            Some((_, v)) => Some(value::bound(v)),
            None => self
                .filled
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| std::borrow::Cow::Borrowed(v)),
        }
    }
}

/// The values for the placeholders of a step, from the program's parameters.
fn bind_values(
    given: &Given<'_>,
    binds: &[humemdb_cypher::plan::Bind],
) -> Vec<rusqlite::types::Value> {
    binds
        .iter()
        .map(|b| {
            let v = given.get(&b.parameter);
            let v = v.as_deref().unwrap_or(&Value::Null);
            if let Some(blob) = b.vector.and_then(|d| value::vector_blob(v, d)) {
                rusqlite::types::Value::Blob(blob)
            } else if b.vector.is_some() && *v == Value::Null {
                // a null vector stays SQL NULL, not the text 'null'
                rusqlite::types::Value::Null
            } else if b.json {
                rusqlite::types::Value::Text(value::json_text(v))
            } else {
                sql_value(v)
            }
        })
        .collect()
}

/// A parameter of [`bind_refs`]: lent to SQLite from the caller's value, or made for this bind.
#[derive(Debug)]
enum Bound<'a> {
    Borrowed(rusqlite::types::ValueRef<'a>),
    Owned(rusqlite::types::Value),
}

impl rusqlite::ToSql for Bound<'_> {
    fn to_sql(&self, a: rusqlite::types::Assign<'_>) -> rusqlite::Result<()> {
        match self {
            Bound::Borrowed(v) => v.to_sql(a),
            Bound::Owned(v) => v.to_sql(a),
        }
    }
}

/// [`bind_values`] for a statement that binds them at once: a scalar or a text is lent to
/// SQLite as it is, where `bind_values` makes a copy of it first (#347).
fn bind_refs<'g>(
    given: &'g Given<'_>,
    binds: &'g [humemdb_cypher::plan::Bind],
) -> impl Iterator<Item = Bound<'g>> {
    use rusqlite::types::{Value as S, ValueRef};
    binds.iter().map(move |b| {
        let v = given
            .get(&b.parameter)
            .unwrap_or(std::borrow::Cow::Borrowed(&Value::Null));
        if let Some(blob) = b.vector.and_then(|d| value::vector_blob(&v, d)) {
            return Bound::Owned(S::Blob(blob));
        }
        if b.vector.is_some() && *v == Value::Null {
            // a null vector stays SQL NULL, not the text 'null'
            return Bound::Borrowed(ValueRef::Null);
        }
        match v {
            std::borrow::Cow::Borrowed(v) if !b.json => match v {
                Value::Null => Bound::Borrowed(ValueRef::Null),
                Value::Boolean(x) => Bound::Owned(S::Integer(i64::from(*x))),
                Value::Integer(i) => Bound::Owned(S::Integer(*i)),
                Value::Real(f) => Bound::Owned(S::Real(*f)),
                Value::Text(t) | Value::Date(t) | Value::DateTime(t) => {
                    Bound::Borrowed(ValueRef::Text(t.as_bytes()))
                }
                Value::Blob(x) => Bound::Borrowed(ValueRef::Blob(x)),
                other => Bound::Owned(sql_value(other)),
            },
            v => Bound::Owned(if b.json {
                S::Text(value::json_text(&v))
            } else {
                sql_value(&v)
            }),
        }
    })
}

/// The error of a check that stopped a program: a refusal, or Neo4j's error.
fn stopped(code: String, message: String) -> Error {
    match code.strip_prefix(REFUSAL_PREFIX) {
        Some(feature) => Error::Refused {
            feature: feature.to_owned(),
            fix: message,
        },
        None => Error::Statement { code, message },
    }
}

/// The connection that a write goes through.
struct WriteHost<'a>(&'a rusqlite::Connection);

impl write::Host for WriteHost<'_> {
    type Value = rusqlite::types::Value;
    type Error = rusqlite::Error;

    fn rows(
        &mut self,
        sql: &str,
        binds: &[Self::Value],
    ) -> rusqlite::Result<Vec<Vec<Self::Value>>> {
        let mut st = self.0.prepare_cached(sql)?;
        let mut found = st.query(rusqlite::params_from_iter(binds.iter()))?;
        let mut out = Vec::new();
        while let Some(r) = found.next()? {
            let width = r.as_ref().column_count();
            out.push(
                (0..width)
                    .map(|i| r.get(i))
                    .collect::<rusqlite::Result<_>>()?,
            );
        }
        Ok(out)
    }

    fn changes(&mut self) -> u64 {
        self.0.changes()
    }

    fn integer(value: i64) -> Self::Value {
        rusqlite::types::Value::Integer(value)
    }

    fn as_integer(value: &Self::Value) -> Option<i64> {
        match value {
            rusqlite::types::Value::Integer(i) => Some(*i),
            _ => None,
        }
    }

    fn is_null(value: &Self::Value) -> bool {
        *value == rusqlite::types::Value::Null
    }
}

fn is_constraint(e: &rusqlite::Error) -> bool {
    matches!(e, rusqlite::Error::SqliteFailure(f, _)
        if f.code == rusqlite::ErrorCode::ConstraintViolation)
}

/// The error of a write that stopped: a table's constraint is Neo4j's
/// `ConstraintValidationFailed`, with where the statement wrote.
fn write_error(e: write::Stopped<rusqlite::Error>) -> Error {
    match e {
        write::Stopped::Write {
            error,
            clause,
            line,
            column,
        } if is_constraint(&error) => Error::Statement {
            code: CONSTRAINT_FAILED.into(),
            message: format!("{line}:{column}: {clause}: {error}"),
        },
        write::Stopped::Write { error, .. } | write::Stopped::Failed(error) => error.into(),
        write::Stopped::Check { code, message } => stopped(code, message),
        write::Stopped::Refused { feature, fix } => Error::Refused {
            feature: feature.into(),
            fix,
        },
    }
}

/// A unique index over values that repeat is where Neo4j raises `ConstraintCreationFailed`.
fn schema_error(e: rusqlite::Error, access: Access) -> Error {
    let unique = matches!(&e, rusqlite::Error::SqliteFailure(f, _)
        if f.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE);
    if unique && access == Access::Schema {
        return Error::Statement {
            code: "Neo.ClientError.Schema.ConstraintCreationFailed".into(),
            message: e.to_string(),
        };
    }
    e.into()
}

/// Explain and advise compile without executing. Check the same values the runner
/// would accept before inferring their types (in particular, no nested mixed dates).
fn checked_parameter_types(params: &[(&str, Value)]) -> Result<BTreeMap<String, Type>> {
    params
        .iter()
        .map(|(name, v)| {
            value::check_parameter(name, v)?;
            Ok(((*name).to_owned(), value_type(v)))
        })
        .collect()
}

/// The Cypher type of a parameter's value, which the program is compiled for.
fn value_type(v: &Value) -> Type {
    match v {
        Value::Null => Type::Null,
        Value::Boolean(_) => Type::Boolean,
        Value::Integer(_) => Type::Integer,
        Value::Real(_) => Type::Float,
        Value::Text(_) => Type::String,
        Value::Blob(_) => Type::Bytes,
        Value::List(items) => Type::list_of(items.iter().map(value_type)),
        Value::Map(_) | Value::Entity(_) => Type::Map,
        Value::Date(_) => Type::Date,
        Value::DateTime(s) if humemdb_cypher::temporal::has_offset(s) => Type::DateTime,
        Value::DateTime(_) => Type::LocalDateTime,
    }
}

/// A parameter name given twice is refused: the program would be compiled and cached for one
/// of its values and bound to the other, and a write whose declared-type check was left out for
/// a parameter of the compiled type (#575) could then store a value of another type. A name that
/// starts with `humemdb.` is refused for the same reason: the runner fills those itself
/// (`humemdb.now.*`, `humemdb.literal.*`), and a caller's value would replace the clock reading
/// or the literal, unchecked. No Cypher parameter can have such a name.
fn check_params(params: &[(&str, Value)]) -> Result<()> {
    if let Some((name, _)) = params.iter().find(|(n, _)| n.starts_with("humemdb.")) {
        return Err(Error::Misuse(crate::Message::with_fix(
            format!("the parameter ${name} is a name HumemDB fills itself; "),
            "rename it (names that start with `humemdb.` are reserved)",
        )));
    }
    // names in order and all different (one parameter always is): what almost every call passes
    if params.windows(2).all(|w| w[0].0 < w[1].0) {
        return Ok(());
    }
    let mut names: Vec<&str> = params.iter().map(|(n, _)| *n).collect();
    names.sort_unstable();
    match names.windows(2).find(|w| w[0] == w[1]) {
        Some(w) => Err(Error::Misuse(crate::Message::with_fix(
            format!("the parameter ${} is given twice; ", w[0]),
            "pass each name once",
        ))),
        None => Ok(()),
    }
}

/// The key of a compiled program in the cache: the statement, and the types of its values.
///
/// The key is the statement itself when there are no parameters, and otherwise it is written
/// into `buf`, which is emptied first and keeps its memory for the next call (#347).
fn cache_key<'a>(query: &'a str, params: &[(&str, Value)], buf: &'a mut String) -> &'a str {
    if params.is_empty() {
        return query;
    }
    buf.clear();
    buf.push_str(query);
    // by name, as the map of types the program is compiled for: a name given twice (refused before,
    // by `check_params`) counts once, with its last value. Names that are already in order
    // and all different (one parameter always is) are written as they come, which is what
    // almost every call passes.
    if params.windows(2).all(|w| w[0].0 < w[1].0) {
        for (name, v) in params {
            push_key_part(buf, name, v);
        }
    } else {
        let mut by_name: Vec<(&str, &Value)> = params.iter().map(|(n, v)| (*n, v)).collect();
        by_name.sort_by_key(|(n, _)| *n);
        for (i, (name, v)) in by_name.iter().enumerate() {
            if by_name.get(i + 1).is_some_and(|(next, _)| next == name) {
                continue;
            }
            push_key_part(buf, name, v);
        }
    }
    buf
}

/// One parameter of a program-cache key: its name and the name of its type as `Type`'s `Debug`
/// writes it, which a scalar gets without the formatter.
fn push_key_part(key: &mut String, name: &str, v: &Value) {
    use std::fmt::Write;
    key.push('\0');
    key.push_str(name);
    key.push(':');
    match v {
        Value::Null => key.push_str("Null"),
        Value::Boolean(_) => key.push_str("Boolean"),
        Value::Integer(_) => key.push_str("Integer"),
        Value::Real(_) => key.push_str("Float"),
        Value::Text(_) => key.push_str("String"),
        Value::Blob(_) => key.push_str("Bytes"),
        Value::Date(_) => key.push_str("Date"),
        _ => {
            let _ = write!(key, "{:?}", value_type(v));
        }
    }
}

fn sql_value(v: &Value) -> rusqlite::types::Value {
    use rusqlite::types::Value as S;
    match v {
        Value::Null => S::Null,
        Value::Boolean(b) => S::Integer(i64::from(*b)),
        Value::Integer(i) => S::Integer(*i),
        Value::Real(f) => S::Real(*f),
        Value::Text(s) | Value::Date(s) | Value::DateTime(s) => S::Text(s.clone()),
        Value::Blob(b) => S::Blob(b.clone()),
        Value::List(_) | Value::Map(_) | Value::Entity(_) => S::Text(v.to_json().to_string()),
    }
}

/// A node or relationship of a result, read from the SQL columns that start at `at` (see
/// [`humemdb_cypher::Column`]): an [`Entity`] that holds the properties as the columns gave them,
/// or null when it is absent. A property that is a map has its null entries dropped, as
/// `json_patch` drops them from the text of a node. `names` are the property names of the column,
/// shared by every entity read from it; `labels` is the last labels text read and what it parsed
/// to, since the text of a mapped node's labels is the same in every row.
fn read_entity(
    r: &rusqlite::Row<'_>,
    at: usize,
    entity: &humemdb_cypher::EntityColumns,
    names: &Arc<[String]>,
    labels: &mut Option<(Vec<u8>, Arc<[String]>)>,
) -> rusqlite::Result<Value> {
    let ValueRef::Text(tag) = r.get_ref(at)? else {
        return Ok(Value::Null);
    };
    let mut values = Vec::with_capacity(entity.properties.len());
    for (i, (_, ty)) in entity.properties.iter().enumerate() {
        let v = decode(r.get_ref(at + 1 + i)?, ty);
        values.push(if ty.is_json() && v != Value::Null {
            value::drop_nulls(v)
        } else {
            v
        });
    }
    let tag: Arc<[String]> = if entity.relationship {
        Arc::from([String::from_utf8_lossy(tag).into_owned()])
    } else {
        match labels {
            Some((text, parsed)) if text == tag => parsed.clone(),
            _ => {
                let parsed: Arc<[String]> = match value::from_json_text(tag) {
                    Some(Value::List(items)) => items
                        .into_iter()
                        .filter_map(|l| match l {
                            Value::Text(s) => Some(s),
                            _ => None,
                        })
                        .collect(),
                    _ => Arc::from([]),
                };
                *labels = Some((tag.to_vec(), parsed.clone()));
                parsed
            }
        }
    };
    Ok(Value::Entity(Box::new(Entity::new(
        entity.relationship,
        tag,
        names.clone(),
        values,
    ))))
}

/// A value of a Cypher result column, read with the column's type: booleans from 0 and 1, and
/// lists, maps, nodes, and relationships parsed from their JSON text.
fn decode(v: ValueRef<'_>, ty: &Type) -> Value {
    let value = match v {
        ValueRef::Integer(i) if *ty == Type::Boolean => Value::Boolean(i != 0),
        ValueRef::Text(t) if ty.is_json() => {
            value::from_json_text(t).unwrap_or_else(|| Value::from_sql(v))
        }
        v => Value::from_sql(v),
    };
    match v {
        // a datetime parameter with an offset other than zero is bound as a key; in JSON text
        // its mark is the escape \u0001
        ValueRef::Text(t)
            if t.contains(&1)
                || (ty.is_json()
                    && t.contains(&b'\\')
                    && t.windows(6).any(|w| w == b"\\u0001")) =>
        {
            value::restore(value)
        }
        _ => value,
    }
}

/// [`decode`] a value of a Cypher result column into the row being built. The common case, a
/// value that reads as SQLite stored it, goes straight from the statement into the result with
/// no [`Value`] made on the way.
fn push_decoded(rows: &mut Rows, v: ValueRef<'_>, ty: &Type) -> Result<()> {
    match v {
        ValueRef::Integer(_) if *ty == Type::Boolean => rows.push_value(decode(v, ty)),
        ValueRef::Text(t) if ty.is_json() || t.contains(&1) => rows.push_value(decode(v, ty)),
        v => rows.push_sql(v),
    }
}

/// SQLite's keywords, and the words of a `CREATE PROPERTY GRAPH` statement: a name that is one of
/// them is written in quotes (#819). A quoted name that did not need it is harmless.
const SQL_KEYWORDS: &[&str] = &[
    "ABORT",
    "ACTION",
    "ADD",
    "AFTER",
    "ALL",
    "ALTER",
    "ALWAYS",
    "ANALYZE",
    "AND",
    "AS",
    "ASC",
    "ATTACH",
    "AUTOINCREMENT",
    "BEFORE",
    "BEGIN",
    "BETWEEN",
    "BY",
    "CASCADE",
    "CASE",
    "CAST",
    "CHECK",
    "COLLATE",
    "COLUMN",
    "COMMIT",
    "CONFLICT",
    "CONSTRAINT",
    "CREATE",
    "CROSS",
    "CURRENT",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "DATABASE",
    "DEFAULT",
    "DEFERRABLE",
    "DEFERRED",
    "DELETE",
    "DESC",
    "DETACH",
    "DISTINCT",
    "DO",
    "DROP",
    "EACH",
    "ELSE",
    "END",
    "ESCAPE",
    "EXCEPT",
    "EXCLUDE",
    "EXCLUSIVE",
    "EXISTS",
    "EXPLAIN",
    "FAIL",
    "FILTER",
    "FIRST",
    "FOLLOWING",
    "FOR",
    "FOREIGN",
    "FROM",
    "FULL",
    "GENERATED",
    "GLOB",
    "GROUP",
    "GROUPS",
    "HAVING",
    "IF",
    "IGNORE",
    "IMMEDIATE",
    "IN",
    "INDEX",
    "INDEXED",
    "INITIALLY",
    "INNER",
    "INSERT",
    "INSTEAD",
    "INTERSECT",
    "INTO",
    "IS",
    "ISNULL",
    "JOIN",
    "KEY",
    "LAST",
    "LEFT",
    "LIKE",
    "LIMIT",
    "MATCH",
    "MATERIALIZED",
    "NATURAL",
    "NO",
    "NOT",
    "NOTHING",
    "NOTNULL",
    "NULL",
    "NULLS",
    "OF",
    "OFFSET",
    "ON",
    "OR",
    "ORDER",
    "OTHERS",
    "OUTER",
    "OVER",
    "PARTITION",
    "PLAN",
    "PRAGMA",
    "PRECEDING",
    "PRIMARY",
    "QUERY",
    "RAISE",
    "RANGE",
    "RECURSIVE",
    "REFERENCES",
    "REGEXP",
    "REINDEX",
    "RELEASE",
    "RENAME",
    "REPLACE",
    "RESTRICT",
    "RETURNING",
    "RIGHT",
    "ROLLBACK",
    "ROW",
    "ROWS",
    "SAVEPOINT",
    "SELECT",
    "SET",
    "TABLE",
    "TEMP",
    "TEMPORARY",
    "THEN",
    "TIES",
    "TO",
    "TRANSACTION",
    "TRIGGER",
    "UNBOUNDED",
    "UNION",
    "UNIQUE",
    "UPDATE",
    "USING",
    "VACUUM",
    "VALUES",
    "VIEW",
    "VIRTUAL",
    "WHEN",
    "WHERE",
    "WINDOW",
    "WITH",
    "WITHOUT",
    // the words of the statement itself
    "DESTINATION",
    "EDGE",
    "LABEL",
    "PROPERTIES",
    "PROPERTY",
    "SOURCE",
    "TABLES",
    "VERTEX",
];

/// A name as SQL writes it: as it is when it is a plain word that is no keyword, else in double
/// quotes.
fn sql_name(name: &str) -> String {
    let plain = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !SQL_KEYWORDS.contains(&name.to_ascii_uppercase().as_str());
    if plain {
        name.to_owned()
    } else {
        vector_sql::quote_ident(name)
    }
}

/// A foreign key of one column: its position in the table, its column, the table it references, and the column of that table
/// when the key names it.
type ForeignKeyEnd = (i64, String, String, Option<String>);

/// The notice for a relationship type that is the label of a node table (#797). When the table has exactly two foreign
/// keys of one column each, it carries the `CREATE PROPERTY GRAPH` that makes the table a relationship from the first
/// of the two columns to the second (the order of the columns in the table); the statement is the one to run as it is.
/// A reference to a column other than the key keeps that column. When a graph is stored already, a second one is refused,
/// so the notice has no statement.
fn node_table_as_type_notice(conn: &rusqlite::Connection, name: &str, table: &str) -> String {
    let generic = notice(&Notice::NodeLabelAsType {
        name: name.to_owned(),
        table: table.to_owned(),
    });
    // (position of the column in the table, column, referenced table) of each foreign key; a key of several columns is
    // none that a SOURCE or DESTINATION of one column can take
    if catalog::read_graphs(conn).map_or(true, |g| !g.is_empty()) {
        return generic;
    }
    let found = (|| -> rusqlite::Result<Vec<ForeignKeyEnd>> {
        let mut st = conn.prepare(
            "SELECT f.\"from\", f.\"table\", (SELECT cid FROM pragma_table_info(?1, 'main') i WHERE i.name = f.\"from\"), f.\"to\" \
             FROM pragma_foreign_key_list(?1, 'main') f \
             WHERE f.id IN (SELECT id FROM pragma_foreign_key_list(?1, 'main') GROUP BY id HAVING count(*) = 1) \
             ORDER BY 3",
        )?;
        st.query_map([table], |r| {
            Ok((r.get(2)?, r.get(0)?, r.get(1)?, r.get(3)?))
        })?
        .collect()
    })();
    let Ok(keys) = found else {
        return generic;
    };
    let [(_, from, from_table, from_ref), (_, to, to_table, to_ref)] = keys.as_slice() else {
        return generic;
    };
    let mut vertices = vec![sql_name(from_table)];
    if to_table != from_table {
        vertices.push(sql_name(to_table));
    }
    let label = if name == table {
        String::new()
    } else {
        format!(" LABEL {}", sql_name(name))
    };
    // the columns a reference points at, when it names them (a unique column other than the key)
    let end = |t: &str, r: &Option<String>| match r {
        Some(c) => format!("{} ({})", sql_name(t), sql_name(c)),
        None => sql_name(t),
    };
    format!(
        "the relationship type {name} is not in the mapping: {name} is the label of the node table {table}, not a relationship type. \
         A table with a key of its own is a node. To make it a relationship from {from} to {to}, run \
         CREATE PROPERTY GRAPH g VERTEX TABLES ({}) EDGE TABLES ({} SOURCE KEY ({}) REFERENCES {} DESTINATION KEY ({}) REFERENCES {}{label})",
        vertices.join(", "),
        sql_name(table),
        sql_name(from),
        end(from_table, from_ref),
        sql_name(to),
        end(to_table, to_ref),
    )
}

fn notice(n: &Notice) -> String {
    match n {
        Notice::UnknownLabel(l, None) => format!("the label {l} is not in the mapping"),
        Notice::UnknownLabel(l, Some(known)) => {
            format!(
                "the label {l} is not in the mapping: labels are case-sensitive, did you mean {known}?"
            )
        }
        Notice::UnknownRelationshipType(t) => {
            format!("the relationship type {t} is not in the mapping")
        }
        Notice::NodeLabelAsType { name, table } => format!(
            "the relationship type {name} is not in the mapping: {name} is the label of the node table {table}, not a relationship type. \
             A table with a key of its own is a node; to make it a relationship, name it in the EDGE TABLES of a CREATE PROPERTY GRAPH \
             (in the one that is stored, when there is one; see the mapping page of the documentation)"
        ),
        Notice::TypeAsLabel(t) => format!(
            "the label {t} is not in the mapping: {t} is a relationship type here, written in brackets as in -[:{t}]->, not a label of a node"
        ),
        Notice::UnknownProperty { variable, property } => {
            format!("the property {property} of {variable} is not in the mapping")
        }
        Notice::ColumnDefault {
            table,
            column,
            default,
        } => write::default_notice(table, column, default),
    }
}

#[cfg(test)]
mod tests {
    use super::{Database, Value, controls_transactions, first_word, lock, statements_of};

    #[test]
    fn computed_jsonb_membership_does_not_duplicate_a_large_subject() {
        let schema = "CREATE TABLE doc(id INTEGER PRIMARY KEY, meta JSON)";
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(schema).unwrap();
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        super::register_functions(&conn).unwrap();
        conn.execute_batch(schema).unwrap();
        let text = format!("[{}0]", "1,".repeat(1_200));
        conn.execute("INSERT INTO doc VALUES (1, jsonb(?1))", [&text])
            .unwrap();
        conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, 4096)
            .unwrap();
        let query = "MATCH (d:doc) RETURN coalesce(d.meta, d.meta) IN ['x', [1]] AS found";
        let plan = db.explain(query, &[]).unwrap();
        let sql = plan.steps[0].sql.as_ref().unwrap();
        assert_eq!(
            conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap(),
            0
        );
    }

    #[test]
    fn stored_membership_values_need_no_combined_sqlite_string() {
        let schema = "CREATE TABLE doc(id INTEGER PRIMARY KEY, meta JSON)";
        let db = Database::open_in_memory().unwrap();
        db.execute_batch(schema).unwrap();
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        super::register_functions(&conn).unwrap();
        conn.execute_batch(schema).unwrap();
        let text = format!("[{}0]", "\"\" ,".repeat(900));
        conn.execute("INSERT INTO doc VALUES (1, ?1)", [&text])
            .unwrap();
        conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, 4096)
            .unwrap();
        for values in ["d.meta", "d.meta, d.meta", "d.meta, id(d)"] {
            let query = format!("MATCH (d:doc) RETURN [1] IN [{values}] AS found");
            let plan = db.explain(&query, &[]).unwrap();
            let sql = plan.steps[0].sql.as_ref().unwrap();
            assert_eq!(
                conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap(),
                0
            );
        }
    }

    #[test]
    fn json_membership_reuses_only_constant_lists() {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        super::register_functions(&db).unwrap();
        db.execute_batch(
            "CREATE TABLE t(x, items);
            INSERT INTO t VALUES ('[1]', '[[1]]'), ('[2]', '[[3]]'), ('[3]', '[[3]]');",
        )
        .unwrap();
        for (expr, hit, miss) in [
            ("humemdb_json_in(x, ?1, NULL)", "[[1]]", "[[4]]"),
            (
                "humemdb_json_in(x, json_array(json_array(humemdb_json_item(?1))), 1)",
                "[1]",
                "[4]",
            ),
        ] {
            let mut query = db.prepare(&format!("SELECT sum({expr}) FROM t")).unwrap();
            for (input, expected) in [(hit, 1), (miss, 0)] {
                super::LIST_DECODES.set(0);
                let count = query.query_row([input], |r| r.get::<_, i64>(0)).unwrap();
                assert_eq!(count, expected);
                assert_eq!(super::LIST_DECODES.get(), 1, "{expr}");
            }
        }
        let count = db
            .query_row(
                "SELECT sum(humemdb_json_in(x, items, NULL)) FROM t",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();
        assert_eq!(count, 2);
        let large = format!("[{}[2]]", "[0],".repeat(17_000));
        super::LIST_DECODES.set(0);
        let count = db
            .query_row(
                "SELECT sum(humemdb_json_in(x, ?1, NULL)) FROM t",
                [large],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(super::LIST_DECODES.get(), 1);
    }

    /// A waiter for a connection that is woken as its time is up passes the wake-up on (#998).
    #[test]
    fn a_waiter_whose_time_is_up_wakes_the_next() {
        use std::time::{Duration, Instant};
        let dir = std::env::temp_dir().join(format!("humemdb-wake-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let options = super::Options {
            readers: 1,
            duckdb: false,
            ..Default::default()
        };
        let db = Database::open_with(dir.join("a.db"), options).unwrap();
        let pool = &db.shared.readers;
        let held = db.reader().unwrap().unwrap();
        let waiting = |n: usize| {
            while lock(&pool.idle).line.len() < n {
                std::thread::yield_now();
            }
        };
        let (got, woke) = std::sync::mpsc::channel();
        std::thread::scope(|s| {
            let time = Duration::from_millis(500);
            let limits = crate::Limits {
                time: Some(time),
                ..Default::default()
            };
            let db = &db;
            let first = s.spawn(move || limits.run(|| db.reader().map(drop)));
            // the first to wait is the first that is woken
            waiting(1);
            let by = Instant::now() + time;
            s.spawn(move || {
                let lease = db.reader();
                let _ = got.send(lease.is_ok());
            });
            waiting(2);
            {
                // the connection comes back before the first one's time is up, and the lock is
                // kept until after it: the woken thread finds both
                let mut held = held;
                let mut idle = lock(&pool.idle);
                idle.conns.extend(held.slot.take());
                idle.line[0].notify_one();
                std::thread::sleep(by.saturating_duration_since(Instant::now()) + time / 10);
                drop(idle);
                // its connection is back already, and dropping it would wake a second thread
                std::mem::forget(held);
            }
            assert_eq!(first.join().unwrap().unwrap_err().code(), "timeout");
            let second = woke.recv_timeout(Duration::from_secs(10));
            // so that a waiter left asleep ends, and the test with it
            for waits in &lock(&pool.idle).line {
                waits.notify_one();
            }
            assert_eq!(second, Ok(true), "the second waiter was not woken");
        });
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_text_is_cut_into_its_statements_where_sqlite_says_they_end() {
        let text = "CREATE TABLE t(a); -- one; two\n INSERT INTO t VALUES ('x;y'); \
                    CREATE TRIGGER g AFTER INSERT ON t BEGIN UPDATE t SET a = 1; DELETE FROM t WHERE 0; END; \
                    /* c; */ SELECT 1";
        let parts = statements_of(text);
        assert_eq!(parts.len(), 4, "{parts:?}");
        assert!(parts[1].contains("'x;y'"));
        assert!(parts[2].starts_with(" CREATE TRIGGER") && parts[2].ends_with("END;"));
        assert_eq!(parts[3].trim(), "/* c; */ SELECT 1");
        // a text with only comments and blanks after the last semicolon is no statement
        assert_eq!(statements_of("SELECT 1; -- done\n").len(), 1);
        assert_eq!(
            first_word(" /* a */ -- b\n begin immediate").as_deref(),
            Some("BEGIN")
        );
        assert!(controls_transactions("COMMIT;") && controls_transactions("vacuum;"));
        assert!(!controls_transactions(
            "CREATE TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END;"
        ));
    }

    /// The old way to cut a script (#819): `sqlite3_complete` on the text from the start of the
    /// statement to each `;`. It took quadratic time, and is the reference for the one pass.
    fn statements_by_sqlite_complete(sql: &str) -> Vec<&str> {
        let complete = |text: &str| match std::ffi::CString::new(text) {
            // SAFETY: a NUL-terminated string that outlives the call
            Ok(c) => unsafe { rusqlite::ffi::sqlite3_complete(c.as_ptr()) != 0 },
            Err(_) => false,
        };
        let mut parts = Vec::new();
        let mut start = 0;
        for (i, c) in sql.char_indices() {
            if c == ';' && complete(&sql[start..=i]) {
                parts.push(&sql[start..=i]);
                start = i + 1;
            }
        }
        if !sql[start..].trim().is_empty() {
            parts.push(&sql[start..]);
        }
        parts.retain(|p| first_word(p).is_some());
        parts
    }

    /// What is run by a cut: each part without the comments and blanks before it, since the old
    /// cut made a part of a comment that has a `;` in it and dropped it, and the one pass keeps
    /// that comment in front of the statement after it.
    fn run_text(parts: &[&str]) -> Vec<String> {
        parts
            .iter()
            .map(|p| {
                let mut rest = *p;
                loop {
                    rest = rest.trim_start();
                    if let Some(r) = rest.strip_prefix("--") {
                        rest = r.split_once('\n').map_or("", |(_, tail)| tail);
                    } else if let Some(r) = rest.strip_prefix("/*") {
                        rest = r.split_once("*/").map_or("", |(_, tail)| tail);
                    } else {
                        break;
                    }
                }
                rest.split_whitespace().collect::<Vec<_>>().join(" ")
            })
            .filter(|p| !p.is_empty())
            .collect()
    }

    #[test]
    fn the_one_pass_cut_is_the_cut_of_sqlite_complete() {
        let scripts = [
            "CREATE TABLE t(a); INSERT INTO t VALUES ('x;y'); SELECT 1",
            "CREATE TRIGGER g AFTER INSERT ON t BEGIN UPDATE t SET a = 1; DELETE FROM t; END; SELECT 2;",
            "CREATE TEMP TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END; CREATE TEMPORARY TRIGGER h AFTER INSERT ON t BEGIN SELECT 2; END;",
            "EXPLAIN CREATE TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END; SELECT 3;",
            "SELECT \"a;b\", [c;d], `e;f`, 'it''s;' ; SELECT 4;",
            "/* a; */ SELECT 5; -- b; c\n SELECT 6; /* unterminated ;",
            "SELECT 7 -- x;\n + 1; SELECT 8",
            "CREATE TRIGGER g AFTER INSERT ON t BEGIN SELECT 'end;'; SELECT \"END\"; END; SELECT 9;",
            "SELECT 'unterminated; SELECT 10;",
            "SELECT end FROM t; SELECT created, trigger_x FROM t;",
            "  ;;; SELECT 11 ;; ; ",
            "-- only a comment; with a semicolon\n",
            "SELECT \u{e9}\u{4e2d}; SELECT 12; -- \u{1f600};\n SELECT 13;",
            "CREATE TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END",
        ];
        for text in scripts {
            let (new, old) = (statements_of(text), statements_by_sqlite_complete(text));
            assert_eq!(run_text(&new), run_text(&old), "{text:?}");
        }
        // many scripts from pieces, cut the same way
        let pieces = [
            "SELECT", " ", "1", ";", "'a;b'", "\"x;\"", "[y;]", "`z;`", "-- c;\n", "/* d; */",
            "CREATE", "TEMP", "TRIGGER", "BEGIN", "END", "EXPLAIN", "t", "\n", "'", "--", "/*",
            "end", "(", ")", "\u{e9}",
        ];
        let mut seed = 0x9e3779b97f4a7c15u64;
        for _ in 0..20_000 {
            let mut text = String::new();
            for _ in 0..(seed % 12 + 1) {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                text.push_str(pieces[(seed >> 33) as usize % pieces.len()]);
                text.push(' ');
            }
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let (new, old) = (statements_of(&text), statements_by_sqlite_complete(&text));
            assert_eq!(run_text(&new), run_text(&old), "{text:?}");
        }
    }

    #[test]
    fn a_mark_and_a_variable_are_cut_as_sqlite_reads_them_not_as_sqlite3_complete() {
        // the body of the trigger stays whole
        let text = "SELECT 1; \u{feff}CREATE TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END;";
        assert_eq!(statements_of(text).len(), 2);
        assert_eq!(statements_by_sqlite_complete(text).len(), 3);
        // the `;` in the variable ends no statement
        let text = "SELECT $a(;); SELECT 2;";
        assert_eq!(statements_of(text), ["SELECT $a(;);", " SELECT 2;"]);
        assert_eq!(statements_by_sqlite_complete(text)[0], "SELECT $a(;");
    }

    #[test]
    fn cutting_a_text_of_many_semicolons_in_a_string_takes_linear_time() {
        let text = format!(
            "INSERT INTO t VALUES ('{}'); SELECT 1;",
            ";".repeat(200_000)
        );
        let start = std::time::Instant::now();
        assert_eq!(statements_of(&text).len(), 2);
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "{:?}",
            start.elapsed()
        );
    }

    /// The router of the `analytics` feature reads the schema on a reader of its own, so the
    /// counts of readers are asserted in the build without it.
    const NOT_ANALYTICS: bool = cfg!(not(feature = "analytics"));

    /// Readers opened so far by a handle on a file.
    fn readers_opened(db: &Database) -> usize {
        lock(&db.shared.readers.idle).open
    }

    #[test]
    fn owned_reads_discard_the_previous_calls_checksum_fault() {
        let dir = std::env::temp_dir().join(format!("humemdb-owned-fault-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("a.db")).unwrap();
        let tx = db.begin_read().unwrap();
        let reads: [fn(&super::OwnedTransaction) -> super::Result<super::Rows>; 2] = [
            |tx| tx.query("SELECT json_extract('x', '$')", &[]),
            |tx| tx.cypher("RETURN 1 / 0 AS result", &[]),
        ];
        for read in reads {
            let expected = read(&tx).unwrap_err();
            assert_ne!(expected.code(), "corrupt");
            // This thread last served an unrelated request that hit a damaged page.
            super::CHECKSUM_FAULT.set(true);
            let actual = read(&tx).unwrap_err();
            assert_eq!(actual.code(), expected.code());
            assert_eq!(actual.to_string(), expected.to_string());
        }
        drop(tx);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn read_only_transactions_leave_little_behind() {
        let dir = std::env::temp_dir().join(format!("humemdb-1016-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let plain = super::Options::default().with_checksums(false);
        let db = Database::open_with(dir.join("a.db"), plain).unwrap();
        db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .unwrap();
        let many: Vec<_> = (0..9).map(|_| db.begin_read().unwrap()).collect();
        // a block that is open keeps the old page layout
        let refused = db.enable_checksums().is_err() && !db.checksums().unwrap();
        drop(many);
        let open = lock(&db.shared.snapshots.idle).open;

        // a block of an old schema leaves the shared programs as they are
        let old = db.begin_read().unwrap();
        db.execute_batch("CREATE TABLE u(id INTEGER PRIMARY KEY)")
            .unwrap();
        db.cypher("MATCH (n:t) RETURN count(*) AS n", &[]).unwrap();
        let entries = db.cache_stats().entries;
        old.cypher("MATCH (n:t) RETURN count(*) AS m", &[]).unwrap();
        let added = db.cache_stats().entries - entries;
        drop(old);
        db.enable_checksums().unwrap();
        assert_eq!((refused, open, added), (true, 4, 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A thread that gives a connection back and asks again at once does not get it before the threads that wait for it, which get it
    /// in the order they came (#1152). The turns are counted: no time is compared, so a slow disk or a busy machine changes nothing.
    #[test]
    fn every_thread_that_waits_for_a_connection_gets_its_turn() {
        use std::sync::Mutex;
        use std::time::Duration;
        let dir = std::env::temp_dir().join(format!("humemdb-turns-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let options = super::Options {
            readers: 1,
            ..Default::default()
        };
        let db = Database::open_with(dir.join("a.db"), options).unwrap();
        // longer than the pool's `FAIR`, so that a connection that comes back after it is kept for the line
        let held_for = Duration::from_millis(2);
        let sh = &db.shared;
        // the writer waits as a statement's call does, with the holder of a transaction block to look at
        for (pool, held) in [(&sh.writer, Some(&sh.holder)), (&sh.readers, None)] {
            let get = || {
                pool.get(&sh.target, sh.path.is_some(), &sh.file_id, held)
                    .unwrap()
            };
            let turns = Mutex::new(Vec::new());
            std::thread::scope(|scope| {
                let held = get();
                for waiter in 0..3 {
                    let turns = &turns;
                    scope.spawn(move || {
                        let lease = get();
                        lock(turns).push(waiter);
                        std::thread::sleep(held_for);
                        drop(lease);
                    });
                    while lock(&pool.idle).line.len() <= waiter {
                        std::thread::yield_now();
                    }
                }
                std::thread::sleep(held_for);
                drop(held);
                let again = get();
                lock(&turns).push(3);
                drop(again);
            });
            assert_eq!(*lock(&turns), [0, 1, 2, 3]);
        }
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_idle_writer_answers_a_read_and_a_held_one_sends_it_to_a_reader() {
        let dir = std::env::temp_dir().join(format!("humemdb-713-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("a.db")).unwrap();
        db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        let count = |db: &Database| match db
            .query("SELECT count(*) FROM t", &[])
            .unwrap()
            .to_values()[0][0]
        {
            Value::Integer(n) => n,
            ref other => panic!("{other:?}"),
        };
        // reads after commits are the writer's: no reader is opened for them (with the router,
        // its first look at the schema opens one: count from after the first read)
        count(&db);
        let base = readers_opened(&db);
        for i in 0..5 {
            db.execute("INSERT INTO t VALUES (?, 1)", &[Value::Integer(i)])
                .unwrap();
            assert_eq!(count(&db), i + 1);
        }
        assert!(!NOT_ANALYTICS || readers_opened(&db) == base);
        // a block holds the writer: another thread's read gets the committed state, from a
        // reader, and does not wait for the block
        let block = db.begin().unwrap();
        block.execute("INSERT INTO t VALUES (100, 1)", &[]).unwrap();
        let other = db.clone();
        let seen = std::thread::spawn(move || count(&other)).join().unwrap();
        assert_eq!(seen, 5);
        assert!(!NOT_ANALYTICS || readers_opened(&db) == base + 1);
        block.commit().unwrap();
        // the writer is free again and sees the commit
        assert_eq!(count(&db), 6);
        assert!(!NOT_ANALYTICS || readers_opened(&db) == base + 1);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_writer_answers_reads_only_while_one_thread_uses_the_handle() {
        let dir = std::env::temp_dir().join(format!("humemdb-713b-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // made in this thread and used only in another: that is one thread running statements
        let db = Database::open(dir.join("b.db")).unwrap();
        let used = db.clone();
        let base = std::thread::spawn(move || {
            used.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
                .unwrap();
            used.query("SELECT count(*) FROM t", &[]).unwrap();
            // with the router, its first look at the schema opens a reader: count from here
            let base = readers_opened(&used);
            for i in 0..3 {
                used.execute("INSERT INTO t VALUES (?)", &[Value::Integer(i)])
                    .unwrap();
                used.query("SELECT count(*) FROM t", &[]).unwrap();
            }
            assert!(!NOT_ANALYTICS || readers_opened(&used) == base);
            base
        })
        .join()
        .unwrap();
        // the first statement of a second thread, a write as well as a read, ends it for good:
        // reads go to the readers from then on, also those of the first thread
        db.execute("INSERT INTO t VALUES (10)", &[]).unwrap();
        for _ in 0..3 {
            db.query("SELECT count(*) FROM t", &[]).unwrap();
        }
        assert!(!NOT_ANALYTICS || readers_opened(&db) > base);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "analytics")]
    #[test]
    fn the_thread_that_builds_the_copy_does_not_count_as_a_second_thread() {
        let dir = std::env::temp_dir().join(format!("humemdb-713d-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("d.db")).unwrap();
        db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
            .unwrap();
        assert!(matches!(
            db.start_build(0),
            crate::analytics::Started::Building
        ));
        let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while db.copy_building() {
            assert!(std::time::Instant::now() < until, "the build does not end");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        // the build ran on a thread of its own and left the copy ready, before this thread does
        // anything with the copy
        assert!(db.build_failure(None).is_none());
        assert!(matches!(
            db.copy_pending().unwrap(),
            crate::analytics::CopyState::Ready { .. }
        ));
        assert!(db.solo(), "the copy's thread counted as a caller's");
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // the look for a stray capture at the open, and its drop, are no caller's statements: the first one may come from
    // another thread
    #[cfg(all(feature = "analytics", unix))]
    #[test]
    fn opening_a_database_that_gets_no_copy_does_not_count_the_thread() {
        let base = std::env::temp_dir().join(format!("humemdb-856-{}", std::process::id()));
        let (here, moved) = (base.join("here"), base.join("q?d"));
        std::fs::create_dir_all(&here).unwrap();
        let db = Database::open(here.join("d.db")).unwrap();
        db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
            .unwrap();
        assert!(matches!(
            db.start_build(0),
            crate::analytics::Started::Building
        ));
        let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while db.copy_building() {
            assert!(std::time::Instant::now() < until, "the build does not end");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        drop(db);
        std::fs::rename(&here, &moved).unwrap();
        // the first open drops the capture, the second finds none
        for _ in 0..2 {
            let db = Database::open(moved.join("d.db")).unwrap();
            assert!(db.copy_home().is_err(), "the path must be one with no copy");
            assert_eq!(
                db.shared
                    .first_thread
                    .load(std::sync::atomic::Ordering::Relaxed),
                0
            );
        }
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn a_read_that_a_reader_would_refuse_is_refused_on_the_writer_too() {
        let dir = std::env::temp_dir().join(format!("humemdb-713c-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let open = |name: &str, shared: bool| {
            let db = Database::open(dir.join(name)).unwrap();
            db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
                .unwrap();
            if shared {
                // a second thread's statement: reads go to the readers from here on
                let other = db.clone();
                std::thread::spawn(move || other.query("SELECT 1", &[]).unwrap())
                    .join()
                    .unwrap();
            }
            db
        };
        let solo = open("solo.db", false);
        let shared = open("shared.db", true);
        let statements = [
            "WITH x AS (SELECT 5) INSERT INTO t SELECT * FROM x",
            "WITH x AS (SELECT 6) DELETE FROM t WHERE id = 1",
            "SELECT * FROM pragma_user_version(7)",
            "SELECT * FROM pragma_journal_mode('delete')",
            "SELECT * FROM pragma_locking_mode('exclusive')",
            "SELECT * FROM pragma_query_only(1)",
            "SELECT * FROM pragma_foreign_keys(0)",
            "SELECT last_insert_rowid(), changes()",
            "SELECT count(*) FROM t",
        ];
        for sql in statements {
            let a = format!("{:?}", solo.query(sql, &[]).map(|r| r.to_values()));
            let b = format!("{:?}", shared.query(sql, &[]).map(|r| r.to_values()));
            assert_eq!(a, b, "{sql}");
        }
        // and the writer still writes, in WAL, with foreign keys on and no query_only
        for db in [&solo, &shared] {
            db.execute("INSERT INTO t VALUES (99)", &[]).unwrap();
            let mode = db.query("PRAGMA journal_mode", &[]).unwrap().to_values();
            assert_eq!(mode[0][0], Value::Text("wal".into()));
        }
        drop((solo, shared));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_batch_is_one_transaction_unless_it_controls_transactions_itself() {
        let db = Database::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .unwrap();
        // fails at the second statement: the first is not kept
        assert!(
            db.execute_batch("INSERT INTO t VALUES (1); INSERT INTO t VALUES (1)")
                .is_err()
        );
        assert_eq!(
            db.query("SELECT count(*) FROM t", &[]).unwrap().to_values()[0][0],
            Value::Integer(0)
        );
        // a trigger's body has semicolons, and the text is still one transaction
        assert!(db
            .execute_batch(
                "CREATE TRIGGER g AFTER INSERT ON t BEGIN INSERT INTO t VALUES (new.id + 100); END; \
                 INSERT INTO t VALUES (1); INSERT INTO t VALUES (1)"
            )
            .is_err());
        assert_eq!(
            db.query("SELECT count(*) FROM sqlite_master WHERE name = 'g'", &[])
                .unwrap()
                .to_values()[0][0],
            Value::Integer(0)
        );
        // a text that has its own transaction runs as it always did
        db.execute_batch("BEGIN; INSERT INTO t VALUES (7); COMMIT; INSERT INTO t VALUES (8)")
            .unwrap();
        assert_eq!(
            db.query("SELECT count(*) FROM t", &[]).unwrap().to_values()[0][0],
            Value::Integer(2)
        );
        // a statement before a transaction of the text commits when that one begins
        let failed =
            db.execute_batch("INSERT INTO t VALUES (9); BEGIN; INSERT INTO t VALUES (9); COMMIT");
        assert!(failed.is_err());
        db.execute_batch("ROLLBACK").unwrap_or(());
        assert_eq!(
            db.query("SELECT count(*) FROM t WHERE id = 9", &[])
                .unwrap()
                .to_values()[0][0],
            Value::Integer(1)
        );
    }

    use super::{Kind, sql_kind};

    /// The first word of the text, as it was read before `sql_kind` (#161): one scan for each
    /// list of words.
    fn first_word_in(sql: &str, words: &[&str]) -> bool {
        let sql = sql.trim_start().as_bytes();
        let len = sql.iter().take_while(|c| c.is_ascii_alphabetic()).count();
        words
            .iter()
            .any(|w| sql[..len].eq_ignore_ascii_case(w.as_bytes()))
    }

    fn reference(sql: &str) -> Kind {
        if first_word_in(sql, &["select", "with", "values"]) {
            Kind::Read
        } else if first_word_in(sql, &["insert", "update", "delete", "replace"]) {
            Kind::Change
        } else {
            Kind::Other
        }
    }

    #[test]
    fn the_kind_of_a_text_is_what_its_first_word_says() {
        let mut texts: Vec<String> = Vec::new();
        for word in [
            "select",
            "with",
            "values",
            "insert",
            "update",
            "delete",
            "replace",
            "pragma",
            "create",
            "begin",
            "savepoint",
            "release",
            "drop",
            "alter",
            "explain",
            "attach",
            "vacuum",
            "",
            "selec",
            "selects",
            "withx",
            "valuess",
            "inserts",
            "replac",
            "deletee",
            "updat",
            "SELECT",
            "WiTh",
            "VaLuEs",
            "InSeRt",
            "UPDATE",
            "dElEtE",
            "REPLACE",
            "sélect",
            "ｓelect",
        ] {
            for lead in ["", " ", "\n\t ", "\u{a0}", "\u{2003}", "-- c\n", "/* c */ "] {
                for tail in ["", " ?", "(1)", ";", "*", "_x", "1"] {
                    texts.push(format!("{lead}{word}{tail}"));
                }
            }
        }
        texts.extend([
            "   ".into(),
            "(select 1)".into(),
            "1".into(),
            "select".into(),
        ]);
        for t in &texts {
            assert_eq!(sql_kind(t), reference(t), "{t:?}");
        }
        assert_eq!(sql_kind("  SELECT 1"), Kind::Read);
        assert_eq!(sql_kind("insert into t values (1)"), Kind::Change);
        assert_eq!(sql_kind("PRAGMA user_version"), Kind::Other);
        assert_eq!(sql_kind("-- select\nselect 1"), Kind::Other);
    }
}

#[cfg(test)]
mod key_and_bind_tests {
    use super::{Bound, Given, Value, bind_refs, bind_values, cache_key, value_type};
    use humemdb_cypher::plan::Bind;
    use rusqlite::types::ValueRef;
    use std::collections::BTreeMap;

    /// The key as it was made before #347: sorted by name, the last of a repeated name, the
    /// types written by `Debug`.
    fn reference(query: &str, params: &[(&str, Value)]) -> String {
        use std::fmt::Write;
        if params.is_empty() {
            return query.to_owned();
        }
        let mut by_name: Vec<(&str, &Value)> = params.iter().map(|(n, v)| (*n, v)).collect();
        by_name.sort_by_key(|(n, _)| *n);
        let mut key = String::from(query);
        for (i, (name, v)) in by_name.iter().enumerate() {
            if by_name.get(i + 1).is_some_and(|(next, _)| next == name) {
                continue;
            }
            let _ = write!(key, "\0{name}:{:?}", value_type(v));
        }
        key
    }

    fn samples() -> Vec<Value> {
        vec![
            Value::Null,
            Value::Boolean(true),
            Value::Integer(3),
            Value::Real(0.5),
            Value::Text("x".into()),
            Value::Blob(vec![1, 2]),
            Value::List(vec![Value::Integer(1), Value::Real(2.0)]),
            Value::List(vec![]),
            Value::Map(BTreeMap::from([("k".to_owned(), Value::Integer(1))])),
            Value::Date("2026-01-31".into()),
            Value::DateTime("2026-01-31T09:30:00Z".into()),
            Value::DateTime("2026-01-31T09:30:00".into()),
        ]
    }

    #[test]
    fn the_cache_key_is_what_it_was_before_the_buffer() {
        let mut buf = String::from("left over from another call");
        let values = samples();
        for a in &values {
            for b in &values {
                for params in [
                    vec![],
                    vec![("a", a.clone())],
                    vec![("a", a.clone()), ("b", b.clone())],
                    vec![("b", b.clone()), ("a", a.clone())],
                    vec![("a", a.clone()), ("a", b.clone())],
                    vec![("b", a.clone()), ("a", b.clone()), ("b", b.clone())],
                    vec![("a", a.clone()), ("ab", b.clone()), ("b", a.clone())],
                ] {
                    assert_eq!(
                        cache_key("MATCH (n) RETURN $a", &params, &mut buf),
                        reference("MATCH (n) RETURN $a", &params),
                        "{params:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn binds_lent_to_sqlite_are_the_values_that_binds_copied() {
        let params: Vec<(&str, Value)> = samples()
            .into_iter()
            .enumerate()
            .map(|(i, v)| {
                (
                    [
                        "p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8", "p9", "p10", "p11",
                    ][i],
                    v,
                )
            })
            .collect();
        let filled = vec![("f".to_owned(), Value::Text("filled".into()))];
        let given = Given {
            unpacked: Vec::new(),
            params: &params,
            filled,
        };
        let mut binds: Vec<Bind> = Vec::new();
        for name in [
            "p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8", "p9", "p10", "p11", "f", "none",
        ] {
            for json in [false, true] {
                binds.push(Bind {
                    parameter: name.to_owned(),
                    json,
                    vector: None,
                });
            }
        }
        let copied = bind_values(&given, &binds);
        let lent: Vec<_> = bind_refs(&given, &binds).collect();
        assert_eq!(copied.len(), lent.len());
        for ((c, l), b) in copied.iter().zip(lent).zip(&binds) {
            let l = match l {
                Bound::Borrowed(ValueRef::Null) => rusqlite::types::Value::Null,
                Bound::Borrowed(ValueRef::Text(t)) => {
                    rusqlite::types::Value::Text(String::from_utf8(t.to_vec()).unwrap())
                }
                Bound::Borrowed(ValueRef::Blob(x)) => rusqlite::types::Value::Blob(x.to_vec()),
                Bound::Owned(v) => v,
                other => panic!("{other:?}"),
            };
            assert_eq!(*c, l, "{b:?}");
        }
    }
}

#[cfg(test)]
mod lookaside_tests {
    use super::*;

    /// SQLite's count of the allocations that wanted a lookaside slot and found none, read and
    /// reset.
    fn misses_for_lack_of_slots(c: &rusqlite::Connection) -> i32 {
        let (mut current, mut high) = (0, 0);
        // SAFETY: the connection's own handle, and two integers to write to
        unsafe {
            rusqlite::ffi::sqlite3_db_status(
                c.handle(),
                rusqlite::ffi::SQLITE_DBSTATUS_LOOKASIDE_MISS_FULL,
                &mut current,
                &mut high,
                1,
            )
        };
        high
    }

    #[test]
    fn a_connection_with_many_statements_kept_has_lookaside_slots_left_for_a_lookup() {
        let db = Database::open_in_memory().unwrap();
        db.execute(
            "create table m(id integer primary key, a integer, b real, s text)",
            &[],
        )
        .unwrap();
        for i in 0..20 {
            db.execute(
                "insert into m values (?1, ?2, ?3, ?4)",
                &[
                    Value::Integer(i),
                    Value::Integer(i),
                    Value::Real(0.5),
                    Value::Text("t".into()),
                ],
            )
            .unwrap();
        }
        // thirty statements stay prepared, as an agent's own few dozen do
        for k in 0..30 {
            db.query(
                &format!("select a, b, s from m where id > ? and a < {}", 100 + k),
                &[Value::Integer(1)],
            )
            .unwrap();
        }
        let lookup = "select a, b, s from m where id = ?";
        db.query(lookup, &[Value::Integer(1)]).unwrap();
        misses_for_lack_of_slots(&db.writer().unwrap().conn);
        for i in 0..200 {
            db.query(lookup, &[Value::Integer(i % 20)]).unwrap();
        }
        // with the default lookaside, every lookup here missed once
        let w = db.writer().unwrap();
        assert_eq!(misses_for_lack_of_slots(&w.conn), 0);
    }
}
