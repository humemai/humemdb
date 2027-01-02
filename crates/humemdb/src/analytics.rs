//! The analytical copy (#22): a DuckDB file next to the SQLite file, kept by a change log.
//!
//! `Database::analytical_internal` runs one DuckDB query over a copy of the user's tables; it is
//! groundwork for routing (#22) and not a public call, since users write SQLite's dialect only (#11).
//! The SQLite file stays the only truth; the copy is derived and may be deleted at any time.
//!
//! * Capture: three triggers on each table (insert, update, delete) write the rowid of the changed
//!   row into `humemdb_analytics_log`, in the same transaction as the change, so a commit and its
//!   log entry are one atomic write, and a write by any program that uses the file is logged.
//! * The copy: `<file>-duckdb`, a persistent DuckDB file. Each table is `hdb."t"` (its columns and
//!   the rowid of the SQLite row under a name that no column has, no index on it, decided on #22)
//!   with a view `"t"` over it that leaves the rowid out. `humemdb_analytics.meta`, in a schema of
//!   its own, holds the format, the epoch of the SQLite file, its schema version, the
//!   watermark (the last log entry applied) and the token (#723).
//! * The token: a random string that SQLite's state table (`token`, and `prev_token` beside it) and
//!   the copy share. Each catch-up and each rebuild writes a new one to SQLite first, in a small
//!   commit of its own, and then commits it in the copy with the watermark. A backup of the SQLite
//!   file put back later holds the tokens of its time, so a copy that has moved on since does not
//!   match and is rebuilt, whatever the log positions say. A kill between the two commits leaves the
//!   copy with the token that is `prev_token`: the copy is behind, never ahead, and is caught up.
//!   A rebuild leaves no `prev_token`. A catch-up with nothing to apply writes nothing.
//! * Catch-up, before each query, in one SQLite read transaction: the rowids that the log names
//!   after the watermark are deleted from the copy and read again from SQLite (a row that is gone
//!   stays gone), and the new watermark is written in the same DuckDB transaction. Applying a log
//!   entry twice gives the same copy, so a crash anywhere leaves a copy that the next call catches
//!   up, and none that is wrong.
//!   The rows are deleted by range when the log names a few runs of consecutive rowids, else through a table of rowids (#759).
//! * Counts: the rows of a table with a unique index are counted in SQLite and in the copy after a catch-up,
//!   but only when the log has moved since the counts last agreed (a replace by a program without
//!   recursive triggers logs its insert in the same commit, so it always moves the log; #695).
//! * Rebuild, from SQLite, when the copy is missing, damaged, from another file, from another schema
//!   (any DDL, `VACUUM` included, moves SQLite's schema version), with no token of this file, further on than the log reaches,
//!   far enough behind that building a new copy costs less than applying the log (`worth::cost::rebuild_is_cheaper`,
//!   about 11% to 12% of the rows changed; #710), or has a different row count than SQLite in a table with a unique index (a program that
//!   replaces rows without recursive triggers, which would not log the removed row). The new file is
//!   built beside the old one (`<file>-duckdb.building`, under the lock file `<file>-duckdb.lock`,
//!   so that two processes never build or publish at once) and renamed over it.
//! * Catch up in the background (#748): the automatic choice never waits for a catch-up that costs more
//!   than the read saves. When the savings it missed pass the price, the thread of the background build
//!   (`start_build`, one at a time, the same failure rule, abandoned at its start when the database is closed)
//!   runs the same catch-up, and the reads meanwhile run on SQLite.
//! * One thread, one state (`Build`): there is at most one thread of the copy, and only it ends its work. A job that is
//!   asked while it catches up or tidies is taken by the same thread next, and a close waits for it.
//! * Tidying: after a build or a catch-up of that thread the copy is ready and its lock is free. What is left, the
//!   checkpoint and the trim of the log, no read waits for. A gated read waits `READ_TRIM_WAIT` at most to trim.
//! * The write-ahead log (#846): that thread's read transaction keeps every checkpoint behind its snapshot, so
//!   when its job is done the thread runs `PASSIVE` checkpoints (`checkpoint_after_read`), so that no later write copies
//!   the whole backlog.
//! * Wait for a rebuild that this one read repays (#748, `build_and_wait`): as for a catch-up, a read that saves more than
//!   the rebuild costs waits for it, for no longer than it saves. Done in the background only, the rebuild would end after
//!   SQLite's answer, and the next large batch of writes would make the copy stale before any read used it.
//! * Giving the capture up (#783): the triggers cost every write a few microseconds for as long as they stay, used or not.
//!   When the background work of the copy has gone unused `GIVE_UP_AFTER` times in a row (`Memo::unrepaid`, the count
//!   that backs the next start off), the next start drops the triggers, the log and the state table in one write
//!   transaction instead of refreshing the copy, and deletes the copy's file. The copy then counts as missing
//!   (`present` is false for every connection and process, from their next snapshot on; a read that began before the
//!   commit answers from its own earlier snapshot, which the copy matched), and the first-build path sets it up
//!   again with a new epoch when the savings it missed pay for a rebuild, the back-off still counted. The state
//!   table goes with the log so that the epoch is new: a copy that was caught up to log position 900 must never meet
//!   a new log that has grown past 900 again.
//!   The triggers and the log also go when the copy is due for a rebuild and no read pays for one yet (#748): the rebuild
//!   reads the tables and starts a new log, so nothing would ever read the entries that the writes pay for until then.
//!   The stale copy goes with them. Nothing is dropped while another handle or process holds the copy's lock file: it is
//!   building (#861).
//! * A file at those paths that this code cannot show to be its own (it does not open as DuckDB, or
//!   has no `humemdb_analytics.meta` with a format) is never changed or deleted: the call fails and
//!   names the path.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use duckdb::types::{TimeUnit, Value as D};
use duckdb::{appender_params_from_iter, params_from_iter};
use humemdb_cypher::mapping::ANALYTICS_PREFIX;
use rusqlite::types::ValueRef;

use crate::exact_sum::{Duck, duck_beside};
use crate::routing::ZeroChoice;
use crate::{Connection, Database, Error, Result, Rows, Value, lock};

/// The background starts of the copy that no read repaid, in a row, after which the next one drops the capture instead
/// (#783). Three refreshes that nothing used have backed the next start off to eight prices of missed savings, and
/// every write in that time paid for the log; one more would make the writes pay for a copy that reads have not
/// wanted since it was made.
const GIVE_UP_AFTER: u32 = 3;
/// A copy that a routed read used is kept current in the background (#941): after this many changed rows, or after one
/// per thousand rows of the copy when that is more (each catch-up also costs time for each row of the copy), the
/// thread of the copy applies them, so that the next read does not wait for them.
const KEEP_EVERY: u64 = 10_000;
/// The background catch-ups that one read answered by the copy pays for: with no read after them, none follows.
const KEEP_TIMES: u32 = 64;
/// A backlog of more than this many times `KEEP_EVERY` is left to the read that needs it, which weighs the wait: so a
/// background catch-up holds a bounded number of changes in memory.
const KEEP_MOST: u64 = 20;
/// How long a background catch-up waits for its turn to write its token, SQLite's lock included: a read that joined it
/// waits for it, and waits for no writer longer than this. A routed read that catches up itself waits as long at most,
/// and no longer than it is predicted to save. One that waited `READ_TRIM_WAIT` or more in vain (longer than a batch of
/// a trim) starts `KEEP_PAUSE`, in which routed reads do not wait: a writer that holds on would cost each of them. The copy's thread waits as long for each batch of its trim of
/// the log, and leaves the rest to the next one.
const KEEP_TURN: std::time::Duration = std::time::Duration::from_millis(100);
/// How long a routed read that caught the copy up itself waits for the writer to trim the log: with no wait, another
/// process that writes steadily lets the log grow, and this is small beside a read that DuckDB answers.
const READ_TRIM_WAIT: std::time::Duration = std::time::Duration::from_millis(10);
/// How long after a background catch-up that could not write no other one starts, so that a writer that stays busy does
/// not have one started at every write.
const KEEP_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);
const LOG: &str = "humemdb_analytics_log";
/// The position of the log: the last entry ever written (#823). The counter of `sqlite_sequence` alone is not
/// enough, because any program may reset it (`DELETE FROM sqlite_sequence` restarts AUTOINCREMENT), and the entries
/// written after the reset would then be numbered at or below the copy's watermark and be skipped. A trim therefore
/// keeps the entry at the watermark, and SQLite numbers the next entry above the largest one in the table whatever the
/// counter says, so the larger of the two never goes back: the reset is harmless, and nothing has to be rebuilt.
const POSITION: &str = "max(coalesce((SELECT seq FROM main.sqlite_sequence WHERE name = 'humemdb_analytics_log'), 0), \
                        coalesce((SELECT max(seq) FROM main.humemdb_analytics_log), 0))";
const STATE: &str = "humemdb_analytics_state";
const FORMAT: &str = "5";
/// The DuckDB schema of the bookkeeping, and the table of rowids to delete: names no user table takes.
const META: &str = "humemdb_analytics.meta";
const RIDS: &str = "humemdb_analytics_rids";
/// Log entries deleted while the writer is held once: a few ms (#849).
const TRIM_BATCH: i64 = 5_000;
/// Rows read from SQLite and appended to DuckDB at a time.
const PAGE: i64 = 50_000;
/// The least that SQLite's log may grow while a build or a catch-up of the copy holds its snapshot (#1039).
const LOG_GROWTH: u64 = 1 << 30;
/// What the error of a build or catch-up that gave up for the log says.
const LOG_GREW: &str = "SQLite's log grew too large while the copy was read, as writes went on";

/// Rowids in one read of rows from SQLite (an `IN` list).
const CHUNK: usize = 2_000;
/// A delete in the copy names at most this many runs of consecutive rowids in its own WHERE; more go through a table (#759).
const RANGE_RUNS: usize = 4;
const FIRST_WORDS: [&str; 12] = [
    "set",
    "select",
    "with",
    "from",
    "values",
    "explain",
    "describe",
    "summarize",
    "show",
    "table",
    "pivot",
    "unpivot",
];

/// What the router learns about the copy without waiting (see `Database::copy_pending`).
pub(crate) enum CopyState {
    Ready {
        pending: i64,
        high: i64,
    },
    /// Missing or due for a rebuild, at this schema version.
    Rebuild {
        version: i64,
        /// The triggers and the log are still there, though the copy they were for can no longer use them.
        logged: bool,
    },
    /// Another thread holds it: a build or a catch-up.
    Busy,
}

/// How long routed reads go by the last look at who may read the copy.
const LOOK_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// What a routed read's last look at that found: when, for which mode and group of the database, and why the read
/// stays off the copy, if so.
type Look = (std::time::Instant, (u32, u32), Option<String>);

/// What the background thread of the copy does.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Work {
    /// Build the copy or catch it up, or give it up when the last starts went unused (`GIVE_UP_AFTER`).
    Build,
    /// Build the copy for a read that waits for it and saves more than it costs: never a give-up.
    PaidBuild,
    /// Drop the triggers and the log of a copy that only a rebuild can help.
    DropLog,
    /// Remove what [`Database::check_copy_readers`] found, for a routed read.
    Remove,
    /// Apply the changes waiting to a copy that reads use (`Database::note_writes`): never a setup or a build.
    KeepUp,
}

impl Work {
    fn builds(self) -> bool {
        matches!(self, Work::Build | Work::PaidBuild)
    }
}

/// The copy that this process has open, if any.
#[derive(Default)]
pub(crate) struct State(
    Mutex<Option<Sidecar>>,
    pub(crate) Mutex<Option<(i64, std::sync::Arc<crate::routing::Facts>)>>,
    Mutex<Build>,
    /// How many background builds were started (the tests read it).
    std::sync::atomic::AtomicUsize,
    /// Page starts and abandonments of this database's background builds.
    std::sync::Arc<BuildProbe>,
    /// How many times the row counts of the guarded tables were taken, copy rebuilds included (the tests read it).
    std::sync::atomic::AtomicUsize,
    /// The schema version and the position of the log that the last `step` read in its snapshot, `(-1, -1)` when it
    /// read none: where a catch-up that failed was tried (#823).
    Mutex<(i64, i64)>,
    /// Whether the copy is set up on the database, as last seen: then no writer cuts the log file back (#849). Set
    /// under the copy's lock, from a snapshot or a drop.
    std::sync::atomic::AtomicBool,
    /// The size of what a build copies, with the schema version and the step of the file's size it was taken at.
    Mutex<Option<((i64, i64), Size)>>,
    /// What routed reads remember about who may read the copy.
    Mutex<Option<Look>>,
    /// What keeping the copy current has cost ([`CopyWork`]).
    Counts,
    /// The background catch-ups of a copy that reads use (#941).
    Keep,
    /// The limit on SQLite's log while the copy is read (#1039).
    LogBound,
    /// [`Options::duckdb_memory`](crate::Options::duckdb_memory), 0 for DuckDB's own.
    std::sync::atomic::AtomicU64,
);

#[derive(Default)]
struct LogBound {
    /// A build or catch-up gave up for it, and none has left the copy usable since.
    gave_up: std::sync::atomic::AtomicBool,
    /// Test only: stands for [`log_growth_limit`] when not zero.
    most: std::sync::atomic::AtomicU64,
}

/// How far the log may grow, in bytes, while the copy is read, for a database file of `database` bytes.
fn log_growth_limit(database: u64) -> u64 {
    LOG_GROWTH.max(database)
}

/// Watches SQLite's log while a build or a catch-up holds its snapshot: no checkpoint can empty the log past it, so a
/// program that keeps writing would grow the log without a limit (#1039). It counts the frames in the log, not the
/// bytes of the file: the file keeps its size while the copy is set up (#849), and SQLite writes it again from the start.
struct LogWatch {
    /// A connection of its own, in no transaction: it holds nothing back.
    conn: rusqlite::Connection,
    /// The frames in the log, and those of them already copied into the database, when the watch began; zeros once
    /// SQLite has started the log anew; `None` until SQLite has answered.
    from: std::cell::Cell<Option<(u64, u64)>>,
    frame: u64,
    limit: u64,
}

impl LogWatch {
    /// The frames in the log and those copied into the database, or `None` when SQLite is busy with the log.
    fn frames(&self) -> Result<Option<(u64, u64)>> {
        // `NOOP` copies nothing and takes no lock: it only says how long the log is
        let (busy, log, copied): (i64, i64, i64) = self
            .conn
            .prepare_cached("PRAGMA wal_checkpoint(NOOP)")?
            .query_row([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        Ok((busy == 0 && log >= 0 && copied >= 0).then_some((log as u64, copied as u64)))
    }

    /// An error when the log has grown past the limit since the watch began.
    fn check(&self) -> Result<()> {
        let Some((log, copied)) = self.frames()? else {
            return Ok(());
        };
        let from = match self.from.get() {
            None => (log, copied),
            // a log that was started anew holds only what was written since: fewer frames, or fewer of them copied,
            // as no checkpoint passes the snapshot that is watched
            Some((l, c)) if log < l || copied < c => (0, 0),
            Some(from) => from,
        };
        self.from.set(Some(from));
        let grown = (log - from.0).saturating_mul(self.frame);
        if grown <= self.limit {
            return Ok(());
        }
        Err(analytics_error(format!(
            "{LOG_GREW}: it gave up after {} MiB of new log, so that the log can be emptied",
            grown >> 20
        )))
    }
}

fn log_grew(e: &Error) -> bool {
    e.to_string().contains(LOG_GREW)
}

#[derive(Default)]
struct Keep {
    /// How many background catch-ups the last read that the copy answered still pays for.
    left: std::sync::atomic::AtomicU32,
    /// The rows of the copy at that read.
    rows: std::sync::atomic::AtomicI64,
    /// The writer's `total_changes` after its last write, and the one from which the changes are counted.
    written: std::sync::atomic::AtomicU64,
    mark: std::sync::atomic::AtomicU64,
    /// `written` when the last background catch-up started: what `mark` becomes when it succeeds.
    started: std::sync::atomic::AtomicU64,
    /// The position of the log that the copy was last seen to hold.
    at: std::sync::atomic::AtomicI64,
    /// What a catch-up of this database takes beside its rows and changes.
    base: crate::worth::CatchUpBase,
    /// Until when no background catch-up starts, and no routed read waits for the write lock, after a catch-up that
    /// could not write.
    pause: std::sync::Mutex<Option<std::time::Instant>>,
    /// Test only: stands for `KEEP_EVERY` when not zero.
    every: std::sync::atomic::AtomicU64,
}

impl Keep {
    fn every(&self) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        match self.every.load(Relaxed) {
            0 => KEEP_EVERY.max(self.rows.load(Relaxed).max(0) as u64 / 1000),
            test => test,
        }
    }
}

/// The counters behind [`CopyWork`], in the order of its fields.
#[derive(Default)]
struct Counts([std::sync::atomic::AtomicU64; 8]);

impl Counts {
    fn add(&self, at: usize, n: u64) {
        self.0[at].fetch_add(n, std::sync::atomic::Ordering::Relaxed);
    }
}

/// What keeping the copy current has cost this database, in sums since it was opened; for the benchmark and the tests,
/// not part of the API. A "read" here is a call on the caller's thread, "background" the copy's own thread.
#[doc(hidden)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CopyWork {
    /// Time that calls which used the copy spent before their query: the wait for a catch-up of the background that
    /// they joined, and their own catch-up, row counts, log trim, and build (not the wait for a rebuild that a routed
    /// read asked the background thread for).
    pub read_wait_ns: u64,
    /// Catch-ups that a call made itself, their time, and the log entries they applied.
    pub read_catch_ups: u64,
    pub read_catch_up_ns: u64,
    pub read_changes: u64,
    /// The same for the catch-ups of the background thread.
    pub background_catch_ups: u64,
    pub background_catch_up_ns: u64,
    pub background_changes: u64,
    /// The time of the builds of the copy (the first one and rebuilds), on either thread.
    pub build_ns: u64,
}

impl State {
    /// The state of a database whose copy takes at most `memory` bytes.
    pub(crate) fn with_memory(memory: Option<u64>) -> State {
        let state = State::default();
        let memory = memory.unwrap_or(0);
        state.13.store(memory, std::sync::atomic::Ordering::Relaxed);
        state
    }

    /// [`Options::duckdb_memory`](crate::Options::duckdb_memory).
    fn memory(&self) -> Option<u64> {
        Some(self.13.load(std::sync::atomic::Ordering::Relaxed)).filter(|&m| m > 0)
    }

    pub(crate) fn keeps_log(&self) -> bool {
        self.7.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn set_keeps_log(&self, keep: bool) {
        self.7.store(keep, std::sync::atomic::Ordering::Relaxed);
    }
}

/// What the builds of one database did, for the tests: `checks` counts the page starts of the
/// background build (each asks whether to go on, so more than one means a page was copied), and
/// `abandoned` the builds that stopped because the last handle was dropped.
#[doc(hidden)]
#[derive(Default)]
pub struct BuildProbe {
    checks: std::sync::atomic::AtomicUsize,
    abandoned: std::sync::atomic::AtomicUsize,
    /// The handshake of a test that holds the build at its second page start.
    hold: Mutex<Hold>,
    changed: std::sync::Condvar,
}

#[derive(Default)]
struct Hold {
    armed: bool,
    parked: bool,
    /// Park at the first check (the start of a background catch-up) and not at the second (a page of a rebuild).
    at_first: bool,
    /// Park before the tidying of the copy's thread (the trim of the log), and nowhere else.
    at_trim: bool,
}

impl BuildProbe {
    pub fn page_starts(&self) -> usize {
        self.checks.load(std::sync::atomic::Ordering::Relaxed)
    }
    pub fn abandoned(&self) -> usize {
        self.abandoned.load(std::sync::atomic::Ordering::Relaxed)
    }
    /// Test only: the build parks at its next page start after the first (a page has been copied)
    /// and stays there until [`BuildProbe::release`], so that a test closes the database while the
    /// build is known to be running.
    pub fn hold_at_second_page(&self) {
        lock(&self.hold).armed = true;
    }
    /// Test only: a background catch-up parks at its start (its one check, before it takes the log) and stays there until
    /// [`BuildProbe::release`]; [`BuildProbe::wait_parked`] waits for it.
    pub fn hold_at_catch_up(&self) {
        let mut h = lock(&self.hold);
        h.armed = true;
        h.at_first = true;
    }
    /// Test only: the copy's thread parks before it next tidies (checkpoint and trim of the log), until [`BuildProbe::release`].
    pub fn hold_at_trim(&self) {
        let mut h = lock(&self.hold);
        h.armed = true;
        h.at_trim = true;
    }
    fn park_at_trim(&self) {
        let mut h = lock(&self.hold);
        if !h.at_trim {
            return;
        }
        h.parked = true;
        self.changed.notify_all();
        while h.armed {
            h = self.changed.wait(h).unwrap_or_else(|e| e.into_inner());
        }
        h.at_trim = false;
    }
    /// Test only: block until the build is parked by [`BuildProbe::hold_at_second_page`]. Fails
    /// after 60 s: a build that fails or ends before its second page never parks.
    pub fn wait_parked(&self) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let mut h = lock(&self.hold);
        while !h.parked {
            // a guard against a hang when the build never parks, not a timing the test relies on
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(
                !left.is_zero(),
                "the build never reached its second page start (it failed or ended first)"
            );
            h = self
                .changed
                .wait_timeout(h, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
    /// Test only: let a parked build go on.
    pub fn release(&self) {
        let mut h = lock(&self.hold);
        h.armed = false;
        self.changed.notify_all();
    }
    /// Test only: block until the build has stopped because the database was closed.
    pub fn wait_abandoned(&self) {
        let mut h = lock(&self.hold);
        while self.abandoned() == 0 {
            // a guard against a hang when the build never stops, not a timing the test relies on
            let (g, timeout) = self
                .changed
                .wait_timeout(h, std::time::Duration::from_secs(60))
                .unwrap_or_else(|e| e.into_inner());
            h = g;
            assert!(
                !timeout.timed_out() || self.abandoned() != 0,
                "the build ran on after the last handle was dropped"
            );
        }
    }
    /// The page start of the build: parks when a test holds it there.
    fn park_if_held(&self, starts: usize) {
        let mut h = lock(&self.hold);
        if (starts < 2 && !h.at_first) || !h.armed || h.at_trim {
            return;
        }
        h.parked = true;
        self.changed.notify_all();
        while h.armed {
            h = self.changed.wait(h).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// Whether a call ended because the write lock of SQLite was held by another for too long.
fn busy(e: &Error) -> bool {
    match e {
        Error::Busy(_) => true,
        Error::Sqlite(e) => e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy),
        _ => false,
    }
}

/// A build or catch-up of the copy that failed.
#[derive(Clone)]
struct Failure {
    /// The schema it was tried at (`schema_mark`). Not `schema_version`: the setup and the drop of the log change that,
    /// ours and those of another handle on the file, and are no reason to try again (#867).
    schema: u64,
    /// The position of the log it was tried at (`-1`: whatever the position, as for a background build, which reads
    /// the tables). A catch-up that failed on a value stays failed at its position: the next change of any table may
    /// fix the value, and then it is tried again (#823).
    at: i64,
    why: String,
    /// The drop of the log failed too: it is not tried again either.
    log_stays: bool,
}

/// The work of the copy's thread: the builds that `Database::query` starts (#616), the catch-ups of a copy that reads
/// use (#941), and what follows both. There is at most one thread, this is its one state, and only the thread ends it
/// (`Database::start_work`). After a failure (other than a busy write lock) no build starts until the schema changes or
/// a forced call (`query_on`, `analytical`) runs. The log of a copy can still be dropped then.
///
/// | state | a routed read | left for |
/// |---|---|---|
/// | `Idle`, `Failed` | uses the copy, or asks for work | `Running` or `KeepingUp`, by `start_work` |
/// | `Running` (a build, a removal, or a drop of the log) | runs on SQLite, or waits for a build that it repays | `Tidying` after a build, else `Idle` or `Failed` |
/// | `KeepingUp` | waits for it when it saves more than the catch-up costs, else runs on SQLite | `Tidying` |
/// | `Tidying` (checkpoint and trim of the log) | as in `Idle`: it does not wait | the job that was asked meanwhile, else `Idle` or `Failed` |
#[derive(Default)]
enum Build {
    #[default]
    Idle,
    /// Holds the failure from before, while the log that it left is dropped.
    Running(Option<Failure>),
    KeepingUp(After),
    Tidying(After),
    Failed(Failure),
}

/// What follows the job of the thread in [`Build::KeepingUp`] and [`Build::Tidying`].
struct After {
    /// The failure that the state goes back to.
    before: Option<Failure>,
    /// A job that was asked meanwhile, which the same thread takes next.
    next: Option<Job>,
}

/// One job of the copy's thread.
struct Job {
    work: Work,
    /// The predicted time of the job, ns, or 0: a read that saves more waits for it.
    price: u64,
    /// The `build_gen` of the job.
    generation: u64,
    unrepaid: u32,
    /// Dropped when the job's copy is ready: it wakes a read that waits for it.
    done: Option<crate::fork_safe::Done>,
}

impl Build {
    fn started(work: Work, before: Option<Failure>) -> Build {
        if work == Work::KeepUp {
            Build::KeepingUp(After { before, next: None })
        } else {
            Build::Running(before)
        }
    }

    /// The state when no work is left.
    fn settled(failure: Option<Failure>) -> Build {
        failure.map_or(Build::Idle, Build::Failed)
    }

    fn failure(&self) -> Option<&Failure> {
        match self {
            Build::Idle => None,
            Build::Running(before) => before.as_ref(),
            Build::KeepingUp(after) | Build::Tidying(after) => after.before.as_ref(),
            Build::Failed(f) => Some(f),
        }
    }

    /// The failure from before, of a state with a thread.
    fn before_mut(&mut self) -> Option<&mut Option<Failure>> {
        match self {
            Build::Running(before) => Some(before),
            Build::KeepingUp(after) | Build::Tidying(after) => Some(&mut after.before),
            Build::Idle | Build::Failed(_) => None,
        }
    }

    /// Whether the thread has work, its tidying included.
    fn has_thread(&self) -> bool {
        !matches!(self, Build::Idle | Build::Failed(_))
    }

    /// Whether the thread works on the copy, so that a read does not run beside it.
    fn works_on_copy(&self) -> bool {
        matches!(self, Build::Running(_) | Build::KeepingUp(_))
    }
}

/// What asking for a background build did.
pub(crate) enum Started {
    /// A build runs now (this call started it, or an earlier one is still running).
    Building,
    /// The last build failed at this schema version; none is tried again.
    Failed(String),
    /// The pool has no reader connection (`Options.readers` is 0) for the build to use.
    NoReader,
}

struct Sidecar {
    duck: Duck,
    epoch: String,
    schema_version: i64,
    watermark: i64,
    /// The token of this state of the copy (see [`Database::mark_token`]): SQLite's state table holds
    /// it, or the one after it, while the copy belongs to that file.
    token: String,
    /// The log position at which the row counts of the guarded tables last agreed between SQLite
    /// and the copy (see `step`); `None` until a count has agreed on this copy.
    counted: Option<i64>,
    /// The rows of all the tables in the copy, as DuckDB estimates them (its own bookkeeping, no scan):
    /// the size that a catch-up is weighed against a rebuild by (`worth::cost::rebuild_is_cheaper`).
    rows: i64,
    /// Some REAL that the copy has taken since its build [`can_sign_a_zero`] (#1407). It is kept in the copy, and
    /// written in the transaction that takes the row; only a rebuild clears it.
    signed_zero: bool,
}

/// Whether reads that compute no `-0.0` of their own can give one with this value among their input: it is `-0.0`
/// itself, or so small that an `avg` of sums with it can round to `-0.0`. Sums of doubles of at least 2^-500 in
/// magnitude are multiples of 2^-552, and each `avg` lowers that unit by less than 2^-116, so through the
/// `avg`s of a statement (`AVERAGES_MAX` in `walk.rs`) no nonzero sum divides down to zero.
fn can_sign_a_zero(f: f64) -> bool {
    /// 2^-500, about 3e-151.
    const SMALL: f64 = f64::from_bits((1023 - 500) << 52);
    f.is_sign_negative() && f == 0.0 || f != 0.0 && f.abs() < SMALL
}

/// The type a SQLite column has in the copy, by SQLite's rules for the declared type.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ty {
    Int,
    Real,
    Date,
    Text,
    Blob,
}

impl Ty {
    pub(crate) fn of(declared: &str) -> Ty {
        let d = declared.to_ascii_uppercase();
        if d.contains("INT") {
            Ty::Int
        } else if d.contains("CHAR") || d.contains("CLOB") || d.contains("TEXT") {
            Ty::Text
        } else if d.contains("BLOB") {
            Ty::Blob
        } else if d == "DATE" {
            Ty::Date
        } else if d.contains("REAL")
            || d.contains("FLOA")
            || d.contains("DOUB")
            || d.contains("DEC")
            || d.contains("NUM")
        {
            Ty::Real
        } else {
            // no declared type, or one SQLite gives no affinity to: any value, kept as text
            Ty::Text
        }
    }

    /// Whether SQLite's values in a column of this declared type are the values the copy holds, with
    /// the same type: false for no declared type (any value, kept as text in the copy) and for the
    /// types that fall to NUMERIC affinity (an integer stays an integer in SQLite, a double in the copy).
    pub(crate) fn faithful(declared: &str) -> bool {
        let d = declared.to_ascii_uppercase();
        d.contains("INT")
            || d.contains("CHAR")
            || d.contains("CLOB")
            || d.contains("TEXT")
            || d.contains("BLOB")
            || d.contains("REAL")
            || d.contains("FLOA")
            || d.contains("DOUB")
    }

    fn duck(self) -> &'static str {
        match self {
            Ty::Int => "BIGINT",
            Ty::Real => "DOUBLE",
            Ty::Date => "DATE",
            Ty::Text => "VARCHAR",
            Ty::Blob => "BLOB",
        }
    }
}

struct Table {
    name: String,
    /// SQLite's rowid under a name that no column of the table shadows: `rowid`, `oid`, or `_rowid_`.
    key: &'static str,
    /// The column of the rowid in the copy: `_rid`, with `_` added until no column has the name.
    rid: String,
    columns: Vec<(String, Ty)>,
    /// A unique index other than the rowid: its table is counted on every call.
    guarded: bool,
}

impl Table {
    fn select(&self, filter: &str) -> String {
        let cols: Vec<String> = self.columns.iter().map(|(c, _)| quote(c)).collect();
        let key = self.key;
        format!(
            "SELECT {key}, {} FROM main.{} WHERE {key} >= ?1 {filter} ORDER BY {key} LIMIT {PAGE}",
            cols.join(", "),
            quote(&self.name)
        )
    }
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn analytics_error(message: impl Into<String>) -> Error {
    Error::Statement {
        code: "HumemDB.Analytics".into(),
        message: message.into(),
    }
}

fn duck_error(e: duckdb::Error) -> Error {
    Error::Statement {
        code: "DuckDB".into(),
        message: e.to_string(),
    }
}

/// The path of the copy: the SQLite file's, and `-duckdb`, as `-wal` and `-shm` sit beside it.
fn sidecar_path(file: &Path) -> PathBuf {
    let mut name = file.as_os_str().to_owned();
    name.push("-duckdb");
    PathBuf::from(name)
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

/// What the files of the copy are named after: the copy, the build's staging file, and the file it is made in.
const COPY_STAGES: [&str; 3] = ["", ".building", ".making"];
const COPY_LOGS: [&str; 3] = [".wal", ".wal.checkpoint", ".wal.recovery"];

/// DuckDB's temporary files of the copy at `path` and of the files it is built in, which a killed process leaves.
fn temp_files(path: &Path) -> Vec<PathBuf> {
    COPY_STAGES
        .iter()
        .filter_map(|stage| std::fs::read_dir(duck_beside(&with_suffix(path, stage), ".tmp")).ok())
        .flat_map(|entries| entries.flatten())
        .filter(|e| e.file_name().to_string_lossy().starts_with("duckdb_temp_"))
        .map(|e| e.path())
        .collect()
}

/// Every file of the copy at `path` that can hold rows.
fn copy_files(path: &Path) -> Vec<PathBuf> {
    let mut files = temp_files(path);
    for stage in COPY_STAGES {
        let base = with_suffix(path, stage);
        files.extend(COPY_LOGS.map(|log| duck_beside(&base, log)));
        files.push(base);
    }
    files
}

/// Remove the files of the copy at `path`, under its lock ([`Error::Busy`] when another process holds it). As
/// everywhere, a file that is not shown to be of this code stays; the others go, and then the call says so. All stay
/// while another process has the copy open, whose queries may have temporary files.
fn discard_copy(path: &Path, memory: Option<u64>) -> Result<()> {
    let _lock = lock_file(path)?;
    let mut stays = Ok(());
    for p in [path.to_owned(), with_suffix(path, ".building")] {
        match open_existing(&p, true, memory) {
            Ok(Some(old)) => {
                drop(old);
                remove_copy(&p);
            }
            Ok(None) => {}
            Err(e @ Error::Busy(_)) => return Err(e),
            Err(e) => stays = stays.and(Err(e)),
        }
    }
    // ours by its name (#787)
    remove_copy(&with_suffix(path, ".making"));
    for file in temp_files(path) {
        let _ = std::fs::remove_file(file);
    }
    for stage in COPY_STAGES {
        let base = with_suffix(path, stage);
        if !base.exists() {
            remove_logs(&base);
        }
        // the folder goes only when nothing else is in it
        let _ = std::fs::remove_dir(duck_beside(&base, ".tmp"));
    }
    stays
}

/// The logs of the file at `path`, also those of a checkpoint that a kill cut short.
fn remove_logs(path: &Path) {
    for log in COPY_LOGS {
        let _ = std::fs::remove_file(duck_beside(path, log));
    }
}

fn remove_copy(path: &Path) {
    let _ = std::fs::remove_file(path);
    remove_logs(path);
}

/// The copy's file, opened for writing, with the exact aggregates of #678 registered.
fn open_duck(path: &Path, memory: Option<u64>) -> std::result::Result<Duck, duckdb::Error> {
    Duck::open(Some(path), false, memory)
}

/// Whether `sql` is one statement by its text alone: only `;` ends a statement, and DuckDB splits only a `PIVOT` by
/// itself. It saves [`statement_count`], which opens a DuckDB database of its own: several
/// milliseconds, more than the rest of a small read (#695).
fn surely_one_statement(sql: &str) -> bool {
    let word = b"pivot";
    !sql.contains(';')
        && !sql
            .as_bytes()
            .windows(word.len())
            .any(|w| w.eq_ignore_ascii_case(word))
}

/// How many statements DuckDB's own parser finds in `sql`, with nothing prepared or run (so that
/// `$$a;b$$` is one, which a splitter that follows SQLite's rules does not see). A syntax error is
/// DuckDB's message.
fn statement_count(sql: &str) -> Result<usize> {
    use duckdb::ffi;
    let text = std::ffi::CString::new(sql)
        .map_err(|_| Error::Misuse("an analytical query has no NUL character".into()))?;
    // SAFETY: each handle is created, used, and destroyed here, in this order, and not shared
    unsafe {
        let entry = crate::exact_sum::open_entry();
        let mut db: ffi::duckdb_database = std::ptr::null_mut();
        let parser = crate::exact_sum::Instance::Parser;
        let Some(mut config) = crate::exact_sum::closed_config(parser, false) else {
            return Err(analytics_error("DuckDB could not create a configuration"));
        };
        let opened = ffi::duckdb_open_ext(std::ptr::null(), &mut db, config, std::ptr::null_mut());
        ffi::duckdb_destroy_config(&mut config);
        if opened != ffi::DuckDBSuccess {
            return Err(analytics_error(
                "DuckDB could not open a database in memory",
            ));
        }
        let mut con: ffi::duckdb_connection = std::ptr::null_mut();
        let connected = ffi::duckdb_connect(db, &mut con);
        drop(entry);
        let out = if connected != ffi::DuckDBSuccess {
            Err(analytics_error(
                "DuckDB could not connect to a database in memory",
            ))
        } else {
            let mut extracted: ffi::duckdb_extracted_statements = std::ptr::null_mut();
            let n = ffi::duckdb_extract_statements(con, text.as_ptr(), &mut extracted);
            let out = if n == 0 && !extracted.is_null() {
                let message = ffi::duckdb_extract_statements_error(extracted);
                if message.is_null() {
                    Ok(0)
                } else {
                    Err(Error::Statement {
                        code: "DuckDB".into(),
                        message: std::ffi::CStr::from_ptr(message)
                            .to_string_lossy()
                            .into_owned(),
                    })
                }
            } else {
                Ok(usize::try_from(n).unwrap_or(usize::MAX))
            };
            if !extracted.is_null() {
                ffi::duckdb_destroy_extracted(&mut extracted);
            }
            ffi::duckdb_disconnect(&mut con);
            out
        };
        ffi::duckdb_close(&mut db);
        out
    }
}

/// What a call found when it looked at the SQLite file in its read transaction.
enum Step {
    Done {
        trim: Option<i64>,
    },
    /// The change log, or the triggers for the current schema, are not there: set them up on the
    /// writer, then look again.
    Setup,
    /// A gated call (the automatic choice) found that the copy needs setup or a rebuild, or that
    /// the catch-up costs more than the read saves: nothing was done, and this is why.
    Refused(String),
}

/// How often a read that the caller's check can stop asks it, while DuckDB runs it or while it waits for the copy.
const STOP_TICK: std::time::Duration = std::time::Duration::from_millis(5);

/// What a gated call to the copy did (see [`Database::analytical_gated`]).
pub(crate) enum Gated {
    Rows(Rows, i64),
    /// The exact aggregate gave up (`exact_sum::gave_up`): its error, and the copy's watermark and schema
    /// version, which say what data the refusal was about.
    GaveUp(Error, i64, i64),
    Refused(String),
}

/// The check of the automatic choice, run in the SQLite snapshot that the catch-up uses, with the
/// number of changes that snapshot has pending: `Some(reason)` to refuse.
pub(crate) type Gate<'a> = &'a dyn Fn(i64) -> std::result::Result<std::time::Duration, String>;

impl Database {
    pub(crate) fn analytical(&self, sql: &str, params: &[Value]) -> Result<Rows> {
        self.analytical_at(sql, params).map(|(rows, _)| rows)
    }

    /// The rows, and the `schema_version` of the SQLite snapshot the copy answered from.
    pub(crate) fn analytical_at(&self, sql: &str, params: &[Value]) -> Result<(Rows, i64)> {
        match self.analytical_gated(sql, params, None)? {
            Gated::Rows(rows, version) => Ok((rows, version)),
            Gated::GaveUp(e, ..) => Err(e),
            Gated::Refused(why) => unreachable!("a call with no gate refused: {why}"),
        }
    }

    /// [`Database::analytical_at`], with the check of the automatic choice. With a `gate`, the read
    /// never waits for work the gate has not priced: it takes the copy's lock without waiting, and
    /// decides on the snapshot that the catch-up would use. When the copy needs setup or a rebuild, or
    /// the gate refuses the number of changes pending in that snapshot, nothing is done and the call
    /// says why. To catch up, it waits for SQLite's write lock as long as the gate says it saves, and `KEEP_TURN` at
    /// most. Without a gate (forced reads) it builds, rebuilds and catches up as needed.
    pub(crate) fn analytical_gated(
        &self,
        sql: &str,
        params: &[Value],
        gate: Option<Gate<'_>>,
    ) -> Result<Gated> {
        self.analytical_gated_at(sql, params, gate, None, ZeroChoice::None)
    }

    /// The database's file, when a copy can be kept beside it, else why there is none.
    pub(crate) fn copy_home(&self) -> std::result::Result<&Path, String> {
        // the one place that keeps DuckDB off: no read, forced or not, gets a copy, the open drops a capture it
        // finds (`drop_stray_capture`), and no file is opened with DuckDB to be removed (`drop_capture`)
        if !self.shared.duckdb {
            return Err("DuckDB is off for this database (`duckdb` is false)".into());
        }
        let Some(file) = self.path() else {
            return Err(
                "the analytical copy is a file next to the database file: a database in memory has none"
                    .into(),
            );
        };
        // DuckDB takes a `\` for a separator also where it is part of a name, so it would open another file (#856)
        if cfg!(unix) && file.as_os_str().as_encoded_bytes().contains(&b'\\') {
            return Err(format!(
                "there is no analytical copy for a database with a `\\` in its path, since DuckDB reads it as a \
                 separator between folders: {}",
                file.display()
            ));
        }
        if !file.as_os_str().as_encoded_bytes().contains(&b'?') {
            return Ok(file);
        }
        // DuckDB would put its log in another folder, which does not exist (#856)
        let copy = sidecar_path(file);
        if duck_beside(&copy, ".wal").parent() != copy.parent() {
            return Err(format!(
                "there is no analytical copy for a database in a folder with a `?` in its name, since DuckDB \
                 would look for its files in another folder: {}",
                file.display()
            ));
        }
        Ok(file)
    }

    /// Called before the copy of `file` is used: whether this process may use it ([`crate::copy_mode`]). What is
    /// readable by more users than the database is removed, and so is the capture of a database that has no copy and
    /// may get none; a private copy that another process keeps stays. With `inline` false, for a routed read, the
    /// removal runs on the background thread, so that the read waits for no writer. Routed reads look once in
    /// [`LOOK_EVERY`] while the database's mode and group stay the same, as a look makes a file and can start that
    /// thread; a forced read and a build ([`Database::sync`]) always look.
    pub(crate) fn check_copy_readers(&self, file: &Path, inline: bool) -> Result<()> {
        use crate::copy_mode::Verdict;
        let key = crate::copy_mode::key(file);
        // the ordinary database: one stat, and nothing else is looked at
        if crate::copy_mode::everyone_reads(key) {
            return Ok(());
        }
        let path = sidecar_path(file);
        if !inline
            && let Some((at, k, why)) = lock(&self.shared.analytics.9).clone()
            && Some(k) == key
            && at.elapsed() < LOOK_EVERY
        {
            return why.map_or(Ok(()), |why| Err(Error::Open(why.into())));
        }
        let refused = match crate::copy_mode::verdict(file, &path) {
            Verdict::Allowed => None,
            Verdict::Refused(why) => Some(why),
            Verdict::Unknown(why) => return Err(Error::Open(why.into())),
        };
        let remove = crate::copy_mode::any_wider(file, &copy_files(&path))
            || (refused.is_some()
                && !path.exists()
                && self.snapshot(|c| Ok(read_copy(c)?.present))?);
        if remove {
            if !inline && self.shared.readers.max > 0 {
                let _ = self.start_work(Work::Remove, 0, None);
            } else {
                let free = match self.shared.analytics.0.try_lock() {
                    Ok(slot) => Some(slot),
                    Err(std::sync::TryLockError::Poisoned(p)) => Some(p.into_inner()),
                    // another thread is at work on the copy, and the next use comes back here
                    Err(std::sync::TryLockError::WouldBlock) => None,
                };
                if let Some(mut slot) = free {
                    *slot = None;
                    if refused.is_some() {
                        // the read stays off the copy whatever becomes of its files: the refusal is its answer
                        let _ = self.drop_capture(&path, &mut slot);
                        let _ = discard_copy(&path, self.shared.analytics.memory());
                    } else {
                        discard_copy(&path, self.shared.analytics.memory())?;
                    }
                }
            }
        }
        // a routed read stays off a wider copy, which may be there until the removal is done
        let wider = (remove && !inline).then(|| {
            format!(
                "{}: a copy that more users can read than the database was found, and is not used",
                crate::copy_mode::REFUSED
            )
        });
        let why = refused.or(wider);
        if !inline {
            *lock(&self.shared.analytics.9) =
                key.map(|k| (std::time::Instant::now(), k, why.clone()));
        }
        why.map_or(Ok(()), |why| Err(Error::Open(why.into())))
    }

    /// [`Database::analytical_gated`]; with `join` a gated read waits on the copy's lock for the background catch-up that
    /// holds it (the router has seen that the read saves more than that catch-up costs, #748).
    pub(crate) fn analytical_gated_at(
        &self,
        sql: &str,
        params: &[Value],
        gate: Option<Gate<'_>>,
        join: Option<u64>,
        zero_choice: ZeroChoice,
    ) -> Result<Gated> {
        let word: String = sql
            .trim_start()
            .chars()
            .take_while(char::is_ascii_alphabetic)
            .collect::<String>()
            .to_ascii_lowercase();
        if !FIRST_WORDS.contains(&word.as_str()) {
            return Err(Error::Misuse(crate::Message::with_fix(
                format!(
                    "an analytical query is read only and starts with one of {}: ",
                    FIRST_WORDS.join(", ")
                ),
                "run a write with \
                 execute, which SQLite takes",
            )));
        }
        let file = self.copy_home().map_err(|why| Error::Misuse(why.into()))?;
        // a call inside a transaction block would read the committed data, not the block's: refused
        // before it takes anything
        if self.shared.held_by_this_thread() {
            return Err(Error::Misuse(crate::Message::with_fix(
                "this thread holds the writer in an open transaction block: the analytical copy holds \
                 committed data, so ",
                "call it outside the block",
            )));
        }
        // a gated read is the router's, which has just asked
        if gate.is_none() {
            self.check_copy_readers(file, true)?;
        }
        if !surely_one_statement(sql) && statement_count(sql)? != 1 {
            return Err(Error::Misuse(
                "an analytical query is one statement: a batch would run its first statements before the \
                 last is read, and the copy is read only"
                    .into(),
            ));
        }
        let path = sidecar_path(file);
        let waiting = std::time::Instant::now();
        let mut slot = if gate.is_some() {
            match self.shared.analytics.0.try_lock() {
                Ok(g) => g,
                Err(std::sync::TryLockError::WouldBlock) => {
                    // a read that priced the catch-up that holds the lock waits for it; if another build holds it by
                    // now, the read was not priced for that one and runs on SQLite
                    let same = join.is_some_and(|g| {
                        g == self
                            .shared
                            .judged
                            .build_gen
                            .load(std::sync::atomic::Ordering::Relaxed)
                    });
                    if !same {
                        return Ok(Gated::Refused(
                            "SQLite: copy building or catching up on another thread".into(),
                        ));
                    }
                    self.lock_copy_or_stop()?
                }
                Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
            }
        } else {
            lock(&self.shared.analytics.0)
        };
        // a forced call is the explicit call that lets a failed background build be tried again
        if gate.is_none() {
            let mut build = lock(&self.shared.analytics.2);
            match build.before_mut() {
                Some(before) => *before = None,
                None => *build = Build::Idle,
            }
        }
        *lock(&self.shared.analytics.6) = (-1, -1);
        // the writes of this handle that the copy will hold: those that commit while the query runs are not in it
        let held = self
            .shared
            .analytics
            .11
            .written
            .load(std::sync::atomic::Ordering::Relaxed);
        let synced = self.sync(&path, &mut slot, &|| false, gate, None);
        self.shared
            .analytics
            .10
            .add(0, waiting.elapsed().as_nanos() as u64);
        // an automatic read whose catch-up failed (a value the copy cannot hold) wrote a token to SQLite and failed again
        // at every read: it is remembered at the position of the log that its own snapshot read, so a fix committed
        // meanwhile is seen as a change (#823)
        let (version, position) = *lock(&self.shared.analytics.6);
        // a read's own catch-up that the writes outran counts as unused work: the next one waits longer (`Memo::backoff`)
        if gate.is_some() && synced.as_ref().is_err_and(log_grew) {
            self.shared
                .judged
                .unrepaid
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if let Err(e) = &synced
            && gate.is_some()
            && !busy(e)
            && !crate::is_interrupt(e)
            && !log_grew(e)
            && position >= 0
            && !schema_moved(e)
        {
            // not recorded when the schema has changed since the catch-up's snapshot: the next one is another try
            let schema = self.snapshot(|c| {
                let now: i64 = c
                    .conn
                    .query_row("PRAGMA schema_version", [], |r| r.get(0))?;
                Ok((now == version).then_some(schema_mark(c)?))
            });
            if let Ok(Some(schema)) = schema {
                let mut build = lock(&self.shared.analytics.2);
                // an older failure gives way (this catch-up ran in spite of it), but not a build that failed meanwhile
                let stays = match &*build {
                    Build::Idle => false,
                    Build::Running(_) | Build::KeepingUp(_) => true,
                    Build::Tidying(_) | Build::Failed(_) => build
                        .failure()
                        .is_some_and(|f| f.at < 0 && f.schema == schema),
                };
                if !stays {
                    let failure = Failure {
                        schema,
                        at: position,
                        why: e.to_string(),
                        log_stays: false,
                    };
                    match build.before_mut() {
                        Some(before) => *before = Some(failure),
                        None => *build = Build::Failed(failure),
                    }
                }
            }
        }
        if let Some(why) = synced? {
            return Ok(Gated::Refused(why));
        }
        let side = slot.as_mut().expect("sync leaves a copy");
        // which of `0.0` and `-0.0` SQLite hands out follows from the order of its scan (#1407): with no `-0.0`
        // in the rows or made by the statement, every zero is `0.0` (a REAL parameter never gets here: `params_kept`)
        let zero_gives_up = match zero_choice {
            ZeroChoice::None => false,
            ZeroChoice::OfTheData => side.signed_zero,
            ZeroChoice::OfAny => true,
        };
        match self.run_duck_stoppable(&mut side.duck, sql, params, zero_gives_up) {
            Ok(rows) => {
                // a routed read used the copy: it is kept current for a while (#941)
                if gate.is_some() {
                    use std::sync::atomic::Ordering::Relaxed;
                    let keep = &self.shared.analytics.11;
                    keep.rows.store(side.rows, Relaxed);
                    keep.mark.store(held, Relaxed);
                    keep.left.store(KEEP_TIMES, Relaxed);
                }
                Ok(Gated::Rows(rows, side.schema_version))
            }
            Err(e) if crate::exact_sum::gave_up(&e) => {
                Ok(Gated::GaveUp(e, side.watermark, side.schema_version))
            }
            Err(e) => Err(e),
        }
    }

    /// Ask [`Options::progress`](crate::Options::progress) whether to stop this read (a yes is noted, see `noting_stops`).
    fn stop_asked(&self) -> bool {
        // the caller's check, then the call's time limit, which stops once and stays stopped
        self.shared
            .writer
            .progress
            .as_ref()
            .is_some_and(|p| (p.check)())
            || crate::limits::stop_now()
    }

    /// Whether anything can ask this read to stop.
    fn stoppable(&self) -> bool {
        self.shared.writer.progress.is_some() || crate::limits::timed()
    }

    /// Whether a wait of the copy's write for the writer is to end.
    pub(crate) fn copy_wait_stopped(&self) -> bool {
        // the caller's check belongs to the calling thread
        crate::copy_life::stopping() || (!crate::copy_life::on_worker() && self.stop_asked())
    }

    /// The copy's lock, for a read that waits for the catch-up that holds it; the caller's check can stop the wait.
    fn lock_copy_or_stop(&self) -> Result<std::sync::MutexGuard<'_, Option<Sidecar>>> {
        if !self.stoppable() {
            return Ok(lock(&self.shared.analytics.0));
        }
        loop {
            match self.shared.analytics.0.try_lock() {
                Ok(g) => return Ok(g),
                Err(std::sync::TryLockError::Poisoned(p)) => return Ok(p.into_inner()),
                Err(std::sync::TryLockError::WouldBlock) => {
                    if self.stop_asked() {
                        return Err(crate::interrupted());
                    }
                    std::thread::sleep(STOP_TICK);
                }
            }
        }
    }

    /// [`run_duck`], stopped by the caller's check as a statement of SQLite is. DuckDB cannot call the check, and
    /// the check belongs to the calling thread (a Python signal is seen on the main thread only): so the statement
    /// runs on a thread of its own, and this one asks every [`STOP_TICK`] and interrupts it. With no check, or in a
    /// read shorter than one tick, the check is not called.
    fn run_duck_stoppable(
        &self,
        duck: &mut Duck,
        sql: &str,
        params: &[Value],
        zero_gives_up: bool,
    ) -> Result<Rows> {
        if !self.stoppable() {
            return run_duck(duck, sql, params, zero_gives_up);
        }
        let handle = duck.interrupt_handle();
        let (done, ended) = crate::fork_safe::done();
        let mut stopped = false;
        let out = std::thread::scope(|s| {
            let conn = &mut *duck;
            let limits = crate::limits::active();
            let run = s.spawn(move || {
                // dropped when the statement has ended, whatever way: it wakes the caller
                let _done = done;
                crate::limits::cut_as(limits);
                run_duck(conn, sql, params, zero_gives_up)
            });
            while !ended.wait(STOP_TICK) {
                stopped = stopped || self.stop_asked();
                if stopped {
                    // again at every tick: an interrupt that arrives between two statements is lost
                    handle.interrupt();
                }
            }
            // every thread of the scope is joined here: a scope that still has one to wait for parks (#912)
            run.join().unwrap_or_else(|p| std::panic::resume_unwind(p))
        });
        if stopped {
            // an interrupt can reach the `ROLLBACK` that ends the read's transaction: roll back again
            let _ = duck.execute_batch("ROLLBACK");
            return Err(crate::interrupted());
        }
        out
    }

    /// The schema version and the position of the change log of the committed data, from any
    /// connection or process (the log is written by triggers in the file). The copy answers from
    /// the position of its watermark, so a read whose answer was about that data is about the same
    /// data while this is unchanged (#719).
    pub(crate) fn data_mark(&self) -> Result<(i64, i64)> {
        self.snapshot(|c| {
            let version: i64 = c
                .conn
                .query_row("PRAGMA schema_version", [], |r| r.get(0))?;
            let high: i64 = c
                .conn
                .query_row(&format!("SELECT {POSITION}"), [], |r| r.get(0))?;
            Ok((version, high))
        })
    }

    /// Whether a background build or catch-up of the copy runs now; the tidying after it is none.
    pub(crate) fn copy_building(&self) -> bool {
        lock(&self.shared.analytics.2).works_on_copy()
    }

    /// Whether a background build or catch-up runs now, or a build waits for the tidying to end.
    pub(crate) fn copy_building_or_queued(&self) -> bool {
        let build = lock(&self.shared.analytics.2);
        build.works_on_copy()
            || matches!(&*build, Build::Tidying(After { next: Some(n), .. }) if n.work.builds())
    }

    /// Why the last background build or catch-up failed at the schema of now, if it did.
    pub(crate) fn build_failure(&self, position: Option<i64>) -> Option<String> {
        self.failure_now()
            .filter(|f| f.at < 0 || position.is_some_and(|p| p == f.at))
            .map(|f| f.why)
    }

    /// The failure that is remembered, when the schema is still the one it happened at. The schema is read only when
    /// there is a failure.
    fn failure_now(&self) -> Option<Failure> {
        let failure = lock(&self.shared.analytics.2).failure()?.clone();
        (self.snapshot(schema_mark).ok() == Some(failure.schema)).then_some(failure)
    }

    /// What a catch-up of this database takes beside its rows and changes, ns.
    pub(crate) fn catch_up_base(&self) -> f64 {
        // the machine's clock may be off (`set_route_observing(false)`)
        if self
            .shared
            .judged
            .observing
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            self.shared.analytics.11.base.ns()
        } else {
            crate::worth::cost::CATCHUP_BASE_NS
        }
    }

    /// Whether the copy's thread still has work, its tidying included (for the tests).
    #[doc(hidden)]
    pub fn copy_is_building(&self) -> bool {
        lock(&self.shared.analytics.2).has_thread()
    }

    /// What keeping the copy current has cost (for the benchmark and the tests).
    #[doc(hidden)]
    pub fn copy_work(&self) -> CopyWork {
        let w = &self.shared.analytics.10;
        let at = |i: usize| w.0[i].load(std::sync::atomic::Ordering::Relaxed);
        CopyWork {
            read_wait_ns: at(0),
            read_catch_ups: at(1),
            read_catch_up_ns: at(2),
            read_changes: at(3),
            background_catch_ups: at(4),
            background_catch_up_ns: at(5),
            background_changes: at(6),
            build_ns: at(7),
        }
    }

    /// The tables, rows, and bytes of values that a build of the copy would hold now, as the price of a build counts
    /// them (for the benchmark).
    #[doc(hidden)]
    pub fn copy_size_now(&self) -> Result<(u64, u64, u64)> {
        let size = self.snapshot(|c| copy_size(c, &self.shared.analytics, true))?;
        Ok((size.tables as u64, size.rows as u64, size.bytes as u64))
    }

    /// How many background builds `Database::query` has started (for the tests).
    #[doc(hidden)]
    pub fn copy_builds_started(&self) -> usize {
        self.shared
            .analytics
            .3
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many times the open copy took the row counts of its guarded tables (for the tests): a
    /// read with nothing changed since the last agreeing count takes none.
    #[doc(hidden)]
    pub fn copy_count_checks(&self) -> usize {
        self.shared
            .analytics
            .5
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many times the long path of the automatic choice ran (for the tests): a text remembered as
    /// staying on SQLite does not run it.
    #[doc(hidden)]
    pub fn route_long_paths(&self) -> usize {
        self.shared
            .judged
            .long_paths
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Bench only (#616): the nanoseconds the last automatic choice on this database spent deciding, in three parts: the
    /// facts, the column names, and the check that writes the text for DuckDB; the estimate and the first break-even
    /// check; the gate. The catch-up and the read are not in it, and a text remembered as staying on SQLite sets none.
    #[doc(hidden)]
    pub fn route_decision_ns(&self) -> [u64; 3] {
        let d = &self.shared.judged.decision_ns;
        std::array::from_fn(|i| d[i].load(std::sync::atomic::Ordering::Relaxed))
    }

    /// How many texts the automatic choice remembers or has judged (for the tests).
    #[doc(hidden)]
    pub fn route_memo_len(&self) -> usize {
        self.shared.judged.len()
    }

    /// Test only: with `false` the choice uses no time that a read or a catch-up really took, and the estimate alone
    /// decides, as before #748 (for a test whose scenario rests on the prediction, since a debug build runs SQLite far
    /// slower, and a busy disk makes a catch-up take far longer).
    #[doc(hidden)]
    pub fn set_route_observing(&self, on: bool) {
        let memo = &self.shared.judged;
        memo.observing
            .store(on, std::sync::atomic::Ordering::Relaxed);
        if !on {
            memo.clear_seen();
        }
    }

    /// Test only: what the reads of a text that the choice has judged took on each engine, ns (#748), in place of the
    /// clock. Nothing is set for a text that is not remembered.
    #[doc(hidden)]
    pub fn set_route_observed(&self, sql: &str, lite_ns: Option<f64>, duck_ns: Option<f64>) {
        self.shared.judged.set_seen(
            sql,
            crate::worth::Observed {
                lite_ns,
                duck_ns,
                lost: 0,
                beaten: 0,
                stale: false,
            },
        );
    }

    /// Test only: a read of a text that the choice remembered as staying on SQLite took `ns`, by the test's own clock
    /// in place of the machine's (#791): what `Database::query_routed` does after such a read.
    #[doc(hidden)]
    pub fn observe_route_read(&self, sql: &str, ns: f64) {
        // the machine's clock may be off (`set_route_observing(false)`): the time given here still counts
        let on = &self.shared.judged.observing;
        let was = on.swap(true, std::sync::atomic::Ordering::Relaxed);
        self.observe_sqlite(sql, Some(crate::routing::Note::Seen), ns);
        on.store(was, std::sync::atomic::Ordering::Relaxed);
    }

    /// Test only: what the reads of a text took on each engine, ns, as the choice has seen them.
    #[doc(hidden)]
    pub fn route_observed(&self, sql: &str) -> (Option<f64>, Option<f64>) {
        let s = self.shared.judged.seen(sql);
        (s.lite_ns, s.duck_ns)
    }

    /// Test only: give the capture up now, as the background start after `GIVE_UP_AFTER` unused ones does.
    #[doc(hidden)]
    pub fn give_up_copy_capture(&self) -> Result<()> {
        self.give_up_capture()
    }

    /// Test only: how many background starts have gone unused in a row (`Memo::unrepaid`).
    #[doc(hidden)]
    pub fn set_route_unrepaid(&self, n: u32) {
        self.shared
            .judged
            .unrepaid
            .store(n, std::sync::atomic::Ordering::Relaxed);
    }

    /// Test only: the background starts that went unused in a row.
    #[doc(hidden)]
    pub fn route_unrepaid(&self) -> u32 {
        self.shared
            .judged
            .unrepaid
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Test only: how long a judgement of a text stays, in place of 1 s.
    #[doc(hidden)]
    pub fn set_route_window(&self, window: std::time::Duration) {
        self.shared.judged.window_ns.store(
            window.as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// The counts of this database's background builds (for the tests); it outlives the database.
    #[doc(hidden)]
    pub fn copy_build_probe(&self) -> std::sync::Arc<BuildProbe> {
        self.shared.analytics.4.clone()
    }

    /// Start building the copy on a thread of its own, unless one runs or the last one failed at this
    /// schema (#616). The thread holds a handle of the database and the copy's lock, takes
    /// the SQLite side in one read transaction on a reader (the writer is not held), and builds as
    /// `rebuild` does. When every other handle is dropped it stops at the next page and ends,
    /// freeing the database; it never blocks a close.
    pub(crate) fn start_build(&self, price: u64) -> Started {
        self.start_work(Work::Build, price, None)
    }

    /// Build the copy for a read that saves more than the build costs, and wait for it, at most `limit` (#748). The wait
    /// has a limit because the build takes SQLite's write lock for a moment, which another thread may hold for long, and
    /// that thread may even wait for this read. The generation of the build that is done, or why the copy cannot answer.
    pub(crate) fn build_and_wait(
        &self,
        price: u64,
        limit: std::time::Duration,
    ) -> std::result::Result<u64, String> {
        let (done, ended) = crate::fork_safe::done();
        match self.start_work(Work::PaidBuild, price, Some(done)) {
            Started::Building => {}
            Started::NoReader => {
                return Err("SQLite: the pool has no reader connection (`Options.readers` is 0), so no background build of the copy starts; a forced read builds it".into());
            }
            Started::Failed(why) => {
                return Err(format!(
                    "SQLite: the last build or catch-up of the copy failed ({why}); none is tried again until the schema changes or a forced read runs"
                ));
            }
        }
        let generation = self
            .shared
            .judged
            .build_gen
            .load(std::sync::atomic::Ordering::Relaxed);
        // the thread drops `done` when the build is over. Another read's build that runs or waits already drops this one at
        // once: a running one holds the copy's lock, which the read finds taken, and a read that meets a queued build
        // runs on SQLite this once
        let finished = if !self.stoppable() {
            ended.wait(limit)
        } else {
            let until = std::time::Instant::now() + limit;
            loop {
                let left = until.saturating_duration_since(std::time::Instant::now());
                if ended.wait(left.min(STOP_TICK)) {
                    break true;
                }
                if left <= STOP_TICK {
                    break false;
                }
                if self.stop_asked() {
                    return Err("SQLite: the caller stopped the read".into());
                }
            }
        };
        match finished {
            false => Err(
                "SQLite: the rebuild of the copy takes longer than predicted and goes on in the background".into(),
            ),
            // the build's wait for SQLite's write lock ends at `BUSY_TIMEOUT`, which can come before this read's own limit
            // (both are 5 s when the rebuild is cheap, #808): the thread then ends with no copy and no failure
            _ if self
                .shared
                .judged
                .build_busy_gen
                .load(std::sync::atomic::Ordering::Relaxed)
                == generation =>
            {
                Err("SQLite: the rebuild of the copy could not get a lock it needs (SQLite's write lock or the copy's file lock) that another thread or process holds for longer than the busy timeout, so it takes longer than predicted and a later read starts it again".into())
            }
            _ if self.copy_gave_up_for_log() => Err(format!("SQLite: {LOG_GREW}, so the build gave up")),
            _ => match lock(&self.shared.analytics.2).failure() {
                Some(f) if f.at < 0 => {
                    Err(format!("SQLite: the build of the copy failed ({})", f.why))
                }
                _ => Ok(generation),
            },
        }
    }

    /// Whether a build or catch-up gave up because SQLite's log grew too large, and the copy was not usable since (#1039).
    pub(crate) fn copy_gave_up_for_log(&self) -> bool {
        self.shared
            .analytics
            .12
            .gave_up
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Begin to watch the log, for a build or a catch-up whose snapshot is open.
    fn watch_log(&self) -> Result<LogWatch> {
        let conn = self.open_beside_writer()?;
        let page: i64 = conn.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        let most = &self.shared.analytics.12.most;
        let limit = match most.load(std::sync::atomic::Ordering::Relaxed) {
            0 => log_growth_limit(
                self.path()
                    .and_then(|file| std::fs::metadata(file).ok())
                    .map_or(0, |m| m.len()),
            ),
            test => test,
        };
        let watch = LogWatch {
            from: Default::default(),
            // each page in the log has a header of 24 bytes
            frame: page as u64 + 24,
            conn,
            limit,
        };
        // where the growth is counted from
        watch.check()?;
        Ok(watch)
    }

    /// Drop the triggers and the log on the same thread, when the copy is so far behind that only a rebuild helps it and
    /// no rebuild starts now (#748). A rebuild reads the tables, not the log, and sets a new log up, so until then every
    /// write would pay for entries that nothing reads.
    pub(crate) fn start_log_drop(&self) {
        // no price: nothing to wait for, a read that comes meanwhile runs on SQLite
        // whatever keeps it from starting also keeps a build from starting, which the next read that wants one reports
        let _ = self.start_work(Work::DropLog, 0, None);
    }

    /// Give a job to the copy's thread: a new one, or the one that catches the copy up or tidies, which takes it next.
    fn start_work(&self, work: Work, price: u64, done: Option<crate::fork_safe::Done>) -> Started {
        use std::sync::atomic::Ordering::Relaxed;
        if self.shared.readers.max == 0 {
            // the build and the read that asks for it would both need the one writer
            return Started::NoReader;
        }
        // before the lock below: it reads the schema. A background catch-up reads none: the writer that starts it may
        // hold the writer, and reads wait for a reader
        let keep_up = work == Work::KeepUp;
        let failure = if keep_up { None } else { self.failure_now() };
        let mut build = lock(&self.shared.analytics.2);
        match &*build {
            Build::Running(_) => return Started::Building,
            Build::KeepingUp(_) if keep_up => return Started::Building,
            // one job waits at most, and a build takes the place of a catch-up
            // and of a removal or a drop of the log
            Build::KeepingUp(after) | Build::Tidying(after)
                if after.next.as_ref().is_some_and(|n| {
                    keep_up || n.work.builds() || (!work.builds() && n.work != Work::KeepUp)
                }) =>
            {
                return Started::Building;
            }
            _ => {}
        }
        let before = match (build.failure(), failure) {
            (Some(f), _) if keep_up => Some(f.clone()),
            (Some(_), Some(f)) if f.at < 0 => {
                // nothing is built again, but a log that nothing can use is still dropped (#867)
                if work != Work::Remove && (work != Work::DropLog || f.log_stays) {
                    return Started::Failed(f.why);
                }
                Some(f)
            }
            _ => None,
        };
        // a background catch-up is no build: it counts no new one, so that a read that the copy answered while one ran
        // still repays the work before it
        let new = u64::from(!keep_up);
        let generation = self.shared.judged.build_gen.fetch_add(new, Relaxed) + new;
        let mut unrepaid = 0;
        if !matches!(work, Work::DropLog | Work::Remove | Work::KeepUp) {
            // the work is not repaid until a read is answered by the copy (`Memo::backoff`, #748)
            unrepaid = self.shared.judged.unrepaid.fetch_add(1, Relaxed) + 1;
            self.shared.analytics.3.fetch_add(1, Relaxed);
        }
        let job = Job {
            work,
            price,
            generation,
            unrepaid,
            done,
        };
        if let Build::KeepingUp(after) | Build::Tidying(after) = &mut *build {
            // a build judges the failure from before as one that starts a thread does; `run_jobs` publishes its price
            if !keep_up {
                after.before = before;
            }
            after.next = Some(job);
            return Started::Building;
        }
        // under the lock, so that it is the price of accepted work
        self.shared.judged.catch_up_price_ns.store(price, Relaxed);
        *build = Build::started(work, before);
        // the handle first: a close counts one for each listed thread. Listed before it starts, and stopped and waited
        // for when the database closes or the process ends (#777)
        let db = self.clone();
        let guard = crate::copy_life::Guard::enter(std::sync::Arc::as_ptr(&self.shared) as usize);
        let spawned = std::thread::Builder::new()
            .name("humemdb-copy-build".into())
            .spawn(move || {
                // dropped last, when the state is set: it wakes a read that waits for this work
                let _done;
                // dropped after `db`, whatever way the thread ends
                let guard = guard;
                guard.attach();
                let db = db;
                _done = db.run_jobs(job);
                guard.leaving();
            });
        if let Err(e) = spawned {
            // not remembered, as a thread may be had at the next try; the failure of the build before a drop stays
            let before = build.before_mut().and_then(Option::take);
            *build = Build::settled(before);
            return Started::Failed(format!("no thread: {e}"));
        }
        Started::Building
    }

    /// On the copy's thread: the job, the tidying after it, and the jobs that were asked meanwhile, until the state is
    /// left with no thread. The only place that ends the work. What is returned wakes a read that waits for the last job.
    fn run_jobs(&self, mut job: Job) -> Option<crate::fork_safe::Done> {
        use std::sync::atomic::Ordering::Relaxed;
        let price = &self.shared.judged.catch_up_price_ns;
        loop {
            let Job {
                work,
                generation,
                unrepaid,
                done,
                ..
            } = job;
            // the schema this is tried at; one that cannot be read matches none, so a failure is tried again
            let schema = self.snapshot_ending(false, schema_mark).unwrap_or_default();
            // whether a background catch-up succeeded
            let mut caught = false;
            // the start after `GIVE_UP_AFTER` unused ones is not paid for with another refresh: the capture goes
            let outcome = if crate::copy_life::stopping() {
                Ok(())
            } else if work == Work::Remove {
                // the refusal it returns is for reads; what it cannot remove is tried again later
                if let Some(file) = self.path() {
                    let _ = self.check_copy_readers(file, true);
                }
                Ok(())
            } else if work == Work::DropLog {
                self.drop_useless_log()
            } else if work == Work::KeepUp {
                caught = self.keep_up();
                Ok(())
            } else if work == Work::Build && unrepaid > GIVE_UP_AFTER {
                self.give_up_capture()
            } else {
                self.build_copy()
            };
            // a copy that took the log has it trimmed
            let trim = outcome.is_ok() && (caught || work != Work::KeepUp);
            let mut build = lock(&self.shared.analytics.2);
            let before = build.before_mut().and_then(Option::take);
            // nor was it work that no read used (#867); unless a read has set the count to 0 meanwhile
            let not_unused = || {
                if work != Work::DropLog {
                    let _ = self.shared.judged.unrepaid.compare_exchange(
                        unrepaid,
                        unrepaid - 1,
                        Relaxed,
                        Relaxed,
                    );
                }
            };
            let failure = match outcome {
                Ok(()) if caught => None,
                Ok(()) => before,
                // another connection held SQLite's write lock for longer than the busy timeout
                // when the build wanted to record its token (or set up the log): nothing is
                // wrong with the copy, so a later read starts a build again
                Err(e) if busy(&e) => {
                    not_unused();
                    self.shared.judged.build_busy_gen.store(generation, Relaxed);
                    before
                }
                // the permissions, which may be changed back: nothing is wrong with the copy
                Err(Error::Open(why)) if why.starts_with(crate::copy_mode::REFUSED) => {
                    not_unused();
                    before
                }
                // other statements changed the schema all along: the next read is another try
                Err(e) if schema_moved(&e) => before,
                // the writes outran the work: it is tried again, but stays counted as unused, so later (`Memo::backoff`)
                Err(e) if log_grew(&e) => before,
                // a drop that fails keeps the reason of the failed build, and is not tried at every read
                Err(e) => Some(match before {
                    Some(f) => Failure {
                        log_stays: true,
                        ..f
                    },
                    None => Failure {
                        schema,
                        at: -1,
                        why: e.to_string(),
                        log_stays: work == Work::DropLog,
                    },
                }),
            };
            let next = match &mut *build {
                Build::KeepingUp(after) => after.next.take(),
                _ => None,
            };
            // the price of a job that waits is published when it is taken
            price.store(0, Relaxed);
            if matches!(work, Work::Remove | Work::DropLog) {
                *build = Build::settled(failure);
                return done;
            }
            // the copy is ready: no read waits for what is left, or goes to SQLite for it
            *build = Build::Tidying(After {
                before: failure,
                next,
            });
            drop(build);
            drop(done);
            self.tidy(trim);
            let mut build = lock(&self.shared.analytics.2);
            let (before, next) = match &mut *build {
                Build::Tidying(after) => (after.before.take(), after.next.take()),
                _ => (None, None),
            };
            let Some(next) = next else {
                *build = Build::settled(before);
                return None;
            };
            price.store(next.price, Relaxed);
            *build = Build::started(next.work, before);
            job = next;
        }
    }

    /// What is left when the copy is ready: the checkpoint that the copy's snapshot held back, and the trim of the log.
    /// No read waits for either, and a job that a read asked for cuts the trim short.
    fn tidy(&self, trim: bool) {
        self.shared.analytics.4.park_at_trim();
        if crate::copy_life::stopping() {
            return;
        }
        // a job that was asked for meanwhile does not wait for what is left, and ends with a tidying of its own
        let job_waits = || {
            matches!(
                &*lock(&self.shared.analytics.2),
                Build::Tidying(After { next: Some(n), .. }) if n.work != Work::KeepUp
            )
        };
        // the checkpoint that `snapshot_ending` describes
        if let Ok(Some(c)) = self.reader() {
            crate::copy_life::lite_used(c.conn.get_interrupt_handle());
            checkpoint_after_read(&c, &job_waits);
        }
        if trim {
            let at = self
                .shared
                .analytics
                .11
                .at
                .load(std::sync::atomic::Ordering::Relaxed);
            // a trim that finds the writer busy is left to the next
            let _ = self.trim_log_between(at, KEEP_TURN, &|| {
                std::thread::sleep(std::time::Duration::from_millis(1));
                !crate::copy_life::stopping() && !job_waits()
            });
        }
    }

    /// Drop the triggers, the log and the state table in one write transaction, and the copy's file (#783); with no
    /// capture to drop, build the copy as any start does. Every connection and process finds the state table gone in
    /// its next snapshot and treats the copy as missing, and a crash leaves the transaction whole or not at all.
    fn give_up_capture(&self) -> Result<()> {
        let Some(file) = self.path() else {
            return Ok(());
        };
        if self.drop_capture(&sidecar_path(file), &mut lock(&self.shared.analytics.0))? {
            return Ok(());
        }
        self.build_copy()
    }

    /// A database that gets no copy keeps no capture, or every write would add to a log that nothing reads: an
    /// earlier version may have set it up before its build of the copy failed, or the database was moved here (#856).
    pub(crate) fn drop_stray_capture(&self) -> Result<()> {
        let (Some(file), Err(_)) = (self.path(), self.copy_home()) else {
            return Ok(());
        };
        // not a caller's statement: the thread that runs the first one may be another (#916)
        let present = read_copy(&*self.writer_lease()?)?.present;
        if !present {
            return Ok(());
        }
        let dropped = self.drop_capture(&sidecar_path(file), &mut lock(&self.shared.analytics.0));
        // the drop counted this thread; the handle is not the caller's yet, so no statement has run
        self.shared
            .first_thread
            .store(0, std::sync::atomic::Ordering::Relaxed);
        dropped.map(|_| ())
    }

    /// The drop itself, under the copy's lock, so that no read of this database builds a copy meanwhile; false when there
    /// was no capture. It holds the copy's lock file from before the first change: while another handle or process holds
    /// it, that one is building, and nothing is touched (true: there is nothing left to do here).
    fn drop_capture(&self, path: &Path, slot: &mut Option<Sidecar>) -> Result<bool> {
        let _lock = match lock_file(path) {
            Ok(lock) => lock,
            Err(Error::Busy(_)) => return Ok(true),
            Err(e) => return Err(e),
        };
        let dropped = self.on_writer_next(|c| {
            self.in_schema_change(c, |c| {
                let held: i64 = c.conn.query_row(
                    "SELECT count(*) FROM main.sqlite_schema WHERE name IN (?1, ?2)",
                    [STATE, LOG],
                    |r| r.get(0),
                )?;
                for name in capture_triggers(c)? {
                    c.conn
                        .execute_batch(&format!("DROP TRIGGER main.{}", quote(&name)))?;
                }
                c.conn.execute_batch(&format!(
                    "DROP TABLE IF EXISTS main.{LOG}; DROP TABLE IF EXISTS main.{STATE}"
                ))?;
                Ok(held > 0)
            })
        })?;
        if !dropped {
            return Ok(false);
        }
        self.shared.analytics.set_keeps_log(false);
        *slot = None;
        // only a file that shows itself to be a copy of this code: any other is left where it is, as is one that
        // DuckDB would not open under this name
        if self.copy_home().is_ok()
            && let Ok(Some(old)) = open_existing(path, true, self.shared.analytics.memory())
        {
            drop(old);
            remove_copy(path);
        }
        Ok(true)
    }

    /// Give the capture up if a look at the copy's file of now still says that only a rebuild helps: the handle that asked
    /// may have held an older file open, which another handle or process has replaced since.
    fn drop_useless_log(&self) -> Result<()> {
        let Some(file) = self.path() else {
            return Ok(());
        };
        let path = sidecar_path(file);
        let mut slot = lock(&self.shared.analytics.0);
        // a copy whose row counts differ from SQLite's is marked only in memory (-1, `step`): it stays open, so that the
        // mark still says that it needs a rebuild
        if slot.as_ref().is_some_and(|s| s.schema_version != -1) {
            *slot = None;
        }
        if let CopyState::Rebuild { logged: true, .. } = self.copy_pending_in(&path, &mut slot)? {
            self.drop_capture(&path, &mut slot)?;
        }
        Ok(())
    }

    /// After a write on the writer's connection `c`: when a read that the copy answered pays for it, and enough rows
    /// have changed since, the thread of the copy applies them (#941). With no such read it only notes the count.
    pub(crate) fn note_writes(&self, c: &Connection) {
        use std::sync::atomic::Ordering::Relaxed;
        let keep = &self.shared.analytics.11;
        // the writes of this handle only: what another process writes waits for a read, as before
        let total = c.conn.total_changes();
        keep.written.store(total, Relaxed);
        if keep.left.load(Relaxed) == 0 {
            return;
        }
        let mark = keep.mark.load(Relaxed);
        // a new connection counts from 0
        if mark > total {
            keep.mark.store(total, Relaxed);
            return;
        }
        let every = keep.every();
        // a row that the copy holds counts twice: the row, and the entry its trigger writes to the log
        let waiting = (total - mark) / 2;
        if waiting < every
            // work on the copy that runs, or a build that failed: looked at again at a later write. A catch-up that
            // failed on a value was at an older position of the log, and these writes may have mended it
            || {
                let build = lock(&self.shared.analytics.2);
                build.works_on_copy()
                    || matches!(&*build, Build::Tidying(After { next: Some(_), .. }))
                    || build.failure().is_some_and(|f| f.at < 0)
            }
            // a read holds the copy: a read that joined a catch-up now would wait for that read too
            || matches!(
                self.shared.analytics.0.try_lock(),
                Err(std::sync::TryLockError::WouldBlock)
            )
            || lock(&keep.pause).is_some_and(|until| std::time::Instant::now() < until)
        {
            return;
        }
        // what the log holds and the copy does not: rows that were rolled back, or written to a table with no log, are
        // in `total_changes` and not here
        let Ok(high) = c
            .conn
            .query_row(&format!("SELECT {POSITION}"), [], |r| r.get::<_, i64>(0))
        else {
            return;
        };
        let waiting = u64::try_from(high - keep.at.load(Relaxed)).unwrap_or(0);
        if waiting < every {
            // look again when the rest could be there
            keep.mark.store(total.saturating_sub(2 * waiting), Relaxed);
            return;
        }
        keep.started.store(total, Relaxed);
        // a read that arrives meanwhile and saves more than this waits for it
        let rows = keep.rows.load(Relaxed).max(0) as f64;
        let waiting = i64::try_from(waiting).unwrap_or(i64::MAX);
        let price = crate::worth::cost::catchup_ns(self.catch_up_base(), rows, waiting);
        let _ = self.start_work(Work::KeepUp, price as u64, None);
    }

    /// The background catch-up of [`Database::note_writes`]. It applies the log to a copy that is there and usable, and
    /// does nothing else: a setup or a rebuild is for a read to ask for. Only one that succeeded is counted against the
    /// read that pays for it, and true is its answer. One that could not write is tried again after `KEEP_PAUSE`; any
    /// other failure ends the background catch-ups until the next read that the copy answers, which handles it as before.
    fn keep_up(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let keep = &self.shared.analytics.11;
        let most = keep.every().saturating_mul(KEEP_MOST);
        let kept = self.run_copy_work(Some(i64::try_from(most).unwrap_or(i64::MAX)));
        match &kept {
            Ok(None) => {
                keep.mark.store(keep.started.load(Relaxed), Relaxed);
                // in one step: a read may set it anew meanwhile
                // its new name, `try_update`, is newer than the oldest Rust that the crate builds with
                #[allow(deprecated)]
                let _ = keep
                    .left
                    .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(1));
            }
            Err(e) if busy(e) => {
                *lock(&keep.pause) = Some(std::time::Instant::now() + KEEP_PAUSE);
            }
            _ => keep.left.store(0, Relaxed),
        }
        matches!(kept, Ok(None))
    }

    /// Test only: a background catch-up after this many changed rows, not `KEEP_EVERY`.
    #[doc(hidden)]
    pub fn set_copy_keep_every(&self, rows: u64) {
        self.shared
            .analytics
            .11
            .every
            .store(rows, std::sync::atomic::Ordering::Relaxed);
    }

    fn build_copy(&self) -> Result<()> {
        self.run_copy_work(None).map(|_| ())
    }

    /// A build or catch-up on the thread of the copy; with `keep`, a catch-up only (see [`Database::sync`]).
    fn run_copy_work(&self, keep: Option<i64>) -> Result<Option<String>> {
        let Some(file) = self.path() else {
            return Ok(None);
        };
        let path = sidecar_path(file);
        let mut slot = lock(&self.shared.analytics.0);
        if let Some(open) = slot.as_ref() {
            // a connection that an earlier read opened: the stop must reach it too (#777)
            crate::copy_life::duck_opened(open.duck.interrupt_handle());
        }
        // the thread's own handle is one; any other means the database is still in use
        self.sync(
            &path,
            &mut slot,
            &|| {
                use std::sync::atomic::Ordering::Relaxed;
                let probe = &self.shared.analytics.4;
                let starts = probe.checks.fetch_add(1, Relaxed) + 1;
                probe.park_if_held(starts);
                // the thread's own handle is one; any other means the database is still in use
                let gone =
                    std::sync::Arc::strong_count(&self.shared) == 1 || crate::copy_life::stopping();
                if gone {
                    probe.abandoned.fetch_add(1, Relaxed);
                    let _h = lock(&probe.hold);
                    probe.changed.notify_all();
                }
                gone
            },
            None,
            keep,
        )
    }

    /// The state of the copy for the router: the changes pending beyond its watermark and the log's
    /// last entry when it is there and a catch-up would bring it up to date; `Rebuild` when it is
    /// missing or a rebuild is due (no triggers for this schema, another epoch or schema, a log that
    /// no longer reaches the watermark), with the schema version; `Busy` when another thread holds
    /// the copy (a build or a catch-up). Never waits.
    pub(crate) fn copy_pending(&self) -> Result<CopyState> {
        let Some(file) = self.path() else {
            return Ok(CopyState::Busy);
        };
        let path = sidecar_path(file);
        let mut slot = match self.shared.analytics.0.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(CopyState::Busy),
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        };
        self.copy_pending_in(&path, &mut slot)
    }

    fn copy_pending_in(&self, path: &Path, slot: &mut Option<Sidecar>) -> Result<CopyState> {
        self.snapshot(|c| {
            let read = read_copy(c)?;
            self.shared.analytics.set_keeps_log(read.present);
            let rebuild = || -> Result<CopyState> {
                Ok(CopyState::Rebuild {
                    version: read.version,
                    logged: read.present,
                })
            };
            if !read.present || read.triggers.as_deref() != Some(&read.version.to_string()) {
                return rebuild();
            }
            let Some(epoch) = read.epoch.as_deref() else {
                return rebuild();
            };
            let (high, low) = (read.high, read.low);
            if !path.exists() {
                *slot = None;
                return rebuild();
            }
            if slot.is_none() {
                *slot = open_existing(path, false, self.shared.analytics.memory())?;
            }
            // so far behind that a rebuild costs less: the router starts the background build
            if let Some(s) = slot.as_ref()
                && far_behind(c, &self.shared.analytics, s.rows, high - s.watermark)?
            {
                return rebuild();
            }
            slot.as_ref()
                .and_then(|s| {
                    (s.epoch == epoch
                        && token_ok(&s.token, read.token.as_deref(), read.prev.as_deref())
                        && s.schema_version == read.version
                        && s.watermark <= high
                        && (s.watermark == high || low.is_some_and(|l| l <= s.watermark + 1)))
                    .then_some(CopyState::Ready {
                        pending: high - s.watermark,
                        high,
                    })
                })
                .map_or_else(rebuild, Ok)
        })
    }

    /// Bring the copy up to date, setting up the triggers and building the copy when it must.
    fn sync(
        &self,
        path: &Path,
        slot: &mut Option<Sidecar>,
        abandon: &dyn Fn() -> bool,
        gate: Option<Gate<'_>>,
        keep: Option<i64>,
    ) -> Result<Option<String>> {
        // asked again before rows are written: the permissions or the umask may have changed since the read that
        // wanted this work was judged, or another process may have left a wider file
        if gate.is_none()
            && let Some(file) = self.path()
            && !crate::copy_mode::everyone_reads(crate::copy_mode::key(file))
        {
            use crate::copy_mode::Verdict;
            match crate::copy_mode::verdict(file, path) {
                Verdict::Allowed => {}
                Verdict::Refused(why) | Verdict::Unknown(why) => {
                    return Err(Error::Open(why.into()));
                }
            }
            if crate::copy_mode::any_wider(file, &copy_files(path)) {
                *slot = None;
                discard_copy(path, self.shared.analytics.memory())?;
            }
        }
        for _ in 0..4 {
            // a background catch-up waits for SQLite's write lock only shortly, and the others as long as any write
            // does; a gated read says how long itself (`step`), from what its gate predicts it saves
            let usual = if keep.is_some() {
                KEEP_TURN
            } else {
                crate::BUSY_TIMEOUT
            };
            let mark = |prev: &str, most: Option<std::time::Duration>| {
                self.mark_token(prev, most.unwrap_or(usual))
            };
            let gave_up = &self.shared.analytics.12.gave_up;
            // the copy's lock is held: the checkpoint comes after it (`tidy`)
            let stepped = self.snapshot_ending(false, |c| {
                let state = &self.shared.analytics;
                step(c, path, slot, abandon, gate, keep, state, &mark, &|| {
                    self.watch_log()
                })
            });
            match stepped.inspect_err(|e| {
                if log_grew(e) {
                    gave_up.store(true, std::sync::atomic::Ordering::Relaxed);
                }
            })? {
                Step::Done { trim } => {
                    gave_up.store(false, std::sync::atomic::Ordering::Relaxed);
                    // a catch-up or a build, whoever asked for it: what a later write measures its backlog from
                    if let Some(side) = slot.as_ref() {
                        let at = &self.shared.analytics.11.at;
                        at.store(side.watermark, std::sync::atomic::Ordering::Relaxed);
                    }
                    // the entries the copy has taken: a failure leaves them for the next call. The copy's thread
                    // trims after its job (`tidy`). A gated read waits for the writer
                    // `READ_TRIM_WAIT` at most, and leaves the log to the thread while that has work
                    if let Some(watermark) = trim.filter(|_| !crate::copy_life::on_worker()) {
                        if gate.is_none() {
                            let _ = self.trim_log(watermark, crate::BUSY_TIMEOUT);
                        } else if !self.copy_is_building() {
                            let _ = self.trim_log(watermark, READ_TRIM_WAIT);
                        }
                    }
                    return Ok(None);
                }
                Step::Refused(why) => return Ok(Some(why)),
                Step::Setup => self.setup()?,
            }
        }
        Err(analytics_error(SCHEMA_MOVED))
    }

    /// Record a new token in SQLite's state table, with `prev` (the token of the copy that is being
    /// replaced, or empty) beside it, in one small commit of its own, and return it. It runs before
    /// the copy commits the same token, so a copy is never ahead of the file it belongs to: a kill
    /// between the two commits leaves the copy with the token that is now `prev_token`, which is
    /// still a state of its own file and is caught up. A backup of the SQLite file carries the
    /// tokens of its time; a copy that has moved on since holds a token that the backup does not
    /// have, and is rebuilt. It runs on a connection of its own (the caller holds a read
    /// transaction, maybe on the writer) and waits `wait` at most for its turn and SQLite's write lock. A gated read
    /// waits too: the copy's thread trims the log after it has freed the copy, a batch at a time.
    fn mark_token(&self, prev: &str, wait: std::time::Duration) -> Result<String> {
        let conn = self.open_beside_writer()?;
        let token: String =
            conn.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
        // behind the handle's writer, not beside it: SQLite's busy handler sleeps between its tries, so a writer that
        // takes the lock again at once starves it until "database is locked". One `wait` covers the turn and
        // SQLite's lock. No turn to be had (the time is over, or this thread's own block holds the writer): SQLite's
        // lock decides in what is left. Without readers the caller's snapshot holds the writer already
        let deadline = std::time::Instant::now() + wait;
        let _turn = if self.shared.readers.max > 0 {
            match self.writer_next(deadline) {
                Ok(lease) => Some(lease),
                Err(Error::Busy(_) | Error::Misuse(_)) => None,
                Err(e) => return Err(e),
            }
        } else {
            None
        };
        conn.busy_timeout(deadline.saturating_duration_since(std::time::Instant::now()))?;
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let out = conn.execute(
            &format!(
                "INSERT OR REPLACE INTO main.{STATE} VALUES ('token', ?1), ('prev_token', ?2)"
            ),
            [&token, prev],
        );
        match out {
            Ok(_) => conn.execute_batch("COMMIT")?,
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(e.into());
            }
        }
        Ok(token)
    }

    /// A connection of its own for a write beside the writer's, with the writer's limit on the log file: any
    /// connection that commits may be the one that restarts the log.
    fn open_beside_writer(&self) -> Result<rusqlite::Connection> {
        let sh = &*self.shared;
        let conn = crate::open_sqlite(
            &sh.target,
            true,
            false,
            sh.writer.checksums,
            sh.writer.durability,
            sh.writer.tuning,
        )?;
        if sh.writer.restricted {
            crate::defend(&conn)?;
        }
        let limit = crate::log_limit(&conn, sh.analytics.keeps_log());
        conn.execute_batch(&format!("PRAGMA journal_size_limit = {limit}"))?;
        Ok(conn)
    }

    /// Delete the log entries below `watermark`; the entry at it stays, so that the position cannot go back
    /// (`POSITION`). In batches from the oldest entry, so that the writer is held for a few ms at a time, and a trim
    /// that stops part way leaves every entry a copy at or above the last deleted one still needs; the next call takes
    /// the rest. Each batch waits `wait` at most for the writer, and for SQLite's lock.
    fn trim_log(&self, watermark: i64, wait: std::time::Duration) -> Result<()> {
        // a moment for a write that waits, here or in another process, to get in
        self.trim_log_between(watermark, wait, &|| {
            std::thread::sleep(std::time::Duration::from_millis(1));
            true
        })
    }

    /// [`Database::trim_log`], with what runs between two batches, when the writer is free; false ends the trim.
    fn trim_log_between(
        &self,
        watermark: i64,
        wait: std::time::Duration,
        between: &dyn Fn() -> bool,
    ) -> Result<()> {
        // the writer's turns that it takes are not a new call of the caller's
        crate::limits::aside(|| self.trim_batches(watermark, wait, between))
    }

    fn trim_batches(
        &self,
        watermark: i64,
        wait: std::time::Duration,
        between: &dyn Fn() -> bool,
    ) -> Result<()> {
        crate::failpoints::hit("log.mid_truncate")?;
        // not the writer's connection: `changes()` and `total_changes()` are counted per connection, and the caller
        // reads them on the writer's
        let conn = self.open_beside_writer()?;
        conn.busy_timeout(wait)?;
        let delete = format!(
            "DELETE FROM main.{LOG} WHERE seq < min(?1, (SELECT min(seq) FROM main.{LOG}) + {TRIM_BATCH})"
        );
        loop {
            // the writer's lease, so that no write of this database runs beside the DELETE
            let lease = self.writer_next(std::time::Instant::now() + wait)?;
            let gone = conn.execute(&delete, [watermark])?;
            drop(lease);
            // a gap in the numbers can make a batch short, so the count does not say whether any are left
            if gone == 0 || crate::copy_life::stopping() {
                break;
            }
            let left: bool = conn.query_row(
                &format!("SELECT EXISTS (SELECT 1 FROM main.{LOG} WHERE seq < ?1)"),
                [watermark],
                |r| r.get(0),
            )?;
            if !left {
                break;
            }
            if !between() {
                break;
            }
        }
        crate::failpoints::hit("log.after_truncate")?;
        Ok(())
    }

    /// Run `f` in one read transaction: on a reader, else (no readers) on the writer.
    pub(crate) fn snapshot<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        self.snapshot_ending(true, f)
    }

    /// [`Database::snapshot`]; without `checkpoint`, the background thread does not write the log back after it (a read
    /// may wait for what the thread does next).
    fn snapshot_ending<T>(
        &self,
        checkpoint: bool,
        f: impl FnOnce(&Connection) -> Result<T>,
    ) -> Result<T> {
        let run = |c: &Connection| -> Result<T> {
            // the two statements stay prepared: a choice opens a few snapshots (#616)
            c.conn.prepare_cached("BEGIN")?.execute([])?;
            crate::copy_life::lite_used(c.conn.get_interrupt_handle());
            let out = f(c);
            let _ = c
                .conn
                .prepare_cached("ROLLBACK")
                .and_then(|mut st| st.execute([]));
            if checkpoint && crate::copy_life::on_worker() {
                checkpoint_after_read(c, &|| false);
            }
            out
        };
        match self.reader()? {
            Some(lease) => run(&lease),
            None => self.on_writer(run),
        }
    }

    /// On the writer, in one transaction: the log and its state, and the triggers of the current
    /// schema (the old ones dropped).
    fn setup(&self) -> Result<()> {
        self.on_writer_next(|c| {
            self.in_schema_change(c, |c| {
                c.conn.execute_batch(&format!(
                    "CREATE TABLE IF NOT EXISTS main.{LOG} (seq INTEGER PRIMARY KEY AUTOINCREMENT, \
                     tbl TEXT NOT NULL, rid INTEGER NOT NULL);\
                     CREATE TABLE IF NOT EXISTS main.{STATE} (k TEXT PRIMARY KEY, v TEXT NOT NULL) WITHOUT ROWID;\
                     INSERT OR IGNORE INTO main.{STATE} VALUES ('epoch', lower(hex(randomblob(16))))"
                ))?;
                for name in capture_triggers(c)? {
                    c.conn.execute_batch(&format!("DROP TRIGGER main.{}", quote(&name)))?;
                }
                for t in tables(c)? {
                    let q = quote(&t.name);
                    let lit = t.name.replace('\'', "''");
                    let key = t.key;
                    let log = |rid: &str| format!("INSERT INTO {LOG} (tbl, rid) VALUES ('{lit}', {rid});");
                    for (suffix, event, body) in [
                        ("i", "INSERT", log(&format!("new.{key}"))),
                        ("d", "DELETE", log(&format!("old.{key}"))),
                        (
                            "u",
                            "UPDATE",
                            format!("{} {}", log(&format!("old.{key}")), {
                                // a change of the rowid itself leaves a second row to read
                                format!(
                                    "INSERT INTO {LOG} (tbl, rid) SELECT '{lit}', new.{key} WHERE new.{key} IS NOT old.{key};"
                                )
                            }),
                        ),
                    ] {
                        let name = quote(&format!("{ANALYTICS_PREFIX}{suffix}_{}", t.name));
                        c.conn.execute_batch(&format!(
                            "CREATE TRIGGER main.{name} AFTER {event} ON {q} BEGIN {body} END"
                        ))?;
                    }
                }
                // the schema version after the DDL above: a call that finds another one sets up again
                let sv: i64 = c.conn.query_row("PRAGMA schema_version", [], |r| r.get(0))?;
                c.conn.execute(
                    &format!("INSERT OR REPLACE INTO main.{STATE} VALUES ('triggers', ?1)"),
                    [sv.to_string()],
                )?;
                Ok(())
            })
        })
    }

    /// Run `body` in one write transaction (the writer's, under the write lock, so no other connection changes the schema
    /// until the commit). The log, the state and the triggers are no part of any mapping (`humemdb_` tables and this
    /// prefix are left out of it), so the programs compiled for the schema before are the programs of the schema after
    /// (#780): they are kept for the new version before the commit, so that no call sees it without them.
    fn in_schema_change<T>(
        &self,
        c: &Connection,
        body: impl FnOnce(&Connection) -> Result<T>,
    ) -> Result<T> {
        // Dropping a capture table also deletes its sqlite_stat1 rows.
        // These private tables never contribute estimates to a graph.
        use std::sync::atomic::Ordering::Relaxed;
        let analyzed = c.seen.analyzed.load(Relaxed);
        let result = crate::limits::aside(|| self.schema_change(c, body));
        c.seen.analyzed.store(analyzed, Relaxed);
        result
    }

    fn schema_change<T>(
        &self,
        c: &Connection,
        body: impl FnOnce(&Connection) -> Result<T>,
    ) -> Result<T> {
        c.conn.execute_batch("BEGIN IMMEDIATE")?;
        let was: i64 = c
            .conn
            .query_row("PRAGMA schema_version", [], |r| r.get(0))?;
        let out = body(c).and_then(|v| {
            let sv: i64 = c
                .conn
                .query_row("PRAGMA schema_version", [], |r| r.get(0))?;
            Ok((v, sv))
        });
        match out {
            Ok((v, sv)) => {
                if sv != was {
                    crate::lock(&self.shared.programs).alias(was, sv);
                }
                if let Err(e) = c.conn.execute_batch("COMMIT") {
                    if sv != was {
                        crate::lock(&self.shared.programs).forget(sv);
                    }
                    // a failed COMMIT can leave the transaction open
                    let _ = c.conn.execute_batch("ROLLBACK");
                    return Err(e.into());
                }
                if sv != was {
                    crate::lock(&self.shared.programs).moved(was);
                }
                Ok(v)
            }
            Err(e) => {
                let _ = c.conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }
}

/// No checkpoint passes a snapshot, so the log of the commits made while the copy's thread read is still there, and
/// the next commit to checkpoint would copy all of it (#846). The thread does it instead. `PASSIVE` blocks no writer
/// and no reader. A writer's automatic checkpoint holds the checkpoint lock for part of the time while the log is long,
/// and the answer is then busy: ask again at once, so that the thread has the lock before the next commit ends. Any
/// failure leaves the log to SQLite's own automatic checkpoint.
fn checkpoint_after_read(c: &Connection, cut: &dyn Fn() -> bool) {
    let deadline = std::time::Instant::now() + crate::BUSY_TIMEOUT;
    // two passes: what grew while the copy was read, then what was committed while the first pass ran
    let mut passes = 2;
    while passes > 0
        && !crate::copy_life::stopping()
        && !cut()
        && std::time::Instant::now() < deadline
    {
        // the first column is 1 when another connection holds the checkpoint lock
        match c
            .conn
            .prepare_cached("PRAGMA wal_checkpoint(PASSIVE)")
            .and_then(|mut st| st.query_row([], |r| r.get::<_, i64>(0)))
        {
            Ok(0) => passes -= 1,
            Ok(_) => std::thread::yield_now(),
            Err(_) => break,
        }
    }
}

/// The copy could not be set up, as other statements changed the schema at every try.
const SCHEMA_MOVED: &str =
    "the schema of the database kept changing while the analytical copy was set up: call again";

fn schema_moved(e: &Error) -> bool {
    e.to_string().contains(SCHEMA_MOVED)
}

/// A hash of the schema without the copy's own objects (the log, the state, the triggers) and SQLite's.
fn schema_mark(c: &Connection) -> Result<u64> {
    use std::hash::{Hash, Hasher};
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    let mut read = c
        .conn
        .prepare_cached("SELECT name, sql FROM main.sqlite_schema ORDER BY name")?;
    let mut rows = read.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(0)?;
        if name == LOG
            || name == STATE
            || name.starts_with(ANALYTICS_PREFIX)
            || name.starts_with("sqlite_")
        {
            continue;
        }
        (name, row.get::<_, Option<String>>(1)?).hash(&mut hash);
    }
    Ok(hash.finish())
}

/// The names of the triggers this module made.
fn capture_triggers(c: &Connection) -> Result<Vec<String>> {
    let mut st = c.conn.prepare(
        "SELECT name FROM main.sqlite_schema WHERE type = 'trigger' \
         AND name LIKE 'humemdb\\_analytics\\_%' ESCAPE '\\'",
    )?;
    Ok(st
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// The user's tables that the copy holds: ordinary tables with a rowid, whose names do not begin
/// with `humemdb_` (the record, the search tables, and this module's own).
fn tables(c: &Connection) -> Result<Vec<Table>> {
    let mut names = Vec::new();
    {
        let mut st = c.conn.prepare(
            "SELECT s.name FROM main.sqlite_schema s \
             JOIN temp.pragma_table_list t ON t.schema = 'main' AND t.name = s.name \
             WHERE s.type = 'table' AND s.name NOT LIKE 'sqlite\\_%' ESCAPE '\\' \
             AND s.name NOT LIKE 'humemdb\\_%' ESCAPE '\\' AND t.type = 'table' AND NOT t.wr \
             ORDER BY s.name",
        )?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            names.push(r.get::<_, String>(0)?);
        }
    }
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        // every column SQLite can select: the generated ones too, not the hidden ones of a virtual table
        let (all, columns) = {
            let mut st = c.conn.prepare(
                "SELECT name, type, hidden FROM temp.pragma_table_xinfo(?1, 'main') ORDER BY cid",
            )?;
            let found = st
                .query_map([&name], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let all: Vec<String> = found.iter().map(|f| f.0.clone()).collect();
            let kept: Vec<(String, Ty)> = found
                .into_iter()
                .filter(|f| matches!(f.2, 0 | 2 | 3))
                .map(|f| (f.0, Ty::of(&f.1)))
                .collect();
            (all, kept)
        };
        // a column named `rowid` hides it: SQLite's other names for the key are `oid` and `_rowid_`.
        // A table that hides all three has no key to address, and is not in the copy.
        let Some(key) = ["rowid", "oid", "_rowid_"]
            .into_iter()
            .find(|k| !all.iter().any(|c| c.eq_ignore_ascii_case(k)))
        else {
            continue;
        };
        let mut rid = String::from("_rid");
        while all.iter().any(|c| c.eq_ignore_ascii_case(&rid)) {
            rid.push('_');
        }
        let guarded: bool = c.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM temp.pragma_index_list(?1, 'main') WHERE \"unique\" = 1)",
            [&name],
            |r| r.get(0),
        )?;
        out.push(Table {
            name,
            key,
            rid,
            columns,
            guarded,
        });
    }
    Ok(out)
}

/// What a build copies: the rows of the tables of [`tables`], and the bytes of their values. Indexes, free
/// pages, and the tables that the copy leaves out (`WITHOUT ROWID`, the shadow tables of search,
/// HumemDB's own) are not in it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Size {
    pub(crate) tables: f64,
    pub rows: f64,
    pub bytes: f64,
}

/// A table of at most this many rows is read whole. A larger one has its range of rowids split at the middle of
/// its widest interval, this many times, with a run of this many rows read from each side of the middle.
const SAMPLE_ROWS: usize = 64;
const SAMPLE_SPLITS: usize = 16;
const SAMPLE_RUN: usize = 8;

/// Rowids between two that exist, with the rowids of a run read from each end, the end itself first. A run
/// stays inside the interval.
struct Interval {
    low: i64,
    high: i64,
    from_low: Vec<i64>,
    from_high: Vec<i64>,
}

impl Interval {
    fn width(&self) -> i128 {
        i128::from(self.high) - i128::from(self.low)
    }

    /// The share of the rowids that are taken as both runs show it, times the width, and the row at the end.
    fn rows(&self) -> f64 {
        let (mut steps, mut span) = (0usize, 0.0);
        for run in [&self.from_low, &self.from_high] {
            if let (Some(&first), Some(&last)) = (run.first(), run.last()) {
                steps += run.len() - 1;
                span += i128::from(last).abs_diff(i128::from(first)) as f64;
            }
        }
        let taken = if span > 0.0 { steps as f64 / span } else { 0.0 };
        1.0 + self.width() as f64 * taken
    }
}

/// The size of what a build would copy now, on the caller's snapshot. It is kept for the schema version and
/// until the pages in use of the file grow or shrink by about a tenth; `fresh` takes it again, for the moment
/// before a build starts, since a small table can grow a lot inside a large file.
pub(crate) fn copy_size(c: &Connection, state: &State, fresh: bool) -> Result<Size> {
    let version: i64 = row_cached(c, "PRAGMA schema_version", [], |r| r.get(0))?;
    let all: i64 = row_cached(c, "PRAGMA page_count", [], |r| r.get(0))?;
    let free: i64 = row_cached(c, "PRAGMA freelist_count", [], |r| r.get(0))?;
    let page: i64 = row_cached(c, "PRAGMA page_size", [], |r| r.get(0))?;
    let used = (all - free).max(0) as f64 * page as f64;
    let key = (version, (used.max(1.0).log2() * 8.0) as i64);
    if !fresh
        && let Some((at, size)) = *lock(&state.8)
        && at == key
    {
        return Ok(size);
    }
    let mut size = Size::default();
    for t in tables(c)? {
        let one = table_size(c, &t, used)?;
        size.tables += 1.0;
        size.rows += one.rows;
        size.bytes += one.bytes;
    }
    *lock(&state.8) = Some((key, size));
    Ok(size)
}

/// The rows and bytes of one table, from a few seeks by rowid. The range of rowids is split again and again at
/// the middle of its widest interval: what lies between the last rowid below the middle and the first one above
/// it drops out, so a gap is measured and not counted. Each interval holds as many rows as the share of rowids
/// taken in the runs at its ends says; the bytes are the rows times the average of the rows read, each once.
///
/// It can be wrong where the rowids fall in more clusters than there are splits: an interval that still spans a
/// gap counts it as rows, up to what `file` bytes could hold. Where rows differ in size between parts of the
/// table, the average is of the rows read, not of all of them.
fn table_size(c: &Connection, t: &Table, file: f64) -> Result<Size> {
    // in groups, so that a table of many columns stays within SQLite's depth of an expression
    let length = t
        .columns
        .chunks(50)
        .map(|group| {
            let each: Vec<String> = group
                .iter()
                .map(|(name, _)| format!("coalesce(octet_length({}), 0)", quote(name)))
                .collect();
            format!("({})", each.join(" + "))
        })
        .collect::<Vec<_>>()
        .join(" + ");
    let length = if length.is_empty() {
        "0".to_string()
    } else {
        length
    };
    let (key, table) = (t.key, quote(&t.name));
    let run = |order: &str| {
        c.conn.prepare(&format!(
            "SELECT {key}, {length} FROM main.{table} WHERE {key} >= ?1 AND {key} <= ?2 ORDER BY {key} {order} \
             LIMIT ?3"
        ))
    };
    let (mut up, mut down) = (run("ASC")?, run("DESC")?);
    let read = |run: &mut rusqlite::Statement<'_>,
                low: i64,
                high: i64,
                limit: usize|
     -> Result<Vec<(i64, i64)>> {
        let rows = run
            .query_map([low, high, limit as i64], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    };
    let head = read(&mut up, i64::MIN, i64::MAX, SAMPLE_ROWS + 1)?;
    if head.len() <= SAMPLE_ROWS {
        return Ok(Size {
            tables: 1.0,
            rows: head.len() as f64,
            bytes: head.iter().map(|r| r.1 as f64).sum(),
        });
    }
    let low = head[0].0;
    let high: i64 = c
        .conn
        .query_row(&format!("SELECT max({key}) FROM main.{table}"), [], |r| {
            r.get(0)
        })?;
    // the length of each row read, by its rowid
    let mut seen = std::collections::BTreeMap::new();
    let mut keys = |rows: Vec<(i64, i64)>| -> Vec<i64> {
        rows.into_iter()
            .map(|(at, length)| {
                seen.insert(at, length);
                at
            })
            .collect()
    };
    let mut intervals = vec![Interval {
        low,
        high,
        from_low: keys(read(&mut up, low, high, SAMPLE_RUN)?),
        from_high: keys(read(&mut down, low, high, SAMPLE_RUN)?),
    }];
    for _ in 0..SAMPLE_SPLITS {
        let Some(widest) = intervals.iter_mut().max_by_key(|i| i.width()) else {
            break;
        };
        if widest.width() == 0 {
            break;
        }
        // below `high`, since the width is not zero
        let middle = (i128::from(widest.low) + widest.width() / 2) as i64;
        let below = keys(read(&mut down, widest.low, middle, SAMPLE_RUN)?);
        let above = keys(read(&mut up, middle + 1, widest.high, SAMPLE_RUN)?);
        let (Some(&before), Some(&after)) = (below.first(), above.first()) else {
            break;
        };
        let mut upper = Interval {
            low: after,
            high: widest.high,
            from_low: above,
            from_high: std::mem::take(&mut widest.from_high),
        };
        upper.from_high.retain(|&at| at >= after);
        widest.high = before;
        widest.from_low.retain(|&at| at <= before);
        widest.from_high = below;
        intervals.push(upper);
    }
    let average = seen.values().map(|&v| v as f64).sum::<f64>() / seen.len().max(1) as f64;
    // a row takes a few bytes of its own beside its values; the length of a number is of its text, up to three
    // times what is stored of it
    let rows = intervals
        .iter()
        .map(Interval::rows)
        .sum::<f64>()
        .min(file / (average / 3.0 + 4.0))
        .max(SAMPLE_ROWS as f64 + 1.0);
    Ok(Size {
        tables: 1.0,
        rows,
        bytes: rows * average,
    })
}

/// Whether a copy of `rows` rows with `pending` changes to catch up is cheaper to build again (#710). The
/// tables are sized only when the catch-up costs more than a build of the rows alone would.
fn far_behind(c: &Connection, state: &State, rows: i64, pending: i64) -> Result<bool> {
    use crate::worth::cost::rebuild_is_cheaper;
    if !rebuild_is_cheaper(0.0, rows, 0.0, pending) {
        return Ok(false);
    }
    let cheaper = |fresh: bool| -> Result<bool> {
        let size = copy_size(c, state, fresh)?;
        Ok(rebuild_is_cheaper(size.tables, rows, size.bytes, pending))
    };
    // sized again before the answer is yes: a size kept from before must not throw away a copy to catch up
    Ok(cheaper(false)? && cheaper(true)?)
}

/// What the copy's log and state say, read in the caller's snapshot with statements that stay prepared (#616): the
/// router reads it on every automatic choice, so one statement for the state rows, the last log position and the
/// first one, and one for the schema version, instead of eight prepared again each time. A copy with no log or state
/// table (`present` false) has the other fields empty.
struct CopyRead {
    version: i64,
    present: bool,
    triggers: Option<String>,
    epoch: Option<String>,
    token: Option<String>,
    prev: Option<String>,
    high: i64,
    low: Option<i64>,
}

/// One row of `sql` on a statement that `rusqlite` keeps prepared on the connection (its cache holds
/// `STATEMENTS`, and a repeated text finds its statement there).
pub(crate) fn row_cached<T>(
    c: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
    f: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    c.conn.prepare_cached(sql)?.query_row(params, f)
}

/// The statement that reads the state of a copy, made once (a binding that forks makes it at load, `init_for_fork`).
pub(crate) static STATE_ROW: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let key = |k: &str| format!("(SELECT v FROM main.{STATE} WHERE k = '{k}')");
    format!(
        "SELECT {}, {}, {}, {}, {POSITION}, (SELECT min(seq) FROM main.{LOG})",
        key("triggers"),
        key("epoch"),
        key("token"),
        key("prev_token")
    )
});

fn read_copy(c: &Connection) -> Result<CopyRead> {
    let version: i64 = row_cached(c, "PRAGMA schema_version", [], |r| r.get(0))?;
    let present: i64 = row_cached(
        c,
        "SELECT count(*) FROM main.sqlite_schema WHERE name IN (?1, ?2)",
        [STATE, LOG],
        |r| r.get(0),
    )?;
    if present != 2 {
        return Ok(CopyRead {
            version,
            present: false,
            triggers: None,
            epoch: None,
            token: None,
            prev: None,
            high: 0,
            low: None,
        });
    }
    row_cached(c, STATE_ROW.as_str(), [], |r| {
        Ok(CopyRead {
            version,
            present: true,
            triggers: r.get(0)?,
            epoch: r.get(1)?,
            token: r.get(2)?,
            prev: r.get(3)?,
            high: r.get(4)?,
            low: r.get(5)?,
        })
    })
    .map_err(Into::into)
}

/// One call's work inside its read transaction: check, then catch up or rebuild.
#[allow(clippy::too_many_arguments)] // the state of one catch-up, passed down as it is
fn step(
    c: &Connection,
    path: &Path,
    slot: &mut Option<Sidecar>,
    abandon: &dyn Fn() -> bool,
    gate: Option<Gate<'_>>,
    // a background catch-up of at most this many changes (`Database::keep_up`)
    keep: Option<i64>,
    state: &State,
    // writes the token, waiting for the writer as long as `None` or the given time says
    mark: &dyn Fn(&str, Option<std::time::Duration>) -> Result<String>,
    watch: &dyn Fn() -> Result<LogWatch>,
) -> Result<Step> {
    const NEEDS_WORK: &str =
        "SQLite: the copy needs its log, its triggers or a rebuild, which a read never waits for";
    let read = read_copy(c)?;
    // before the copy's long read: the first write after it must not cut the log
    state.set_keeps_log(read.present);
    let schema_version = read.version;
    if !read.present || read.triggers.as_deref() != Some(&schema_version.to_string()) {
        return Ok(if gate.is_none() && keep.is_none() {
            Step::Setup
        } else {
            Step::Refused(NEEDS_WORK.into())
        });
    }
    let epoch = read
        .epoch
        .ok_or_else(|| analytics_error("the state of the copy has no epoch"))?;
    let (token, prev) = (read.token, read.prev);
    let (high, low) = (read.high, read.low);
    *lock(&state.6) = (schema_version, high);

    if !path.exists() {
        // deleted while open: what is open is a file nobody can see
        *slot = None;
    }
    if slot.is_none() {
        *slot = open_existing(path, false, state.memory())?;
    }
    let usable = slot.as_ref().is_some_and(|s| {
        s.epoch == epoch
            // a file with no token yet (set up before the token) has no copy that belongs to it
            && token_ok(&s.token, token.as_deref(), prev.as_deref())
            && s.schema_version == schema_version
            && s.watermark <= high
            // the log still holds every entry after the watermark
            && (s.watermark == high || low.is_some_and(|l| l <= s.watermark + 1))
    });
    // A copy so far behind that building a new one costs less than applying the log (#710) is not caught up.
    // A read never waits for the build: a gated call refuses, and `copy_pending` reports `Rebuild` for the
    // same two numbers, so the router has started the background build, which comes through here with no
    // gate and builds from this snapshot. The old copy and the log stay as they are until the new copy is
    // renamed over it, and the new copy starts at this snapshot's `high`: a change committed meanwhile is
    // in the log after it, and the next catch-up takes it.
    let usable = match slot.as_ref() {
        Some(s) if usable => !far_behind(c, state, s.rows, high - s.watermark)?,
        _ => false,
    };
    // how long a gated read waits for its token; `None` for the others
    let mut most = None;
    if let Some(gate) = gate {
        // the break-even rule on this snapshot: its count of pending changes, not the one the
        // routing read earlier
        let Some(side) = slot.as_ref().filter(|_| usable) else {
            return Ok(Step::Refused(NEEDS_WORK.into()));
        };
        match gate(high - side.watermark) {
            Ok(saving) => {
                let paused =
                    lock(&state.11.pause).is_some_and(|until| std::time::Instant::now() < until);
                most = Some(if paused {
                    std::time::Duration::ZERO
                } else {
                    saving.min(KEEP_TURN)
                });
            }
            Err(why) => return Ok(Step::Refused(why)),
        }
    }
    if let Some(most) = keep
        && !slot
            .as_ref()
            .is_some_and(|s| usable && high - s.watermark <= most)
    {
        return Ok(Step::Refused(NEEDS_WORK.into()));
    }
    // nothing to apply, and the counts agreed at this position of the log: the list of the tables, which only the
    // catch-up, the counts and a rebuild read, is not taken (#616)
    if usable
        && slot
            .as_ref()
            .is_some_and(|s| s.watermark == high && (keep.is_some() || s.counted == Some(high)))
    {
        return Ok(Step::Done {
            trim: low.is_some_and(|l| l < high).then_some(high),
        });
    }
    let tables = tables(c)?;
    let mark = |prev: &str| mark(prev, most);
    // one for this snapshot, from its first long work to its end
    let mut log = None;
    if usable {
        let side = slot.as_mut().expect("usable");
        // a catch-up of one chunk of changes is over before the log can grow much, and opens no connection for it
        if high - side.watermark > CHUNK as i64 {
            log = Some(watch()?);
        }
        // a catch-up on the thread of the background build (no gate) asks first whether the database is still in use (#748)
        if gate.is_none() && abandon() {
            return Err(analytics_error(
                "the catch-up of the copy was abandoned: the database was closed",
            ));
        }
        let (from, started) = (side.watermark, std::time::Instant::now());
        let go_on = || log.as_ref().map_or(Ok(()), LogWatch::check);
        let applied = match catch_up(c, side, &tables, high, &mark, &go_on)? {
            Caught::Nothing => false,
            Caught::Applied => true,
            // SQLite's write lock was not to be had: the copy is as it was, and a read that can
            // does not wait on it
            Caught::NoLock(e) if gate.is_some() => {
                // not after no wait at all, which would keep the pause going for as long as reads come
                if most >= Some(READ_TRIM_WAIT) {
                    *lock(&state.11.pause) = Some(std::time::Instant::now() + KEEP_PAUSE);
                }
                return Ok(Step::Refused(format!(
                    "SQLite: the write lock for the copy's token was busy ({e})"
                )));
            }
            Caught::NoLock(e) => return Err(e),
        };
        if applied {
            let at = if crate::copy_life::on_worker() { 4 } else { 1 };
            let took = started.elapsed().as_nanos() as u64;
            state.10.add(at, 1);
            state.10.add(at + 1, took);
            state.10.add(at + 2, (high - from) as u64);
            state.11.base.add(took as f64, side.rows, high - from);
        }
        // The counts are taken again only when the log has moved since they last agreed. A program
        // that replaces rows without `recursive_triggers` removes a row that no trigger logs, but
        // the insert (or update) of the same statement is logged, in the same commit, so such a
        // change always moves `high`. `high` is read in this snapshot, as the counts are, and the
        // copy is at `high` after the catch-up, so equal positions mean no commit changed a row
        // between the two snapshots. The first call on a copy has `counted == None` and counts.
        let skip = side.counted == Some(high);
        // a read that counts says nothing of what DuckDB takes for its statement, though nothing waited for it
        if gate.is_some()
            && side.counted.is_none()
            && crate::routing::peek_note() == Some(crate::routing::Note::DuckClean)
        {
            crate::routing::note(None);
        }
        if skip || counts_agree(c, side, &tables, &state.5)? {
            side.counted = Some(high);
            // entries at or below the watermark that are still there (a trim that failed before)
            // are taken again; a log that is already clear is not written
            return Ok(Step::Done {
                trim: (applied || low.is_some_and(|l| l < high)).then_some(high),
            });
        }
    }
    if gate.is_some() || keep.is_some() {
        // the catch-up left the copy and SQLite disagreeing: a rebuild is due, and neither a read nor a background
        // catch-up waits for one. Mark the copy so that `copy_pending` reports `Rebuild` and the router starts a build.
        if let Some(side) = slot.as_mut() {
            side.schema_version = -1;
        }
        return Ok(Step::Refused(NEEDS_WORK.into()));
    }
    let started = std::time::Instant::now();
    let log = match log {
        Some(log) => log,
        None => watch()?,
    };
    let go_on = || {
        if abandon() {
            return Err(analytics_error(
                "the build of the copy was abandoned: the database was closed",
            ));
        }
        log.check()
    };
    rebuild(
        c,
        path,
        slot,
        &tables,
        &epoch,
        schema_version,
        high,
        &go_on,
        &mark,
        state.memory(),
    )?;
    state.10.add(7, started.elapsed().as_nanos() as u64);
    Ok(Step::Done { trim: Some(high) })
}

/// The error for a file at the copy's path that this code cannot show to be its own.
fn not_ours(path: &Path, why: &str) -> Error {
    Error::Open(crate::Message::with_fix(
        format!(
            "{} exists and is not an analytical copy that HumemDB made ({why}): HumemDB leaves it as it is. \
         ",
            path.display()
        ),
        "Move or delete it, and the next analytical call builds the copy there",
    ))
}

/// Open the copy that is on disk. `None` when there is none, or when it is a copy of this code
/// with another format, which is deleted (it is derived). A file that is not shown to be a copy of
/// this code (it does not open as DuckDB, or has no format row in `humemdb_analytics.meta`) is an
/// error and stays untouched, as does a copy that another process holds ([`Error::Busy`]).
///
/// `locked` says that the caller holds the lock file of the copy. A copy with another format is
/// removed only under that lock, and its format is read again under it: another process may have
/// published the new copy between the first look and the removal, and that file must stay. Without
/// the lock, the call takes it without waiting ([`Error::Busy`] when another process holds it).
fn open_existing(path: &Path, locked: bool, memory: Option<u64>) -> Result<Option<Sidecar>> {
    if !path.exists() {
        return Ok(None);
    }
    let open = |read_only: bool| match Duck::open(Some(path), read_only, memory) {
        Ok(d) => Ok(d),
        Err(e) => {
            let text = e.to_string();
            Err(if text.contains("lock") {
                Error::Busy(format!(
                    "another process has the analytical copy open ({text}): DuckDB lets one process open a file"
                ).into())
            } else {
                not_ours(path, &text)
            })
        }
    };
    let meta = |duck: &Duck, k: &str| -> Option<String> {
        duck.query_row(&format!("SELECT v FROM {META} WHERE k = ?"), [k], |r| {
            r.get(0)
        })
        .ok()
    };
    // looked at read only first: opening a file for writing replays and checkpoints its log, which
    // changes a file that may not be ours
    let probe = open(true)?;
    let shown = meta(&probe, "format").is_some();
    drop(probe);
    if !shown {
        return Err(not_ours(path, "it has no format row"));
    }
    let duck = open(false)?;
    let Some(format) = meta(&duck, "format") else {
        return Err(not_ours(path, "it has no format row"));
    };
    let read = (|| {
        if format != FORMAT {
            return None;
        }
        Some((
            meta(&duck, "epoch")?,
            meta(&duck, "schema_version")?.parse().ok()?,
            meta(&duck, "watermark")?.parse().ok()?,
            meta(&duck, "token")?,
            meta(&duck, "signed_zero")?.parse().ok()?,
        ))
    })();
    match read {
        Some((epoch, schema_version, watermark, token, signed_zero)) => Ok(Some(Sidecar {
            signed_zero,
            epoch,
            schema_version,
            watermark,
            token,
            counted: None,
            rows: copy_rows_total(&duck),
            duck,
        })),
        None => {
            // its own, by the format row: another version, or one that did not finish
            drop(duck);
            #[cfg(test)]
            tests::before_stale_removal(path);
            if locked {
                remove_copy(path);
                return Ok(None);
            }
            let _lock = lock_file(path)?;
            open_existing(path, true, memory)
        }
    }
}

/// Whether a copy with the token `copy` belongs to a file whose state table holds `token` and
/// `prev`: the token of the copy's present state, or the one before it (the copy had not yet
/// committed what the file recorded; see `mark_token`). An empty `prev` is none.
fn token_ok(copy: &str, token: Option<&str>, prev: Option<&str>) -> bool {
    token == Some(copy) || prev.is_some_and(|p| !p.is_empty() && p == copy)
}

/// What `catch_up` did.
enum Caught {
    Nothing,
    Applied,
    /// The token could not be written to SQLite; the copy is as it was.
    NoLock(Error),
}

/// Apply the log entries after the watermark, up to `high`.
fn catch_up(
    c: &Connection,
    side: &mut Sidecar,
    tables: &[Table],
    high: i64,
    mark: &dyn Fn(&str) -> Result<String>,
    go_on: &dyn Fn() -> Result<()>,
) -> Result<Caught> {
    if side.watermark == high {
        return Ok(Caught::Nothing);
    }
    let from = side.watermark;
    // the window of the log, read once: the changed rowids of each table, each once
    let mut changed: std::collections::BTreeMap<String, Vec<i64>> =
        std::collections::BTreeMap::new();
    {
        let mut st = c.conn.prepare(&format!(
            "SELECT tbl, rid FROM main.{LOG} WHERE seq > ?1 AND seq <= ?2"
        ))?;
        let mut rows = st.query([from, high])?;
        while let Some(r) = rows.next()? {
            changed.entry(r.get(0)?).or_default().push(r.get(1)?);
        }
    }
    for rids in changed.values_mut() {
        rids.sort_unstable();
        rids.dedup();
    }
    // SQLite first: its new token is there before the copy holds it
    let token = match mark(&side.token) {
        Ok(t) => t,
        Err(e) => return Ok(Caught::NoLock(e)),
    };
    side.duck.execute_batch("BEGIN").map_err(duck_error)?;
    let mut signed_zero = false;
    let out = (|| -> Result<()> {
        for (name, rids) in &changed {
            // a table that is gone: the schema version would have changed
            let Some(t) = tables.iter().find(|t| &t.name == name) else {
                continue;
            };
            delete_rids(&side.duck, t, rids)?;
            // the rows again from SQLite, the rowids the window named and no more
            for chunk in rids.chunks(CHUNK) {
                let list: Vec<String> = chunk.iter().map(i64::to_string).collect();
                let filter = format!("AND {} IN ({})", t.key, list.join(", "));
                signed_zero |= copy_rows(c, &side.duck, t, &filter, go_on)?;
            }
        }
        if signed_zero && !side.signed_zero {
            side.duck
                .execute(
                    &format!("UPDATE {META} SET v = 'true' WHERE k = 'signed_zero'"),
                    [],
                )
                .map_err(duck_error)?;
        }
        crate::failpoints::hit("consumer.mid_apply")?;
        side.duck
            .execute(
                &format!("UPDATE {META} SET v = ? WHERE k = 'watermark'"),
                [high.to_string()],
            )
            .map_err(duck_error)?;
        side.duck
            .execute(
                &format!("UPDATE {META} SET v = ? WHERE k = 'token'"),
                [&token],
            )
            .map_err(duck_error)?;
        crate::failpoints::hit("consumer.before_commit")?;
        Ok(())
    })();
    match out {
        Ok(()) => {
            side.duck.execute_batch("COMMIT").map_err(duck_error)?;
            side.watermark = high;
            side.token = token;
            side.signed_zero |= signed_zero;
            side.rows = copy_rows_total(&side.duck);
            crate::failpoints::hit("consumer.after_apply")?;
            Ok(Caught::Applied)
        }
        Err(e) => {
            let _ = side.duck.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// Delete from the copy the rows of `t` whose rowid is in `rids` (sorted, each once): the old versions of the rows that
/// the log names, which are then read again from SQLite (#759).
///
/// A rowid that was changed is mostly one of a few runs of consecutive rowids (rows appended, a block updated), and
/// a few runs are a few ranges, which DuckDB prunes by the zone maps of the column instead of joining (at 1,000,000 rows 10,000
/// rows in one run took 2.6 ms and in 8 runs 17 ms; the `OR` of ranges is slower than the table from about 8 runs). More runs go
/// through a temporary table filled by the appender (a text of 10,000 `VALUES` tuples cost more to parse than the
/// delete cost to run) and a semi join. Both delete exactly the rows whose rowid is listed.
fn delete_rids(duck: &duckdb::Connection, t: &Table, rids: &[i64]) -> Result<()> {
    let (table, col) = (quote(&t.name), quote(&t.rid));
    let runs = runs(rids);
    if runs.len() <= RANGE_RUNS {
        let any: Vec<String> = runs
            .iter()
            .map(|&(a, b)| {
                if a == b {
                    format!("{col} = {a}")
                } else {
                    format!("{col} BETWEEN {a} AND {b}")
                }
            })
            .collect();
        return duck
            .execute_batch(&format!(
                "DELETE FROM hdb.{table} WHERE {}",
                any.join(" OR ")
            ))
            .map_err(duck_error);
    }
    duck.execute_batch(&format!("CREATE OR REPLACE TEMP TABLE {RIDS} (rid BIGINT)"))
        .map_err(duck_error)?;
    {
        let mut app = duck
            .appender_to_catalog_and_db(RIDS, "temp", "main")
            .map_err(duck_error)?;
        for r in rids {
            app.append_row([*r]).map_err(duck_error)?;
        }
        app.flush().map_err(duck_error)?;
    }
    duck.execute_batch(&format!(
        "DELETE FROM hdb.{table} WHERE {col} IN (SELECT rid FROM {RIDS})"
    ))
    .map_err(duck_error)
}

/// The runs of consecutive values of a sorted list, each once, as `(first, last)`.
fn runs(sorted: &[i64]) -> Vec<(i64, i64)> {
    let mut out: Vec<(i64, i64)> = Vec::new();
    for &r in sorted {
        match out.last_mut() {
            Some(last) if last.1.checked_add(1) == Some(r) => last.1 = r,
            _ => out.push((r, r)),
        }
    }
    out
}

/// The rows of all the tables of the copy by DuckDB's own estimate (metadata, no scan); 0 when it cannot say.
fn copy_rows_total(duck: &duckdb::Connection) -> i64 {
    duck.query_row(
        "SELECT coalesce(sum(estimated_size), 0)::BIGINT FROM duckdb_tables() WHERE schema_name = 'hdb'",
        [],
        |r| r.get(0),
    )
    .unwrap_or(0)
}

/// Whether each guarded table has as many rows in the copy as in SQLite.
fn counts_agree(
    c: &Connection,
    side: &mut Sidecar,
    tables: &[Table],
    counts: &std::sync::atomic::AtomicUsize,
) -> Result<bool> {
    counts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    side.counted = None;
    for t in tables.iter().filter(|t| t.guarded) {
        let count = |hint: &str| {
            c.conn.query_row(
                &format!("SELECT count(*) FROM main.{}{hint}", quote(&t.name)),
                [],
                |r| r.get::<_, i64>(0),
            )
        };
        // SQLite counts by an index even when another program's collation, which is not here, orders it
        // (#959): the table itself then
        let in_sqlite = match count("") {
            Err(e) if e.to_string().contains("no such collation sequence") => {
                count(" NOT INDEXED")?
            }
            n => n?,
        };
        let in_duck: i64 = side
            .duck
            .query_row(
                &format!("SELECT count(*) FROM hdb.{}", quote(&t.name)),
                [],
                |r| r.get(0),
            )
            .map_err(duck_error)?;
        if in_sqlite != in_duck {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Read `t`'s rows that `filter` selects from SQLite, a page at a time, and append them to the copy. This is the only
/// way a row gets into the copy. Whether some REAL among them [`can_sign_a_zero`].
fn copy_rows(
    c: &Connection,
    duck: &duckdb::Connection,
    t: &Table,
    filter: &str,
    // asked before each page: an error ends the copying
    go_on: &dyn Fn() -> Result<()>,
) -> Result<bool> {
    let mut st = c.conn.prepare(&t.select(filter))?;
    let mut app = duck.appender_to_db(&t.name, "hdb").map_err(duck_error)?;
    // `>=` from the smallest rowid there is, then past the last one read
    let (mut next, mut signed_zero) = (Some(i64::MIN), false);
    while let Some(from) = next {
        go_on()?;
        let mut rows = st.query([from])?;
        let mut page: i64 = 0;
        let mut last = from;
        while let Some(r) = rows.next()? {
            last = r.get(0)?;
            let mut cells = Vec::with_capacity(t.columns.len() + 1);
            cells.push(D::BigInt(last));
            for (i, (col, ty)) in t.columns.iter().enumerate() {
                let v = r.get_ref(i + 1)?;
                signed_zero |= matches!(v, ValueRef::Real(f) if can_sign_a_zero(f));
                cells.push(convert(v, *ty, &t.name, col)?);
            }
            app.append_row(appender_params_from_iter(cells))
                .map_err(duck_error)?;
            page += 1;
        }
        next = if page < PAGE {
            None
        } else {
            last.checked_add(1)
        };
    }
    app.flush().map_err(duck_error)?;
    Ok(signed_zero)
}

fn convert(v: ValueRef<'_>, ty: Ty, table: &str, column: &str) -> Result<D> {
    let wrong = |what: &str| {
        analytics_error(format!(
            "{table}.{column} is declared for {} but holds {what}, which the analytical copy cannot keep in \
             that column: declare the column with a type that fits what it holds, or without one",
            ty.duck()
        ))
    };
    Ok(match (v, ty) {
        (ValueRef::Null, _) => D::Null,
        (ValueRef::Integer(i), Ty::Int) => D::BigInt(i),
        (ValueRef::Integer(i), Ty::Real) => {
            // a DOUBLE holds an integer exactly up to 2^53: a larger one that rounds is refused
            let f = i as f64;
            if f as i128 != i128::from(i) {
                return Err(wrong("an integer that a DOUBLE does not hold exactly"));
            }
            D::Double(f)
        }
        (ValueRef::Integer(i), Ty::Text) => D::Text(i.to_string()),
        (ValueRef::Real(f), Ty::Real) => D::Double(f),
        (ValueRef::Real(f), Ty::Text) => D::Text(f.to_string()),
        (ValueRef::Text(t), Ty::Text | Ty::Date) => match std::str::from_utf8(t) {
            Ok(t) => D::Text(t.to_owned()),
            // lossy conversion would make two different values equal
            Err(_) => return Err(wrong("text that is not valid UTF-8")),
        },
        (ValueRef::Blob(b), Ty::Blob) => D::Blob(b.to_vec()),
        // SQLite keeps a blob in a TEXT column as a blob: as text it would equal the text 'a' for x'61'
        (ValueRef::Blob(_), Ty::Text) => return Err(wrong("a blob in a text column")),
        (ValueRef::Integer(_), _) => return Err(wrong("an integer")),
        (ValueRef::Real(_), _) => return Err(wrong("a real number")),
        (ValueRef::Text(_), _) => return Err(wrong("text")),
        (ValueRef::Blob(_), _) => return Err(wrong("a blob")),
    })
}

/// The lock file of the copy: whoever holds it builds and publishes, and nobody else does. A second
/// process gets [`Error::Busy`] and touches nothing. The file stays on disk, empty.
fn lock_file(path: &Path) -> Result<File> {
    let lock = with_suffix(path, ".lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock)
        .map_err(|e| Error::Open(format!("{}: {e}", lock.display()).into()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::Busy(crate::Message::with_fix(
            format!(
                "another process is building the analytical copy ({} is locked): ",
                lock.display()
            ),
            "call again",
        ))),
        Err(TryLockError::Error(e)) => Err(Error::Open(format!("{}: {e}", lock.display()).into())),
    }
}

/// Build the copy from nothing in `<path>.building`, as of the snapshot, and rename it over the old
/// one, holding the lock file from the first check to the publication.
#[allow(clippy::too_many_arguments)] // the state of one build, passed down as it is
fn rebuild(
    c: &Connection,
    path: &Path,
    slot: &mut Option<Sidecar>,
    tables: &[Table],
    epoch: &str,
    schema_version: i64,
    high: i64,
    go_on: &dyn Fn() -> Result<()>,
    mark: &dyn Fn(&str) -> Result<String>,
    memory: Option<u64>,
) -> Result<()> {
    // close and drop what is open, so that nothing of this process holds the old file
    *slot = None;
    let _lock = lock_file(path)?;
    let new = with_suffix(path, ".building");
    // under the lock a staging file is left over from a build that died: it goes if it is a copy of
    // this code, and anything else stops the call
    let staged_wal = duck_beside(&new, ".wal");
    if open_existing(&new, true, memory)?.is_none() && staged_wal.exists() {
        // a log beside a staging file that is not there is not shown to be ours
        return Err(not_ours(
            &staged_wal,
            "no staging file of this code goes with it",
        ));
    }
    // the staging file is shown to be ours (or absent), and so is its log
    remove_copy(&new);
    // a staging file of this build that is left unfinished (an error, or a stop when the database closes or the
    // process ends, #777) goes now: before its format row it is not shown to be ours, and the next build would refuse it
    let making = with_suffix(path, ".making");
    let staged = (|| -> Result<(String, bool)> {
        let mut signed_zero = false;
        // The mark is written in a file under a name that only this code uses, and the file takes the staging name after
        // it: a file under the staging name always shows itself to be ours, and one under the private name, left by a
        // process that died between creating it and writing the mark, is ours by that name and goes here (#787).
        remove_copy(&making);
        {
            let first = open_duck(&making, memory).map_err(duck_error)?;
            crate::failpoints::hit("rebuild.after_create")?;
            first
                .execute_batch(&format!(
                    "CREATE SCHEMA humemdb_analytics; CREATE TABLE {META} (k VARCHAR, v VARCHAR); \
                     INSERT INTO {META} VALUES ('format', 'building'); CREATE SCHEMA hdb; CHECKPOINT"
                ))
                .map_err(duck_error)?;
        }
        std::fs::rename(&making, &new)
            .map_err(|e| Error::Open(format!("the analytical copy: {e}").into()))?;
        let duck = open_duck(&new, memory).map_err(duck_error)?;
        for t in tables {
            let defs: Vec<String> = t
                .columns
                .iter()
                .map(|(n, ty)| format!("{} {}", quote(n), ty.duck()))
                .collect();
            let names: Vec<String> = t.columns.iter().map(|(n, _)| quote(n)).collect();
            duck.execute_batch(&format!(
                "CREATE TABLE hdb.{q} ({rid} BIGINT{comma}{}); CREATE VIEW {q} AS SELECT {} FROM hdb.{q}",
                defs.join(", "),
                names.join(", "),
                q = quote(&t.name),
                rid = quote(&t.rid),
                comma = if defs.is_empty() { "" } else { ", " },
            ))
            .map_err(duck_error)?;
            signed_zero |= copy_rows(c, &duck, t, "", go_on)?;
            crate::failpoints::hit("rebuild.mid")?;
        }
        // SQLite's new token first, with no earlier one beside it: the copy that is replaced is
        // not shown to belong to this file, so a kill before the swap must not keep it
        let token = mark("")?;
        // the format row last: before it, the file is a build that did not finish
        duck.execute_batch(&format!(
            "BEGIN; DELETE FROM {META}; INSERT INTO {META} VALUES ('epoch', '{}'), ('schema_version', '{schema_version}'), \
             ('watermark', '{high}'), ('token', '{token}'), ('signed_zero', '{signed_zero}'), ('format', '{FORMAT}'); COMMIT",
            epoch.replace('\'', "''")
        ))
        .map_err(duck_error)?;
        duck.execute_batch("CHECKPOINT").map_err(duck_error)?;
        Ok((token, signed_zero))
    })();
    let (token, signed_zero) = match staged {
        Ok(staged) => staged,
        Err(e) => {
            remove_copy(&making);
            remove_copy(&new);
            return Err(e);
        }
    };
    crate::failpoints::hit("rebuild.before_publish")?;
    // an old copy of this code goes; a file that is not ours stops the call
    if let Some(old) = open_existing(path, true, memory)? {
        drop(old);
        remove_copy(path);
    }
    // a log of the copy that was deleted (a kill inside a catch-up leaves one) would be replayed onto the new file
    remove_logs(path);
    crate::failpoints::hit("rebuild.swap")?;
    std::fs::rename(&new, path)
        .map_err(|e| Error::Open(format!("the analytical copy: {e}").into()))?;
    crate::failpoints::hit("rebuild.after_swap")?;
    remove_logs(&new);
    let duck = open_duck(path, memory).map_err(duck_error)?;
    *slot = Some(Sidecar {
        epoch: epoch.to_owned(),
        schema_version,
        watermark: high,
        token,
        // built from this snapshot of SQLite: its rows are the copy's rows
        counted: Some(high),
        rows: copy_rows_total(&duck),
        signed_zero,
        duck,
    });
    Ok(())
}

/// `zero_gives_up`: give up on a zero of a REAL, as an exact aggregate that cannot prove SQLite's bits does (#1407).
fn run_duck(
    duck: &duckdb::Connection,
    sql: &str,
    params: &[Value],
    zero_gives_up: bool,
) -> Result<Rows> {
    let bound = params
        .iter()
        .map(|p| {
            Ok(match p {
                Value::Null => D::Null,
                Value::Boolean(b) => D::Boolean(*b),
                Value::Integer(i) => D::BigInt(*i),
                Value::Real(f) => D::Double(*f),
                Value::Text(s) | Value::Date(s) | Value::DateTime(s) => D::Text(s.clone()),
                Value::Blob(b) => D::Blob(b.clone()),
                _ => {
                    return Err(Error::Misuse(
                        "a list, map, or entity is not a parameter of an analytical query".into(),
                    ));
                }
            })
        })
        .collect::<Result<Vec<_>>>()?;
    // SQLite sorts NULL as the smallest value (first in ASC, last in DESC); DuckDB puts it last by default
    duck.execute_batch("SET default_null_order = 'nulls_first_on_asc_last_on_desc'")
        .map_err(duck_error)?;
    // a read only transaction: the one statement cannot write the copy, whatever it says
    duck.execute_batch("BEGIN TRANSACTION READ ONLY")
        .map_err(duck_error)?;
    let out = (|| {
        let mut st = duck.prepare(sql).map_err(duck_error)?;
        let mut rs = st.query(params_from_iter(bound)).map_err(duck_error)?;
        let columns = rs.as_ref().map(|s| s.column_names()).unwrap_or_default();
        let width = columns.len();
        let mut out = Rows::with_columns(columns.into());
        while let Some(row) = rs.next().map_err(duck_error)? {
            let mut zero = false;
            for i in 0..width {
                let v: D = row.get(i).map_err(duck_error)?;
                let v = from_duck(v);
                zero |= matches!(v, Value::Real(z) if z == 0.0);
                out.push_value(v)?;
            }
            // a row past the limit of the result is not part of the answer
            if !out.end_row()? {
                break;
            }
            if zero && zero_gives_up {
                return Err(Error::Statement {
                    code: "DuckDB".into(),
                    message: format!(
                        "{}a zero of a REAL, whose sign SQLite takes from the order of its scan",
                        crate::exact_sum::GAVE_UP
                    ),
                });
            }
        }
        Ok(out)
    })();
    let _ = duck.execute_batch("ROLLBACK");
    out
}

fn from_duck(v: D) -> Value {
    match v {
        D::Null => Value::Null,
        D::Boolean(b) => Value::Boolean(b),
        D::TinyInt(i) => Value::Integer(i.into()),
        D::SmallInt(i) => Value::Integer(i.into()),
        D::Int(i) => Value::Integer(i.into()),
        D::BigInt(i) => Value::Integer(i),
        D::UTinyInt(i) => Value::Integer(i.into()),
        D::USmallInt(i) => Value::Integer(i.into()),
        D::UInt(i) => Value::Integer(i.into()),
        D::UBigInt(i) => i64::try_from(i).map_or(Value::Real(i as f64), Value::Integer),
        D::HugeInt(i) => i64::try_from(i).map_or(Value::Real(i as f64), Value::Integer),
        D::UHugeInt(i) => i64::try_from(i).map_or(Value::Real(i as f64), Value::Integer),
        D::Float(f) => Value::Real(f.into()),
        D::Double(f) => Value::Real(f),
        D::Decimal(d) => d.to_string().parse().map_or(Value::Null, Value::Real),
        D::Text(s) | D::Enum(s) => Value::Text(s),
        D::Blob(b) | D::Geometry(b) => Value::Blob(b),
        D::Date32(days) => Value::Date(civil(i64::from(days))),
        D::Timestamp(unit, t) => {
            let micros = match unit {
                TimeUnit::Second => t.saturating_mul(1_000_000),
                TimeUnit::Millisecond => t.saturating_mul(1_000),
                TimeUnit::Microsecond => t,
                TimeUnit::Nanosecond => t / 1_000,
            };
            let (days, rest) = (
                micros.div_euclid(86_400_000_000),
                micros.rem_euclid(86_400_000_000),
            );
            let (s, us) = (rest / 1_000_000, rest % 1_000_000);
            let (h, m, s) = (s / 3600, s / 60 % 60, s % 60);
            let fraction = if us == 0 {
                String::new()
            } else {
                format!(".{us:06}")
            };
            Value::DateTime(format!("{}T{h:02}:{m:02}:{s:02}{fraction}", civil(days)))
        }
        D::List(vs) | D::Array(vs) => Value::List(vs.into_iter().map(from_duck).collect()),
        D::Union(v) => from_duck(*v),
        other => Value::Text(format!("{other:?}")),
    }
}

/// `YYYY-MM-DD` of a number of days since 1970-01-01 (the proleptic Gregorian calendar).
fn civil(days: i64) -> String {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::{
        CopyState, Gate, Gated, KEEP_TURN, LOG, Size, Started, TRIM_BATCH, Work, civil, copy_size,
        statement_count, surely_one_statement,
    };
    use crate::{Database, Value};
    use std::cell::RefCell;
    use std::path::Path;

    type Hook = Box<dyn FnOnce(&Path)>;

    thread_local! {
        static BEFORE_STALE_REMOVAL: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    #[test]
    fn a_read_after_each_write_does_not_wait_for_a_slow_disk() {
        // shadow mode tries the copy for every read, whatever it costs
        if crate::routing::shadow_mode() {
            return;
        }
        let dir = std::env::temp_dir().join(format!("humemdb-slow-disk-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = crate::Database::open(dir.join("w.db")).unwrap();
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, y INTEGER, x REAL);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 100000)
             INSERT INTO t SELECT i, i % 30, i * 0.1 FROM s",
        )
        .unwrap();
        db.query_on("SELECT count(*) FROM t", &[], crate::Engine::DuckDb)
            .unwrap();
        let ask = |sql: &str| {
            db.execute("INSERT INTO t (y, x) VALUES (1, 1.0)", &[])
                .unwrap();
            db.query_routed(sql, &[]).unwrap()
        };
        // 100,000 rows are 45 ms on SQLite by the plan: the first read of a shape waits for one change
        let first = ask("SELECT y, sum(x) FROM t GROUP BY y");
        assert_eq!(first.engine, crate::Engine::DuckDb, "{}", first.reason);
        let own = db.copy_work().read_catch_ups;
        assert!(own > 0);
        // the last two catch-ups took 100 ms for the disk alone: other shapes do not wait
        for _ in 0..2 {
            db.shared.analytics.11.base.add(1e8, 0, 1);
        }
        for f in ["min", "max"] {
            let read = ask(&format!("SELECT y, {f}(x) FROM t GROUP BY y"));
            assert_eq!(read.engine, crate::Engine::Sqlite, "{}", read.reason);
        }
        assert_eq!(db.copy_work().read_catch_ups, own);
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    // a build that is asked while the thread catches the copy up is not taken for that catch-up: it is done after it
    #[test]
    fn a_build_asked_during_a_background_catch_up_is_done_after_it() {
        let dir = std::env::temp_dir().join(format!("humemdb-941-next-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("a.db")).unwrap();
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER); INSERT INTO t VALUES (1, 1)",
        )
        .unwrap();
        db.query_on("SELECT sum(x) FROM t", &[], crate::Engine::DuckDb)
            .unwrap();
        db.execute("UPDATE t SET x = 2", &[]).unwrap();
        let probe = db.copy_build_probe();
        probe.hold_at_catch_up();
        assert!(matches!(
            db.start_work(Work::KeepUp, 0, None),
            Started::Building
        ));
        probe.wait_parked();
        // the copy is due for a rebuild from here on
        db.execute_batch("ALTER TABLE t ADD COLUMN y INTEGER")
            .unwrap();
        assert!(matches!(db.start_build(0), Started::Building));
        probe.release();
        let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while db.copy_is_building() {
            assert!(std::time::Instant::now() < until, "the work does not end");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(matches!(
            db.copy_pending().unwrap(),
            CopyState::Ready { .. }
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    const TOTALS: &str = "SELECT count(*), max(x), max(body) FROM t";

    /// A table of three pages of the copy, no copy yet, and a log that may grow by `most` bytes while the copy is read.
    fn long_to_copy(name: &str, most: u64) -> (Database, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("humemdb-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("a.db")).unwrap();
        db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER, body TEXT)")
            .unwrap();
        append(&db, 120_000);
        let bound = &db.shared.analytics.12;
        bound.most.store(most, std::sync::atomic::Ordering::Relaxed);
        (db, dir)
    }

    fn append(db: &Database, rows: u64) {
        db.execute(
            &format!(
                "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < {rows}) \
                 INSERT INTO t (x, body) SELECT n, printf('a note about row %d of the table', n) FROM c"
            ),
            &[],
        )
        .unwrap();
    }

    fn work_ends(db: &Database) {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while db.copy_is_building() {
            assert!(std::time::Instant::now() < until, "the work does not end");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// Whether the whole log can be copied and cut off now: not while any connection holds an old snapshot.
    fn log_empties(file: &Path) -> bool {
        let other = rusqlite::Connection::open(file).unwrap();
        other.busy_timeout(std::time::Duration::ZERO).unwrap();
        let busy: i64 = other
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
            .unwrap();
        busy == 0
    }

    fn duck_agrees(db: &Database) {
        let lite = db.query_on(TOTALS, &[], crate::Engine::Sqlite).unwrap();
        let duck = db.query_on(TOTALS, &[], crate::Engine::DuckDb).unwrap();
        assert_eq!(duck.engine, crate::Engine::DuckDb, "{}", duck.reason);
        assert_eq!(duck.rows, lite.rows);
    }

    // #1039: no checkpoint passes the snapshot of a build, so a build that the writes outrun gives it up
    #[test]
    fn a_build_gives_up_when_the_log_grows_past_its_limit_and_the_next_one_succeeds() {
        // it asserts the automatic rule, which the shadow mode replaces
        if crate::routing::shadow_mode() {
            return;
        }
        let (db, dir) = long_to_copy("1039-build", 1 << 20);
        let file = dir.join("a.db");
        let probe = db.copy_build_probe();
        probe.hold_at_second_page();
        assert!(matches!(db.start_build(0), Started::Building));
        probe.wait_parked();
        for _ in 0..4 {
            append(&db, 10_000);
        }
        assert!(!log_empties(&file), "the build holds its snapshot");
        let during = db.query_routed(TOTALS, &[]).unwrap();
        assert_eq!(during.engine, crate::Engine::Sqlite, "{}", during.reason);
        probe.release();
        work_ends(&db);
        assert!(db.copy_gave_up_for_log());
        // no page was copied after the one it was held at
        assert_eq!(probe.page_starts(), 2);
        assert!(!super::sidecar_path(&file).exists());
        assert!(!super::with_suffix(&super::sidecar_path(&file), ".building").exists());
        // no failure that stops the next try, and the start stays counted as unused: the next one waits longer
        assert!(db.build_failure(None).is_none());
        assert_eq!(db.route_unrepaid(), 1);
        db.set_route_observing(false);
        let after = db.query_routed(TOTALS, &[]).unwrap();
        assert_eq!(after.engine, crate::Engine::Sqlite);
        assert!(after.reason.contains("gave up"), "{}", after.reason);
        let lite = db.query_on(TOTALS, &[], crate::Engine::Sqlite).unwrap();
        assert_eq!(after.rows, lite.rows);
        work_ends(&db);
        assert!(log_empties(&file), "nothing holds a snapshot");
        // the writes have stopped
        assert!(matches!(db.start_build(0), Started::Building));
        work_ends(&db);
        assert!(!db.copy_gave_up_for_log());
        assert!(matches!(
            db.copy_pending().unwrap(),
            CopyState::Ready { .. }
        ));
        duck_agrees(&db);
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_build_beside_little_writing_is_not_disturbed() {
        let (db, dir) = long_to_copy("1039-little", 1 << 20);
        let probe = db.copy_build_probe();
        probe.hold_at_second_page();
        assert!(matches!(db.start_build(0), Started::Building));
        probe.wait_parked();
        append(&db, 10);
        probe.release();
        work_ends(&db);
        assert!(!db.copy_gave_up_for_log());
        assert!(db.build_failure(None).is_none());
        assert!(matches!(
            db.copy_pending().unwrap(),
            CopyState::Ready { .. }
        ));
        duck_agrees(&db);
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_background_catch_up_gives_up_when_the_log_grows_past_its_limit() {
        let (db, dir) = long_to_copy("1039-catch-up", 64 << 10);
        let file = dir.join("a.db");
        duck_agrees(&db);
        append(&db, 3_000);
        let probe = db.copy_build_probe();
        probe.hold_at_catch_up();
        assert!(matches!(
            db.start_work(Work::KeepUp, 0, None),
            Started::Building
        ));
        probe.wait_parked();
        // few enough rows that the copy is still caught up, not built anew
        for _ in 0..4 {
            append(&db, 1_000);
        }
        probe.release();
        work_ends(&db);
        assert!(db.copy_gave_up_for_log());
        assert!(db.build_failure(None).is_none());
        assert!(log_empties(&file), "nothing holds a snapshot");
        // the copy is as it was, and takes all the changes now that the writes have stopped
        assert_eq!(ready_pending(&db), 7_000);
        duck_agrees(&db);
        assert!(!db.copy_gave_up_for_log());
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    // the writes that outran a read's own catch-up end: the next read catches the copy up
    #[test]
    fn a_read_whose_catch_up_gave_up_is_not_taken_for_a_failed_one() {
        let (db, dir) = long_to_copy("1039-gated", 64 << 10);
        duck_agrees(&db);
        append(&db, 3_000);
        let most = &db.shared.analytics.12.most;
        // the token that the catch-up writes is enough to pass a limit of one byte
        most.store(1, std::sync::atomic::Ordering::Relaxed);
        let got = db.analytical_gated(TOTALS, &[], Some(&|_| Ok(KEEP_TURN)));
        let why = got.err().expect("the catch-up gives up").to_string();
        assert!(why.contains(super::LOG_GREW), "{why}");
        assert!(db.build_failure(Some(i64::MAX)).is_none());
        assert!(db.build_failure(None).is_none());
        assert!(db.copy_gave_up_for_log());
        assert_eq!(db.route_unrepaid(), 1);
        most.store(64 << 10, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(ready_pending(&db), 3_000);
        duck_agrees(&db);
        assert!(!db.copy_gave_up_for_log());
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    // after a catch-up that the writes outran, a read that would repay one by itself waits its turn too
    #[test]
    fn a_read_does_not_catch_up_again_at_once_after_one_gave_up() {
        // it asserts the automatic rule, which the shadow mode replaces
        if crate::routing::shadow_mode() {
            return;
        }
        let (db, dir) = long_to_copy("1039-held", 64 << 10);
        duck_agrees(&db);
        db.set_route_observing(false);
        db.set_copy_keep_every(u64::MAX);
        append(&db, 10);
        let gave_up = &db.shared.analytics.12.gave_up;
        gave_up.store(true, std::sync::atomic::Ordering::Relaxed);
        db.set_route_unrepaid(8);
        let held = db.query_routed(TOTALS, &[]).unwrap();
        assert_eq!(held.engine, crate::Engine::Sqlite, "{}", held.reason);
        assert!(held.reason.contains("gave up"), "{}", held.reason);
        db.set_route_unrepaid(0);
        let now = db.query_routed(TOTALS, &[]).unwrap();
        assert_eq!(now.engine, crate::Engine::DuckDb, "{}", now.reason);
        assert!(!db.copy_gave_up_for_log());
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    // a log that SQLite starts anew while it is watched is counted from its start, however long it has grown again
    #[test]
    fn a_log_that_starts_anew_is_counted_from_its_start() {
        let (db, dir) = long_to_copy("1039-anew", 1 << 30);
        let file = dir.join("a.db");
        assert!(log_empties(&file));
        append(&db, 100);
        let other = rusqlite::Connection::open(&file).unwrap();
        other
            .query_row("PRAGMA wal_checkpoint(FULL)", [], |_| Ok(()))
            .unwrap();
        let watch = db.watch_log().unwrap();
        let (frames, copied) = watch.from.get().unwrap();
        assert!(frames > 0 && copied == frames);
        append(&db, 10_000);
        assert!(watch.frames().unwrap().unwrap().0 > frames);
        watch.check().unwrap();
        assert_eq!(watch.from.get(), Some((0, 0)));
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn the_log_may_grow_by_the_size_of_the_database_and_at_least_a_gibibyte() {
        assert_eq!(super::log_growth_limit(0), 1 << 30);
        assert_eq!(super::log_growth_limit(5 << 30), 5 << 30);
    }

    // a build asked while the thread tidies after a failed one leaves no failure behind when it succeeds
    #[test]
    fn a_build_queued_behind_the_tidying_of_a_failed_one_clears_the_failure() {
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("humemdb-941-failed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("a.db")).unwrap();
        // a text in an INTEGER column: the copy cannot hold it
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER); INSERT INTO t VALUES (1, 'a')",
        )
        .unwrap();
        let idle = || {
            let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while db.copy_is_building() {
                assert!(std::time::Instant::now() < until, "the work does not end");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        };
        let probe = db.copy_build_probe();
        probe.hold_at_trim();
        assert!(matches!(db.start_build(0), Started::Building));
        probe.wait_parked();
        assert!(db.build_failure(None).is_some());
        db.execute_batch("UPDATE t SET x = 1; ALTER TABLE t ADD COLUMN y INTEGER")
            .unwrap();
        assert!(matches!(db.start_build(0), Started::Building));
        probe.release();
        idle();
        assert!(super::lock(&db.shared.analytics.2).failure().is_none());
        // and a write starts a background catch-up again, as after a read that the copy answered
        db.set_copy_keep_every(1);
        db.shared.analytics.11.left.store(1, Relaxed);
        db.execute("UPDATE t SET x = 2", &[]).unwrap();
        idle();
        assert_eq!(db.copy_work().background_catch_ups, 1);
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_build_takes_the_place_of_a_queued_drop_of_the_log() {
        let dir = std::env::temp_dir().join(format!("humemdb-941-drop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("a.db")).unwrap();
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER); INSERT INTO t VALUES (1, 1)",
        )
        .unwrap();
        let probe = db.copy_build_probe();
        probe.hold_at_trim();
        assert!(matches!(db.start_build(0), Started::Building));
        probe.wait_parked();
        db.start_log_drop();
        db.execute_batch("ALTER TABLE t ADD COLUMN y INTEGER")
            .unwrap();
        assert!(matches!(db.start_build(0), Started::Building));
        probe.release();
        let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while db.copy_is_building() {
            assert!(std::time::Instant::now() < until, "the work does not end");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(matches!(
            db.copy_pending().unwrap(),
            CopyState::Ready { .. }
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_statement_that_is_rolled_back_starts_no_background_catch_up() {
        use std::sync::atomic::Ordering::Relaxed;
        let (db, dir, _) = guarded("rolled-back");
        agrees(&db);
        db.set_copy_keep_every(1);
        db.shared.analytics.11.left.store(1, Relaxed);
        db.execute_batch("BEGIN; UPDATE t SET x = x + 1")
            .unwrap_err();
        assert!(!db.copy_is_building());
        assert_eq!(db.copy_work().background_catch_ups, 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The quick answer agrees with DuckDB's parser wherever it is given, and is not given for a batch or a `PIVOT`.
    #[test]
    fn a_text_taken_for_one_statement_is_one_for_duckdb() {
        for sql in [
            "SELECT 1",
            "WITH x AS (SELECT 1) SELECT * FROM x -- a comment",
            "FROM (VALUES (1), (2)) t",
            "VALUES ('a')",
            "EXPLAIN SELECT 1",
        ] {
            assert!(surely_one_statement(sql), "{sql}");
            assert_eq!(statement_count(sql).unwrap(), 1, "{sql}");
        }
        for sql in [
            "SELECT 1; SELECT 2",
            "SELECT 1;",
            "SELECT ';'",
            "PIVOT t ON a",
            "SELECT * FROM (Pivot t ON a)",
        ] {
            assert!(!surely_one_statement(sql), "{sql}");
        }
        // two statements with nothing between them are a syntax error, not a batch
        assert!(surely_one_statement("SELECT 1 SELECT 2"));
        assert!(statement_count("SELECT 1 SELECT 2").is_err());
    }

    /// The copy's DuckDB neither installs nor loads an extension, and reaches no other file or address (#839). The
    /// first connection is DuckDB as this crate compiles it: there the same statements try a download, which is sent
    /// to a port that nothing serves.
    #[test]
    fn the_copy_never_installs_or_loads_an_extension() {
        let dir = std::env::temp_dir().join(format!("humemdb-no-extension-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let away = |extensions: &str| {
            format!(
                "SET extension_directory = '{}'; SET custom_extension_repository = 'http://127.0.0.1:1'",
                dir.join(extensions).display()
            )
        };
        let statements = [
            "SELECT * FROM read_parquet('none.parquet')",
            "SELECT excel_text(1, '0.00')",
        ];
        let error = |c: &duckdb::Connection, sql: &str| {
            c.execute_batch(sql)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        };
        let plain = duckdb::Connection::open_in_memory().unwrap();
        plain.execute_batch(&away("plain")).unwrap();
        for sql in statements {
            let e = error(&plain, sql);
            assert!(e.contains("127.0.0.1:1"), "{sql}: {e}");
        }
        let copy = super::open_duck(&dir.join("copy.duckdb"), None).unwrap();
        copy.execute_batch(&away("copy")).unwrap();
        let refused = |sql: &str| {
            let e = error(&copy, sql);
            assert!(!e.is_empty() && !e.contains("127.0.0.1"), "{sql}: {e}");
        };
        statements.into_iter().for_each(refused);
        // no directory for an extension was made
        assert!(!dir.join("copy").exists());
        [
            "INSTALL parquet",
            "LOAD parquet",
            "INSTALL h3 FROM community",
        ]
        .into_iter()
        .for_each(refused);
        // files that exist, outside the copy: DuckDB as compiled reads, attaches and writes them, the copy does not
        let outside = dir.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("t.csv"), "x\n1\n").unwrap();
        drop(duckdb::Connection::open(outside.join("other.duckdb")).unwrap());
        let reach = [
            format!(
                "SELECT * FROM read_csv('{}')",
                outside.join("t.csv").display()
            ),
            format!(
                "ATTACH '{}' AS other",
                outside.join("other.duckdb").display()
            ),
            format!("COPY (SELECT 1) TO '{}'", outside.join("out.csv").display()),
        ];
        for sql in &reach {
            let e = error(&copy, sql);
            assert!(e.contains("Permission Error"), "{sql}: {e}");
        }
        assert!(!outside.join("out.csv").exists());
        for sql in &reach {
            assert_eq!(error(&plain, sql), "", "{sql}");
        }
        // a sort that does not fit in memory still writes its temporary files beside the copy
        copy.execute_batch("SET memory_limit = '64MB'").unwrap();
        let spilled: i64 = copy
            .query_row(
                "SELECT max(n) FROM (SELECT row_number() OVER (ORDER BY hash(i)) AS n FROM range(4000000) t(i))",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(spilled, 4_000_000);
        assert!(
            dir.join("copy.duckdb.tmp").exists(),
            "the sort wrote no temporary files"
        );
        drop(copy);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The JSON functions are compiled into the copy's DuckDB (#872), so they are there although it installs and
    /// loads nothing. The extension also brings readers and writers of files: the copy refuses each, while DuckDB
    /// with its external access on runs the same statements.
    #[test]
    fn the_copy_has_json_functions_and_reads_no_json_file() {
        let dir = std::env::temp_dir().join(format!("humemdb-json-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file = |name: &str| dir.join(name).display().to_string();
        std::fs::write(file("in.json"), "{\"x\":1}\n").unwrap();
        let copy = super::open_duck(&dir.join("copy.duckdb"), None).unwrap();
        let none = |c: &duckdb::Connection| {
            c.execute_batch(&format!(
                "SET extension_directory = '{}'; CREATE TEMP TABLE t (x BIGINT)",
                file("extensions")
            ))
            .unwrap();
        };
        none(&copy);
        let got: (String, String) = copy
            .query_row(
                "SELECT json_extract_string(body, '$.kind'), body ->> '$.kind'
                 FROM (SELECT '{\"kind\":\"fact\"}' AS body)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(got, ("fact".to_string(), "fact".to_string()));
        let input = file("in.json");
        let mut reach: Vec<String> = [
            "read_json",
            "read_json_auto",
            "read_json_objects",
            "read_ndjson",
        ]
        .iter()
        .map(|f| format!("SELECT * FROM {f}('{input}')"))
        .collect();
        reach.push(format!("SELECT * FROM '{input}'"));
        reach.push(format!("COPY t FROM '{input}' (FORMAT json)"));
        reach.push(format!(
            "COPY (SELECT 1 AS x) TO '{}' (FORMAT json)",
            file("out.json")
        ));
        // the extension also runs a statement given as JSON: it has no more access than the one that carries it
        reach.push(format!(
            "SELECT * FROM json_execute_serialized_sql(json_serialize_sql('SELECT * FROM read_json(''{input}'')'))"
        ));
        let run = |c: &duckdb::Connection, sql: &str| {
            c.execute_batch(sql)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        };
        for sql in &reach {
            let e = run(&copy, sql);
            assert!(e.contains("Permission Error"), "{sql}: {e}");
        }
        assert!(!dir.join("out.json").exists());
        assert!(!dir.join("extensions").exists());
        let plain = duckdb::Connection::open_in_memory().unwrap();
        none(&plain);
        // part of the build, not a file that was loaded (the copy may not list its extensions: that reads a directory)
        let how: String = plain
            .query_row(
                "SELECT install_mode FROM duckdb_extensions() WHERE extension_name = 'json' AND loaded",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(how, "STATICALLY_LINKED");
        for sql in &reach {
            assert_eq!(run(&plain, sql), "", "{sql}");
        }
        drop(copy);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// DuckDB names the log of a database with a `?` in its name another way: the copy of one is still built,
    /// caught up, and opened again.
    #[cfg(unix)]
    #[test]
    fn a_question_mark_in_the_file_name_keeps_the_copy_working() {
        let dir =
            std::env::temp_dir().join(format!("humemdb-question-mark-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a?'b.db");
        let sum = |db: &crate::Database| {
            let rows = db
                .analytical_internal("SELECT sum(x) FROM t", &[])
                .expect("the copy answers");
            format!("{rows:?}")
        };
        let db = crate::Database::open(&path).unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER)", &[])
            .unwrap();
        db.execute("INSERT INTO t VALUES (1, 10)", &[]).unwrap();
        assert!(sum(&db).contains("Integer(10)"));
        for id in 2..20 {
            db.execute(&format!("INSERT INTO t VALUES ({id}, 1)"), &[])
                .unwrap();
            assert!(sum(&db).contains(&format!("Integer({})", 9 + id)), "{id}");
        }
        drop(db);
        let db = crate::Database::open(&path).unwrap();
        db.execute("INSERT INTO t VALUES (20, 1)", &[]).unwrap();
        assert!(sum(&db).contains("Integer(29)"));
        drop(db);
        // and the access to other files is off there too
        let copy = super::open_duck(&dir.join("c?d.duckdb"), None).unwrap();
        let open: bool = copy
            .query_row(
                "SELECT current_setting('enable_external_access')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!open);
        drop(copy);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Runs once, on the thread that set it, where `open_existing` has seen a copy with another
    /// format and not yet taken the lock: the place where another process can publish the new copy.
    pub(super) fn before_stale_removal(path: &Path) {
        if let Some(hook) = BEFORE_STALE_REMOVAL.with(|h| h.borrow_mut().take()) {
            hook(path);
        }
    }

    fn ready_pending(db: &Database) -> i64 {
        match db.copy_pending().unwrap() {
            CopyState::Ready { pending, .. } => pending,
            CopyState::Rebuild { .. } => panic!("the copy is due for a rebuild"),
            CopyState::Busy => panic!("the copy is busy"),
        }
    }

    #[test]
    fn a_refused_catch_up_that_leaves_the_counts_apart_marks_the_copy_for_a_rebuild() {
        let dir = std::env::temp_dir().join(format!("humemdb-gate-rb-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("g.db")).unwrap();
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER UNIQUE, x INTEGER);
             INSERT INTO t VALUES (1, 10, 1), (2, 20, 2)",
        )
        .unwrap();
        let sql = "SELECT count(*) FROM t";
        db.analytical(sql, &[]).unwrap();
        // a change that the log keeps: it is pending, and the copy is usable
        db.execute("INSERT INTO t VALUES (3, 30, 3)", &[]).unwrap();
        drop(db);
        // the copy loses a row that the log does not know of: its catch-up applies the pending
        // change, and then it has two rows where SQLite has three
        {
            let duck = super::open_duck(&super::sidecar_path(&dir.join("g.db")), None).unwrap();
            duck.execute_batch("DELETE FROM hdb.t WHERE id = 1; CHECKPOINT")
                .unwrap();
        }
        let db = Database::open(dir.join("g.db")).unwrap();
        assert_eq!(
            ready_pending(&db),
            1,
            "the copy must be usable before the gated call"
        );
        match db
            .analytical_gated(sql, &[], Some(&|_| Ok(KEEP_TURN)))
            .unwrap()
        {
            Gated::Refused(_) => {}
            Gated::Rows(..) | Gated::GaveUp(..) => {
                panic!("the counts differ, so a gated call must refuse")
            }
        }
        assert!(matches!(
            db.copy_pending().unwrap(),
            CopyState::Rebuild { .. }
        ));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_copy_published_during_the_upgrade_of_a_format_2_copy_is_not_removed() {
        let dir = std::env::temp_dir().join(format!("humemdb-upgrade-race-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("g.db");
        let copy = super::sidecar_path(&file);
        let sql = "SELECT count(*) FROM t";
        {
            let db = Database::open(&file).unwrap();
            db.execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1), (2)",
            )
            .unwrap();
            db.analytical(sql, &[]).unwrap();
        }
        // the copy as the other process publishes it, and the copy as it was before the bump
        let published = dir.join("published");
        std::fs::copy(&copy, &published).unwrap();
        {
            // a mark that only this file has: a copy that is built again does not carry it
            let duck = super::open_duck(&published, None).unwrap();
            duck.execute_batch(&format!(
                "INSERT INTO {} VALUES ('marker', 'published'); CHECKPOINT",
                super::META
            ))
            .unwrap();
        }
        {
            let duck = super::open_duck(&copy, None).unwrap();
            duck.execute_batch(&format!(
                "UPDATE {} SET v = '2' WHERE k = 'format'",
                super::META
            ))
            .unwrap();
            duck.execute_batch("CHECKPOINT").unwrap();
        }
        // between this process's look at the old copy and its removal, the other one publishes
        let (from, to) = (published.clone(), copy.clone());
        BEFORE_STALE_REMOVAL.with(|h| {
            *h.borrow_mut() = Some(Box::new(move |_| {
                let _ = std::fs::remove_file(&to);
                std::fs::rename(&from, &to).unwrap();
            }));
        });
        let db = Database::open(&file).unwrap();
        let (rows, _) = db.analytical_at(sql, &[]).unwrap();
        assert_eq!(rows.len(), 1);
        drop(db);
        let duck = super::open_duck(&copy, None).unwrap();
        let marker: String = duck
            .query_row(
                &format!("SELECT v FROM {} WHERE k = 'marker'", super::META),
                [],
                |r| r.get(0),
            )
            .expect("the published copy was removed, and the copy was built again");
        assert_eq!(marker, "published");
        drop(duck);
        assert!(
            BEFORE_STALE_REMOVAL.with(|h| h.borrow().is_none()),
            "the hook did not run: the test did not reach the removal"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_gate_decides_on_the_snapshot_the_catch_up_uses() {
        let dir = std::env::temp_dir().join(format!("humemdb-gate-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("g.db")).unwrap();
        db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER)")
            .unwrap();
        let sql = "SELECT count(*) FROM t";
        // no copy: a gated call neither builds nor sets up anything
        let refused = |g: Gate<'_>| match db.analytical_gated(sql, &[], Some(g)).unwrap() {
            Gated::Refused(why) => why,
            Gated::Rows(..) | Gated::GaveUp(..) => panic!("the gate did not refuse"),
        };
        assert!(refused(&|_| Ok(KEEP_TURN)).contains("never waits"));
        assert!(!dir.join("g.db-duckdb").exists());
        db.analytical(sql, &[]).unwrap();
        // changes commit after the router priced the read: the gate sees them
        db.execute("INSERT INTO t (x) VALUES (1), (2), (3)", &[])
            .unwrap();
        let seen = std::cell::Cell::new(-1);
        let why = refused(&|p| {
            seen.set(p);
            Err("too many".into())
        });
        assert_eq!((why.as_str(), seen.get()), ("too many", 3));
        assert_eq!(ready_pending(&db), 3, "a refused call must not catch up");
        // a gate that accepts lets the catch-up run
        match db
            .analytical_gated(sql, &[], Some(&|_| Ok(KEEP_TURN)))
            .unwrap()
        {
            Gated::Rows(rows, _) => assert_eq!(rows.len(), 1),
            Gated::Refused(why) => panic!("{why}"),
            Gated::GaveUp(e, ..) => panic!("{e}"),
        }
        assert_eq!(ready_pending(&db), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    // A gated read waits a short time for SQLite's write lock: the copy's thread takes it batch by batch to trim.

    #[test]
    fn a_gated_read_waits_shortly_for_the_write_lock() {
        let (db, dir, file) = guarded("gated-lock");
        agrees(&db);
        // a write of another connection that is not committed: it holds SQLite's write lock
        let hold = || {
            let other = foreign(&file);
            other
                .execute_batch("BEGIN IMMEDIATE; UPDATE t SET x = x + 1 WHERE id = 1")
                .unwrap();
            other
        };
        db.execute("UPDATE t SET x = 5 WHERE id = 2", &[]).unwrap();
        // held for a moment after the gate accepts: the copy answers
        let other = hold();
        let (accepted, wait) = std::sync::mpsc::channel();
        std::thread::scope(|s| {
            s.spawn(move || {
                wait.recv().unwrap();
                std::thread::sleep(std::time::Duration::from_millis(20));
                other.execute_batch("ROLLBACK").unwrap();
            });
            let gate = |_: i64| {
                accepted.send(()).unwrap();
                Ok(std::time::Duration::from_secs(1))
            };
            match db.analytical_gated(SUM, &[], Some(&gate)).unwrap() {
                Gated::Rows(..) => {}
                Gated::Refused(why) => panic!("{why}"),
                Gated::GaveUp(e, ..) => panic!("{e}"),
            }
        });
        // held for good: SQLite answers, after the bound and not after the busy timeout
        db.execute("UPDATE t SET x = 6 WHERE id = 2", &[]).unwrap();
        let other = hold();
        let started = std::time::Instant::now();
        let why = match db
            .analytical_gated(SUM, &[], Some(&|_| Ok(std::time::Duration::from_secs(60))))
            .unwrap()
        {
            Gated::Refused(why) => why,
            Gated::Rows(..) | Gated::GaveUp(..) => panic!("the copy answered"),
        };
        let took = started.elapsed();
        assert!(why.contains("was busy"), "{why}");
        assert!(
            took >= KEEP_TURN / 2 && took < crate::BUSY_TIMEOUT / 2,
            "{took:?}"
        );
        // the next one does not wait for it again
        let started = std::time::Instant::now();
        let next = db
            .analytical_gated(SUM, &[], Some(&|_| Ok(std::time::Duration::from_secs(60))))
            .unwrap();
        let took = started.elapsed();
        assert!(matches!(next, Gated::Refused(_)));
        assert!(took < KEEP_TURN, "{took:?}");
        other.execute_batch("ROLLBACK").unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    // The skipped count (#695): the rows of a table with a unique index are counted in SQLite and in
    // the copy only when the log has moved since they last agreed.

    const SUM: &str = "SELECT count(*), sum(x), max(u) FROM t";

    /// A database with a guarded table, and the copy built by a first read.
    fn guarded(name: &str) -> (Database, std::path::PathBuf, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("humemdb-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("g.db");
        let db = Database::open(&file).unwrap();
        db.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER UNIQUE, x INTEGER);
             INSERT INTO t VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3)",
        )
        .unwrap();
        (db, dir, file)
    }

    /// The copy's answer, which must be SQLite's.
    fn agrees(db: &Database) {
        let copy = db.analytical_internal(SUM, &[]).unwrap().to_values();
        let sqlite = db
            .query_on(SUM, &[], crate::routing::Engine::Sqlite)
            .unwrap()
            .rows
            .to_values();
        assert_eq!(copy, sqlite);
    }

    /// Another program: its own connection, `recursive_triggers` off (SQLite's default).
    fn foreign(file: &Path) -> rusqlite::Connection {
        let c = rusqlite::Connection::open(file).unwrap();
        c.busy_timeout(std::time::Duration::from_secs(30)).unwrap();
        c.execute_batch("PRAGMA recursive_triggers = OFF").unwrap();
        let on: i64 = c
            .query_row("PRAGMA recursive_triggers", [], |r| r.get(0))
            .unwrap();
        assert_eq!(on, 0, "the other program must not have recursive triggers");
        c
    }

    /// A replace through the second unique column: row 2 goes, row 10 comes, and no trigger sees the delete.
    const REPLACE: &str = "INSERT OR REPLACE INTO t VALUES (10, 20, 99)";

    #[test]
    fn reads_with_nothing_changed_do_not_count_rows() {
        let (db, dir, _) = guarded("count-quiet");
        agrees(&db);
        let after_first = db.copy_count_checks();
        for _ in 0..5 {
            agrees(&db);
        }
        assert_eq!(db.copy_count_checks(), after_first, "a quiet read counted");
        // a change of our own moves the log: one count, then quiet again
        db.execute("INSERT INTO t VALUES (4, 40, 4)", &[]).unwrap();
        agrees(&db);
        assert_eq!(db.copy_count_checks(), after_first + 1);
        for _ in 0..3 {
            agrees(&db);
        }
        assert_eq!(db.copy_count_checks(), after_first + 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_replace_by_another_program_before_the_first_read_is_found() {
        let (db, dir, file) = guarded("replace-before");
        drop(db);
        // no triggers exist yet: the first read sets them up and builds from SQLite
        foreign(&file).execute_batch(REPLACE).unwrap();
        let db = Database::open(&file).unwrap();
        agrees(&db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_replace_by_another_program_between_two_reads_is_found() {
        let (db, dir, file) = guarded("replace-between");
        agrees(&db);
        agrees(&db);
        let quiet = db.copy_count_checks();
        let other = foreign(&file);
        other.execute_batch(REPLACE).unwrap();
        // the copy still holds the replaced row until the read: the answer must be SQLite's, and the counts were taken
        agrees(&db);
        assert_eq!(
            db.copy_count_checks(),
            quiet + 1,
            "the replace was not counted"
        );
        // again, from the same open connection of the other program
        other
            .execute_batch("INSERT OR REPLACE INTO t VALUES (11, 30, 7)")
            .unwrap();
        agrees(&db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_replace_between_logged_writes_is_found() {
        let (db, dir, file) = guarded("replace-mixed");
        agrees(&db);
        db.execute("INSERT INTO t VALUES (4, 40, 4)", &[]).unwrap();
        foreign(&file).execute_batch(REPLACE).unwrap();
        db.execute("INSERT INTO t VALUES (5, 50, 5)", &[]).unwrap();
        agrees(&db);
        // and a replace by the other program that is the only change since the last agreeing read
        agrees(&db);
        foreign(&file)
            .execute_batch("INSERT OR REPLACE INTO t VALUES (12, 40, 1)")
            .unwrap();
        agrees(&db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_replace_is_found_whichever_reader_took_the_last_count() {
        let (db, dir, file) = guarded("replace-readers");
        agrees(&db);
        // several reads at once, so that more than one reader connection of the pool has taken a count
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..10 {
                        agrees(&db);
                    }
                });
            }
        });
        foreign(&file).execute_batch(REPLACE).unwrap();
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| agrees(&db));
            }
        });
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn ddl_vacuum_and_a_reopen_count_again() {
        let (db, dir, file) = guarded("count-again");
        agrees(&db);
        let other = foreign(&file);
        // DDL moves the schema version: the copy is rebuilt, from SQLite
        other
            .execute_batch("ALTER TABLE t ADD COLUMN z INTEGER")
            .unwrap();
        agrees(&db);
        other
            .execute_batch("INSERT OR REPLACE INTO t (id, u, x) VALUES (10, 20, 99)")
            .unwrap();
        agrees(&db);
        other.execute_batch("VACUUM").unwrap();
        agrees(&db);
        agrees(&db);
        let quiet = db.copy_count_checks();
        agrees(&db);
        assert_eq!(db.copy_count_checks(), quiet);
        drop(other);
        drop(db);
        // a replace while the database is closed, then a reopen: the first read counts
        foreign(&file)
            .execute_batch("INSERT OR REPLACE INTO t (id, u, x) VALUES (20, 10, 5)")
            .unwrap();
        let db = Database::open(&file).unwrap();
        agrees(&db);
        assert!(db.copy_count_checks() >= 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    // Cases that the count of rows must keep finding, and the delete of the changed rows in the copy (#759).

    const ALL: &str = "SELECT id, u, x FROM t ORDER BY id";

    /// Every row of the table, from the copy and from SQLite, which must be the same.
    fn same_rows(db: &Database) {
        let copy = db.analytical_internal(ALL, &[]).unwrap().to_values();
        let sqlite = db
            .query_on(ALL, &[], crate::routing::Engine::Sqlite)
            .unwrap()
            .rows
            .to_values();
        assert_eq!(copy.len(), sqlite.len(), "the number of rows");
        assert_eq!(copy, sqlite);
    }

    // The trim of the change log deletes in batches, with the writer free between two (#849).
    #[test]
    fn a_trim_deletes_in_batches_and_writes_get_in_between() {
        let (db, dir, _) = guarded("trim-batches");
        db.analytical_internal("SELECT count(*) FROM t", &[])
            .unwrap();
        let n = 3 * TRIM_BATCH + 100;
        db.execute(
            &format!(
                "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < {n}) \
                 INSERT INTO t (x) SELECT n FROM c"
            ),
            &[],
        )
        .unwrap();
        // on SQLite by name: a routed read could start a background job that drops the log under the test
        let log = |sql: &str| match db
            .query_on(sql, &[], crate::routing::Engine::Sqlite)
            .unwrap()
            .rows
            .to_values()[0][0]
        {
            Value::Integer(v) => v,
            ref other => panic!("{other:?}"),
        };
        let below = |w: i64| log(&format!("SELECT count(*) FROM {LOG} WHERE seq < {w}"));
        // ten entries stay above the watermark, which the trim keeps too
        let watermark = log(&format!("SELECT max(seq) FROM {LOG}")) - 10;
        let left = RefCell::new(Vec::new());
        db.trim_log_between(watermark, crate::BUSY_TIMEOUT, &|| {
            // the writer is free: a write on this very thread goes through
            db.execute("UPDATE t SET x = x + 1 WHERE id = 1", &[])
                .unwrap();
            left.borrow_mut().push(below(watermark));
            true
        })
        .unwrap();
        let all = watermark - 1;
        assert_eq!(
            *left.borrow(),
            [1, 2, 3].map(|batch| all - batch * TRIM_BATCH)
        );
        assert_eq!(below(watermark), 0);
        // the entry at the watermark, the ten above it, and the three writes made meanwhile
        assert_eq!(log(&format!("SELECT count(*) FROM {LOG}")), 14);
        assert_eq!(log(&format!("SELECT min(seq) FROM {LOG}")), watermark);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn runs_of_consecutive_rowids() {
        use super::runs;
        assert!(runs(&[]).is_empty());
        assert_eq!(runs(&[5]), [(5, 5)]);
        assert_eq!(
            runs(&[1, 2, 3, 7, 9, 10, 12]),
            [(1, 3), (7, 7), (9, 10), (12, 12)]
        );
        // the ends of the range of a rowid do not overflow
        assert_eq!(
            runs(&[i64::MIN, i64::MIN + 1, -1, 0, i64::MAX - 1, i64::MAX]),
            [(i64::MIN, i64::MIN + 1), (-1, 0), (i64::MAX - 1, i64::MAX)]
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_catch_up_replaces_exactly_the_rows_the_log_names() {
        let (db, dir, file) = sized("delete-by-range");
        let copy = copy_file_id(&file);
        // one run, a few runs (a range delete), then many separate rows (a delete through a table)
        let steps = [
            "UPDATE t SET x = x + 1 WHERE id BETWEEN 500 AND 1500",
            "UPDATE t SET x = x + 2 WHERE id IN (101, 103, 105, 9000, 9001, 9002, 15000)",
            "UPDATE t SET x = x + 3 WHERE id % 25 = 0",
            "DELETE FROM t WHERE id BETWEEN 2000 AND 2400 OR id % 50 = 1",
            // a mix: a block updated, a block inserted, single rows deleted, the ends of the rowid range
            "UPDATE t SET x = -x WHERE id BETWEEN 7000 AND 7600; INSERT INTO t VALUES (30000, 30000, 1), (30001, 30001, 2), \
             (-5, -5, 3), (-9223372036854775807, 7, 4), (9223372036854775807, 8, 5); DELETE FROM t WHERE id IN (8000, 8002, 8004)",
            "DELETE FROM t WHERE id IN (-5, 9223372036854775807)",
        ];
        for sql in steps {
            db.execute_batch(sql).unwrap();
            same_rows(&db);
            agrees(&db);
            assert_eq!(
                copy_file_id(&file),
                copy,
                "{sql} rebuilt the copy: it was meant to be caught up"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_replace_by_our_own_connection_is_found() {
        let (db, dir, _) = guarded("replace-own");
        agrees(&db);
        // recursive triggers are on for the connections of the database: the delete of the replaced row is logged
        db.execute(REPLACE, &[]).unwrap();
        agrees(&db);
        // a program that turns them off on the writer loses that, and the count finds the removed row
        db.execute("PRAGMA recursive_triggers = OFF", &[]).unwrap();
        db.execute("INSERT OR REPLACE INTO t VALUES (11, 30, 7)", &[])
            .unwrap();
        agrees(&db);
        db.execute("PRAGMA recursive_triggers = ON", &[]).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_replace_through_a_savepoint_or_a_rollback_is_found_or_leaves_nothing() {
        let (db, dir, file) = guarded("replace-savepoint");
        agrees(&db);
        let other = foreign(&file);
        // rolled back: nothing changed, in the table or the log
        other
            .execute_batch(&format!("BEGIN; {REPLACE}; ROLLBACK"))
            .unwrap();
        agrees(&db);
        other
            .execute_batch(&format!(
                "BEGIN; SAVEPOINT a; {REPLACE}; ROLLBACK TO a; RELEASE a; COMMIT"
            ))
            .unwrap();
        agrees(&db);
        // released and committed
        other
            .execute_batch(&format!("BEGIN; SAVEPOINT a; {REPLACE}; RELEASE a; COMMIT"))
            .unwrap();
        agrees(&db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_replace_is_found_after_a_checkpoint_of_the_log_of_sqlite() {
        let (db, dir, file) = guarded("replace-checkpoint");
        agrees(&db);
        let other = foreign(&file);
        other.execute_batch(REPLACE).unwrap();
        other
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();
        agrees(&db);
        other
            .execute_batch("INSERT OR REPLACE INTO t VALUES (13, 10, 3)")
            .unwrap();
        other
            .query_row("PRAGMA wal_checkpoint(RESTART)", [], |_| Ok(()))
            .unwrap();
        agrees(&db);
        let _ = std::fs::remove_dir_all(dir);
    }

    // A copy so far behind that a rebuild costs less is rebuilt, not caught up (#710).

    /// A guarded table of 20,003 rows, and its copy built. The share at this size is about 17,700 changes.
    fn sized(name: &str) -> (Database, std::path::PathBuf, std::path::PathBuf) {
        let (db, dir, file) = guarded(name);
        db.execute_batch(
            "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 20000) \
             INSERT INTO t (id, u, x) SELECT n + 100, n + 100000, n FROM c",
        )
        .unwrap();
        agrees(&db);
        (db, dir, file)
    }

    /// The identity of the copy's file: a rebuild renames a new file over it, a catch-up writes into the same one.
    #[cfg(unix)]
    fn copy_file_id(file: &Path) -> u64 {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(super::sidecar_path(file)).unwrap().ino()
    }

    #[cfg(unix)]
    #[test]
    fn a_log_above_the_share_is_rebuilt_and_below_it_is_caught_up() {
        let (db, dir, file) = sized("share");
        let built = copy_file_id(&file);
        // below the share: the same file takes the log
        db.execute("UPDATE t SET x = x + 1 WHERE id <= 5100", &[])
            .unwrap();
        agrees(&db);
        assert_eq!(copy_file_id(&file), built, "5,000 changes were rebuilt");
        // above it: a new file, with the same answers; the replace of another program is found by it too
        foreign(&file).execute_batch(REPLACE).unwrap();
        db.execute("UPDATE t SET x = x + 1 WHERE id <= 19100", &[])
            .unwrap();
        agrees(&db);
        assert_ne!(copy_file_id(&file), built, "19,000 changes were caught up");
        let rebuilt = copy_file_id(&file);
        // the new copy starts at the log's end: a small change after it is a catch-up again
        db.execute("UPDATE t SET x = 0 WHERE id <= 150", &[])
            .unwrap();
        agrees(&db);
        assert_eq!(copy_file_id(&file), rebuilt);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn the_share_is_where_the_two_prices_meet() {
        use crate::worth::cost::*;
        // the table of the catch-up kit, about 24 bytes of values a row (#710)
        for (rows, lo, hi) in [
            (1_000_000, 120_000, 130_000),
            (10_000_000, 1_050_000, 1_110_000),
        ] {
            assert!(
                !rebuild_is_cheaper(1.0, rows, 24.0 * rows as f64, lo),
                "{rows} rows, {lo} changes"
            );
            assert!(
                rebuild_is_cheaper(1.0, rows, 24.0 * rows as f64, hi),
                "{rows} rows, {hi} changes"
            );
        }
        assert!(!rebuild_is_cheaper(1.0, 1_000_000, 0.0, 0));
        // a small table never pays the base of a rebuild for a handful of changes
        assert!(!rebuild_is_cheaper(1.0, 100, 0.0, 5_000));
    }

    fn sizes(name: &str, sql: &str) -> Size {
        let dir = std::env::temp_dir().join(format!("humemdb-size-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("s.db")).unwrap();
        db.execute_batch(sql).unwrap();
        let size = db
            .snapshot(|c| copy_size(c, &db.shared.analytics, true))
            .unwrap();
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
        size
    }

    const TEN_THOUSAND: &str =
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 10000) ";

    #[test]
    fn a_build_is_sized_by_what_it_copies_and_nothing_else() {
        // a small table is read whole
        let small = sizes(
            "small",
            "CREATE TABLE t (a TEXT, b BLOB); INSERT INTO t VALUES ('abc', x'0102'), (NULL, NULL)",
        );
        assert_eq!(
            small,
            Size {
                tables: 1.0,
                rows: 2.0,
                bytes: 5.0
            }
        );
        // 100 bytes a row, beside an index, a table without rowids, vectors, a text index, and free pages
        let plain = format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT); {TEN_THOUSAND} \
             INSERT INTO t SELECT n, printf('%0*d', 100, n) FROM c"
        );
        let alone = sizes("alone", &plain);
        assert!((alone.rows - 10_000.0).abs() < 1.0, "{alone:?}");
        assert!((alone.bytes / 1_040_000.0 - 1.0).abs() < 0.05, "{alone:?}");
        let beside = sizes(
            "beside",
            &format!(
                "{plain}; CREATE INDEX i ON t(s); CREATE TABLE w (k TEXT PRIMARY KEY, v BLOB) WITHOUT ROWID; \
                 INSERT INTO w VALUES ('a', zeroblob(100000)); CREATE VIRTUAL TABLE words USING fts5(s); \
                 {TEN_THOUSAND} INSERT INTO words(rowid, s) SELECT n, printf('%0*d', 100, n) FROM c; \
                 CREATE TABLE gone (b BLOB); {TEN_THOUSAND} INSERT INTO gone SELECT zeroblob(500) FROM c; DROP TABLE gone"
            ),
        );
        assert_eq!(alone, beside);
        // a page size changes nothing
        for page in [1024, 65536] {
            let other = sizes(
                &format!("page{page}"),
                &format!("PRAGMA page_size = {page}; VACUUM; {plain}"),
            );
            assert_eq!(alone, other, "page size {page}");
        }
    }

    #[test]
    fn gaps_in_the_rowid_are_not_counted_as_rows() {
        let far = 1_000_000_000_000i64;
        let h = "((n * 2654435761) % 4294967296)";
        // 10,000 rows, or 10,001 with a row added
        for (name, key, more) in [
            ("plain", "n".to_string(), None),
            ("every-tenth", "n * 10".into(), None),
            ("spread", "n * 100000000000 + n % 7".into(), None),
            ("negative", "n - 5000".into(), None),
            ("high-outlier", "n".into(), Some(999_999_999)),
            ("low-outlier", format!("{far} + n"), Some(0)),
            (
                "two-blocks",
                format!("CASE WHEN n <= 5000 THEN n ELSE n + {far} END"),
                None,
            ),
            (
                "unequal-blocks",
                format!("CASE WHEN n <= 9000 THEN n ELSE n + {far} END"),
                None,
            ),
            // rowids all over the range, as a hash of the row gives them
            (
                "scattered",
                format!("(({h} | ({h} >> 16)) - ({h} & ({h} >> 16))) * 1540483477 % 4294967296"),
                None,
            ),
        ] {
            let add = more.map_or(String::new(), |at| {
                format!("; INSERT INTO t VALUES ({at}, 1)")
            });
            let got = sizes(
                name,
                &format!(
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER); {TEN_THOUSAND} \
                     INSERT INTO t SELECT {key}, 1 FROM c{add}"
                ),
            )
            .rows;
            let real = if more.is_some() { 10_001.0 } else { 10_000.0 };
            assert!((got / real - 1.0).abs() < 0.2, "{name}: {got}");
        }
    }

    #[test]
    fn days_are_dates() {
        assert_eq!(civil(0), "1970-01-01");
        assert_eq!(civil(-1), "1969-12-31");
        assert_eq!(civil(10_957), "2000-01-01");
        assert_eq!(civil(19_782), "2024-02-29");
    }
}
