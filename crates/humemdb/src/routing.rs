//! Routing a read to the analytical copy (#22, #11, #616). `Database::query` chooses the engine
//! itself (the caller never names one): safety first (the typed check below), then whether the
//! statement is worth it (`worth.rs`, the W2 break-even rule). `Database::query_on` forces an engine
//! for tests and benchmarks. HumemDB runs a statement on DuckDB only when it can show that the answer
//! is the one SQLite gives, and otherwise runs it on SQLite and says why.
//!
//! The statement is read as a tree, each name is resolved in its own scope, and each expression gets a
//! type from the declaration of its own table (`parse`, `scope`, `types`, #857). Each operator, function,
//! and literal has one rule (`rules`), and `walk` writes the text DuckDB gets from the tree as it checks
//! it. DuckDB resolves no name: a column is written with its source, a result name as its expression or
//! its column number. A node without a rule, an unknown type, or an unknown name stays on SQLite, so a refusal costs
//! speed and never an answer. Each widening is checked by running the statement on both engines
//! (`tests/routing.rs`, `tests/differential.rs`).
//!
//! The hard rules, each one a reason in [`Routed::reason`]:
//!
//! * the database is in memory, or the thread holds a transaction block (the copy holds committed data);
//! * the connection has temp objects or attached databases (the copy does not see them);
//! * SQLite does not accept the statement as one read (the error then comes from SQLite);
//! * a part of the statement is not shown to mean the same in DuckDB (the rules of `walk` and `rules`);
//! * the statement names a column (`*` included) with a collation other than `BINARY`, or whose values
//!   the copy does not hold as SQLite does (no declared type, NUMERIC affinity, DATE);
//! * the copy cannot be brought up to date, or DuckDB fails on the statement;
//! * (automatic choice only) the copy is missing or due for a rebuild: the read runs on SQLite, and one
//!   background build starts when the savings missed, with this read, pass the build's price
//!   (`worth::due`, #861). Only a read that alone saves more than the price waits for the build;
//! * (automatic choice only) the copy is behind and a catch-up would wait longer than this read saves (#748):
//!   the read never waits for it. It runs on SQLite and adds its saving to the sum of missed savings; when
//!   that sum passes the wait, the catch-up starts on the thread of the background build, the sum starts again,
//!   and the reads after it find the copy fresh.

mod parse;
mod rules;
mod scope;
mod types;
mod walk;

pub(crate) use types::ZeroChoice;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::analytics::{CopyState, Gate, Gated, Started};
use crate::fork_safe::RwLock;
use crate::worth::{self, Estimate};
use crate::{Database, Result, Rows, Value, lock};

/// What `query_routed` remembers of a text, per database (#616). Staying on SQLite is always a right
/// answer, so a remembered "stays" can cost time and never correctness. A text is remembered as staying
/// only when the estimate says that even a copy with no changes waiting cannot win (`decide(est, 0, 0)`: the
/// saving does not exceed zero, which no sum of missed savings changes), and says it for the most common value too where
/// the plan can depend on the values (`Estimate::varies`, #1072). The verdict needs no schema
/// version, snapshot or transaction: it is forgotten `window` after it was made (1 s), so a table that
/// grew, an index that was dropped or a new `ANALYZE` is seen again. The worst extra time a stale
/// verdict costs is that window: the reads of the text in it that DuckDB would have won run on SQLite
/// (at most the window's length of SQLite time per thread). The map has at most [`MEMO_MAX`] texts and
/// is cleared when full. A hit takes a read lock of one `RwLock` (shared by the threads, read-mostly;
/// on macOS the threads take turns, see `fork_safe.rs`) and allocates nothing.
///
/// The same map also remembers a read that the exact aggregate gave up on (#719), under the text AND the
/// bound values (a raise depends on the values read, so the masking of integers below does not apply to
/// it) and the position of the change log that the copy had read. It is used only while the schema
/// version and the log position are still those (a change by any connection or process moves them, a write
/// to any table counts, an unrelated table too), and it only sends the read to SQLite, never to DuckDB.
#[derive(Debug)]
pub(crate) struct Memo {
    map: RwLock<HashMap<Box<str>, Judged, std::hash::BuildHasherDefault<Fnv>>>,
    /// How long a judgement stays, ns.
    pub(crate) window_ns: std::sync::atomic::AtomicU64,
    /// Whether the map holds a read that gave up (#719): only then is the key of such a read built, so
    /// every other read pays one load and allocates nothing for it.
    any_gave_up: std::sync::atomic::AtomicBool,
    /// How many times the long path of the choice ran (the tests read it).
    pub(crate) long_paths: std::sync::atomic::AtomicUsize,
    /// The time the last automatic choice spent deciding, ns, in three parts (#616): the facts, the column names and the
    /// check that writes the text for DuckDB; the estimate and the first break-even check; the gate
    /// (the second check). The first count of the changes waiting is in the second part; the second count belongs to
    /// the catch-up, and the catch-up and the read itself are not in it. The bench reads it.
    pub(crate) decision_ns: [std::sync::atomic::AtomicU64; 3],
    /// The predicted wait of the background catch-up that runs now, ns; zero when none runs (#748). A read that
    /// arrives meanwhile and saves more than this waits for it on the lock.
    pub(crate) catch_up_price_ns: std::sync::atomic::AtomicU64,
    /// How many background builds and catch-ups were started: a read that waits for the one it priced waits for no other.
    pub(crate) build_gen: std::sync::atomic::AtomicU64,
    /// The `build_gen` of the last build that ended without a copy because SQLite's write lock stayed taken for the whole
    /// busy timeout (#808): a read that waited for that build must not take its end for a finished copy.
    pub(crate) build_busy_gen: std::sync::atomic::AtomicU64,
    /// How many background builds and catch-ups were started since the last read that the copy answered (#748). A
    /// copy that is rebuilt or caught up and then never answers a read was work that nobody repaid, and the next
    /// start must be paid for by what was missed, over and over as much again (`Memo::backoff`).
    pub(crate) unrepaid: std::sync::atomic::AtomicU32,
    /// Whether the times that the reads really took are kept (always, but in the tests that need the prediction alone).
    pub(crate) observing: std::sync::atomic::AtomicBool,
    /// How many remembered shapes hold a slow time that no second read has confirmed (`Judged::suspect`, #791). A fast
    /// read of a shape looks for its entry only while this is not zero, so the fast path of a lookup pays one load.
    pub(crate) suspects: std::sync::atomic::AtomicU32,
}

/// Times one pass of the long path of the automatic choice: a few `Instant::now()` calls, and the parts are stored when
/// the pass ends, whichever way.
struct DecisionTimer<'a> {
    memo: &'a Memo,
    start: std::time::Instant,
    parts: [std::cell::Cell<u64>; 3],
}

impl<'a> DecisionTimer<'a> {
    fn new(memo: &'a Memo) -> Self {
        DecisionTimer {
            memo,
            start: std::time::Instant::now(),
            parts: Default::default(),
        }
    }

    fn add(&self, part: usize, since: std::time::Instant) {
        self.parts[part].set(self.parts[part].get() + since.elapsed().as_nanos() as u64);
    }
}

impl Drop for DecisionTimer<'_> {
    fn drop(&mut self) {
        for (slot, part) in self.memo.decision_ns.iter().zip(&self.parts) {
            slot.store(part.get(), std::sync::atomic::Ordering::Relaxed);
        }
    }
}

#[derive(Debug)]
struct Judged {
    at: std::time::Instant,
    /// The estimate at zero changes waiting; `None`: the plan cannot be sized.
    est: Option<Estimate>,
    stays: bool,
    /// A read that the exact aggregate gave up on: the schema version and the log position of the data it
    /// was about (#719).
    gave_up: Option<(i64, i64)>,
    /// What the reads of this shape really took (#748). It outlives the window of the judgement.
    seen: worth::Observed,
    /// The time SQLite gets first for this shape, ns, once a read of it ended within it (`Database::quick_or_copy`,
    /// #947); zero when none did in this window.
    quick_ns: f64,
    /// The bits of the time, ns, of a slow read of a shape that stays on SQLite, which no second slow read has confirmed;
    /// zero when there is none (#791). A fast read of the shape clears it, and it outlives the window of the judgement.
    suspect: std::sync::atomic::AtomicU64,
    /// How many times the window doubled for this text: each judgement that comes out as the one before it (same verdict,
    /// same schema, the tables not 2 times larger or smaller than at the first of them) doubles it, up to `SPAN_MAX`; any
    /// other judgement, a schema change or a verdict that what was seen contradicts takes it back to one window (#748).
    span: u32,
    /// The schema version and the rows DuckDB scans of the judgement that began the span.
    version: i64,
    rows: f64,
}

/// The most times the window of a judgement doubles: 32 s from 1 s. The longest a choice can be wrong is this window
/// after a change of the schema or of more than twice the size of the tables, and a wrong choice is only which engine
/// answers (SQLite when DuckDB would have paid, or DuckDB's check on a read that it no longer pays for), never an answer.
const SPAN_MAX: u32 = 5;

/// The `version` of an entry that holds no judgement ([`Memo::quick_entry`]).
const NOT_JUDGED: i64 = i64::MIN;

/// The most texts the map keeps.
const MEMO_MAX: usize = 1024;

/// A text longer than this many bytes is its own key in the memory: it is not masked, so the buffer of a
/// thread never grows past it.
const KEY_MAX: usize = 4096;

impl Default for Memo {
    fn default() -> Self {
        Memo {
            map: Default::default(),
            window_ns: std::sync::atomic::AtomicU64::new(1_000_000_000),
            any_gave_up: Default::default(),
            long_paths: Default::default(),
            decision_ns: Default::default(),
            catch_up_price_ns: Default::default(),
            build_gen: Default::default(),
            build_busy_gen: Default::default(),
            unrepaid: Default::default(),
            observing: std::sync::atomic::AtomicBool::new(true),
            suspects: Default::default(),
        }
    }
}

/// FNV-1a: a few ns for a statement text, where SipHash is several times that.
#[derive(Default)]
pub(crate) struct Fnv(u64);

impl std::fmt::Debug for Fnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Fnv")
    }
}

impl std::hash::Hasher for Fnv {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        let mut h = if self.0 == 0 {
            0xcbf29ce484222325
        } else {
            self.0
        };
        for b in bytes {
            h = (h ^ *b as u64).wrapping_mul(0x100000001b3);
        }
        self.0 = h;
    }
}

/// What the automatic choice noted about the read it just decided, for the code that then runs the read and times it
/// (#748). It is set on the thread of the read and taken by the same thread right after.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Note {
    /// SQLite runs a read that DuckDB would have won: the DuckDB time and the SQLite time that the estimate holds, ns
    /// (predicted or observed). What SQLite really takes is the rent, and the difference joins `Missed`.
    Miss { duck: f64, lite: f64 },
    /// DuckDB would be chosen, but SQLite may end early: SQLite gets this long first, ns (#947).
    Quick(f64),
    /// SQLite runs it and a catch-up was started: its time is seen, nothing joins `Missed`.
    Seen,
    /// DuckDB runs it with no changes to catch up: its whole time is what DuckDB takes for this shape.
    DuckClean,
    /// The caller's check ([`crate::Options::progress`]) stopped it while DuckDB ran it or while it waited for the
    /// copy: the call fails as a stopped statement of SQLite does, and SQLite does not run the read instead.
    Stopped,
}

thread_local! {
    static NOTE: std::cell::Cell<Option<Note>> = const { std::cell::Cell::new(None) };
}

/// `note(None)` starts a read. A [`Note::Stopped`] stays until then, or until it is taken: the check can say yes while
/// any statement of the choice runs, and several of them answer an error by leaving the read to SQLite.
pub(crate) fn note(n: Option<Note>) {
    NOTE.with(|c| {
        if n.is_none() || c.get() != Some(Note::Stopped) {
            c.set(n);
        }
    });
}

pub(crate) fn take_note() -> Option<Note> {
    NOTE.with(|c| c.take())
}

pub(crate) fn peek_note() -> Option<Note> {
    NOTE.with(|c| c.get())
}

/// How long SQLite may run a read that may end early, on the thread that runs it (#947).
#[derive(Clone, Copy, PartialEq)]
enum Limit {
    Off,
    /// The time starts at the first look at the clock: the wait for a connection is not in it.
    For(std::time::Duration),
    Until(std::time::Instant),
    /// The time was up: every statement of the read stops, a second try of the same rows too.
    Over,
}

thread_local! {
    static LIMIT: std::cell::Cell<Limit> = const { std::cell::Cell::new(Limit::Off) };
}

/// Asked by SQLite while a statement runs: whether the time it got first is up.
pub(crate) fn time_is_up() -> bool {
    LIMIT.with(|l| match l.get() {
        Limit::Off => false,
        Limit::For(time) => {
            l.set(Limit::Until(std::time::Instant::now() + time));
            false
        }
        Limit::Until(end) if std::time::Instant::now() < end => false,
        _ => {
            l.set(Limit::Over);
            true
        }
    })
}

/// Runs `read` on SQLite for at most `ns`: `None` when the time was up. A stop that the caller asked for is an error.
/// The clock is looked at between instructions, and one of them can run long (a sort), so a read can end after its time:
/// its rows are good, and the `bool` says whether it ended in time.
fn within<T>(ns: f64, read: impl FnOnce() -> Result<T>) -> Result<Option<(T, bool)>> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            LIMIT.with(|l| l.set(Limit::Off));
        }
    }
    let _reset = Reset;
    let time = std::time::Duration::from_nanos(ns as u64);
    LIMIT.with(|l| l.set(Limit::For(time)));
    match read() {
        // a statement of a compile that was stopped, and the compile went on without it
        Ok(_) if peek_note() == Some(Note::Stopped) => Err(crate::interrupted()),
        Ok(v) => {
            // a read that ended before the first look ran a few instructions, however long it waited for its connection
            let in_time = match LIMIT.with(std::cell::Cell::get) {
                Limit::Until(end) => std::time::Instant::now() < end,
                Limit::For(_) => true,
                Limit::Over | Limit::Off => false,
            };
            Ok(Some((v, in_time)))
        }
        Err(e)
            if crate::is_interrupt(&e)
                && LIMIT.with(std::cell::Cell::get) == Limit::Over
                && peek_note() != Some(Note::Stopped) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// What [`Database::quick_or_copy`] found.
// the copy's variant holds a `Rows` by value, one per read and never stored: a box would cost an allocation
#[allow(clippy::large_enum_variant)]
pub(crate) enum First<T> {
    /// SQLite answered within the time it got first.
    Quick(T),
    /// What `try_copy` said: the rows of the copy, or why SQLite runs the read.
    Copy(std::result::Result<(Rows, Cow<'static, str>), Cow<'static, str>>),
}

/// The reason of a read that SQLite ended within the time it got first.
pub(crate) const QUICK: &str = "SQLite answered: a read that may end early, or a small one, gets some of DuckDB's time there first";

impl Database {
    /// [`Database::try_copy`], and before it, for a read that may end early or is small, SQLite for some of DuckDB's time
    /// (`Estimate::sqlite_first_ns`, #947). The plan says only the most that such a read can touch, so `ORDER BY ts DESC LIMIT 10` looks like a scan
    /// of the whole table. `lite` runs the read on SQLite.
    pub(crate) fn quick_or_copy<T>(
        &self,
        sql: &str,
        params: &[Value],
        automatic: bool,
        lite: impl Fn() -> Result<T>,
    ) -> Result<First<T>> {
        let judged = &self.shared.judged;
        let known = automatic.then(|| judged.quick(sql)).flatten();
        if let Some(ns) = known {
            let ended = within(ns, &lite)?;
            if !matches!(ended, Some((_, true))) {
                judged.lost_quick(sql);
            }
            if let Some((rows, _)) = ended {
                return Ok(First::Quick(rows));
            }
        }
        let copy = self.try_copy(sql, params, automatic, known.is_some());
        let (Err(_), Some(Note::Quick(ns))) = (&copy, peek_note()) else {
            return Ok(First::Copy(copy));
        };
        note(None);
        let ended = within(ns, &lite)?;
        match ended {
            Some((_, true)) => judged.set_quick(sql, ns),
            _ => judged.lost_quick(sql),
        }
        if let Some((rows, _)) = ended {
            return Ok(First::Quick(rows));
        }
        Ok(First::Copy(self.try_copy(sql, params, automatic, true)))
    }

    /// SQLite ran the read that the choice noted: its time is what the shape costs there, and a read that DuckDB would
    /// have won adds the real difference to the missed savings (#748).
    pub(crate) fn observe_sqlite(&self, sql: &str, note: Option<Note>, ns: f64) {
        let memo = &self.shared.judged;
        match note {
            Some(Note::Miss { duck, lite }) => {
                memo.observe(sql, false, ns);
                // the tests can switch the clock off: the estimate's own figure is the rent then
                let rent = if memo.observing.load(std::sync::atomic::Ordering::Relaxed) {
                    ns
                } else {
                    lite
                };
                if rent > duck {
                    self.shared.missed.add(rent - duck);
                }
            }
            // a read shorter than DuckDB's fixed cost can never win there: nothing is kept for it
            Some(Note::Seen) if ns > worth::cost::DUCK_FIXED_NS => {
                memo.observe(sql, false, ns);
            }
            Some(Note::Seen) => memo.calm(sql),
            _ => {}
        }
    }
}

const PLAIN_READ: &str = "SQLite: a plain read of a table starts and pays for no work on the copy, and the copy is not ready for it";

const NO_READER_NO_BUILD: &str = "SQLite: the pool has no reader connection (`Options.readers` is 0), so no background build of the copy starts; a forced read builds it";

fn last_work_failed(why: &str) -> String {
    format!(
        "SQLite: the last build or catch-up of the copy failed ({why}); none is tried again until the schema changes or a forced read runs"
    )
}

/// How long a read may wait for a rebuild that it pays for, ns, when ten times the predicted price is less and the read
/// saves at least as much (#748). The limit is there for a build that cannot get SQLite's write lock, not for a slow one.
const PAID_WAIT_NS: f64 = 5e9;

/// The most times the price of unrepaid background work doubles.
const BACKOFF_MAX: u32 = 8;

impl Memo {
    /// How many extra prices of a background build or catch-up the missed savings must pass before another one starts:
    /// none while the copy answered a read since the last one, then one, three, seven, and so on (#748). A trace that
    /// only appends, with one read between the batches, finds the copy stale at each read and would start a build at
    /// each; the sum of what was missed pays for one in a few reads, then in many.
    pub(crate) fn backoff(&self) -> f64 {
        let d = self
            .unrepaid
            .load(std::sync::atomic::Ordering::Relaxed)
            .min(BACKOFF_MAX);
        ((1u32 << d) - 1) as f64
    }

    fn window(&self) -> std::time::Duration {
        std::time::Duration::from_nanos(self.window_ns.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Whether the window of this judgement has passed.
    fn is_over(&self, j: &Judged) -> bool {
        j.at.elapsed() >= self.window() * (1u32 << j.span)
    }

    /// Whether `sql` is remembered as staying on SQLite, and the memory is still fresh.
    fn stays(&self, sql: &str) -> bool {
        with_key(sql, |key| {
            let map = self.map.read().unwrap_or_else(|e| e.into_inner());
            map.get(key)
                .is_some_and(|j| j.stays && j.at.elapsed() < self.window() * (1u32 << j.span))
        })
    }

    /// The time that SQLite gets first for `sql`, when a read of this shape ended within it and the memory is fresh (#947).
    fn quick(&self, sql: &str) -> Option<f64> {
        with_key(sql, |key| {
            let map = self.map.read().unwrap_or_else(|e| e.into_inner());
            map.get(key)
                .filter(|j| j.quick_ns > 0.0 && j.at.elapsed() < self.window() * (1u32 << j.span))
                .map(|j| j.quick_ns)
        })
    }

    /// Changes the entry of this shape. One whose verdict depends on the bound values is never judged for the map: it
    /// gets an entry here that holds only what the reads that SQLite got first left, for one window from when it was made or
    /// from the last read that ended in time: a loss alone does not renew it (#951).
    fn quick_entry(&self, sql: &str, change: impl Fn(&mut Judged)) {
        let entry = |key: &str| {
            let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
            map.get_mut(key).is_some_and(|j| {
                // a shape can also stop being judged, when an index with a condition is made
                let over = self.is_over(j);
                if over {
                    j.seen.lost = 0;
                }
                if over {
                    j.version = NOT_JUDGED;
                    j.stays = false;
                    j.span = 0;
                    j.at = std::time::Instant::now();
                }
                change(j);
                true
            })
        };
        with_key(sql, |key| {
            if !entry(key) {
                self.insert(key.into(), None, false, None, NOT_JUDGED);
                entry(key);
            }
        });
    }

    /// A read of this shape ended on SQLite within `ns`: the next one starts there without a new choice.
    fn set_quick(&self, sql: &str, ns: f64) {
        self.quick_entry(sql, |j| {
            if j.version == NOT_JUDGED {
                j.at = std::time::Instant::now();
            }
            j.quick_ns = ns;
            j.seen.lost = 0;
        });
    }

    /// A read of this shape did not end in the time that SQLite got first: the next one is chosen anew and gets less.
    fn lost_quick(&self, sql: &str) {
        self.quick_entry(sql, |j| {
            j.quick_ns = 0.0;
            j.seen.lost = j.seen.lost.saturating_add(1);
        });
    }

    /// The fresh estimate at zero changes waiting of `sql`, if one was made.
    fn fresh(&self, sql: &str) -> Option<Option<Estimate>> {
        with_key(sql, |key| {
            let map = self.map.read().unwrap_or_else(|e| e.into_inner());
            map.get(key)
                .filter(|j| j.version != NOT_JUDGED)
                .filter(|j| j.at.elapsed() < self.window() * (1u32 << j.span))
                .map(|j| j.est.clone())
        })
    }

    fn record(&self, sql: &str, est: Option<Estimate>, stays: bool, version: i64) {
        let key: Box<str> = with_key(sql, |key| key.into());
        self.insert(key, est, stays, None, version);
    }

    fn insert(
        &self,
        key: Box<str>,
        est: Option<Estimate>,
        stays: bool,
        gave_up: Option<(i64, i64)>,
        version: i64,
    ) {
        let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
        if map.len() >= MEMO_MAX && !map.contains_key(&key) {
            map.clear();
            self.suspects.store(0, std::sync::atomic::Ordering::Relaxed);
            self.any_gave_up
                .store(false, std::sync::atomic::Ordering::Relaxed);
        }
        if gave_up.is_some() {
            self.any_gave_up
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        // a new judgement keeps what the reads of the shape took
        let seen = map
            .get(&key)
            .map_or_else(Default::default, |j| self.kept(j));
        // a slow time that waits for a second one goes with the shape while it stays on SQLite, and no longer
        let mut suspect = map
            .get(&key)
            .map_or(0, |j| j.suspect.load(std::sync::atomic::Ordering::Relaxed));
        if suspect != 0 && !stays {
            suspect = 0;
            self.suspects
                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
        let rows = est.as_ref().map_or(0.0, |e| e.duck_rows);
        // the judgement that comes out as the one before it keeps its text longer
        let (span, rows) = match map.get(&key) {
            Some(p)
                if gave_up.is_none()
                    && p.gave_up.is_none()
                    && p.stays == stays
                    && p.version == version
                    && version >= 0
                    && rows <= p.rows * 2.0
                    && rows * 2.0 >= p.rows =>
            {
                ((p.span + 1).min(SPAN_MAX), p.rows)
            }
            _ => (0, rows),
        };
        map.insert(
            key,
            Judged {
                at: std::time::Instant::now(),
                est,
                stays,
                gave_up,
                seen,
                quick_ns: 0.0,
                suspect: std::sync::atomic::AtomicU64::new(suspect),
                span,
                version,
                rows,
            },
        );
    }

    /// The times that the reads of a shape took outlive its judgement. The tries that SQLite lost do not: one slow run
    /// would keep a read that is quick there away from it (#947). DuckDB's time of a shape that stayed on SQLite because of it
    /// is stale then: DuckDB runs it once more, so that one slow run there does not decide for good.
    fn kept(&self, j: &Judged) -> worth::Observed {
        let over = self.is_over(j);
        let small = j.quick_ns > 0.0 && j.est.as_ref().is_some_and(|e| !e.may_end_early);
        worth::Observed {
            lost: if over { 0 } else { j.seen.lost },
            stale: j.seen.stale || (over && j.seen.duck_ns.is_some() && (j.stays || small)),
            ..j.seen
        }
    }

    /// What the reads of this shape took, if the shape is remembered.
    pub(crate) fn seen(&self, sql: &str) -> worth::Observed {
        with_key(sql, |key| {
            let map = self.map.read().unwrap_or_else(|e| e.into_inner());
            map.get(key).map_or_else(Default::default, |j| self.kept(j))
        })
    }

    /// Adds the whole time of one read of this shape on an engine to the smoothed figure (#748). A shape that is not
    /// remembered gets none: the memory has no entry for it, and the bound of the map stays.
    ///
    /// A slow read of a shape that stays on SQLite on the plan's word joins the figure only when the read before it
    /// that was kept was slow too (#791): one slow read alone, the first or a later one, is held and moves nothing. The
    /// time that joins is the smaller of the two.
    pub(crate) fn observe(&self, sql: &str, duck: bool, ns: f64) {
        use std::sync::atomic::Ordering::Relaxed;
        if !self.observing.load(Relaxed) {
            return;
        }
        with_key(sql, |key| {
            let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
            if let Some(j) = map.get_mut(key)
                && j.version != NOT_JUDGED
            {
                let mut ns = ns;
                if !duck && j.stays {
                    let held = j.suspect.swap(0, Relaxed);
                    if held != 0 {
                        self.suspects.fetch_sub(1, Relaxed);
                    }
                    if ns > worth::cost::DUCK_FIXED_NS {
                        if held == 0 {
                            j.suspect.store(ns.to_bits(), Relaxed);
                            self.suspects.fetch_add(1, Relaxed);
                            return;
                        }
                        ns = ns.min(f64::from_bits(held));
                    }
                }
                let slot = if duck {
                    &mut j.seen.duck_ns
                } else {
                    &mut j.seen.lite_ns
                };
                let old = slot.filter(|_| !(duck && j.seen.stale));
                *slot = Some(worth::smooth(old, ns));
                j.seen.stale &= !duck;
                if duck
                    && let Some(e) = &j.est
                    && worth::decide(&e.clone().with_observed(j.seen), 0, 0.0, 0.0).duckdb
                {
                    j.seen.beaten = 0;
                }
                // a remembered "stays" that what was seen contradicts is judged again at the next read
                if !duck
                    && j.stays
                    && let Some(e) = &j.est
                    && worth::decide(&e.clone().with_observed(j.seen), 0, 0.0, 0.0).duckdb
                {
                    j.stays = false;
                    j.span = 0;
                }
            }
        });
    }

    /// A read of a shape that stays on SQLite took less than DuckDB's fixed cost: it takes back a slow read that no
    /// second one confirmed (#791). The fast path of a lookup pays one load, and the lookup of the entry only when some
    /// shape holds such a time.
    pub(crate) fn calm(&self, sql: &str) {
        use std::sync::atomic::Ordering::Relaxed;
        if self.suspects.load(Relaxed) == 0 || !self.observing.load(Relaxed) {
            return;
        }
        with_key(sql, |key| {
            let map = self.map.read().unwrap_or_else(|e| e.into_inner());
            if let Some(j) = map.get(key)
                && j.suspect.swap(0, Relaxed) != 0
            {
                self.suspects.fetch_sub(1, Relaxed);
            }
        });
    }

    /// Test only: sets what the reads of this remembered shape took.
    pub(crate) fn set_seen(&self, sql: &str, seen: worth::Observed) {
        with_key(sql, |key| {
            let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
            if let Some(j) = map.get_mut(key) {
                j.seen = seen;
            }
        });
    }

    /// Forgets every time that was kept.
    pub(crate) fn clear_seen(&self) {
        let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
        for j in map.values_mut() {
            j.seen = Default::default();
            j.quick_ns = 0.0;
            j.suspect.store(0, std::sync::atomic::Ordering::Relaxed);
        }
        self.suspects.store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// DuckDB answered a read of this shape in `ns`, the wait for the changes of the copy included: it takes at most that. A
    /// program that writes between its reads gives no other time, so it stands where none is known, for a small read (a
    /// longer one can be nearly all wait), and it replaces a stale one that is longer.
    fn at_most(&self, sql: &str, ns: f64) {
        if !self.observing.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        with_key(sql, |key| {
            let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
            if let Some(j) = map.get_mut(key)
                && j.version != NOT_JUDGED
            {
                match j.seen.duck_ns {
                    Some(old) if j.seen.stale => j.seen.duck_ns = Some(old.min(ns)),
                    None if ns <= worth::cost::SMALL_NS => j.seen.duck_ns = Some(ns),
                    _ => return,
                }
                j.seen.stale = false;
            }
        });
    }

    /// DuckDB took no less than SQLite's price for this shape, which was sent there: it stays on SQLite for a judgement that
    /// starts now, and each time that it comes to this again without DuckDB having won in between, for twice as long.
    fn beaten(&self, sql: &str) {
        with_key(sql, |key| {
            let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
            // a read that does not look for the remembered verdict first (Cypher) comes here each time: nothing is renewed
            if let Some(j) = map.get_mut(key)
                && !j.stays
            {
                j.stays = true;
                j.at = std::time::Instant::now();
                j.span = j.seen.beaten.min(SPAN_MAX);
                j.seen.beaten += 1;
            }
        });
    }

    /// The key of a read that gave up: the exact text and the values, never masked. `None` when it is
    /// longer than [`KEY_MAX`] (not remembered, so the map stays small). It starts with a byte that no
    /// statement starts with, so it never meets the key of a judged text.
    fn gave_up_key(sql: &str, params: &[Value]) -> Option<Box<str>> {
        if sql.len() > KEY_MAX {
            return None;
        }
        // formatting stops at the limit, so a huge value (a blob) is never written out whole
        struct Limited(String);
        impl std::fmt::Write for Limited {
            fn write_str(&mut self, s: &str) -> std::fmt::Result {
                if self.0.len() + s.len() > 2 * KEY_MAX {
                    return Err(std::fmt::Error);
                }
                self.0.push_str(s);
                Ok(())
            }
        }
        use std::fmt::Write;
        let mut key = Limited(String::new());
        write!(key, "\u{1}{sql}\u{1}{params:?}").ok()?;
        Some(key.0.into())
    }

    /// The data that `sql` with `params` gave up on, if it did.
    fn gave_up_on(&self, sql: &str, params: &[Value]) -> Option<(i64, i64)> {
        if !self.any_gave_up.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        let key = Self::gave_up_key(sql, params)?;
        let map = self.map.read().unwrap_or_else(|e| e.into_inner());
        map.get(&key).and_then(|j| j.gave_up)
    }

    pub(crate) fn len(&self) -> usize {
        self.map.read().unwrap_or_else(|e| e.into_inner()).len()
    }
}

/// Runs `f` on the key of `sql` in the memory: the text with the integer written after each `=` replaced by
/// `?` (so `WHERE id = 12345` and `WHERE id = ?` share a verdict), built in a buffer that each thread keeps
/// (no allocation on a hit).
///
/// Why this is safe: the estimate reads SQLite's plan, which names a value as `?` and is the same for every integer,
/// but for a table with a partial index or with counts in `sqlite_stat4` (`Estimate::varies`, judged for the most common value).
/// Two rare cases differ, a comparison of two constants (`1 = 0` and `1 = 1`) and an index on an
/// expression that holds a literal (`t(a = 1)`), and there a shared verdict costs only time within the
/// window. Only an integer directly after `=` is masked:
/// `<=`, `>=`, `!=`, ranges, `LIMIT`, `ORDER BY 2`, `IN` lists, `LIKE` patterns, strings and every other
/// literal keep their text and are judged for their exact text, as before. A verdict is a right answer
/// only for staying on SQLite, which is always correct, so a wrong one costs time within the window.
/// Quoted strings and names (`'`, `"`, backtick, `[ ]`, blob literals) and comments are copied unchanged.
fn with_key<R>(sql: &str, f: impl FnOnce(&str) -> R) -> R {
    if sql.len() > KEY_MAX {
        return f(sql);
    }
    thread_local! {
        static KEY: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
    }
    KEY.with(|k| match k.try_borrow_mut() {
        Ok(mut buf) => {
            buf.clear();
            mask_equalities(sql, &mut buf);
            f(&buf)
        }
        // not reached: `f` runs no routing
        Err(_) => f(sql),
    })
}

/// Whether the key of `sql` stands for texts with other values too.
pub(crate) fn has_masked_value(sql: &str) -> bool {
    with_key(sql, |key| key != sql)
}

fn mask_equalities(sql: &str, out: &mut String) {
    let b = sql.as_bytes();
    let (mut i, mut from) = (0, 0);
    let skip_to = |i: usize, close: &[u8]| -> usize {
        b[i + 1..]
            .windows(close.len())
            .position(|w| w == close)
            .map_or(b.len(), |p| i + 1 + p + close.len())
    };
    while i < b.len() {
        match b[i] {
            // a quoted string, name or blob literal; a doubled quote reads as two adjacent quoted parts
            q @ (b'\'' | b'"' | b'`') => i = skip_to(i, &[q]),
            b'[' => i = skip_to(i, b"]"),
            b'-' if b.get(i + 1) == Some(&b'-') => i = skip_to(i, b"\n"),
            b'/' if b.get(i + 1) == Some(&b'*') => i = skip_to(i, b"*/"),
            b'=' if i == 0 || !matches!(b[i - 1], b'<' | b'>' | b'!') => {
                let mut j = i + 1;
                while j < b.len() && b[j].is_ascii_whitespace() {
                    j += 1;
                }
                let mut k = j;
                while k < b.len() && b[k].is_ascii_digit() {
                    k += 1;
                }
                // a whole integer: not a real, a hex number, a name or a longer token
                let whole = b.get(k).is_none_or(|c| {
                    !(c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'$') || *c >= 0x80)
                });
                if k > j && whole {
                    out.push_str(&sql[from..j]);
                    out.push('?');
                    from = k;
                }
                i = k.max(i + 1);
            }
            _ => i += 1,
        }
    }
    out.push_str(&sql[from..]);
}

/// The reason of a read that a remembered give-up sent to SQLite (#719).
const GAVE_UP_REMEMBERED: &str =
    "SQLite: remembered, the copy gave up on this read and the data has not changed";

/// The reason of a read that a remembered verdict sent to SQLite.
const REMEMBERED: &str =
    "SQLite: remembered, a copy with no changes waiting could not pay for this statement either";

/// An engine that can run a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    /// SQLite, the file itself: the engine of everything that writes, and the fallback of every read.
    Sqlite,
    /// DuckDB over the maintained copy (feature `analytics`): faster for aggregates and scans,
    /// slower for lookups, as measured in `docs/research/duckdb-integration.md`.
    DuckDb,
}

/// The result of [`Database::query_routed`] and [`Database::query_on`]: the rows, which engine
/// produced them, and why.
#[derive(Debug)]
pub struct Routed {
    pub rows: Rows,
    /// The engine that ran the statement.
    pub engine: Engine,
    /// Why this engine ran it: the predicted times when the rule chose, the reason the statement
    /// stayed on SQLite when it did, or that the engine was forced.
    pub reason: Cow<'static, str>,
}

/// What the schema says about the meaning of names, read once per schema version.
#[derive(Debug, Default)]
pub(crate) struct Facts {
    /// The partial indexes, and the tables that have one, in lowercase: SQLite's plan of such a table can depend on the
    /// values of the statement (`Estimate::varies`).
    pub(crate) partial: HashSet<String>,
    pub(crate) partial_tables: HashSet<String>,
    /// How many rows the most common value of each index has, from `sqlite_stat4`, and when that was read.
    pub(crate) skew: std::sync::Mutex<Option<(std::time::Instant, Arc<worth::Skew>)>>,
    /// The column names SQLite gives a read, by its text (`None`: SQLite does not take it as a read). They follow from
    /// the text and the schema alone, so they live as long as the facts do, and are asked of SQLite once, not on every
    /// choice. Cleared at `NAMES_MAX` texts.
    names: std::sync::Mutex<std::collections::HashMap<String, Option<Vec<String>>>>,
    /// Each table with its own columns and their types.
    catalog: scope::Catalog,
    /// The verdict on a text, by the classes of its bound values: it follows from those and the schema, so the
    /// parser runs once. Cleared at `NAMES_MAX` texts.
    verdicts: std::sync::Mutex<Verdicts>,
    /// The schema version these facts were read at.
    pub(crate) version: i64,
    /// Lowercase names of the tables (not SQLite's own), for the estimate.
    pub(crate) tables: HashSet<String>,
    /// For a table, the name of SQLite's hidden key that no column takes, by the table's lowercase name: it follows from the
    /// schema, so the estimate asks for it once per schema version and table.
    pub(crate) rowid_alias:
        std::sync::Mutex<std::collections::HashMap<String, Option<&'static str>>>,
}

/// Whether the statement hands out every row and column of one table (#985).
pub(crate) fn whole_table(sql: &str, facts: &Facts) -> bool {
    parse::whole_table(sql, &facts.catalog)
}

/// For each text, the verdicts by the classes of the bound values: the text DuckDB gets, or the reason.
type Verdicts = HashMap<String, Vec<(Box<[u8]>, Verdict)>>;
type Verdict = std::result::Result<(Arc<str>, ZeroChoice), Arc<str>>;

/// The most texts whose column names a schema version's facts keep.
const NAMES_MAX: usize = 1024;

impl Database {
    /// Run one read on the engine named, for tests and benchmarks: the caller of the library uses
    /// [`Database::query`], which chooses.
    ///
    /// With [`Engine::Sqlite`] this is SQLite. With [`Engine::DuckDb`] the statement runs on the
    /// maintained copy (built when missing, and brought up to date with every committed transaction
    /// first) when [`routing`](crate::routing) can show that DuckDB gives SQLite's answer, however
    /// little it is worth; otherwise it runs on SQLite, and [`Routed::reason`] says why. The columns
    /// carry SQLite's names, booleans are `0` and `1`, and dates are text, as SQLite returns them.
    /// Without `ORDER BY`, the order of the rows is unspecified on both engines, and a
    /// floating-point sum may differ in its last digits (DuckDB adds in parallel).
    pub fn query_on(&self, sql: &str, params: &[Value], engine: Engine) -> Result<Routed> {
        if engine == Engine::Sqlite {
            return Ok(Routed {
                rows: self.query_sqlite(sql, params)?,
                engine,
                reason: "SQLite was asked for".into(),
            });
        }
        self.route(sql, params, false, false)
    }

    /// What [`Database::query`] does, with the engine that ran the statement and why: the rows from
    /// the copy when the answer is certain to be SQLite's (the typed check of the parsed statement), the copy is there and
    /// needs no rebuild, and the predicted time saved by this read is larger than the predicted wait to catch up
    /// (`worth.rs`, W2); otherwise from SQLite.
    pub fn query_routed(&self, sql: &str, params: &[Value]) -> Result<Routed> {
        self.route(sql, params, true, false)
    }

    /// `read` is [`Database::read`]: whatever runs on SQLite cannot write.
    pub(crate) fn route(
        &self,
        sql: &str,
        params: &[Value],
        automatic: bool,
        read: bool,
    ) -> Result<Routed> {
        let lite = |sql: &str| match read {
            true => self.read_sqlite(sql, params),
            false => self.query_sqlite(sql, params),
        };
        // before the text is a key of what is remembered (#1031)
        let sql = crate::without_mark(sql);
        // a text that is remembered as staying on SQLite goes there at once, before anything is read
        // (the key is the text as given, less that mark; `pgvector` below returns it unchanged for a text it keeps, and a
        // text it rewrites is never recorded under its given form)
        if automatic && !shadow_mode() && self.shared.judged.stays(sql) {
            let started = std::time::Instant::now();
            let rows = lite(sql)?;
            self.observe_sqlite(sql, Some(Note::Seen), started.elapsed().as_nanos() as f64);
            return Ok(Routed {
                rows,
                engine: Engine::Sqlite,
                reason: Cow::Borrowed(REMEMBERED),
            });
        }
        // the choice is made on SQLite's form of a pgvector operator (#611), as the read runs
        let sql = &*crate::pgvector(sql)?;
        // shadow mode (#651): the automatic choice tries the copy for every read, whatever it is
        // worth, and the answer is checked against SQLite's
        let shadow = automatic && shadow_mode();
        note(None);
        let first = self.quick_or_copy(sql, params, automatic && !shadow, || lite(sql))?;
        match first {
            First::Quick(rows) => Ok(Routed {
                rows,
                engine: Engine::Sqlite,
                reason: Cow::Borrowed(QUICK),
            }),
            First::Copy(Ok((rows, reason))) => {
                let want = shadow.then(|| lite(sql));
                // the check said yes on the way, and the copy answered all the same
                if take_note() == Some(Note::Stopped) {
                    return Err(crate::interrupted());
                }
                if let Some(want) = want
                    && let Some(why) = disagreement(sql, &want, &rows)
                {
                    return Err(crate::Error::Misuse(format!(
                        "shadow mode: the copy and SQLite disagree on `{sql}` ({params:?}): {why}"
                    ).into()));
                }
                let mut rows = rows;
                rows.from_copy = true;
                Ok(Routed {
                    rows,
                    engine: Engine::DuckDb,
                    reason,
                })
            }
            First::Copy(Err(reason)) => {
                let noted = take_note();
                if noted == Some(Note::Stopped) {
                    return Err(crate::interrupted());
                }
                let started = std::time::Instant::now();
                let rows = lite(sql)?;
                self.observe_sqlite(sql, noted, started.elapsed().as_nanos() as f64);
                Ok(Routed {
                    rows,
                    engine: Engine::Sqlite,
                    reason,
                })
            }
        }
    }

    /// The rows from the copy and why, or the reason they come from SQLite. `tried`: SQLite had its time first for this
    /// read and did not end within it (#947).
    pub(crate) fn try_copy(
        &self,
        sql: &str,
        params: &[Value],
        automatic: bool,
        tried: bool,
    ) -> std::result::Result<(Rows, Cow<'static, str>), Cow<'static, str>> {
        // the common case of a write must cost nothing here
        if automatic && crate::sql_kind(sql) != crate::Kind::Read {
            return Err("not a read".into());
        }
        // a read that the exact aggregate gave up on goes to SQLite until the data has changed (#719): one
        // lookup, and a read of the change log only for such a read
        if let Some(mark) = self.shared.judged.gave_up_on(sql, params)
            && self.data_mark().is_ok_and(|now| now == mark)
        {
            return Err(GAVE_UP_REMEMBERED.into());
        }
        self.shared
            .judged
            .long_paths
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // the time of the decision itself (#616); a forced read takes none
        let timer = automatic.then(|| DecisionTimer::new(&self.shared.judged));
        let timer = timer.as_ref();
        // no text is made for it, as every read of a database in memory comes here (#347)
        if self.path().is_none() {
            return Err("a database in memory has no copy".into());
        }
        let file = self.copy_home()?;
        if self.shared.held_by_this_thread() {
            return Err(
                "the thread holds a transaction block, and the copy holds committed data".into(),
            );
        }
        self.check_copy_readers(file, !automatic)
            .map_err(|e| e.to_string())?;
        if self.writer_has_local() {
            return Err(
                "the connection has temp objects or attached databases that the copy does not see"
                    .into(),
            );
        }
        // the build that was last started when this read began: a build that starts after it was not used by this read
        let started_builds = self
            .shared
            .judged
            .build_gen
            .load(std::sync::atomic::Ordering::Relaxed);
        // the first call sets up the copy's log and triggers, which is a schema change of its own:
        // a change seen between the facts and the answer is tried once more
        let mut attempt = 0;
        // the build or catch-up that this read waited for, whichever pass it was in
        let mut waited = None;
        let (rows, names, reason) = loop {
            attempt += 1;
            // the first pass counts the entry checks too
            let facts_at = timer.map(|t| {
                if attempt == 1 {
                    t.start
                } else {
                    std::time::Instant::now()
                }
            });
            let (version, facts) = self
                .facts()
                .map_err(|e| format!("the schema could not be read: {e}"))?;
            // SQLite names the columns and says whether it takes the statement as one read; only what it has
            // prepared is parsed
            let names = self
                .sqlite_columns(sql, &facts)
                .map_err(|e| format!("SQLite does not take the statement: {e}"))?
                .ok_or("SQLite does not take the statement as a read")?;
            let (duck_sql, zero_choice) = verdict(sql, params, &facts)?;
            // these pragmas are settings of SQLite's connections, which the copy does not follow
            if self.reverses_unordered_selects() {
                return Err(
                    "`PRAGMA reverse_unordered_selects` is on, which the copy does not follow"
                        .into(),
                );
            }
            if duck_sql.contains(" LIKE ") && self.case_sensitive_like() {
                return Err(
                    "`PRAGMA case_sensitive_like` is on, which the copy does not follow".into(),
                );
            }
            if let (Some(t), Some(at)) = (timer, facts_at) {
                t.add(0, at);
            }
            // the break-even rule is checked once here, from the state the router read, and again
            // inside the snapshot that the catch-up uses (the gate), where the pending count is
            // the one the catch-up will pay
            let mut join = None;
            let (first, est) = if automatic {
                let worth_at = timer.map(|_| std::time::Instant::now());
                let judged = self.worth(sql, params, &facts, tried);
                if let (Some(t), Some(at)) = (timer, worth_at) {
                    t.add(1, at);
                }
                let (r, e, joined) = judged?;
                join = joined;
                waited = joined.or(waited);
                (Cow::Owned(r), Some(e))
            } else {
                (
                    Cow::Borrowed("DuckDB was asked for and its answer is certain to be SQLite's"),
                    None,
                )
            };
            let verdict = std::cell::RefCell::new(None::<String>);
            let gate = |pending: i64| {
                let gate_at = timer.map(|_| std::time::Instant::now());
                let out = (|| {
                    // a gate is passed only with an estimate
                    let Some(e) = est.as_ref() else {
                        return Ok(std::time::Duration::ZERO);
                    };
                    let v =
                        worth::decide(e, pending, self.shared.missed.get(), self.catch_up_base());
                    if pending > 0 && parse::plain_full_read(sql) {
                        return Err(PLAIN_READ.to_string());
                    }
                    if v.duckdb {
                        *verdict.borrow_mut() = Some(v.reason);
                        // a read that waited for a catch-up says nothing of what DuckDB takes
                        if pending == 0 {
                            note(Some(Note::DuckClean));
                        } else if peek_note() == Some(Note::DuckClean) {
                            note(None);
                        }
                        Ok(std::time::Duration::from_nanos(v.saving as u64))
                    } else {
                        // the backlog grew since the check above: this read stays on SQLite, a miss too
                        if v.saving > 0.0 {
                            note(Some(Note::Miss {
                                duck: e.duck_ns(),
                                lite: worth::cost::SQLITE_FIXED_NS + e.sqlite_ns,
                            }));
                        }
                        Err(v.reason)
                    }
                })();
                if let (Some(t), Some(at)) = (timer, gate_at) {
                    t.add(2, at);
                }
                out
            };
            // a read that was asked to stop does not go on to run on DuckDB
            if peek_note() == Some(Note::Stopped) {
                return Err("SQLite: the caller stopped the read".into());
            }
            let ran = std::time::Instant::now();
            let gated = self.analytical_gated_at(
                &duck_sql,
                params,
                est.as_ref().map(|_| &gate as Gate<'_>),
                join,
                zero_choice,
            );
            // a read of DuckDB that had nothing to catch up: its own time is what DuckDB takes for this shape (#748)
            // (a read that joined a catch-up waited for it: its time says nothing of DuckDB's)
            if matches!(gated, Ok(Gated::Rows(..))) && est.is_some() {
                let ns = ran.elapsed().as_nanos() as f64;
                if join.is_none() && peek_note() == Some(Note::DuckClean) {
                    self.shared.judged.observe(sql, true, ns);
                } else {
                    self.shared.judged.at_most(sql, ns);
                }
            }
            // the catch-up was tried, or a forced read made one (it may have failed): the sum starts
            // again, so that a failing catch-up is not tried on every read
            if est.is_none() || verdict.borrow().is_some() {
                self.shared.missed.reset();
            }
            let (rows, answered_at) =
                match gated.map_err(|e| format!("the copy could not answer: {e}"))? {
                    Gated::Rows(rows, v) => {
                        // the copy answered: the work done for it was repaid
                        if automatic
                            && self
                                .shared
                                .judged
                                .build_gen
                                .load(std::sync::atomic::Ordering::Relaxed)
                                == waited.unwrap_or(started_builds)
                        {
                            self.shared
                                .judged
                                .unrepaid
                                .store(0, std::sync::atomic::Ordering::Relaxed);
                        }
                        (rows, v)
                    }
                    Gated::Refused(why) => return Err(why.into()),
                    Gated::GaveUp(e, watermark, answered) => {
                        // the copy's answer could not be proven to have SQLite's bits (exact_sum.rs, #1407); SQLite answers, and
                        // the repeat of this read does not try the copy while the data is the same. A
                        // schema change since the facts (the first call sets up the triggers) is tried
                        // once more, as for rows
                        if answered == version {
                            if let Some(key) = Memo::gave_up_key(sql, params) {
                                self.shared.judged.insert(
                                    key,
                                    None,
                                    false,
                                    Some((answered, watermark)),
                                    -1,
                                );
                            }
                            return Err(format!("the copy could not answer: {e}").into());
                        }
                        if attempt == 2 {
                            return Err("the schema changed while the statement was checked".into());
                        }
                        continue;
                    }
                };
            let reason = verdict.into_inner().map_or(first, Cow::Owned);
            // the schema facts, the column names and the copy must come from one schema (the version
            // only grows, so equal at both ends means no change between)
            if answered_at == version {
                break (rows, names, reason);
            }
            if attempt == 2 {
                return Err("the schema changed while the statement was checked".into());
            }
        };
        Ok((same_shape(rows, names)?, reason))
    }

    /// W2 for one statement: `Ok(reason)` when DuckDB pays and the copy is ready, `Err(reason)` when
    /// SQLite runs it. When DuckDB would pay if the copy were fresh and the copy is missing or due for
    /// a rebuild, SQLite runs the read, and one background build of the copy starts once the savings missed pass its
    /// price (#616, #861).
    fn worth(
        &self,
        sql: &str,
        params: &[Value],
        facts: &Facts,
        tried: bool,
    ) -> std::result::Result<(String, Estimate, Option<u64>), String> {
        // what the reads of this shape really took joins the estimate (#748)
        let mut seen = self.shared.judged.seen(sql);
        let lost = seen.lost;
        if seen.stale {
            seen.duck_ns = None;
        }
        // SQLite first, for a share of what DuckDB takes (#947). A wait for the copy is not in it: a read that takes
        // longer than that share is one that a fresh copy wins, and the choice below goes on to the wait or the catch-up.
        // It also comes before work in the background: a read that is quick on SQLite does not start any
        let quick_first = |e: &Estimate| {
            let time = e.sqlite_first_ns(lost).filter(|_| {
                !tried
                    && self
                        .shared
                        .judged
                        .observing
                        .load(std::sync::atomic::Ordering::Relaxed)
            });
            if let Some(ns) = time {
                note(Some(Note::Quick(ns)));
            }
            time.is_some()
        };
        let building = self.copy_building();
        // the estimate with no changes waiting comes first: a read that DuckDB could not win even with a
        // fresh copy stays on SQLite without reading the state of the copy, and is remembered (#616). A
        // verdict that another value could change is not: the estimate is made anew for each read (#1072).
        let judged = &self.shared.judged;
        let pre: Estimate = {
            let (est, made) = match judged.fresh(sql) {
                Some(e) => (e, false),
                None => (
                    self.snapshot(|c| worth::estimate(c, sql, params, facts))
                        .map_err(|e| format!("SQLite: the plan could not be read: {e}"))??,
                    true,
                ),
            };
            let varies = est.as_ref().is_some_and(|e| e.varies);
            if varies {
                seen = worth::Observed::default();
            }
            // the cache holds the plan's own estimate; what was seen is applied to a copy at each read
            let raw = est;
            let est = raw.clone().map(|e| e.with_observed(seen));
            // a plan that the estimate cannot size is never sent to the copy: it stays on SQLite, and is remembered as such
            let stays = est
                .as_ref()
                .is_none_or(|e| !worth::decide(e, 0, 0.0, 0.0).duckdb);
            // only a new estimate starts a window: a text read every second must still be judged again
            let by_time = stays && est.as_ref().is_some_and(|e| e.duck_observed_ns.is_some());
            if made && !varies {
                judged.record(sql, raw.clone(), stays && !by_time, facts.version);
            }
            if stays && est.is_none() {
                return Err("SQLite: the plan names something the estimate cannot size".into());
            }
            if stays {
                if by_time {
                    judged.beaten(sql);
                }
                // SQLite's time is kept when it is more than DuckDB's fixed cost, so that a shape that the plan sized too
                // small can be judged again (`observe_sqlite`)
                note(Some(Note::Seen));
                let v = worth::decide(est.as_ref().expect("stays"), 0, 0.0, 0.0);
                return Err(format!(
                    "SQLite is enough even with no changes waiting: {}",
                    v.reason
                ));
            }
            // the plan's own estimate goes on: it is remembered as the plan gave it, and what was seen is applied to a copy
            raw.expect("sized")
        };
        // a plain read of a table uses a copy that other reads paid for, and only one with nothing to catch up: it
        // waits for no work on the copy, starts none, and adds nothing to what pays for it (#985)
        // The text is parsed only when there is such work
        if building && parse::plain_full_read(sql) {
            return Err(PLAIN_READ.into());
        }
        if building {
            // a read that saves more than the predicted price of the whole catch-up that runs waits for it on the lock, and
            // then the copy is fresh (#748). The price is a prediction: the lock has no deadline, so a catch-up that runs
            // longer than predicted holds the read for as long
            let generation = judged.build_gen.load(std::sync::atomic::Ordering::Relaxed);
            let price = judged
                .catch_up_price_ns
                .load(std::sync::atomic::Ordering::Relaxed) as f64;
            let est = pre.with_observed(seen);
            let v = worth::decide(&est, 0, 0.0, 0.0);
            // no read waits for a retry of work that the writes outran
            if price > 0.0 && !self.copy_gave_up_for_log() && v.saving > price {
                if quick_first(&est) {
                    return Err(QUICK.into());
                }
                return Ok((
                    format!(
                        "DuckDB pays after the background catch-up that runs (predicted wait at most {:.2} ms, predicted saving {:.2} ms)",
                        price / 1e6,
                        v.saving / 1e6
                    ),
                    est,
                    Some(generation),
                ));
            }
            return Err(
                "SQLite: copy building (a build or a catch-up of the copy runs in the background)"
                    .into(),
            );
        }
        let (pending, rebuild, useless_log, position) = match self
            .copy_pending()
            .map_err(|e| format!("the copy cannot be read: {e}"))?
        {
            CopyState::Ready { pending, high } => (pending, None, false, high),
            CopyState::Rebuild { version, logged } => (0, Some(version), logged, -1),
            CopyState::Busy => {
                return Err("SQLite: copy building or catching up on another thread".into());
            }
        };
        let est = pre.with_observed(seen);
        if (rebuild.is_some() || pending > 0) && parse::plain_full_read(sql) {
            return Err(PLAIN_READ.into());
        }
        let base = self.catch_up_base();
        let verdict = worth::decide(&est, pending, self.shared.missed.get(), base);
        // a catch-up that failed in the background fails again here: no read waits for it again until the schema
        // changes or a forced read runs; one that failed on a value, until the log moves (#823)
        if verdict.duckdb
            && pending > 0
            && let Some(why) = self.build_failure(Some(position))
        {
            return Err(last_work_failed(&why));
        }
        // background work that was not used since it was last started is paid for again by what was missed (#748)
        let debt = self.shared.judged.backoff();
        let missed = self.shared.missed.get();
        let wait = worth::cost::catchup_ns(base, est.duck_rows, pending);
        // after work that gave up for SQLite's log, a read that repays a catch-up by itself waits its turn too
        let gave_up = self.copy_gave_up_for_log();
        let own = gave_up && verdict.duckdb && pending > 0;
        let held_back =
            (verdict.catch_up || own) && !worth::due(verdict.saving, missed, wait, debt);
        if verdict.catch_up && !held_back && rebuild.is_none() {
            // this read does not repay the catch-up, and the misses before it do: the catch-up runs on a thread of its
            // own, as a rebuild does, this read is answered by SQLite, and the sum starts again (#748)
            if quick_first(&est) {
                return Err(QUICK.into());
            }
            self.shared.missed.reset();
            note(Some(Note::Seen));
            let price = worth::cost::catchup_ns(base, est.duck_rows, pending) as u64;
            return Err(match self.start_build(price) {
                Started::Building => format!("SQLite: copy catching up (started in the background, no read waits for it). {}", verdict.reason),
                Started::NoReader => "SQLite: the pool has no reader connection (`Options.readers` is 0), so no background catch-up of the copy starts; a forced read catches it up".to_string(),
                Started::Failed(why) => last_work_failed(&why),
            });
        }
        if !verdict.duckdb || held_back {
            // a read that a fresh copy would have won adds to the sum what SQLite really takes for it beyond DuckDB's
            // time, once SQLite has run it (`observe_sqlite`, #748)
            if verdict.saving > 0.0 {
                note(Some(Note::Miss {
                    duck: est.duck_ns(),
                    lite: worth::cost::SQLITE_FIXED_NS + est.sqlite_ns,
                }));
            }
            if held_back {
                let why = if gave_up {
                    "the last one gave up as SQLite's log grew too large while writes went on"
                } else {
                    "the last background work of the copy has not answered a read yet"
                };
                return Err(format!(
                    "SQLite: the catch-up is held back, {why}. {}",
                    verdict.reason
                ));
            }
            return Err(verdict.reason);
        }
        match rebuild {
            None => {
                if quick_first(&est) {
                    return Err(QUICK.into());
                }
                if pending == 0 {
                    note(Some(Note::DuckClean));
                }
                Ok((verdict.reason, est, None))
            }
            Some(_) => {
                // no build until the schema changes or a forced read runs, so the log that only a build would replace
                // goes now (#867)
                if let Some(why) = self.build_failure(None) {
                    if useless_log {
                        self.start_log_drop();
                    }
                    return Err(last_work_failed(&why));
                }
                // a build copies every table, not the ones of this statement: it is priced by what the copy would hold
                let size = |fresh: bool| {
                    self.snapshot(|c| crate::analytics::copy_size(c, &self.shared.analytics, fresh))
                        .map(|s| worth::cost::build_ns(s.tables, s.rows, s.bytes))
                        .map_err(|e| {
                            format!("SQLite: the tables of the copy could not be sized: {e}")
                        })
                };
                let mut price = size(false)?;
                if (verdict.saving > price || worth::due(verdict.saving, missed, price, debt))
                    && self.shared.readers.max > 0
                {
                    // about to build: sized again, since a table can have grown inside the same pages of the file
                    price = size(true)?;
                }
                // a build that gave up for the log is not waited for again at once: it waits its turn as any unused work
                if verdict.saving > price && !gave_up {
                    if quick_first(&est) {
                        return Err(QUICK.into());
                    }
                    // this read alone saves more than the rebuild costs, so it waits for it, as a read waits for a
                    // catch-up that it repays (#748). In the background, the rebuild would be done after SQLite's answer,
                    // and the next batch of writes would make the copy stale again before a read used it
                    self.shared.missed.reset();
                    // no longer than the read saves; the price is a prediction, and a busy or slow machine takes many
                    // times as long
                    let limit = std::time::Duration::from_nanos(
                        verdict.saving.min(PAID_WAIT_NS.max(10.0 * price)) as u64,
                    );
                    return match self.build_and_wait(price as u64, limit) {
                        Ok(generation) => Ok((
                            format!(
                                "DuckDB pays after a rebuild of the copy (predicted wait {:.2} ms, predicted saving {:.2} ms)",
                                price / 1e6,
                                verdict.saving / 1e6
                            ),
                            est,
                            Some(generation),
                        )),
                        Err(why) => {
                            note(Some(Note::Miss {
                                duck: est.duck_ns(),
                                lite: worth::cost::SQLITE_FIXED_NS + est.sqlite_ns,
                            }));
                            Err(why)
                        }
                    };
                }
                // no background build can start: say why now, not only on the read that would pay, and keep the sum
                if self.shared.readers.max == 0 {
                    return Err(NO_READER_NO_BUILD.to_string());
                }
                if !worth::due(verdict.saving, missed, price, debt) {
                    // no build until what the reads missed pays for it (#861): this read adds to the sum, and the writes until
                    // then log nothing
                    if useless_log {
                        self.start_log_drop();
                    }
                    note(Some(Note::Miss {
                        duck: est.duck_ns(),
                        lite: worth::cost::SQLITE_FIXED_NS + est.sqlite_ns,
                    }));
                    let why = if gave_up {
                        "the last one gave up as SQLite's log grew too large while writes went on"
                    } else if debt > 0.0 {
                        "the last background work of the copy has not answered a read yet"
                    } else {
                        "the savings that reads missed have not passed its price"
                    };
                    return Err(format!(
                        "SQLite: the build of the copy is held back, {why} (predicted build {:.2} ms). If it were ready: {}",
                        price / 1e6,
                        verdict.reason
                    ));
                }
                if quick_first(&est) {
                    return Err(QUICK.into());
                }
                self.shared.missed.reset();
                // a read that comes meanwhile and saves more than this waits for it
                Err(match self.start_build(price as u64) {
                    Started::Building => format!(
                        "SQLite: copy building (the copy is missing or due for a rebuild; a build runs in the background). If it were ready: {}",
                        verdict.reason
                    ),
                    Started::NoReader => NO_READER_NO_BUILD.to_string(),
                    Started::Failed(why) => last_work_failed(&why),
                })
            }
        }
    }

    /// The names SQLite gives the columns of a read, `None` when the statement is not read only.
    fn sqlite_columns(&self, sql: &str, facts: &Facts) -> Result<Option<Vec<String>>> {
        // the names are kept as a new connection gives them; `PRAGMA full_column_names` and `short_column_names`
        // change them
        let as_new = |settings: u8| {
            settings & crate::COLUMN_NAMES == crate::NEW_SETTINGS & crate::COLUMN_NAMES
        };
        if as_new(
            self.shared
                .settings
                .load(std::sync::atomic::Ordering::Relaxed),
        ) && let Some(known) = lock(&facts.names).get(sql)
        {
            return Ok(known.clone());
        }
        let (version, settings, found) = self.snapshot(|c| {
            // `prepare` uses the schema this connection loaded last, however old: a statement that runs on the
            // schema table makes it load the one of this snapshot
            crate::analytics::row_cached(
                c,
                "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema)",
                [],
                |r| r.get::<_, bool>(0),
            )?;
            let version: i64 =
                crate::analytics::row_cached(c, "PRAGMA schema_version", [], |r| r.get(0))?;
            crate::one_statement(sql)?;
            let st = c.conn.prepare(sql)?;
            let names: Option<Vec<String>> = st
                .readonly()
                .then(|| st.column_names().map(String::from).collect());
            Ok((version, c.settings.get(), names))
        })?;
        // kept for the schema of the facts only
        if version != facts.version || !as_new(settings) {
            return Ok(found);
        }
        let mut known = lock(&facts.names);
        if known.len() >= NAMES_MAX {
            known.clear();
        }
        known.insert(sql.to_string(), found.clone());
        Ok(found)
    }

    pub(crate) fn facts(&self) -> Result<(i64, Arc<Facts>)> {
        self.snapshot(|c| {
            let version: i64 = crate::analytics::row_cached(c, "PRAGMA schema_version", [], |r| r.get(0))?;
            let mut slot = lock(&self.shared.analytics.1);
            if let Some((v, facts)) = slot.as_ref()
                && *v == version
            {
                return Ok((version, facts.clone()));
            }
            let (mut partial, mut partial_tables) = (HashSet::new(), HashSet::new());
            {
                let mut st = c.conn.prepare(
                    "SELECT lower(s.name), l.name FROM main.sqlite_schema s, temp.pragma_index_list(s.name, 'main') l \
                     WHERE s.type = 'table' AND l.partial = 1",
                )?;
                let mut rows = st.query([])?;
                while let Some(r) = rows.next()? {
                    partial_tables.insert(r.get::<_, String>(0)?);
                    partial.insert(r.get::<_, String>(1)?.to_lowercase());
                }
            }
            let mut tables = HashSet::new();
            {
                let mut st = c.conn.prepare(
                    "SELECT lower(name) FROM main.sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
                )?;
                let mut rows = st.query([])?;
                while let Some(r) = rows.next()? {
                    tables.insert(r.get::<_, String>(0)?);
                }
            }
            let mut catalog = scope::Catalog::default();
            let mut st = c.conn.prepare(
                "SELECT lower(s.name), lower(p.name), coalesce(p.type, ''), p.hidden FROM main.sqlite_schema s \
                 JOIN temp.pragma_table_xinfo(s.name) p WHERE s.type = 'table' AND s.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
            )?;
            let mut rows = st.query([])?;
            while let Some(r) = rows.next()? {
                let (table, name, declared): (String, String, String) =
                    (r.get(0)?, r.get(1)?, r.get(2)?);
                // a hidden column of a virtual table is no column of `*`
                if r.get::<_, i64>(3)? != 1 {
                    // asked of SQLite, which has the schema of this snapshot once the statement above stepped;
                    // no answer counts as another collation
                    let binary = crate::catalog::collation(&c.conn, &table, &name)?
                        .is_some_and(|name| name.eq_ignore_ascii_case("BINARY"));
                    catalog.add(table, name, &declared, binary);
                }
            }
            let facts = Arc::new(Facts {
                partial,
                partial_tables,
                skew: Default::default(),
                names: Default::default(),
                catalog,
                verdicts: Default::default(),
                version,
                tables,
                rowid_alias: Default::default(),
            });
            *slot = Some((version, facts.clone()));
            Ok((version, facts))
        })
    }
}

/// The text DuckDB gets for a statement that means the same there, and its [`ZeroChoice`], or the reason that it runs on SQLite
/// (`walk.rs`, after the checks of the bound values here). Remembered in `facts` by the text and the class of
/// each bound value, which is all of a value that the rules read.
fn verdict(
    sql: &str,
    params: &[Value],
    facts: &Facts,
) -> std::result::Result<(Arc<str>, ZeroChoice), Cow<'static, str>> {
    let class = |p: &Value| match p {
        Value::Null => 0u8,
        Value::Integer(v) if v.unsigned_abs() > (1u64 << 53) => 1,
        Value::Integer(_) => 2,
        Value::Real(f) if f.is_finite() => 3,
        Value::Real(_) => 4,
        Value::Text(_) | Value::Date(_) | Value::DateTime(_) => 5,
        Value::Blob(_) => 6,
        Value::Boolean(_) => 7,
        Value::List(_) | Value::Map(_) | Value::Entity(_) => 8,
    };
    let known = |v: &Verdict| v.clone().map_err(|why| Cow::from(why.to_string()));
    if let Some(all) = lock(&facts.verdicts).get(sql)
        && let Some((_, v)) = all
            .iter()
            .find(|(c, _)| c.iter().copied().eq(params.iter().map(class)))
    {
        return known(v);
    }
    let made: Verdict = params_kept(params)
        .and_then(|()| parse::rewritten(sql, params, &facts.catalog))
        .map(|(text, zero_choice)| (Arc::from(text), zero_choice))
        .map_err(Arc::from);
    let out = known(&made);
    let mut all = lock(&facts.verdicts);
    if all.len() >= NAMES_MAX {
        all.clear();
    }
    let of_text = all.entry(sql.to_string()).or_default();
    // a text is bound with few classes of values; more than this is not worth keeping
    if of_text.len() < 8 {
        of_text.push((params.iter().map(class).collect(), made));
    }
    out
}

/// The bound values that no statement may have on the copy.
fn params_kept(params: &[Value]) -> std::result::Result<(), String> {
    if params
        .iter()
        .any(|p| matches!(p, Value::Real(f) if !f.is_finite()))
    {
        return Err(
            "a parameter is NaN or infinite, which SQLite binds as NULL or differently".into(),
        );
    }
    // SQLite makes text of a blob that it concatenates; DuckDB keeps a blob, or writes its bytes as `\xFF`
    if params.iter().any(|p| matches!(p, Value::Blob(_))) {
        return Err("a parameter is a blob, which SQLite and DuckDB do not treat alike".into());
    }
    // DuckDB turns an INTEGER column into DOUBLE beside a REAL, and loses an integer beyond 2^53, which SQLite
    // compares exactly
    if params
        .iter()
        .any(|p| matches!(p, Value::Integer(v) if v.unsigned_abs() > (1u64 << 53)))
    {
        return Err("an integer parameter beyond 2^53 is compared exactly beside a REAL in SQLite and as DOUBLE in DuckDB".into());
    }
    if params.iter().any(|p| matches!(p, Value::Real(_))) {
        return Err("a REAL parameter against an INTEGER column is compared exactly in SQLite and as DOUBLE in DuckDB".into());
    }
    Ok(())
}

/// Shadow mode, for CI (#651): `HUMEMDB_SHADOW=1` makes `Database::query` try the copy for every read
/// (the break-even rule is skipped) and compare the answer with SQLite's; a difference is an error that
/// fails the test that made the call. Nothing else reads the variable. It is read once: from Python set it
/// before `import humemdb` (`init_for_fork`).
pub(crate) fn shadow_mode() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("HUMEMDB_SHADOW").is_ok_and(|v| v == "1"))
}

/// How the copy's answer differs from SQLite's, `None` when it is the same: the same error or no error,
/// the same columns, and the same cells by type and value (a REAL by its bits, `-0.0` is not `0.0`).
/// The rows are compared in order when the statement has `ORDER BY`, as a set otherwise (the order is
/// unspecified). The one tolerance is a REAL under `sum` or `avg`, which DuckDB adds in parallel and
/// SQLite adds with compensation: a relative `1e-9`.
pub(crate) fn disagreement(sql: &str, want: &Result<Rows>, got: &Rows) -> Option<String> {
    let want = match want {
        Ok(w) => w,
        Err(e) => return Some(format!("SQLite raises `{e}` and the copy answers")),
    };
    if want.columns != got.columns {
        return Some(format!(
            "columns {:?} against {:?}",
            want.columns, got.columns
        ));
    }
    // the words of the statement outside its string literals
    let lower: String = sql
        .to_lowercase()
        .split('\'')
        .step_by(2)
        .collect::<Vec<_>>()
        .join(" ");
    let loose = lower.contains("sum(") || lower.contains("avg(");
    let (mut a, mut b) = (want.to_values(), got.to_values());
    if a.len() != b.len() {
        return Some(format!("{} rows against {}", a.len(), b.len()));
    }
    if !lower.contains("order by") {
        a.sort_by_cached_key(|r| format!("{r:?}"));
        b.sort_by_cached_key(|r| format!("{r:?}"));
    }
    for (ra, rb) in a.iter().zip(&b) {
        for (x, y) in ra.iter().zip(rb) {
            let same = match (x, y) {
                (Value::Real(p), Value::Real(q)) if loose => {
                    p.to_bits() == q.to_bits()
                        || (*p == 0.0 && *q == 0.0)
                        || (p.is_finite()
                            && q.is_finite()
                            && (p - q).abs() <= 1e-9 * p.abs().max(q.abs()).max(1.0))
                }
                (Value::Real(p), Value::Real(q)) => {
                    p.to_bits() == q.to_bits() || (*p == 0.0 && *q == 0.0)
                }
                (p, q) => std::mem::discriminant(p) == std::mem::discriminant(q) && p == q,
            };
            if !same {
                return Some(format!("{x:?} against {y:?} in {ra:?} against {rb:?}"));
            }
        }
    }
    None
}

/// The copy's rows under SQLite's column names, with values as SQLite returns them.
fn same_shape(rows: Rows, names: Vec<String>) -> std::result::Result<Rows, String> {
    let width = rows.columns.len();
    if names.len() != width {
        return Err(format!(
            "SQLite has {} columns and the copy {width}",
            names.len()
        ));
    }
    let mut out = Rows::with_columns(names.into());
    for row in rows.iter() {
        for cell in row.iter() {
            let v = match cell.to_value() {
                Value::Boolean(b) => Value::Integer(i64::from(b)),
                Value::Date(s) | Value::DateTime(s) => Value::Text(s),
                other => other,
            };
            out.push_value(v).map_err(|e| e.to_string())?;
        }
        out.end_row().map_err(|e| e.to_string())?;
    }
    out.truncated |= rows.truncated;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::Memo;
    use crate::worth::{self, Estimate};

    const LOOKUP: &str = "SELECT amount FROM big WHERE id = ?";

    /// A remembered lookup of a table of 200,000 rows: the plan touches one row, so it stays on SQLite.
    fn lookup_memo() -> Memo {
        let memo = Memo::default();
        let est = Estimate {
            sqlite_ns: 450.0,
            duck_rows: 200_000.0,
            touched: 1.0,
            duck_observed_ns: None,
            may_end_early: false,
            only_counts: false,
            varies: false,
            whole_table: false,
        };
        memo.record(LOOKUP, Some(est), true, 0);
        memo
    }

    #[test]
    fn what_was_lost_is_counted_for_a_shape_that_is_never_judged() {
        let memo = Memo::default();
        for n in 1..=3 {
            memo.lost_quick(LOOKUP);
            assert_eq!(memo.seen(LOOKUP).lost, n);
        }
        // the entry holds the count alone: no estimate, no verdict, no times
        assert!(memo.fresh(LOOKUP).is_none() && !memo.stays(LOOKUP));
        memo.observe(LOOKUP, true, 2e6);
        assert_eq!(memo.seen(LOOKUP).duck_ns, None);
        memo.set_quick(LOOKUP, 1e6);
        assert_eq!(memo.seen(LOOKUP).lost, 0);
        assert_eq!(memo.quick(LOOKUP), Some(1e6));
        // for one window, and so do the losses
        memo.lost_quick(LOOKUP);
        assert_eq!(memo.seen(LOOKUP).lost, 1);
        memo.window_ns
            .store(0, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(memo.quick(LOOKUP), None);
        assert_eq!(memo.seen(LOOKUP).lost, 0);
    }

    /// Losses alone do not keep an entry: reads that come often would hold one slow run against SQLite for ever.
    #[test]
    fn a_loss_does_not_renew_the_entry_of_a_shape_that_is_never_judged() {
        let memo = Memo::default();
        // the entry is made this much earlier, of a window of one second
        let older = || {
            super::with_key(LOOKUP, |key| {
                let mut map = memo.map.write().unwrap();
                map.get_mut(key).unwrap().at -= std::time::Duration::from_millis(600);
            });
        };
        memo.lost_quick(LOOKUP);
        older();
        memo.lost_quick(LOOKUP);
        assert_eq!(memo.seen(LOOKUP).lost, 2);
        older();
        assert_eq!(memo.seen(LOOKUP).lost, 0);
        // a read that ended in time does renew it
        memo.set_quick(LOOKUP, 1e6);
        older();
        memo.set_quick(LOOKUP, 1e6);
        older();
        assert_eq!(memo.quick(LOOKUP), Some(1e6));
    }

    #[test]
    fn the_time_of_a_first_try_starts_at_the_first_look() {
        let wait = || std::thread::sleep(std::time::Duration::from_millis(5));
        // no look: a few instructions, after a wait for a connection
        let waited = within(1e6, || {
            wait();
            Ok(7)
        });
        assert_eq!(waited.unwrap(), Some((7, true)));
        // a step that no look can stop ends after its time, and its rows are kept
        let slow = within(1e6, || {
            assert!(!time_is_up());
            wait();
            Ok(7)
        });
        assert_eq!(slow.unwrap(), Some((7, false)));
        let stopped = within(1e6, || {
            assert!(!time_is_up());
            wait();
            assert!(time_is_up() && time_is_up());
            Err::<i32, _>(crate::interrupted())
        });
        assert_eq!(stopped.unwrap(), None);
        assert!(!time_is_up());
    }

    /// What `observe_sqlite` does after a read of a remembered lookup that took `ns` by the test's own clock.
    fn read(memo: &Memo, ns: f64) {
        if ns > worth::cost::DUCK_FIXED_NS {
            memo.observe(LOOKUP, false, ns);
        } else {
            memo.calm(LOOKUP);
        }
    }

    #[test]
    fn one_slow_read_among_fast_ones_moves_nothing_whenever_it_comes() {
        let memo = lookup_memo();
        // the first read of the shape is slow, then fast ones, and again, many times over
        for _ in 0..5 {
            read(&memo, 2.3e6);
            for _ in 0..10 {
                read(&memo, 2e4);
            }
            assert!(memo.stays(LOOKUP));
            assert_eq!(memo.seen(LOOKUP).lite_ns, None);
        }
        assert_eq!(memo.suspects.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[test]
    fn two_slow_reads_in_a_row_are_believed_at_the_smaller_time() {
        let memo = lookup_memo();
        read(&memo, 9e6);
        assert!(memo.stays(LOOKUP));
        read(&memo, 3e6);
        assert!(!memo.stays(LOOKUP));
        assert_eq!(memo.seen(LOOKUP).lite_ns, Some(3e6));
    }

    #[test]
    fn a_slow_read_waits_for_its_second_across_a_new_judgement() {
        let memo = lookup_memo();
        read(&memo, 2.3e6);
        let est = Estimate {
            sqlite_ns: 450.0,
            duck_rows: 200_000.0,
            touched: 1.0,
            duck_observed_ns: None,
            may_end_early: false,
            only_counts: false,
            varies: false,
            whole_table: false,
        };
        memo.record(LOOKUP, Some(est.clone()), true, 0);
        read(&memo, 2.3e6);
        assert!(!memo.stays(LOOKUP));
        // a held time does not outlive the shape staying on SQLite
        let memo = lookup_memo();
        read(&memo, 2.3e6);
        memo.record(LOOKUP, Some(est), false, 0);
        assert_eq!(memo.suspects.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    /// A reader that has not run since the schema changed still prepares with the old one, and its names must not be kept.
    #[test]
    fn the_names_kept_are_never_those_of_a_reader_that_has_not_seen_the_new_schema() {
        let dir = std::env::temp_dir().join(format!("humemdb-stale-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let options = crate::Options {
            readers: 2,
            ..Default::default()
        };
        let db = crate::Database::open_with(dir.join("s.db"), options).unwrap();
        db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, y INTEGER)")
            .unwrap();
        // both readers know the first schema
        let (one, two) = (db.reader().unwrap().unwrap(), db.reader().unwrap().unwrap());
        for c in [&one, &two] {
            c.conn.prepare("SELECT * FROM t").unwrap();
        }
        db.execute_batch("ALTER TABLE t RENAME COLUMN y TO z")
            .unwrap();
        // the facts are read on the second reader, the names on the first
        drop(two);
        let (_, facts) = db.facts().unwrap();
        let two = db.reader().unwrap().unwrap();
        drop(one);
        let new = Some(vec!["id".to_string(), "z".to_string()]);
        assert_eq!(db.sqlite_columns("SELECT * FROM t", &facts).unwrap(), new);
        assert_eq!(db.sqlite_columns("SELECT * FROM t", &facts).unwrap(), new);
        drop(two);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn the_column_names_kept_for_a_schema_version_are_bounded_and_right() {
        let dir = std::env::temp_dir().join(format!("humemdb-names-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = crate::Database::open(dir.join("n.db")).unwrap();
        db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, y INTEGER)")
            .unwrap();
        let (_, facts) = db.facts().unwrap();
        for i in 0..(super::NAMES_MAX * 2 + 7) {
            let got = db
                .sqlite_columns(&format!("SELECT y AS c{i} FROM t"), &facts)
                .unwrap();
            assert_eq!(got, Some(vec![format!("c{i}")]));
            assert!(crate::lock(&facts.names).len() <= super::NAMES_MAX);
        }
        // a write is not a read, and a text SQLite refuses is an error that is not kept
        assert_eq!(db.sqlite_columns("DELETE FROM t", &facts).unwrap(), None);
        assert!(db.sqlite_columns("SELECT nope FROM t", &facts).is_err());
        assert!(!crate::lock(&facts.names).contains_key("SELECT nope FROM t"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn masking_replaces_an_integer_after_an_equality_and_nothing_else() {
        let m = |s: &str| {
            let mut o = String::new();
            super::mask_equalities(s, &mut o);
            o
        };
        assert_eq!(
            m("SELECT a FROM t WHERE id = 12345"),
            "SELECT a FROM t WHERE id = ?"
        );
        assert_eq!(
            m("WHERE a=1 AND b ==  22 AND c = 3"),
            "WHERE a=? AND b ==  ? AND c = ?"
        );
        assert_eq!(m("WHERE id = ?"), "WHERE id = ?");
        // not equalities, not whole integers
        for s in [
            "WHERE a >= 5",
            "WHERE a <= 5",
            "WHERE a != 5",
            "WHERE a > 5",
            "LIMIT 5",
            "ORDER BY 2",
            "WHERE a = 5.0",
            "WHERE a = 1e3",
            "WHERE a = 0x10",
            "WHERE a = 5abc",
            "WHERE a = b2",
            "WHERE a = -5",
            "WHERE a IN (1, 2)",
            "WHERE a LIKE 'x%'",
        ] {
            assert_eq!(m(s), s, "{s}");
        }
        // strings, names, blobs, comments are copied unchanged, and masking goes on after them
        for (s, want) in [
            ("WHERE a = 'x = 5' AND b = 6", "WHERE a = 'x = 5' AND b = ?"),
            (
                "WHERE a = 'it''s = 5' AND b = 6",
                "WHERE a = 'it''s = 5' AND b = ?",
            ),
            ("WHERE \"c = 5\" = 1", "WHERE \"c = 5\" = ?"),
            ("WHERE [c = 5] = 1", "WHERE [c = 5] = ?"),
            ("WHERE `c = 5` = 1", "WHERE `c = 5` = ?"),
            ("WHERE a = x'3d35' AND b = 7", "WHERE a = x'3d35' AND b = ?"),
            (
                "WHERE a = 1 -- b = 2\nAND c = 3",
                "WHERE a = ? -- b = 2\nAND c = ?",
            ),
            (
                "WHERE a = 1 /* b = 2 */ AND c = 3",
                "WHERE a = ? /* b = 2 */ AND c = ?",
            ),
            ("WHERE a = 'é' AND b = 4", "WHERE a = 'é' AND b = ?"),
            ("WHERE a = 'open", "WHERE a = 'open"),
            ("WHERE a =", "WHERE a ="),
        ] {
            assert_eq!(m(s), want, "{s}");
        }
    }

    use super::*;

    /// The facts of a schema in which each of the tables `t`, `u`, `facts`, and `big` has all these columns.
    fn schema(columns: &[(&str, &str)]) -> Facts {
        let mut catalog = scope::Catalog::default();
        for table in ["t", "u", "facts", "big"] {
            for (name, declared) in columns {
                catalog.add(table.into(), name.to_string(), declared, true);
            }
        }
        Facts {
            partial: Default::default(),
            partial_tables: Default::default(),
            skew: Default::default(),
            catalog,
            verdicts: Default::default(),
            names: Default::default(),
            version: 0,
            tables: Default::default(),
            rowid_alias: Default::default(),
        }
    }

    /// `numeric` columns are INTEGER and `unfaithful` ones have no declared type; some TEXT columns are there too.
    fn facts(unfaithful: &[&str], numeric: &[&str]) -> Facts {
        let text = [
            "s", "t", "code", "name", "title", "body", "kind", "label", "email", "note", "agent",
            "active", "date", "e", "a b", "a", "b",
        ];
        let mut columns: Vec<(&str, &str)> = text
            .iter()
            .filter(|c| !unfaithful.contains(c) && !numeric.contains(c))
            .map(|c| (*c, "TEXT"))
            .collect();
        columns.extend(numeric.iter().map(|c| (*c, "INTEGER")));
        columns.extend(unfaithful.iter().map(|c| (*c, "")));
        schema(&columns)
    }

    fn duck(sql: &str, params: &[Value], facts: &Facts) -> std::result::Result<String, String> {
        verdict(sql, params, facts)
            .map(|(text, _)| text.to_string())
            .map_err(|why| why.into_owned())
    }

    fn typed_columns() -> Facts {
        schema(&[
            ("g", "TEXT"),
            ("i", "INTEGER"),
            ("j", "INTEGER"),
            ("r", "REAL"),
            ("s", "REAL"),
        ])
    }

    #[test]
    fn sum_and_avg_are_rewritten_to_the_exact_aggregates() {
        let f = typed_columns();
        assert_eq!(
            duck(
                "SELECT g, AVG( i ) AS a, sum(r), avg(r), count(*) FROM t GROUP BY g HAVING avg(i) > 1",
                &[],
                &f
            )
            .unwrap(),
            r#"SELECT "t"."g", humemdb_avg_int("t"."i") AS "a", humemdb_sum_real("t"."r"), humemdb_avg_real("t"."r"), count(*) FROM "t" GROUP BY "t"."g" HAVING (humemdb_avg_int("t"."i") > 1)"#
        );
        // a column of a subquery has the type of what it holds, not of a column elsewhere that has its name
        assert_eq!(
            duck(
                "SELECT sum(r), avg(r) FROM (SELECT i AS r FROM t) q",
                &[],
                &f
            )
            .unwrap(),
            r#"SELECT humemdb_sum_int("q"."r"), humemdb_avg_int("q"."r") FROM (SELECT "t"."i" AS "r" FROM "t") AS "q""#
        );
        assert_eq!(
            duck(
                "SELECT sum(x) FROM (SELECT r * 1000 AS x FROM t) q",
                &[],
                &f
            )
            .unwrap(),
            r#"SELECT humemdb_sum_real("q"."x") FROM (SELECT humemdb_nan_null("t"."r" * 1000) AS "x" FROM "t") AS "q""#
        );
        assert_eq!(
            duck(
                "SELECT avg(t.i), sum(x.r) FROM t JOIN t x ON x.i = t.i",
                &[],
                &f
            )
            .unwrap(),
            r#"SELECT humemdb_avg_int("t"."i"), humemdb_sum_real("x"."r") FROM "t" JOIN "t" AS "x" ON ("x"."i" = "t"."i")"#
        );
        assert_eq!(
            duck("SELECT sum(r * (1 - r)), avg(i + 1) FROM t", &[], &f).unwrap(),
            r#"SELECT humemdb_sum_real(humemdb_nan_null("t"."r" * ((1 - "t"."r")))), humemdb_avg_int(("t"."i" + 1)) FROM "t""#
        );
        // a condition adds as 0 and 1
        assert_eq!(
            duck("SELECT sum(i = 1) FROM t", &[], &f).unwrap(),
            r#"SELECT humemdb_sum_int(CAST(("t"."i" = 1) AS BIGINT)) FROM "t""#
        );
        assert_eq!(
            duck("SELECT sum(c) FROM (SELECT i = 1 AS c FROM t) q", &[], &f).unwrap(),
            r#"SELECT humemdb_sum_int(CAST("q"."c" AS BIGINT)) FROM (SELECT ("t"."i" = 1) AS "c" FROM "t") AS "q""#
        );
        for no in [
            "SELECT avg(DISTINCT r) FROM t",
            "SELECT sum(DISTINCT i) FROM t",
            "SELECT sum(g || 'x') FROM t",
            "SELECT sum(g) FROM t",
        ] {
            assert!(duck(no, &[], &f).is_err(), "{no}");
        }
    }

    #[test]
    fn a_real_expression_of_plus_minus_times_is_wrapped_once_for_nan() {
        let f = typed_columns();
        let w = |e: &str| format!("humemdb_nan_null({e})");
        // one wrap around the chain, not around each operation, and a bracketed operand is not wrapped again
        assert_eq!(
            duck(
                "SELECT s * (i * r), -r FROM t WHERE r - s > 1 ORDER BY r + 1, i * 2",
                &[],
                &f
            )
            .unwrap(),
            format!(
                r#"SELECT {}, (0 - "t"."r") FROM "t" WHERE ({} > 1) ORDER BY {}, ("t"."i" * 2)"#,
                w(r#""t"."s" * (("t"."i" * "t"."r"))"#),
                w(r#""t"."r" - "t"."s""#),
                w(r#""t"."r" + 1"#)
            ),
        );
        // a chain inside a call or a subquery is its own, and so is one inside brackets that no chain holds
        assert_eq!(
            duck(
                "SELECT max(r * s), (SELECT min(r - s) FROM t) FROM t WHERE -(r * s) < 0",
                &[],
                &f
            )
            .unwrap(),
            format!(
                r#"SELECT max({}), (SELECT min({}) FROM "t") FROM "t" WHERE ((0 - ({})) < 0)"#,
                w(r#""t"."r" * "t"."s""#),
                w(r#""t"."r" - "t"."s""#),
                w(r#""t"."r" * "t"."s""#)
            ),
        );
        // a sign belongs to its operand, also in the middle of a chain
        assert_eq!(
            duck("SELECT r * -s + 1, s - -r FROM t", &[], &f).unwrap(),
            format!(
                r#"SELECT {}, {} FROM "t""#,
                w(r#"("t"."r" * (0 - "t"."s")) + 1"#),
                w(r#""t"."s" - (0 - "t"."r")"#)
            )
        );
        // a literal chain may overflow too (1e14 * 1e14 ... * 0): it is wrapped, and DuckDB folds it
        assert_eq!(
            duck("SELECT 0.5 * 2", &[], &f).unwrap(),
            format!("SELECT {}", w("CAST('0.5' AS DOUBLE) * 2"))
        );
        // integers, a sign and `count(*)` have no NaN
        for same in [
            "SELECT i * j + 2, -i, 2 * 3 FROM t WHERE i - j > 1",
            "SELECT count(*), 2 * 3 FROM t",
            "SELECT * FROM t",
            "SELECT r, -s FROM t ORDER BY r",
        ] {
            assert!(!duck(same, &[], &f).unwrap().contains("nan"), "{same}");
        }
        // `||` of a REAL is refused, so no wrap lands beside one
        assert!(duck("SELECT r * 2 || 'a' FROM t", &[], &f).is_err());
    }

    /// The tree says `LIMIT a, b` as `LIMIT a OFFSET b`, the wrong way round: the tokens refuse it.
    #[test]
    fn a_limit_with_a_comma_is_refused_wherever_it_stands() {
        let f = typed_columns();
        for no in [
            "SELECT i FROM t ORDER BY i LIMIT 2, 3",
            "SELECT i FROM t ORDER BY i limit 2 /* , */ , 3",
            "SELECT i FROM (SELECT i FROM t LIMIT 2, 3) q",
            "SELECT i FROM t WHERE i IN (SELECT i FROM t LIMIT 2, 3) LIMIT 1",
        ] {
            assert!(duck(no, &[], &f).unwrap_err().contains("LIMIT"), "{no}");
        }
        for yes in [
            "SELECT i, j FROM t LIMIT 2",
            "SELECT i FROM (SELECT i, j FROM t LIMIT 2) q",
            "SELECT i FROM t WHERE g IN ('limit', ',') LIMIT 2",
        ] {
            assert!(
                duck(yes, &[], &f).is_ok(),
                "{yes}: {:?}",
                duck(yes, &[], &f)
            );
        }
    }

    /// Each `?` takes the type of its own place in the text, also where the walk reads `FROM` first.
    #[test]
    fn each_parameter_takes_the_type_of_its_own_place() {
        let f = facts(&[], &["a", "b"]);
        let q = "SELECT ? || 'x', q.a FROM (SELECT a FROM t WHERE s = ? ) q JOIN u ON u.a = ? AND u.s = ? WHERE q.a > ? LIMIT ?";
        let good = [
            Value::from("p"),
            Value::from("p"),
            Value::Integer(1),
            Value::from("p"),
            Value::Integer(1),
            Value::Integer(1),
        ];
        assert!(duck(q, &good, &f).is_ok(), "{:?}", duck(q, &good, &f));
        for k in 1..good.len() {
            let mut bad = good.clone();
            bad[k] = match bad[k] {
                Value::Integer(_) => Value::from("p"),
                _ => Value::Integer(1),
            };
            assert!(duck(q, &bad, &f).is_err(), "parameter {k}");
        }
        assert!(
            duck(q, &good[..5], &f).is_err(),
            "a parameter without a value"
        );
    }

    /// A walk to the limit of the depth fits the stack of a test thread, and deeper statements are refused.
    #[test]
    fn the_depth_of_the_walk_is_bounded() {
        let f = facts(&[], &["a"]);
        for deep in [
            format!("SELECT a{} FROM t", " + 1".repeat(5000)),
            format!("SELECT a FROM t WHERE {}a = 1", "NOT ".repeat(5000)),
            format!("SELECT a{} FROM t", " || 'x'".repeat(199)),
        ] {
            assert!(duck(&deep, &[], &f).unwrap_err().contains("deeply"));
        }
        let mut from = "SELECT a FROM t".to_string();
        for n in 0..80 {
            from = format!("SELECT a FROM ({from}) q{n}");
        }
        assert!(duck(&from, &[], &f).unwrap_err().contains("deeply"));
        assert!(
            duck(
                &format!("SELECT a{} FROM t", " || 'x'".repeat(190)),
                &[],
                &f
            )
            .is_ok()
        );
    }

    #[test]
    fn an_integer_that_may_overflow_times_a_constant_stays_on_sqlite() {
        let numeric = ["i", "j", "id"];
        let ok = |sql: &str| duck(sql, &[], &facts(&[], &numeric)).is_ok();
        for no in [
            "SELECT id FROM t WHERE 4 * (SELECT sum(i) FROM t) = 3",
            "SELECT id FROM t WHERE (SELECT sum(i) FROM t) * 4 <> 3",
            "SELECT id FROM t WHERE 0 * (SELECT sum(i) FROM t) = 0",
            "SELECT id FROM t WHERE (1 + 3) * (SELECT sum(i) FROM t) = 5",
            "SELECT id FROM t WHERE 2 * 2 * (SELECT sum(i) FROM t) = 5",
            "SELECT j FROM t GROUP BY j HAVING 4 * sum(i) = 3",
            "SELECT ((-3 * j) * 0), NULL FROM t",
            "SELECT i * j * 0 FROM t",
            "SELECT 0 * (i + j) FROM t",
            "SELECT id FROM t WHERE (i * j) * 4 = 3",
            // a constant anywhere among two or more other factors (#823)
            "SELECT i * 3 * j FROM t",
            "SELECT 3 * i * j FROM t",
            "SELECT 0 * i * j FROM t",
            "SELECT (i * 3) * j FROM t",
            "SELECT (2 * j) * (i * 3) FROM t",
        ] {
            assert!(!ok(no), "{no}");
        }
        for yes in [
            "SELECT sum(i) FROM t",
            "SELECT sum(i) * j FROM t GROUP BY j",
            "SELECT 4 * max(i), sum(i) * 2.5 FROM t",
            "SELECT i * j, 3 * i, (2 + 3) * 0, i + j * 0 FROM t",
        ] {
            assert!(
                duck(yes, &[], &facts(&[], &numeric)).is_ok(),
                "{yes}: {:?}",
                duck(yes, &[], &facts(&[], &numeric))
            );
        }
    }

    #[test]
    fn an_integer_sum_that_duckdb_may_skip_stays_on_sqlite() {
        let numeric = ["i", "j", "id", "g"];
        let ok = |sql: &str| duck(sql, &[], &facts(&[], &numeric)).is_ok();
        for no in [
            "SELECT DISTINCT r FROM t WHERE ((SELECT sum(j) FROM t) IS NULL AND r BETWEEN 5.0 AND 2) ORDER BY 1",
            "SELECT id FROM t WHERE id IN (SELECT sum(j) FROM t)",
            "SELECT id FROM t WHERE EXISTS (SELECT sum(j) FROM t)",
            "SELECT id, (SELECT sum(j) FROM t) FROM t",
            "SELECT id FROM t ORDER BY (SELECT sum(j) FROM t)",
            "SELECT n FROM (SELECT count(*) AS n, sum(j) AS s FROM t) q",
            "SELECT id FROM t, (SELECT sum(j) AS s FROM t) q WHERE 1 = 0",
            "SELECT sum(j) FROM t HAVING 1 = 0",
            "SELECT g FROM t GROUP BY g HAVING sum(i) > 5 AND g < 3",
            "SELECT g, sum(i) FROM t GROUP BY g HAVING g < 3",
            "SELECT 1 = 0 AND sum(j) > 0 FROM t",
            "SELECT sum(j) FROM t ORDER BY 1 = 1 OR sum(j) > 0",
            "SELECT NULL + sum(j) FROM t",
            "SELECT sum(j) FROM t HAVING (count(*) + NULL) IS NOT NULL",
            "SELECT sum(j) IN (NULL) FROM t",
        ] {
            assert!(!ok(no), "{no}");
        }
        for yes in [
            "SELECT sum(j) FROM t",
            "SELECT g, sum(i), count(*) FROM t WHERE i > 1 AND j < 4 GROUP BY g ORDER BY sum(i) DESC, 1",
            "SELECT g, sum(i) + 1 FROM t GROUP BY g ORDER BY 1 LIMIT 5",
            "SELECT g FROM t GROUP BY g HAVING sum(i) > 5 ORDER BY 1",
            "SELECT g, sum(i) IS NULL, sum(i) IS NOT NULL FROM t GROUP BY g",
            "SELECT g, sum(i) FROM t GROUP BY g HAVING count(*) > 5",
        ] {
            assert!(
                duck(yes, &[], &facts(&[], &numeric)).is_ok(),
                "{yes}: {:?}",
                duck(yes, &[], &facts(&[], &numeric))
            );
        }
    }

    #[test]
    fn a_bound_null_beside_an_integer_sum_stays_on_sqlite() {
        let numeric = ["i", "j", "id"];
        let f = facts(&[], &numeric);
        let sql = "SELECT ? + sum(j) FROM t";
        assert!(duck(sql, &[Value::Null], &f).is_err());
        assert!(duck(sql, &[Value::Integer(1)], &f).is_ok());
    }

    fn kept(sql: &str) -> bool {
        let numeric = ["a", "b", "c", "x", "id", "hits"];
        duck(sql, &[], &facts(&[], &numeric)).is_ok()
    }

    /// #821: the functions that a Cypher read compiles to (`humemdb_json_equal`, `humemdb_to_integer`, and the rest of
    /// `humemdb_cypher::functions::FUNCTIONS`) exist only in the SQLite connection, so a statement that calls one never
    /// goes to the copy: the router lets only `count`, `sum`, `avg`, `min`, `max` through.
    #[test]
    fn a_read_that_calls_a_function_of_humemdb_stays_on_sqlite() {
        assert!(!humemdb_cypher::functions::FUNCTIONS.is_empty());
        for f in humemdb_cypher::functions::FUNCTIONS {
            assert!(
                !kept(&format!("SELECT {}(a, b) FROM t", f.name)),
                "{} reaches the copy",
                f.name
            );
            assert!(
                !kept(&format!("SELECT a FROM t WHERE {}(a, b) = 1", f.name)),
                "{} reaches the copy in a WHERE",
                f.name
            );
        }
        // the JSON functions that the same reads use are not on the list either
        for sql in [
            "SELECT a FROM t WHERE a IN (SELECT value FROM json_each(?))",
            "SELECT json_extract(?, 'x') FROM t",
            "SELECT json_type(?, 'x') FROM t",
            // the copy has JSON functions (#872), and still no JSON read is sent to it (#857)
            "SELECT json_extract_string(?, 'x') FROM t",
            "SELECT a ->> 'x' FROM t",
            "SELECT a -> 'x' FROM t",
            // a list comprehension of Cypher (#939)
            "SELECT (SELECT json_group_array(value) FROM json_each(?)) FROM t",
        ] {
            assert!(!kept(sql), "{sql}");
        }
    }

    /// #823: the forms that SQLite and DuckDB read differently stay on SQLite; their neighbours that are the same on both
    /// stay eligible, and so do the statements that the benchmark sends to the copy.
    #[test]
    fn the_forms_of_823_stay_on_sqlite_and_their_neighbours_do_not() {
        let numeric = [
            "a",
            "b",
            "c",
            "x",
            "id",
            "hits",
            "ts",
            "series",
            "importance",
            "topic",
            "grp",
            "amount",
        ];
        let run = |sql: &str, params: &[Value]| duck(sql, params, &facts(&[], &numeric));
        for no in [
            // a text, or anything that is no number, as a condition
            "SELECT count(*) FROM t WHERE active",
            "SELECT count(*) FROM t WHERE NOT active",
            "SELECT id FROM t GROUP BY id HAVING max(active)",
            "SELECT id FROM t WHERE active AND a > 0",
            "SELECT id FROM t WHERE a > 0 OR active",
            "SELECT id FROM t WHERE (active)",
            "SELECT x.id FROM t x LEFT JOIN u y ON y.active",
            "SELECT 1 WHERE 'y'",
            "SELECT id FROM t WHERE (SELECT 'true')",
            "SELECT active AND a > 0 FROM t",
            // operators of different strength without brackets
            "SELECT a + 1 || 'x' FROM t",
            "SELECT s || a + 1 FROM t",
            "SELECT 'a' || a * 2 FROM t",
            "SELECT id FROM t WHERE a = 5 IN (0, 1)",
            "SELECT id FROM t WHERE a < 5 IN (0, 1)",
            "SELECT 2 < 3 BETWEEN 0 AND 1",
            "SELECT a BETWEEN 1 AND 5 > 3 FROM t",
            // a signed number as a sort or group column
            "SELECT a FROM t ORDER BY +1",
            "SELECT a FROM t ORDER BY a, -2",
            "SELECT a, count(*) FROM t GROUP BY +1",
            // a text right after a name or a text
            "SELECT e'x' FROM t",
            "SELECT date '2020-01-01' FROM t",
            "SELECT 'a' 'b'",
            "SELECT a 'x' FROM t",
        ] {
            assert!(run(no, &[]).is_err(), "{no}");
        }
        for yes in [
            "SELECT id FROM t WHERE a",
            "SELECT id FROM t WHERE NOT a AND b > 1",
            "SELECT id FROM t WHERE (a > 1 OR b < 2) AND c = 3",
            "SELECT id FROM t WHERE a BETWEEN 1 AND 5 AND b IN (1, 2)",
            "SELECT id FROM t WHERE a IS NOT NULL AND NOT b IS NULL",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
            "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
            "SELECT a || b FROM t",
            "SELECT s || ' ' || t FROM t",
            "SELECT (a + 1) || 'x' FROM t",
            "SELECT a + b * c, a - b - c FROM t",
            "SELECT a * 3, 3 * b FROM t",
            "SELECT a FROM t ORDER BY a DESC LIMIT 5",
            "SELECT a FROM t ORDER BY 1 DESC, 2",
            "SELECT a FROM t WHERE s = 'x' AND t = 'y'",
            // what the scenarios of the benchmark send to the copy
            "SELECT kind, sum(hits), count(*) FROM facts GROUP BY kind ORDER BY 1",
            "SELECT agent, count(*), max(importance), sum(importance) FROM facts WHERE kind = 'fact' GROUP BY agent ORDER BY 2 DESC, 1 LIMIT 20",
            "SELECT grp, count(*), max(amount) FROM big GROUP BY grp ORDER BY grp",
            "SELECT count(*) FROM big WHERE grp = 3",
        ] {
            assert!(run(yes, &[]).is_ok(), "{yes}: {:?}", run(yes, &[]));
        }
        let three = [Value::Integer(1), Value::Integer(2), Value::Integer(3)];
        let q = "SELECT ts, a FROM t WHERE series = ? AND ts >= ? AND ts <= ? ORDER BY ts";
        assert!(run(q, &three).is_ok(), "{:?}", run(q, &three));
        // a parameter used as a condition is a number or a Boolean, not a text
        assert!(run("SELECT id FROM t WHERE ?", &[Value::Integer(1)]).is_ok());
        assert!(run("SELECT id FROM t WHERE ?", &[Value::Boolean(true)]).is_ok());
        assert!(run("SELECT id FROM t WHERE ?", &[Value::from("true")]).is_err());
    }

    #[test]
    fn a_bound_null_after_is_stays_on_sqlite() {
        let f = facts(&[], &[]);
        for sql in [
            "SELECT a FROM t WHERE a IS ?",
            "SELECT a FROM t WHERE a IS NOT ?",
        ] {
            assert!(duck(sql, &[Value::Null], &f).is_err(), "{sql}");
        }
        assert!(duck("SELECT a FROM t WHERE a IS NULL", &[], &f).is_ok());
    }

    #[test]
    fn closed_list() {
        for ok in [
            "SELECT count(*), max(a) FROM t WHERE b > 5 GROUP BY c HAVING count(*) > 1 ORDER BY 2 DESC, 1;",
            "select max(a) from t where s = 'it''s a ; -- not a comment'",
            "SELECT t.a, count(DISTINCT t.b) FROM t JOIN u ON u.id = t.a WHERE t.c IN (1, 2) GROUP BY t.a LIMIT 5",
            "SELECT a FROM t WHERE a > 3 AND b IS NOT NULL",
            "SELECT \"a b\" FROM t WHERE x BETWEEN 1 AND 2",
            // integer division, a decimal literal and the sum of an INTEGER column are written for DuckDB (#627)
            "SELECT 5 / 2, a / b FROM t",
            "SELECT 0.1 + 0.2 = 0.3",
            "SELECT sum(a) FROM t",
            "SELECT a FROM t WHERE 0.5 < a",
            // written again from the tree, so a comment and another spelling are gone
            "SELECT a / 2.0 FROM t",
            "SELECT CAST(a AS TEXT) FROM t",
            "SELECT a FROM t -- note",
            "SELECT a FROM t WHERE a == 1",
            "SELECT `a`, [b] FROM t",
        ] {
            assert!(kept(ok), "{ok}");
        }
        for no in [
            "SELECT a % 2 FROM t",
            "SELECT importance / 2 FROM t",
            "SELECT sum(importance + a) FROM t",
            "SELECT 9007199254740993.5",
            "SELECT max(1, 2)",
            "SELECT min(a, b) FROM t",
            "SELECT a FROM t WHERE tag LIKE 'w%'",
            "SELECT a FROM t ORDER BY a COLLATE NOCASE",
            "SELECT 1; SELECT 2",
            "SELECT lower(a) FROM t",
            "SELECT total(a) FROM t",
            "SELECT a FROM t LIMIT 2, 3",
            "SELECT a FROM t WHERE a = :x",
            "SELECT a FROM t WHERE a = ?1",
            "SELECT rowid FROM t",
            "SELECT true",
            "SELECT 9223372036854775808",
            "SELECT \"max\"(1, 2)",
            "SELECT a FROM t WHERE a = '5.5'",
            "SELECT a FROM t WHERE x BETWEEN 1 AND 2e-3",
            "SELECT a FROM t WHERE a = 0.1 * 3",
            "SELECT 0x10",
            "SELECT x'00'",
            "SELECT a & 1 FROM t",
            // DuckDB raises on each, so no read pays for a try
            "SELECT a FROM t WHERE a IS NOT (SELECT NULL)",
            "SELECT (a = 'x') + 1 FROM t",
            "SELECT -(a = 'x') FROM t",
            "DELETE FROM t",
            "",
        ] {
            assert!(!kept(no), "{no}");
        }
    }

    #[test]
    fn an_alias_takes_no_type_from_a_column_of_its_name() {
        let f = facts(&[], &["a", "hits", "importance", "offset"]);
        let run = |sql: &str| duck(sql, &[], &f).is_ok();
        assert!(run("SELECT avg(importance) FROM t"));
        assert!(run("SELECT a FROM t WHERE hits > 2"));
        // defined in the select list of the outermost SELECT: the select list, WHERE, ON and a bare
        // ORDER BY term are the same in both engines
        for sql in [
            "SELECT a, avg(importance) AS importance FROM t GROUP BY a ORDER BY importance DESC",
            "SELECT a, avg(importance) importance FROM t GROUP BY a ORDER BY 2 DESC, importance NULLS LAST LIMIT 3",
            "SELECT a, count(*) AS \"hits\" FROM t WHERE hits > 1 GROUP BY a ORDER BY hits DESC LIMIT 2",
            "SELECT (SELECT avg(importance) AS importance FROM t) AS q",
            // the name in the other scope is the column of that scope in both engines
            "SELECT count(*) AS hits FROM t WHERE a > (SELECT count(hits) FROM t)",
            "SELECT (SELECT avg(importance) AS importance FROM t) AS q, importance FROM t",
            // a column of a subquery has the type of what it holds
            "SELECT avg(importance) FROM (SELECT hits AS importance FROM t) s",
            "SELECT avg(importance) FROM (SELECT hits importance FROM t) s",
            "SELECT avg(importance) FROM (SELECT 1 \"importance\") s",
            "SELECT avg(importance) FROM (SELECT importance FROM (SELECT a AS importance FROM t) u) s",
            "SELECT avg(importance) FROM t importance",
        ] {
            assert!(run(sql), "{sql}");
        }
        // GROUP BY, HAVING and a larger ORDER BY term take the column of the name, as SQLite does: it is
        // written with its source, so DuckDB cannot take the result name (DuckDB refuses the bare column
        // beside an aggregate, and SQLite answers)
        for (sql, part) in [
            (
                "SELECT b AS hits FROM t WHERE hits = 5",
                r#"("t"."hits" = 5)"#,
            ),
            (
                "SELECT count(*) AS hits FROM t GROUP BY hits",
                r#"GROUP BY "t"."hits""#,
            ),
        ] {
            let got = duck(sql, &[], &f).unwrap();
            assert!(got.contains(part), "{sql}: {got}");
        }
        // inside a SELECT that aggregates, that bare column is refused before DuckDB sees it
        for sql in [
            "SELECT a, avg(importance) AS importance FROM t GROUP BY a HAVING importance > 1",
            "SELECT a, avg(importance) AS importance FROM t GROUP BY a ORDER BY importance + 1",
        ] {
            assert!(!run(sql), "{sql}");
        }
        // names that no source declares, and a string as a name
        for sql in [
            "SELECT count(*) FROM (SELECT b AS hits WHERE hits > 1) s",
            "SELECT b AS hits FROM t ORDER BY 5 IN (0, hits, 2), b",
            "SELECT a FROM (SELECT b AS hits FROM t) s WHERE hits > 2",
            "SELECT a FROM (SELECT b hits FROM t) s WHERE 2 < hits",
            "SELECT a FROM (SELECT b AS offset FROM t) s WHERE offset > 2",
            "SELECT a FROM (SELECT b AS 'hits' FROM t) s WHERE hits > 2",
        ] {
            assert!(!run(sql), "{sql}");
        }
    }

    #[test]
    fn a_number_against_text() {
        let f = facts(&[], &["hits", "importance"]);
        let run = |sql: &str, p: &[Value]| duck(sql, p, &f).is_ok();
        // numeric columns, aggregates, and numbers on both sides
        assert!(run(
            "SELECT a FROM t WHERE hits > 2 AND importance <= 5 AND -3 < hits AND 1 = 1",
            &[]
        ));
        assert!(run(
            "SELECT a FROM t GROUP BY a HAVING count(*) > 1 AND avg(importance) >= 10",
            &[]
        ));
        assert!(run(
            "SELECT a FROM t WHERE hits IN (1, 2) AND importance BETWEEN 0 AND 1",
            &[]
        ));
        assert!(run("SELECT a FROM t WHERE hits > ?", &[Value::Integer(1)]));
        // a text parameter is no number
        assert!(run("SELECT a FROM t WHERE code = ?", &[Value::from("5")]));
        // a column that may be text, an alias, an expression, a bounded function
        assert!(!run("SELECT a FROM t WHERE code = 5", &[]));
        assert!(!run("SELECT a FROM t WHERE 5 = code", &[]));
        assert!(!run("SELECT a FROM t WHERE code > -5", &[]));
        assert!(!run("SELECT a FROM t WHERE code = ?", &[Value::Integer(5)]));
        assert!(!run("SELECT a FROM t WHERE code IN (1, 2)", &[]));
        assert!(!run("SELECT a FROM t WHERE code BETWEEN 1 AND 2", &[]));
        assert!(!run("SELECT a FROM t WHERE max(code) = 5", &[]));
        assert!(!run("SELECT a FROM t WHERE (code) = 5", &[]));
    }

    #[test]
    fn unfaithful_columns() {
        let u = facts(&["body"], &["a"]);
        assert!(duck("SELECT count(body) FROM t", &[], &u).is_err());
        assert!(duck("SELECT \"Body\" FROM t", &[], &u).is_err());
        assert!(duck("SELECT * FROM t", &[], &u).is_err());
        assert!(duck("SELECT t.* FROM t", &[], &u).is_err());
        assert!(duck("SELECT count(*), a * 2 FROM t GROUP BY a", &[], &u).is_ok());
    }

    #[test]
    fn a_schema_change_after_the_facts_is_seen() {
        let dir = std::env::temp_dir().join(format!("humemdb-routing-unit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::open(dir.join("v.db")).unwrap();
        db.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1)")
            .unwrap();
        // the first call sets up the log and triggers, a schema change of its own
        db.analytical_at("SELECT count(*) FROM t", &[]).unwrap();
        let (version, _) = db.facts().unwrap();
        let (_, at) = db.analytical_at("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(version, at);
        // a DDL between the facts and the copy's answer: the two versions differ
        db.execute_batch("CREATE TABLE u (b TEXT COLLATE NOCASE)")
            .unwrap();
        let (_, at) = db.analytical_at("SELECT count(*) FROM t", &[]).unwrap();
        assert_ne!(version, at);
        let _ = std::fs::remove_dir_all(dir);
    }
}
