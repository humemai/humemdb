//! Routing a read to the analytical copy (#22, #11, #616). `Database::query` chooses the engine
//! itself (the caller never names one): safety first (the closed list below), then whether the
//! statement is worth it (`worth.rs`, the W2 break-even rule). `Database::query_on` forces an engine
//! for tests and benchmarks. HumemDB runs a statement on DuckDB only when it can show that the answer
//! is the one SQLite gives, and otherwise runs it on SQLite and says why.
//!
//! The statement is read as a tree, each name is resolved in its own scope, and each expression gets a
//! type from the declaration of its own table (`parse`, `scope`, `types`, #857). Each operator, function,
//! and literal has one rule (`rules`), and `walk` writes the text DuckDB gets from the tree as it checks
//! it. A node without a rule, an unknown type, or an unknown name stays on SQLite, so a refusal costs
//! speed and never an answer. Each widening is checked by running the statement on both engines
//! (`tests/routing.rs`, `tests/differential.rs`).
//!
//! The hard rules, each one a reason in [`Routed::reason`]:
//!
//! * the database is in memory, or the thread holds a transaction block (the copy holds committed data);
//! * the connection has temp objects or attached databases (the copy does not see them);
//! * SQLite does not accept the statement as one read (the error then comes from SQLite);
//! * a part of the statement is not shown to mean the same in DuckDB (the rules of `walk` and `rules`);
//! * the schema declares a collation, or the statement names a column whose values the copy does not
//!   hold as SQLite does (no declared type, NUMERIC affinity, DATE);
//! * the copy cannot be brought up to date, or DuckDB fails on the statement;
//! * (automatic choice only) the copy is missing or due for a rebuild: the read runs on SQLite, and one
//!   background build starts when the savings missed, with this read, pass the build's price
//!   (`worth::due`, #861). Only a read that alone saves more than the price waits for the build;
//! * (automatic choice only) the copy is behind and a catch-up would wait longer than this read saves (#748):
//!   the read never waits for it. It runs on SQLite and adds its saving to the sum of missed savings; when
//!   that sum passes the wait, the catch-up starts on the thread of the background build, the sum starts again,
//!   and the reads after it find the copy fresh.

#[cfg(test)]
mod compare;
mod parse;
mod rules;
mod scope;
mod types;
mod walk;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use rusqlite::OptionalExtension;

use crate::analytics::{CopyState, Gate, Gated, Started, Ty};
use crate::worth::{self, Estimate};
use crate::{Database, Result, Rows, Value, lock};

/// What `query_routed` remembers of a text, per database (#616). Staying on SQLite is always a right
/// answer, so a remembered "stays" can cost time and never correctness. A text is remembered as staying
/// only when its verdict cannot depend on the bound values (no partial index, no `sqlite_stat4`) and
/// the estimate says that even a copy with no changes waiting cannot win (`decide(est, 0, 0)`: the
/// saving does not exceed zero, which no sum of missed savings changes). The verdict needs no schema
/// version, snapshot or transaction: it is forgotten `window` after it was made (1 s), so a table that
/// grew, an index that was dropped or a new `ANALYZE` is seen again. The worst extra time a stale
/// verdict costs is that window: the reads of the text in it that DuckDB would have won run on SQLite
/// (at most the window's length of SQLite time per thread). The map has at most [`MEMO_MAX`] texts and
/// is cleared when full. A hit takes a read lock of one `RwLock` (shared by the threads, read-mostly)
/// and allocates nothing.
///
/// The same map also remembers a read that the exact aggregate gave up on (#719), under the text AND the
/// bound values (a raise depends on the values read, so the masking of integers below does not apply to
/// it) and the position of the change log that the copy had read. It is used only while the schema
/// version and the log position are still those (a change by any connection or process moves them, a write
/// to any table counts, an unrelated table too), and it only sends the read to SQLite, never to DuckDB.
#[derive(Debug)]
pub(crate) struct Memo {
    map: std::sync::RwLock<HashMap<Box<str>, Judged, std::hash::BuildHasherDefault<Fnv>>>,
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

impl Database {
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

/// A rough count of rows per page in use, to size a build (which copies every table) when the pages are all that is
/// known; free pages are not counted. It can be too high for wide rows (a 1,536-dimension vector needs more than one page),
/// and the pages of indexes and of tables that the copy leaves out count too. A size that is too high starts every build
/// later, the first one included.
const ROWS_PER_PAGE: i64 = 4;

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

    /// Whether `sql` is remembered as staying on SQLite, and the memory is still fresh.
    fn stays(&self, sql: &str) -> bool {
        with_key(sql, |key| {
            let map = self.map.read().unwrap_or_else(|e| e.into_inner());
            map.get(key)
                .is_some_and(|j| j.stays && j.at.elapsed() < self.window() * (1u32 << j.span))
        })
    }

    /// The fresh estimate at zero changes waiting of `sql`, if one was made.
    fn fresh(&self, sql: &str) -> Option<Option<Estimate>> {
        with_key(sql, |key| {
            let map = self.map.read().unwrap_or_else(|e| e.into_inner());
            map.get(key)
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
        let seen = map.get(&key).map(|j| j.seen).unwrap_or_default();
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
                suspect: std::sync::atomic::AtomicU64::new(suspect),
                span,
                version,
                rows,
            },
        );
    }

    /// What the reads of this shape took, if the shape is remembered.
    pub(crate) fn seen(&self, sql: &str) -> worth::Observed {
        with_key(sql, |key| {
            let map = self.map.read().unwrap_or_else(|e| e.into_inner());
            map.get(key).map(|j| j.seen).unwrap_or_default()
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
            if let Some(j) = map.get_mut(key) {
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
                *slot = Some(worth::smooth(*slot, ns));
                // a remembered "stays" that what was seen contradicts is judged again at the next read
                if !duck
                    && j.stays
                    && let Some(e) = &j.est
                    && worth::decide(&e.clone().with_observed(j.seen), 0, 0.0).duckdb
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
            j.suspect.store(0, std::sync::atomic::Ordering::Relaxed);
        }
        self.suspects.store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// Forgets what DuckDB took for this shape, so that the prediction is tried again.
    fn forget_duck(&self, sql: &str) {
        with_key(sql, |key| {
            let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
            if let Some(j) = map.get_mut(key) {
                j.seen.duck_ns = None;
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
/// Why this is safe: the estimate reads SQLite's plan, which names a value as `?` and, with no partial
/// index and no `sqlite_stat4` (the cases that are never remembered), is the same for every integer.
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
    "SQLite: remembered, the exact aggregate gave up on this read and the data has not changed";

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
    /// Some table or index declares a collation: an ordering or equality that DuckDB does not share.
    collation: bool,
    /// Lowercase names of columns whose values the copy does not hold as SQLite does.
    unfaithful: HashSet<String>,
    /// Lowercase names of columns that are INTEGER or REAL in every table that has one by that name.
    numeric: HashSet<String>,
    /// Lowercase names of columns that are TEXT in every table that has one by that name: the only names
    /// that count as text evidence (a name the schema does not know may hold anything).
    text: HashSet<String>,
    /// Lowercase names of columns that are REAL in every table that has one by that name: the only
    /// columns whose `sum` cannot overflow as an integer (SQLite raises `integer overflow`, DuckDB
    /// widens).
    real: HashSet<String>,
    /// Names that are REAL in at least one table (`real` keeps only those REAL in every table).
    maybe_real: HashSet<String>,
    /// Lowercase names of columns that are declared BLOB in at least one table: the only ones that can
    /// hand a blob to an expression.
    blob: HashSet<String>,
    /// Lowercase names of every column of every table: a name the statement defines and that is none of these
    /// cannot be taken for a schema column (#627).
    columns: HashSet<String>,
    /// Some index is partial, or the database has `sqlite_stat4`: SQLite's plan can then depend on
    /// the bound values, so an estimate is kept per binding.
    by_binding: bool,
    /// The size estimate of a statement, by its text, a size signal (the last log entry in units of
    /// 1024 while the copy is ready, the size of the file in pages on a log scale while it is
    /// missing or due for a rebuild, so that a table that grew without DDL is sized again) and, when
    /// the plan can depend on the bindings, the bindings. The plan and statistics are read once, not
    /// on every call. Facts live for one schema version, so a new plan or `ANALYZE` empties it.
    plans: std::sync::Mutex<std::collections::HashMap<(String, i64, String), Option<Estimate>>>,
    /// The column names SQLite gives a read, by its text (`None`: SQLite does not take it as a read). They follow from
    /// the text and the schema alone, so they live as long as the facts do, and are asked of SQLite once, not on every
    /// choice. Cleared at `NAMES_MAX` texts, as `plans` is.
    names: std::sync::Mutex<std::collections::HashMap<String, Option<Vec<String>>>>,
    /// Each table with its own columns and their types.
    catalog: scope::Catalog,
    /// The verdict on a text, by the classes of its bound values: it follows from those and the schema, so the
    /// parser runs once. Cleared at `NAMES_MAX` texts, as `plans` is.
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

/// For each text, the verdicts by the classes of the bound values: the text DuckDB gets, or the reason.
type Verdicts = HashMap<String, Vec<(Box<[u8]>, Verdict)>>;
type Verdict = std::result::Result<Arc<str>, Arc<str>>;

/// The most texts whose column names a schema version's facts keep (and the most estimates, as `plans` clears at the same size).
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
        self.route(sql, params, false)
    }

    /// What [`Database::query`] does, with the engine that ran the statement and why: the rows from
    /// the copy when the answer is certain to be SQLite's (the closed list), the copy is there and
    /// needs no rebuild, and the predicted time saved by this read is larger than the predicted wait to catch up
    /// (`worth.rs`, W2); otherwise from SQLite.
    pub fn query_routed(&self, sql: &str, params: &[Value]) -> Result<Routed> {
        self.route(sql, params, true)
    }

    fn route(&self, sql: &str, params: &[Value], automatic: bool) -> Result<Routed> {
        // a text that is remembered as staying on SQLite goes there at once, before anything is read
        // (the key is the text as given; `pgvector` below returns it unchanged for a text it keeps, and a
        // text it rewrites is never recorded under its given form)
        if automatic && !shadow_mode() && self.shared.judged.stays(sql) {
            let started = std::time::Instant::now();
            let rows = self.query_sqlite(sql, params)?;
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
        match self.try_copy(sql, params, automatic && !shadow) {
            Ok((rows, reason)) => {
                let want = shadow.then(|| self.query_sqlite(sql, params));
                // the check said yes on the way, and the copy answered all the same
                if take_note() == Some(Note::Stopped) {
                    return Err(crate::interrupted());
                }
                if let Some(want) = want
                    && let Some(why) = disagreement(sql, &want, &rows)
                {
                    return Err(crate::Error::Misuse(format!(
                        "shadow mode: the copy and SQLite disagree on `{sql}` ({params:?}): {why}"
                    )));
                }
                Ok(Routed {
                    rows,
                    engine: Engine::DuckDb,
                    reason,
                })
            }
            Err(reason) => {
                let noted = take_note();
                if noted == Some(Note::Stopped) {
                    return Err(crate::interrupted());
                }
                let started = std::time::Instant::now();
                let rows = self.query_sqlite(sql, params)?;
                self.observe_sqlite(sql, noted, started.elapsed().as_nanos() as f64);
                Ok(Routed {
                    rows,
                    engine: Engine::Sqlite,
                    reason,
                })
            }
        }
    }

    /// The rows from the copy and why, or the reason they come from SQLite.
    pub(crate) fn try_copy(
        &self,
        sql: &str,
        params: &[Value],
        automatic: bool,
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
        if self.path().is_none() {
            return Err("a database in memory has no copy".into());
        }
        if lock(&self.shared.holder).is_some_and(|h| h.thread == std::thread::current().id()) {
            return Err(
                "the thread holds a transaction block, and the copy holds committed data".into(),
            );
        }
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
            if facts.collation {
                return Err("the schema declares a collation, which DuckDB does not share".into());
            }
            // SQLite names the columns and says whether it takes the statement as one read; only what it has
            // prepared is parsed
            let names = self
                .sqlite_columns(sql, &facts)
                .map_err(|e| format!("SQLite does not take the statement: {e}"))?
                .ok_or("SQLite does not take the statement as a read")?;
            let duck_sql = verdict(sql, params, &facts)?;
            if let (Some(t), Some(at)) = (timer, facts_at) {
                t.add(0, at);
            }
            // the break-even rule is checked once here, from the state the router read, and again
            // inside the snapshot that the catch-up uses (the gate), where the pending count is
            // the one the catch-up will pay
            let mut join = None;
            let (first, est) = if automatic {
                let worth_at = timer.map(|_| std::time::Instant::now());
                let judged = self.worth(sql, params, &facts);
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
                    let e = est.as_ref()?;
                    let v = worth::decide(e, pending, self.shared.missed.get());
                    if v.duckdb {
                        *verdict.borrow_mut() = Some(v.reason);
                        // a read that waited for a catch-up says nothing of what DuckDB takes
                        if pending == 0 {
                            note(Some(Note::DuckClean));
                        } else if peek_note() == Some(Note::DuckClean) {
                            note(None);
                        }
                        None
                    } else {
                        // the backlog grew since the check above: this read stays on SQLite, a miss too
                        if v.saving > 0.0 {
                            note(Some(Note::Miss {
                                duck: e.duck_ns(),
                                lite: worth::cost::SQLITE_FIXED_NS + e.sqlite_ns,
                            }));
                        }
                        Some(v.reason)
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
            );
            // a read of DuckDB that had nothing to catch up: its own time is what DuckDB takes for this shape (#748)
            // (a read that joined a catch-up waited for it: its time says nothing of DuckDB's)
            if join.is_none()
                && matches!(gated, Ok(Gated::Rows(..)))
                && peek_note() == Some(Note::DuckClean)
            {
                self.shared
                    .judged
                    .observe(sql, true, ran.elapsed().as_nanos() as f64);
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
                        // the aggregate of exact_sum.rs could not prove SQLite's bits; SQLite answers, and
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
    ) -> std::result::Result<(String, Estimate, Option<u64>), String> {
        let building = self.copy_building();
        // what the reads of this shape really took joins the estimate (#748)
        let seen = self.shared.judged.seen(sql);
        // the estimate with no changes waiting comes first: a read that DuckDB could not win even with a
        // fresh copy stays on SQLite without reading the state of the copy, and is remembered (#616). A
        // verdict that depends on the bound values is not remembered.
        let judged = &self.shared.judged;
        let pre: Option<Option<Estimate>> = if facts.by_binding {
            None
        } else {
            let (est, made) = match judged.fresh(sql) {
                Some(e) => (e, false),
                None => (
                    self.snapshot(|c| worth::estimate(c, sql, params, facts))
                        .map_err(|e| format!("SQLite: the plan could not be read: {e}"))??,
                    true,
                ),
            };
            // the cache holds the plan's own estimate; what was seen is applied to a copy at each read
            let raw = est;
            let est = raw.clone().map(|e| e.with_observed(seen));
            // a plan that the estimate cannot size is never sent to the copy: it stays on SQLite, and is remembered as such
            let stays = est
                .as_ref()
                .is_none_or(|e| !worth::decide(e, 0, 0.0).duckdb);
            // only a new estimate starts a window: a text read every second must still be judged again
            if made {
                judged.record(sql, raw.clone(), stays, facts.version);
            }
            if stays && est.is_none() {
                return Err("SQLite: the plan names something the estimate cannot size".into());
            }
            if stays {
                if est.as_ref().is_some_and(|e| e.duck_observed_ns.is_some()) {
                    // DuckDB took no less than SQLite: the prediction is tried again later, not the old time
                    judged.forget_duck(sql);
                }
                // SQLite's time is kept when it is more than DuckDB's fixed cost, so that a shape that the plan sized too
                // small can be judged again (`observe_sqlite`)
                note(Some(Note::Seen));
                let v = worth::decide(est.as_ref().expect("stays"), 0, 0.0);
                return Err(format!(
                    "SQLite is enough even with no changes waiting: {}",
                    v.reason
                ));
            }
            // the plan's own estimate goes on: it is cached under the plan's key, and what was seen is applied to a copy
            Some(raw)
        };
        if building {
            // a read that saves more than the predicted price of the whole catch-up that runs waits for it on the lock, and
            // then the copy is fresh (#748). The price is a prediction: the lock has no deadline, so a catch-up that runs
            // longer than predicted holds the read for as long
            let generation = judged.build_gen.load(std::sync::atomic::Ordering::Relaxed);
            let price = judged
                .catch_up_price_ns
                .load(std::sync::atomic::Ordering::Relaxed) as f64;
            let v = pre
                .as_ref()
                .and_then(|e| e.clone())
                .map(|e| worth::decide(&e.with_observed(seen), 0, 0.0));
            if let (Some(v), true) = (v, price > 0.0)
                && v.saving > price
            {
                let est = pre.expect("pre").expect("sized").with_observed(seen);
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
        let (pending, signal, rebuild, copy_pages, useless_log, position) = match self
            .copy_pending()
            .map_err(|e| format!("the copy cannot be read: {e}"))?
        {
            CopyState::Ready { pending, high } => (pending, high >> 10, None, 0, false, high),
            CopyState::Rebuild {
                version,
                pages,
                logged,
            } => (
                0,
                // negative: never equal to a signal of the ready state
                -1 - ((pages.max(0) as f64 + 1.0).log2() * 8.0) as i64,
                Some(version),
                pages.max(0),
                logged,
                -1,
            ),
            CopyState::Busy => {
                return Err("SQLite: copy building or catching up on another thread".into());
            }
        };
        let key = (
            sql.to_string(),
            signal,
            if facts.by_binding {
                format!("{params:?}")
            } else {
                String::new()
            },
        );
        let cached = crate::lock(&facts.plans).get(&key).cloned();
        let est = match cached {
            Some(e) => e,
            None => {
                let e = match pre {
                    Some(e) => e,
                    None => self
                        .snapshot(|c| worth::estimate(c, sql, params, facts))
                        .map_err(|e| format!("SQLite: the plan could not be read: {e}"))??,
                };
                let mut plans = crate::lock(&facts.plans);
                if plans.len() >= 1024 {
                    plans.clear();
                }
                plans.insert(key, e.clone());
                e
            }
        };
        let est = est
            .ok_or("SQLite: the plan names something the estimate cannot size")?
            .with_observed(seen);
        let verdict = worth::decide(&est, pending, self.shared.missed.get());
        // DuckDB took no less than SQLite for this shape: the prediction is tried again later, not the old time
        if est.duck_observed_ns.is_some() && verdict.saving <= 0.0 {
            self.shared.judged.forget_duck(sql);
        }
        // a catch-up that failed in the background fails again here: no read waits for it again until the schema
        // changes or a forced read runs; one that failed on a value, until the log moves (#823)
        if verdict.duckdb
            && pending > 0
            && let Some(why) = self.build_failure(facts.version, Some(position))
        {
            return Err(last_work_failed(&why));
        }
        // background work that was not used since it was last started is paid for again by what was missed (#748)
        let debt = self.shared.judged.backoff();
        let missed = self.shared.missed.get();
        let wait = worth::cost::catchup_ns(est.duck_rows, pending);
        let held_back = verdict.catch_up && !worth::due(verdict.saving, missed, wait, debt);
        if verdict.catch_up && !held_back && rebuild.is_none() {
            // this read does not repay the catch-up, and the misses before it do: the catch-up runs on a thread of its
            // own, as a rebuild does, this read is answered by SQLite, and the sum starts again (#748)
            self.shared.missed.reset();
            note(Some(Note::Seen));
            let price = &self.shared.judged.catch_up_price_ns;
            price.store(
                worth::cost::catchup_ns(est.duck_rows, pending) as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            let started = self.start_build(facts.version);
            if !matches!(started, Started::Building) {
                price.store(0, std::sync::atomic::Ordering::Relaxed);
            }
            return Err(match started {
                Started::Building => format!("SQLite: copy catching up (started in the background, no read waits for it). {}", verdict.reason),
                Started::NoReader => "SQLite: the pool has no reader connection (`Options.readers` is 0), so no background catch-up of the copy starts; a forced read catches it up".to_string(),
                Started::Failed(why) => last_work_failed(&why),
            });
        }
        if !verdict.duckdb {
            // a read that a fresh copy would have won adds to the sum what SQLite really takes for it beyond DuckDB's
            // time, once SQLite has run it (`observe_sqlite`, #748)
            if verdict.saving > 0.0 {
                note(Some(Note::Miss {
                    duck: est.duck_ns(),
                    lite: worth::cost::SQLITE_FIXED_NS + est.sqlite_ns,
                }));
            }
            if held_back {
                return Err(format!(
                    "SQLite: the catch-up is held back, the last background work of the copy has not answered a read yet. {}",
                    verdict.reason
                ));
            }
            return Err(verdict.reason);
        }
        match rebuild {
            None => {
                if pending == 0 {
                    note(Some(Note::DuckClean));
                }
                Ok((verdict.reason, est, None))
            }
            Some(version) => {
                // a rebuild copies every table, not the ones of this statement: the pages of the file give a rough count of
                // rows (`ROWS_PER_PAGE`), which sets how late every build starts, the first included
                let price =
                    worth::cost::rebuild_ns(est.duck_rows.max((copy_pages * ROWS_PER_PAGE) as f64));
                if verdict.saving > price {
                    // this read alone saves more than the rebuild costs, so it waits for it, as a read waits for a
                    // catch-up that it repays (#748). In the background, the rebuild would be done after SQLite's answer,
                    // and the next batch of writes would make the copy stale again before a read used it
                    self.shared.missed.reset();
                    let store = &self.shared.judged.catch_up_price_ns;
                    store.store(price as u64, std::sync::atomic::Ordering::Relaxed);
                    // no longer than the read saves; the price is a prediction, and a busy or slow machine takes many
                    // times as long
                    let limit = std::time::Duration::from_nanos(
                        verdict.saving.min(PAID_WAIT_NS.max(10.0 * price)) as u64,
                    );
                    return match self.build_and_wait(version, limit) {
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
                if let Some(why) = self.build_failure(version, None) {
                    return Err(last_work_failed(&why));
                }
                if !worth::due(verdict.saving, missed, price, debt) {
                    // no build until what the reads missed pays for it (#861): this read adds to the sum, and the writes until
                    // then log nothing
                    if useless_log {
                        self.start_log_drop(version);
                    }
                    note(Some(Note::Miss {
                        duck: est.duck_ns(),
                        lite: worth::cost::SQLITE_FIXED_NS + est.sqlite_ns,
                    }));
                    let why = if debt > 0.0 {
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
                self.shared.missed.reset();
                // a read that comes meanwhile and saves more than this waits for it
                self.shared
                    .judged
                    .catch_up_price_ns
                    .store(price as u64, std::sync::atomic::Ordering::Relaxed);
                Err(match self.start_build(version) {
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
        if let Some(known) = lock(&facts.names).get(sql) {
            return Ok(known.clone());
        }
        let (version, found) = self.snapshot(|c| {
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
            let st = c.conn.prepare(sql)?;
            let names: Option<Vec<String>> = st
                .readonly()
                .then(|| st.column_names().map(String::from).collect());
            Ok((version, names))
        })?;
        // kept for the schema of the facts only, and only from a reader: on the writer a caller can change how
        // SQLite names columns (`PRAGMA full_column_names`)
        if version != facts.version || self.shared.readers.max == 0 {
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
            let collation = c
                .conn
                .query_row(
                    "SELECT 1 FROM main.sqlite_schema WHERE instr(lower(sql), 'collate') > 0 LIMIT 1",
                    [],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            let by_binding = c
                .conn
                .query_row(
                    "SELECT 1 FROM main.sqlite_schema WHERE name = 'sqlite_stat4' \
                     UNION ALL SELECT 1 FROM main.sqlite_schema s, pragma_index_list(s.name, 'main') l \
                     WHERE s.type = 'table' AND l.partial = 1 LIMIT 1",
                    [],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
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
            let mut unfaithful = HashSet::new();
            let (mut numeric, mut other) = (HashSet::new(), HashSet::new());
            let (mut text, mut not_text) = (HashSet::new(), HashSet::new());
            let (mut real, mut not_real) = (HashSet::new(), HashSet::new());
            let mut maybe_real = HashSet::new();
            let mut blob = HashSet::new();
            let mut columns = HashSet::new();
            let mut catalog = scope::Catalog::default();
            let mut st = c.conn.prepare(
                "SELECT lower(s.name), lower(p.name), coalesce(p.type, ''), p.hidden FROM main.sqlite_schema s \
                 JOIN pragma_table_xinfo(s.name) p WHERE s.type = 'table' AND s.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
            )?;
            let mut rows = st.query([])?;
            while let Some(r) = rows.next()? {
                let (table, name, declared): (String, String, String) =
                    (r.get(0)?, r.get(1)?, r.get(2)?);
                // a hidden column of a virtual table is no column of `*`
                if r.get::<_, i64>(3)? != 1 {
                    catalog.add(table, name.clone(), &declared);
                }
                columns.insert(name.clone());
                if !Ty::faithful(&declared) {
                    unfaithful.insert(name.clone());
                }
                if Ty::faithful(&declared) && Ty::of(&declared) == Ty::Real {
                    real.insert(name.clone());
                    maybe_real.insert(name.clone());
                } else {
                    not_real.insert(name.clone());
                }
                if Ty::faithful(&declared) && Ty::of(&declared) == Ty::Blob {
                    blob.insert(name.clone());
                }
                if Ty::faithful(&declared) && Ty::of(&declared) == Ty::Text {
                    text.insert(name.clone());
                } else {
                    not_text.insert(name.clone());
                }
                if Ty::faithful(&declared) && matches!(Ty::of(&declared), Ty::Int | Ty::Real) {
                    numeric.insert(name);
                } else {
                    other.insert(name);
                }
            }
            numeric.retain(|n| !other.contains(n));
            text.retain(|n| !not_text.contains(n));
            real.retain(|n| !not_real.contains(n));
            let facts = Arc::new(Facts {
                collation,
                by_binding,
                unfaithful,
                numeric,
                text,
                real,
                maybe_real,
                blob,
                columns,
                plans: Default::default(),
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

/// The text DuckDB gets for a statement that means the same there, or the reason that it runs on SQLite
/// (`walk.rs`, after the checks of the bound values here). Remembered in `facts` by the text and the class of
/// each bound value, which is all of a value that the rules read.
fn verdict(
    sql: &str,
    params: &[Value],
    facts: &Facts,
) -> std::result::Result<Arc<str>, Cow<'static, str>> {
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
        .map(Arc::from)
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
    decimals_ok(params)
}

/// Shadow mode, for CI (#651): `HUMEMDB_SHADOW=1` makes `Database::query` try the copy for every read
/// (the break-even rule is skipped) and compare the answer with SQLite's; a difference is an error that
/// fails the test that made the call. Nothing else reads the variable.
fn shadow_mode() -> bool {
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
    Ok(out)
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Word(String),
    Quoted(String),
    Text,
    /// A number; `true` when written with a point or an exponent (a REAL in SQLite, a DECIMAL in DuckDB).
    Num(bool),
    Param,
    Punct(&'static str),
}

/// Words that may stand before `(` without being a function.
const SYNTAX: [&str; 22] = [
    "select",
    "from",
    "where",
    "and",
    "or",
    "not",
    "in",
    "exists",
    "join",
    "on",
    "by",
    "having",
    "as",
    "union",
    "all",
    "except",
    "intersect",
    "case",
    "when",
    "then",
    "else",
    "between",
];

/// The only functions: aggregates that mean the same in both engines (`min` and `max` with one
/// argument; with two, SQLite's are scalar functions and DuckDB's are not).
const FUNCTIONS: [&str; 5] = ["count", "sum", "avg", "min", "max"];

/// Words whose meaning differs, or that name something the copy does not have.
const REFUSED: [&str; 28] = [
    // DuckDB gives the branches one common type (`CASE WHEN 1 THEN '05' ELSE 5 END` is the integer 5
    // there, the text '05' in SQLite)
    "case",
    "union",
    "except",
    "intersect",
    "collate",
    "like",
    "glob",
    "regexp",
    "match",
    "escape",
    "cast",
    "rowid",
    "_rowid_",
    "oid",
    "over",
    "filter",
    "window",
    "true",
    "false",
    "current_date",
    "current_time",
    "current_timestamp",
    "with",
    "natural",
    "indexed",
    "not_indexed",
    "values",
    "returning",
];

/// Whether the statement means the same on DuckDB as on SQLite, by the closed list. `Err` carries the
/// reason that it runs on SQLite. `unfaithful` holds the lowercase names of columns that the copy does
/// not hold as SQLite does (no declared type, NUMERIC affinity); a statement that names one, or
/// selects `*` while one exists, stays on SQLite.
///
/// The list, with the reason for each exclusion:
///
/// * one `SELECT`, no comments, no named parameter (`?` only), no hex, blob or backtick or bracket quoting;
/// * no `%`, no bit operators, no `==`, no `->`, and `/` only between integers (`exact_form` rewrites it);
/// * no `LIKE`, `GLOB`, `COLLATE`, `CAST`, window functions, `WITH`, `VALUES`, `NATURAL`, `true` or
///   `false`, `rowid`, current date words (names, case, types, or hidden columns that differ);
/// * functions only `count`, `sum`, `avg`, `min`, `max` (one argument for the last two);
/// * `LIMIT a, b` is refused (SQLite's first number is the offset);
/// * `IN` takes a parenthesized list only: `x IN name` reads the table `name` in SQLite and a column of
///   that name in DuckDB;
/// * no blob parameter, and a BLOB column only as a plain result column (`blobs_only_selected`).
pub(crate) fn meaning_kept(
    sql: &str,
    params: &[Value],
    facts: &Facts,
) -> std::result::Result<(), String> {
    let unfaithful = &facts.unfaithful;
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
    let toks = tokens(sql)?;
    // a name the statement itself defines (an alias) is no column of the schema, whatever its spelling:
    // when it is spelled like a numeric column and is used as anything but a qualifier (`n.agent`),
    // its values may be of another type
    // SQLite takes `AS 'name'` as an alias, and the tokens keep no text of a string
    if toks
        .windows(2)
        .any(|w| matches!((&w[0], &w[1]), (Tok::Word(a), Tok::Text) if a == "as"))
    {
        return Err("an alias written as a string literal is not read".into());
    }
    alias_scope_ok(&toks, &facts.numeric)?;
    let (numeric, real, maybe_real) = (&facts.numeric, &facts.real, &facts.maybe_real);
    decimals_ok(params)?;
    // a name that the statement gives to a plain column of a derived table is read as that column (#627)
    let traced = trace_aliases(&toks, facts);
    let eff = |c: &str| match traced.get(c) {
        Some(Tok::Word(b)) => b.clone(),
        Some(Tok::Quoted(b)) => b.to_lowercase(),
        _ => c.to_string(),
    };
    match toks.first() {
        Some(Tok::Word(w)) if w == "select" => {}
        _ => return Err("the statement does not begin with SELECT".into()),
    }
    if let Some(i) = toks.iter().position(|t| *t == Tok::Punct(";"))
        && i + 1 != toks.len()
    {
        return Err("more than one statement".into());
    }
    for (i, t) in toks.iter().enumerate() {
        let next_is_paren = toks.get(i + 1) == Some(&Tok::Punct("("));
        match t {
            Tok::Word(w) => {
                // `sqlite_schema` and its kin are SQLite's own tables: DuckDB has views of those names that list
                // its own catalog, and answered `SELECT ... FROM sqlite_schema` with 24 rows for SQLite's 5 (#651)
                if w.starts_with("sqlite_") {
                    return Err(format!(
                        "`{w}` is a SQLite system table, which the copy does not mirror"
                    ));
                }
                if REFUSED.contains(&w.as_str()) {
                    return Err(format!("`{w}` does not mean the same in DuckDB"));
                }
                if unfaithful.contains(w) {
                    return Err(format!(
                        "column `{w}` is held in the copy with another type than SQLite's"
                    ));
                }
                if w == "in" && !next_is_paren {
                    return Err(
                        "`IN` with a table name reads a column of that name in DuckDB".into(),
                    );
                }
                if next_is_paren && !SYNTAX.contains(&w.as_str()) {
                    if !FUNCTIONS.contains(&w.as_str()) {
                        return Err(format!(
                            "function `{w}` is not on the list that keep SQLite's meaning"
                        ));
                    }
                    // `sum` and `avg` of one column that is INTEGER or REAL in every table that has it (or a name that
                    // a subquery gives to one) are asked of DuckDB through `humemdb_sum_int`, `humemdb_sum_real`,
                    // `humemdb_avg_int`, `humemdb_avg_real` (`exact_form`), which return SQLite's bits or raise. Of
                    // anything else (an expression, `DISTINCT`, a qualified name, a column that is REAL in one table
                    // and INTEGER in another) they stay on SQLite (#678, #627)
                    if w == "sum" || w == "avg" {
                        let one = |ok: &dyn Fn(&str) -> bool| {
                            matches!(
                                (toks.get(i + 2), toks.get(i + 3)),
                                (Some(Tok::Word(c)), Some(Tok::Punct(")"))) if ok(c)
                            )
                        };
                        let real_col = |c: &str| facts.real.contains(&eff(c));
                        let int_col =
                            |c: &str| numeric.contains(&eff(c)) && !maybe_real.contains(&eff(c));
                        let routed = one(&real_col) || one(&int_col);
                        if !routed {
                            return Err(format!(
                                "`{w}` of anything but one INTEGER or REAL column differs from SQLite's in the last digits or in overflow"
                            ));
                        }
                    }
                    if (w == "min" || w == "max") && top_level_comma(&toks, i + 1) {
                        return Err(format!(
                            "`{w}` with several arguments is a scalar function in SQLite"
                        ));
                    }
                }
                // `IS [NOT] DISTINCT FROM` compares with none of the rules of the operators above (#651)
                if w == "distinct"
                    && matches!(i.checked_sub(1).map(|j| &toks[j]), Some(Tok::Word(p)) if p == "is" || p == "not")
                    && matches!(toks.get(i + 1), Some(Tok::Word(f)) if f == "from")
                {
                    return Err("`IS DISTINCT FROM` compares as DOUBLE or by cast in DuckDB, which SQLite does not".into());
                }
                if w == "limit" && limit_comma(&toks, i) {
                    return Err("`LIMIT a, b` has its offset first in SQLite".into());
                }
                // SQLite raises a datatype error for a NULL, text, REAL or computed count (`LIMIT NULL`),
                // where DuckDB answers: only an integer literal or an integer parameter is routed (#651)
                if (w == "limit" || w == "offset") && !integer_count(&toks, params, i) {
                    return Err(format!(
                        "`{w}` is not an integer literal or an integer parameter, which SQLite checks and DuckDB does not"
                    ));
                }
            }
            // SQLite takes `t.'x'` for the column `x`, and the tokens keep no text of a string
            Tok::Text if i > 0 && toks[i - 1] == Tok::Punct(".") => {
                return Err("a column name written as a string literal is not read".into());
            }
            Tok::Quoted(name) if name.to_lowercase().starts_with("sqlite_") => {
                return Err(format!(
                    "`{name}` is a SQLite system table, which the copy does not mirror"
                ));
            }
            Tok::Quoted(name) if next_is_paren => {
                return Err(format!(
                    "`\"{name}\"(` is a quoted function name, which is not checked against the list"
                ));
            }
            Tok::Quoted(name) if unfaithful.contains(&name.to_lowercase()) => {
                return Err(format!(
                    "column `{name}` is held in the copy with another type than SQLite's"
                ));
            }
            Tok::Punct("*") if !unfaithful.is_empty() => {
                let star = matches!(i.checked_sub(1).map(|j| &toks[j]),
                    Some(Tok::Word(w)) if w == "select" || w == "distinct" || w == "all")
                    || matches!(
                        i.checked_sub(1).map(|j| &toks[j]),
                        Some(Tok::Punct("," | "."))
                    );
                if star {
                    return Err(
                        "`*` would include a column that the copy holds with another type".into(),
                    );
                }
            }
            _ => {}
        }
    }
    int_overflow_times_constant(&toks, |c| {
        numeric.contains(&eff(c)) && !maybe_real.contains(&eff(c))
    })?;
    int_sum_always_evaluated(&toks, params, |c| {
        numeric.contains(&eff(c)) && !maybe_real.contains(&eff(c))
    })?;
    concat_ok(&toks, params)?;
    blobs_only_selected(&toks, &facts.blob)?;
    // arithmetic on text: SQLite reads the number in it (`? - '5.0'` is REAL), DuckDB casts to another type (#651)
    let mut k = 0;
    for (i, t) in toks.iter().enumerate() {
        let text = match t {
            Tok::Text => true,
            Tok::Param => {
                k += 1;
                !matches!(
                    params.get(k - 1),
                    Some(Value::Integer(_) | Value::Real(_) | Value::Boolean(_) | Value::Null)
                )
            }
            _ => false,
        };
        let op = |j: Option<&Tok>| matches!(j, Some(Tok::Punct("-" | "+" | "*")));
        if text && (op(i.checked_sub(1).map(|j| &toks[j])) || op(toks.get(i + 1))) {
            return Err(
                "arithmetic on text reads the number in it differently in SQLite and DuckDB".into(),
            );
        }
    }
    let aliases = defined_names(&toks, &traced);
    let toks = traced_tokens(toks, &traced);
    for (i, t) in toks.iter().enumerate() {
        if *t == Tok::Punct("/") {
            division_ok(&toks, i, params, facts, &aliases)?;
        }
    }
    // a REAL written as text: the two engines format the number differently (`1.0e+300`, `1e+300`). Each
    // operand of `||` is read whole (a name, a call, a bracketed expression), not by its neighbouring token
    for (i, t) in toks.iter().enumerate() {
        if *t == Tok::Punct("||")
            && (may_be_real(&toks, operand_range(&toks, i, false), maybe_real, &aliases)
                || may_be_real(&toks, operand_range(&toks, i, true), maybe_real, &aliases))
        {
            return Err("a REAL written as text has another form in DuckDB".into());
        }
    }
    real_chains(&toks, facts, &aliases)?;
    compare_ok(
        &toks,
        params,
        numeric,
        &facts.text,
        real,
        maybe_real,
        &aliases,
    )
}

/// A `sum` of an INTEGER column that is multiplied by a constant stays on SQLite (#738). `humemdb_sum_int` raises
/// where SQLite raises `integer overflow`, but for `c * x = d` with `d` not a multiple of `c`, and for `0 * x`,
/// DuckDB's optimizer (`MoveConstantsRule`, `ArithmeticSimplificationRule`) decides the comparison without
/// the value of `x`, so the sum is never added and nothing raises, where SQLite raises when it adds the sum.
/// The same holds for an integer product or sum that may overflow (#810): SQLite turns the overflow into a
/// REAL (`(-3 * j) * 0` is `-0.0`), DuckDB folds `x * 0` to the integer `0` without computing `x`. One rule for
/// both: a constant times a `sum`, or times integer arithmetic that is not itself constant, stays on SQLite.
/// `int_col` says whether a name is an INTEGER column.
fn int_overflow_times_constant(
    toks: &[Tok],
    int_col: impl Fn(&str) -> bool,
) -> std::result::Result<(), String> {
    let has_int_sum = |r: std::ops::Range<usize>| {
        r.into_iter().any(|k| {
            matches!(
                (&toks[k], toks.get(k + 1), toks.get(k + 2), toks.get(k + 3)),
                (Tok::Word(f), Some(Tok::Punct("(")), Some(Tok::Word(c)), Some(Tok::Punct(")")))
                    if f == "sum" && int_col(c)
            )
        })
    };
    let constant = |r: std::ops::Range<usize>| {
        !r.is_empty()
            && toks[r].iter().all(|t| {
                matches!(
                    t,
                    Tok::Num(false) | Tok::Param | Tok::Punct("+" | "-" | "*" | "(" | ")")
                )
            })
    };
    // arithmetic inside the operand that may overflow: a bracket (or a call) holding a binary `+ - *`, or, on the
    // left, a longer product (`a * b * 0` is `(a * b) * 0`)
    let arith = |r: std::ops::Range<usize>, left: bool| {
        !constant(r.clone())
            && (r
                .clone()
                .any(|k| matches!(toks[k], Tok::Punct("+" | "-" | "*")) && binary_arith(toks, k))
                || (left
                    && r.start > 0
                    && toks[r.start - 1] == Tok::Punct("*")
                    && binary_arith(toks, r.start - 1)))
    };
    for j in 0..toks.len() {
        if toks[j] != Tok::Punct("*") || !binary_arith(toks, j) {
            continue;
        }
        let (l, r) = (operand_range(toks, j, false), operand_range(toks, j, true));
        if (has_int_sum(l.clone()) && constant(r.clone()))
            || (has_int_sum(r.clone()) && constant(l.clone()))
        {
            return Err("a sum of integers times a constant: DuckDB may decide the comparison without adding the sum, where SQLite raises on an overflow".into());
        }
        if (arith(l.clone(), true) && constant(r.clone())) || (arith(r, false) && constant(l)) {
            return Err("integer arithmetic times a constant: DuckDB may fold the product without computing it, where SQLite turns an overflow into a REAL".into());
        }
        // a constant anywhere in a product of two or more other factors, however it is bracketed (`i * 3 * j`,
        // `(i * 3) * j`, `(2 * j) * (i * 3)`): DuckDB regroups the factors and multiplies the constants first, so the
        // product that overflows in SQLite is never computed (#823)
        let chain = arith_chain(toks, j);
        let (mut consts, mut others) = (0usize, 0usize);
        let mut term = chain.start;
        for k in chain.clone().chain(std::iter::once(chain.end)) {
            let depth_zero =
                toks[chain.start..k.min(chain.end)]
                    .iter()
                    .fold(0i32, |d, t| match t {
                        Tok::Punct("(") => d + 1,
                        Tok::Punct(")") => d - 1,
                        _ => d,
                    })
                    == 0;
            if k == chain.end
                || (depth_zero && matches!(toks[k], Tok::Punct("+" | "-")) && binary_arith(toks, k))
            {
                let (mut c, mut o) = (0usize, 0usize);
                product_factors(toks, term..k, &constant, &mut c, &mut o);
                if c >= 1 && o >= 2 {
                    consts = c;
                    others = o;
                }
                term = k + 1;
            }
        }
        if consts >= 1 && others >= 2 {
            return Err("an integer product with a constant among two or more other factors: DuckDB regroups the factors, where SQLite turns an overflow into a REAL".into());
        }
    }
    Ok(())
}

/// The factors of the product `r`, counted as constants and others: brackets that hold only a product are opened up.
fn product_factors(
    toks: &[Tok],
    r: std::ops::Range<usize>,
    constant: &dyn Fn(std::ops::Range<usize>) -> bool,
    consts: &mut usize,
    others: &mut usize,
) {
    let mut pieces = Vec::new();
    let (mut depth, mut from) = (0i32, r.start);
    for k in r.clone() {
        match &toks[k] {
            Tok::Punct("(") => depth += 1,
            Tok::Punct(")") => depth -= 1,
            Tok::Punct("*") if depth == 0 && binary_arith(toks, k) => {
                pieces.push(from..k);
                from = k + 1;
            }
            _ => {}
        }
    }
    pieces.push(from..r.end);
    for mut p in pieces {
        while p.start < p.end && matches!(toks[p.start], Tok::Punct("-" | "+")) {
            p.start += 1;
        }
        if p.is_empty() {
            continue;
        }
        if constant(p.clone()) {
            *consts += 1;
        } else if toks[p.start] == Tok::Punct("(")
            && close_of(toks, p.start) == Some(p.end - 1)
            && !matches!(toks.get(p.start + 1), Some(Tok::Word(q)) if q == "select")
            && !toks[p.start + 1..p.end - 1]
                .iter()
                .enumerate()
                .any(|(n, t)| {
                    matches!(t, Tok::Punct("+" | "-")) && binary_arith(toks, p.start + 1 + n)
                })
        {
            product_factors(toks, p.start + 1..p.end - 1, constant, consts, others);
        } else {
            *others += 1;
        }
    }
}

/// An integer `sum` runs on DuckDB as `humemdb_sum_int`, which raises where SQLite raises `integer overflow`
/// (a raise on DuckDB sends the read back to SQLite, so raising too often is harmless). The danger is the other
/// direction, a sum that DuckDB never evaluates while SQLite adds it: a subquery under an impossible or constant
/// condition, an unused column of a derived table or CTE, an empty outer table, `EXISTS`, join elimination, a
/// constant `HAVING` (#738, #768). The rule is one for the class: an integer sum is routed only when it is part of
/// the aggregation of the outermost `SELECT` (not inside a subquery, a derived table, a CTE), a `HAVING` of the
/// statement is one comparison that calls an aggregate (DuckDB drops the groups, and with them the sum, when it can
/// decide `HAVING` without them), and the select list, `HAVING` and `ORDER BY` that hold it have no `AND` or `OR`
/// (`SELECT 0 AND sum(i) > 0` is decided without the sum). `int_col` says whether a name is an INTEGER column.
fn int_sum_always_evaluated(
    toks: &[Tok],
    params: &[Value],
    int_col: impl Fn(&str) -> bool,
) -> std::result::Result<(), String> {
    let sums: Vec<usize> = (0..toks.len())
        .filter(|&k| {
            matches!(
                (&toks[k], toks.get(k + 1), toks.get(k + 2), toks.get(k + 3)),
                (Tok::Word(f), Some(Tok::Punct("(")), Some(Tok::Word(c)), Some(Tok::Punct(")")))
                    if f == "sum" && int_col(c)
            )
        })
        .collect();
    if sums.is_empty() {
        return Ok(());
    }
    let word = |k: usize, w: &str| matches!(&toks[k], Tok::Word(x) if x == w);
    // `AND`, `OR` and a NULL that is not `IS [NOT] NULL` (`NULL + sum(i)`, `sum(i) IN (NULL)`, a `?` bound to NULL)
    // fold the expression to a constant. Probed (#768) and not decided without the sum: the other arithmetic and
    // comparisons, `HAVING` on `count`, `min`, `max` of a column with some thousand rows
    let null_folds = |i: usize| match &toks[i] {
        Tok::Word(w) if w == "null" => {
            !(i > 0 && (word(i - 1, "is") || word(i - 1, "not") && i > 1 && word(i - 2, "is")))
        }
        Tok::Param => {
            let n = toks[..i].iter().filter(|t| **t == Tok::Param).count();
            !matches!(params.get(n), Some(v) if *v != Value::Null)
        }
        _ => false,
    };
    // `HAVING` that DuckDB can decide without the groups (`HAVING 1 = 0`, `HAVING g > 5 AND g < 3`) drops the sum
    // with them: only one comparison that calls an aggregate and has no `AND`, `OR` or `*` is routed
    for h in (0..toks.len()).filter(|&k| word(k, "having")) {
        // the clause ends at the first `ORDER`, `LIMIT` or `OFFSET` outside brackets (one inside a subquery does not)
        let mut depth = 0usize;
        let end = (h + 1..toks.len())
            .find(|&i| {
                match &toks[i] {
                    Tok::Punct("(") => depth += 1,
                    Tok::Punct(")") => depth = depth.saturating_sub(1),
                    _ => {}
                }
                depth == 0 && (word(i, "order") || word(i, "limit") || word(i, "offset"))
            })
            .unwrap_or(toks.len());
        let calls = (h + 1..end).any(|i| {
            matches!(&toks[i], Tok::Word(f) if FUNCTIONS.contains(&f.as_str()))
                && toks.get(i + 1) == Some(&Tok::Punct("("))
        });
        let decided = (h + 1..end).any(|i| {
            word(i, "and")
                || word(i, "or")
                || null_folds(i)
                || toks[i] == Tok::Punct("*") && binary_arith(toks, i)
        });
        if !calls || decided {
            return Err("a sum of integers beside a HAVING that DuckDB may decide without the groups, where SQLite adds the sum".into());
        }
    }
    for &k in &sums {
        // the brackets around the sum, from the inside out; one that opens a subquery makes it a sum that
        // DuckDB may never evaluate
        let mut depth = 0usize;
        let mut j = k;
        while j > 0 {
            j -= 1;
            match &toks[j] {
                Tok::Punct(")") => depth += 1,
                Tok::Punct("(") if depth > 0 => depth -= 1,
                Tok::Punct("(") if word(j + 1, "select") => {
                    return Err("a sum of integers in a subquery: DuckDB may never evaluate it, where SQLite adds it and raises on an overflow".into());
                }
                _ => {}
            }
        }
        // the clause of the sum, at the depth of the outermost SELECT: only the select list and ORDER BY
        let mut d = 0usize;
        let mut top = Vec::new();
        for (i, t) in toks.iter().enumerate() {
            match t {
                Tok::Punct("(") => d += 1,
                Tok::Punct(")") => d = d.saturating_sub(1),
                _ if d == 0 => top.push(i),
                _ => {}
            }
        }
        let clause_of = |t: usize| {
            top.iter()
                .rev()
                .copied()
                .find(|&i| i < t && matches!(&toks[i], Tok::Word(w) if ["select", "from", "where", "group", "having", "order", "limit", "offset"].contains(&w.as_str())))
        };
        // a sum inside brackets belongs to the clause that holds the brackets
        let mut host = k;
        let mut d = 0usize;
        for j in (0..k).rev() {
            match &toks[j] {
                Tok::Punct(")") => d += 1,
                Tok::Punct("(") if d > 0 => d -= 1,
                Tok::Punct("(") => host = j,
                _ => {}
            }
        }
        let Some(c) = clause_of(host) else {
            return Err("a sum of integers outside the select list".into());
        };
        let name = match &toks[c] {
            Tok::Word(w) => w.as_str(),
            _ => "",
        };
        if !["select", "having", "order"].contains(&name) {
            return Err(format!(
                "a sum of integers in `{name}`, not the select list, HAVING or ORDER BY"
            ));
        }
        let end = top
            .iter()
            .copied()
            .find(|&i| {
                i > c
                    && matches!(&toks[i], Tok::Word(w) if match name {
                        "select" => w == "from",
                        "having" => ["order", "limit", "offset"].contains(&w.as_str()),
                        _ => ["limit", "offset"].contains(&w.as_str()),
                    })
            })
            .unwrap_or(toks.len());
        if (c + 1..end).any(|i| word(i, "and") || word(i, "or") || null_folds(i)) {
            return Err("a sum of integers beside AND, OR or a NULL operand: DuckDB may decide the expression without the sum".into());
        }
    }
    Ok(())
}

/// Whether the `+`, `-` or `*` at `j` has an operand before it (it is not a sign, nor the `*` of `count(*)` or
/// `SELECT *`).
fn binary_arith(toks: &[Tok], j: usize) -> bool {
    matches!(&toks[j], Tok::Punct("+" | "-" | "*"))
        && j > 0
        && match &toks[j - 1] {
            Tok::Num(_) | Tok::Param | Tok::Text | Tok::Quoted(_) | Tok::Punct(")") => true,
            Tok::Word(w) => !SYNTAX.contains(&w.as_str()) && !NOT_ALIAS.contains(&w.as_str()),
            _ => false,
        }
}

/// The whole expression of `+ - *` that the operator at `j` is in: the operands (names, literals, calls,
/// brackets, each with its sign) on both sides, joined by `+ - *`, up to anything else (a comparison, a
/// comma, a keyword, `||`, a bracket that opened outside).
fn arith_chain(toks: &[Tok], j: usize) -> std::ops::Range<usize> {
    let mut k = j;
    let start = loop {
        let mut from = operand_range(toks, k, false).start;
        // the signs of the operand, then the operator before them
        while from > 0
            && matches!(&toks[from - 1], Tok::Punct("-" | "+"))
            && !binary_arith(toks, from - 1)
        {
            from -= 1;
        }
        match from.checked_sub(1) {
            Some(o) if binary_arith(toks, o) => k = o,
            _ => break from,
        }
    };
    let mut k = j;
    let end = loop {
        let to = operand_range(toks, k, true).end;
        if to < toks.len() && binary_arith(toks, to) {
            k = to;
        } else {
            break to;
        }
    };
    start..end.min(toks.len())
}

/// The expressions of `+ - *` that may be a REAL and that DuckDB gets as `humemdb_nan_null(expr)` (#737): `0 * inf`
/// and `inf - inf` are NULL in SQLite and NaN in DuckDB, where NaN is a value (it sorts after everything,
/// `NaN = NaN` is true, `count` counts it, `GROUP BY` and `DISTINCT` keep it). A NaN in an operand of `+ - *`
/// stays NaN in the result, as a NULL stays NULL in SQLite, so one wrap around the whole chain is enough; a
/// chain that is a bracketed operand of a larger one is not wrapped itself. An expression that is no REAL
/// is not wrapped (integer arithmetic costs nothing more). A chain beside `||`, which binds tighter than
/// `+ - *` in SQLite, is an `Err`: the wrap would change what the `||` gets.
fn real_chains(
    toks: &[Tok],
    facts: &Facts,
    aliases: &HashSet<String>,
) -> std::result::Result<Vec<std::ops::Range<usize>>, String> {
    let mut all: Vec<std::ops::Range<usize>> = (0..toks.len())
        .filter(|&j| binary_arith(toks, j))
        .map(|j| arith_chain(toks, j))
        .collect();
    all.sort_by_key(|r| (r.start, std::cmp::Reverse(r.end)));
    all.dedup();
    let operator =
        |j: usize| matches!(&toks[j], Tok::Punct("+" | "-" | "*")) && binary_arith(toks, j);
    // a chain that is all of a bracket, which is itself an operand of a chain (not a call, not a subquery)
    let absorbed = |r: &std::ops::Range<usize>| {
        let (Some(open), Some(close)) = (r.start.checked_sub(1), Some(r.end)) else {
            return false;
        };
        toks[open] == Tok::Punct("(")
            && toks.get(close) == Some(&Tok::Punct(")"))
            && !matches!(open.checked_sub(1).map(|b| &toks[b]), Some(Tok::Word(w)) if !SYNTAX.contains(&w.as_str()))
            && (open.checked_sub(1).is_some_and(operator)
                || toks.get(close + 1).is_some() && operator(close + 1))
    };
    let mut out = Vec::new();
    for r in all {
        if absorbed(&r) || !may_be_real(toks, r.clone(), &facts.maybe_real, aliases) {
            continue;
        }
        if r.start
            .checked_sub(1)
            .is_some_and(|b| toks[b] == Tok::Punct("||"))
            || toks.get(r.end) == Some(&Tok::Punct("||"))
        {
            return Err("`||` beside arithmetic on a REAL".into());
        }
        out.push(r);
    }
    Ok(out)
}

/// The names the statement defines (`alias_names`): a name that is defined inside brackets (a derived
/// table's column) is also kept as `.name`, because `q.name` reaches it from outside. A traced name is its
/// column, so the operands are read by what the column is.
fn defined_names(toks: &[Tok], traced: &std::collections::HashMap<String, Tok>) -> HashSet<String> {
    let mut aliases: HashSet<String> = HashSet::new();
    for (at, name) in alias_names(toks) {
        let depth = toks[..at].iter().fold(0i32, |d, t| match t {
            Tok::Punct("(") => d + 1,
            Tok::Punct(")") => d - 1,
            _ => d,
        });
        if depth > 0 {
            aliases.insert(format!(".{name}"));
        }
        aliases.insert(name);
    }
    for name in traced.keys() {
        aliases.remove(name);
        aliases.remove(&format!(".{name}"));
    }
    aliases
}

/// The tokens with each reference to a traced name read as its column (the same positions as `toks`).
fn traced_tokens(toks: Vec<Tok>, traced: &std::collections::HashMap<String, Tok>) -> Vec<Tok> {
    if traced.is_empty() {
        return toks;
    }
    let alias_defs: HashSet<usize> = alias_names(&toks).into_iter().map(|(at, _)| at).collect();
    toks.iter()
        .enumerate()
        .map(|(i, t)| match t {
            Tok::Word(n) | Tok::Quoted(n) if !alias_defs.contains(&i) => traced
                .get(&n.to_lowercase())
                .cloned()
                .unwrap_or_else(|| t.clone()),
            _ => t.clone(),
        })
        .collect()
}

/// A name the statement defines, spelled like a numeric column, may stand for the alias or for the
/// column, and the two engines differ on which. Where it is defined decides what it can capture:
///
/// * in a subquery, or as a table or subquery alias after `FROM` or `JOIN`: any bare use outside its
///   own select list may be the alias, so the statement stays on SQLite;
/// * in the select list of the outermost `SELECT`: a use inside its own item (`sum(score) AS score`)
///   is the column, and a bare `ORDER BY` term is the alias in both engines. A use in the select
///   list, `WHERE` or `ON` is the column only when a table of the statement has one of that name,
///   which is not known here, so it is eligible only when the alias is a `count`, `sum` or `avg`
///   (a number either way); a use in `GROUP BY`, `HAVING`, `LIMIT`, a larger `ORDER BY` expression,
///   inside a parenthesis of `ORDER BY`, or in a subquery stays on SQLite.
///
/// A qualified use (`n.agent`) names a table, not the alias.
fn alias_scope_ok(toks: &[Tok], numeric: &HashSet<String>) -> std::result::Result<(), String> {
    let name_of = |t: &Tok| match t {
        Tok::Word(w) => Some(w.clone()),
        Tok::Quoted(q) => Some(q.to_lowercase()),
        _ => None,
    };
    let defined: Vec<(usize, String)> = alias_names(toks)
        .into_iter()
        .filter(|(_, n)| numeric.contains(n))
        .collect();
    if defined.is_empty() {
        return Ok(());
    }
    // the subquery depth of each token (a parenthesis opens one only when `SELECT` follows it, not a
    // function call), and the clause of the outermost statement it is in
    let (mut depth, mut clause) = (Vec::new(), Vec::new());
    let (mut d, mut c) = (0usize, "");
    let mut open = Vec::new();
    // the nesting of every parenthesis, a function call or a subquery
    let (mut paren, mut pnest) = (0usize, Vec::new());
    for (i, t) in toks.iter().enumerate() {
        pnest.push(match t {
            Tok::Punct("(") => {
                paren += 1;
                paren - 1
            }
            Tok::Punct(")") => {
                paren = paren.saturating_sub(1);
                paren
            }
            _ => paren,
        });
        match t {
            Tok::Punct("(") => {
                depth.push(d);
                let sub = matches!(toks.get(i + 1), Some(Tok::Word(w)) if w == "select");
                open.push(sub);
                d += usize::from(sub);
            }
            Tok::Punct(")") => {
                d -= usize::from(open.pop().unwrap_or(false));
                depth.push(d);
            }
            Tok::Word(w) => {
                if d == 0
                    && let Some(k) = [
                        "select", "from", "where", "group", "having", "order", "limit",
                    ]
                    .into_iter()
                    .find(|k| *k == w.as_str())
                {
                    c = k;
                }
                depth.push(d);
            }
            _ => depth.push(d),
        }
        clause.push(if d == 0 { c } else { "" });
    }
    let is_word = |j: usize, w: &str| matches!(&toks[j], Tok::Word(x) if x == w);
    // `i` is in the select list that holds the definition `d0`
    let same_select_list = |d0: usize, i: usize| {
        if depth[i] != depth[d0] {
            return false;
        }
        let mut start = None;
        for j in (0..d0).rev() {
            if depth[j] < depth[d0] || (depth[j] == depth[d0] && is_word(j, "from")) {
                break;
            }
            if depth[j] == depth[d0] && is_word(j, "select") {
                start = Some(j);
                break;
            }
        }
        let Some(start) = start else { return false };
        let end = (d0 + 1..toks.len())
            .find(|&j| {
                depth[j] < depth[d0]
                    || (depth[j] == depth[d0]
                        && ["from", "where", "group", "having", "order", "limit"]
                            .iter()
                            .any(|k| is_word(j, k)))
            })
            .unwrap_or(toks.len());
        start < i && i < end
    };
    // a term of the outermost ORDER BY: not inside any parenthesis, between commas or the ends
    let whole_order_term = |i: usize| {
        pnest[i] == 0
            && (matches!(i.checked_sub(1).map(|j| &toks[j]), Some(Tok::Word(w)) if w == "by")
                || matches!(i.checked_sub(1).map(|j| &toks[j]), Some(Tok::Punct(","))))
    } && match toks.get(i + 1) {
        None | Some(Tok::Punct("," | ";")) => true,
        Some(Tok::Word(w)) => matches!(w.as_str(), "asc" | "desc" | "nulls" | "limit" | "offset"),
        _ => false,
    };
    // the first token of the select item that holds the definition `d0`
    let item_start = |d0: usize| {
        let mut nest = 0usize;
        for j in (0..d0).rev() {
            match &toks[j] {
                Tok::Punct(")") => nest += 1,
                Tok::Punct("(") if nest == 0 => return j + 1,
                Tok::Punct("(") => nest -= 1,
                Tok::Punct(",") if nest == 0 => return j + 1,
                Tok::Word(w) if nest == 0 && (w == "select" || w == "distinct") => return j + 1,
                _ => {}
            }
        }
        0
    };
    // the item is one call of `count`, `sum` or `avg`: a number whatever the column of that name holds
    let counts = |d0: usize| {
        let start = item_start(d0);
        let end = if is_word(d0 - 1, "as") {
            d0 - 2
        } else {
            d0 - 1
        };
        if end <= start || toks[end] != Tok::Punct(")") {
            return false;
        }
        let mut nest = 0usize;
        for j in (start..=end).rev() {
            match &toks[j] {
                Tok::Punct(")") => nest += 1,
                Tok::Punct("(") => {
                    nest -= 1;
                    if nest == 0 {
                        return j == start + 1
                            && matches!(&toks[start], Tok::Word(f) if matches!(f.as_str(), "count" | "sum" | "avg"));
                    }
                }
                _ => {}
            }
        }
        false
    };
    let def_at: HashSet<usize> = defined.iter().map(|(j, _)| *j).collect();
    for (d0, name) in &defined {
        let outer = depth[*d0] == 0 && clause[*d0] == "select";
        for (i, t) in toks.iter().enumerate() {
            if name_of(t).as_ref() != Some(name)
                || toks.get(i + 1) == Some(&Tok::Punct("."))
                || def_at.contains(&i)
            {
                continue;
            }
            let fine = if outer {
                (item_start(*d0)..*d0).contains(&i)
                    || (depth[i] == 0
                        && match clause[i] {
                            "select" | "from" | "where" => counts(*d0),
                            "order" => whole_order_term(i),
                            _ => false,
                        })
            } else {
                same_select_list(*d0, i)
            };
            if !fine {
                return Err(format!(
                    "`{name}` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines"
                ));
            }
        }
    }
    Ok(())
}

/// Words that may follow an operand without naming it.
const NOT_ALIAS: [&str; 33] = [
    "from", "where", "and", "or", "not", "in", "is", "isnull", "notnull", "null", "as", "on",
    "using", "join", "left", "right", "full", "inner", "outer", "cross", "group", "order", "by",
    "having", "limit", "offset", "union", "all", "distinct", "asc", "desc", "between", "else",
];

/// The lowercase names the statement gives, each with the position of its definition, to a column, a table or a subquery: the word after `AS`,
/// and a word that follows an operand directly (`SELECT hits w`, `FROM (...) w`, `FROM m w`). A
/// reference to such a name resolves to the alias, not to the schema column of that name, so its type
/// is unknown here. Every word that is not a keyword after an operand counts, so a name that is also a
/// numeric column keeps the statement on SQLite.
fn alias_names(toks: &[Tok]) -> Vec<(usize, String)> {
    let mut out = Vec::new();
    for (i, t) in toks.iter().enumerate().skip(1) {
        let name = match t {
            // the word after `AS` is a name whatever it is spelled like (`AS offset`)
            Tok::Word(w)
                if matches!(&toks[i - 1], Tok::Word(p) if p == "as")
                    || (!NOT_ALIAS.contains(&w.as_str()) && !SYNTAX.contains(&w.as_str())) =>
            {
                w.clone()
            }
            Tok::Quoted(q) => q.to_lowercase(),
            _ => continue,
        };
        let after_operand = match &toks[i - 1] {
            Tok::Word(p) => {
                p == "as" || !(NOT_ALIAS.contains(&p.as_str()) || SYNTAX.contains(&p.as_str()))
            }
            Tok::Quoted(_) | Tok::Num(_) | Tok::Text | Tok::Param | Tok::Punct(")") => true,
            _ => false,
        };
        if after_operand {
            out.push((i, name));
        }
    }
    out
}

/// A BLOB column is routed only as a plain result column of the outermost `SELECT` (`b`, `t.b`, or
/// inside `*`). In an expression the engines differ: SQLite's `b || b` is text where DuckDB's is a
/// blob, and DuckDB writes a blob that it casts to text as `\xFF`. An alias, a subquery, or any other
/// use of the name is refused too, so that the blob cannot come back under another name; so is a `*`
/// inside parentheses, which can hand a blob to the expression around it without naming it.
fn blobs_only_selected(toks: &[Tok], blob: &HashSet<String>) -> std::result::Result<(), String> {
    if blob.is_empty() {
        return Ok(());
    }
    let name = |t: &Tok| matches!(t, Tok::Word(_) | Tok::Quoted(_));
    // the token positions that are a whole item of the outermost select list
    let mut plain = HashSet::new();
    let quantified = matches!(toks.get(1), Some(Tok::Word(w)) if w == "distinct" || w == "all");
    let first = 1 + usize::from(quantified);
    let (mut depth, mut start) = (0i32, first);
    for i in first..=toks.len() {
        let t = toks.get(i);
        match t {
            Some(Tok::Punct("(")) => depth += 1,
            Some(Tok::Punct(")")) => depth -= 1,
            _ => {}
        }
        let end = depth == 0
            && match t {
                None | Some(Tok::Punct(";")) => true,
                Some(Tok::Word(w)) => w == "from",
                _ => false,
            };
        if end || (depth == 0 && t == Some(&Tok::Punct(","))) {
            match &toks[start..i] {
                [c] if name(c) => {
                    plain.insert(i - 1);
                }
                [q, Tok::Punct("."), c] if name(q) && name(c) => {
                    plain.insert(i - 1);
                }
                _ => {}
            }
            start = i + 1;
        }
        if end {
            break;
        }
    }
    let mut depth = 0i32;
    for (i, t) in toks.iter().enumerate() {
        let column = match t {
            Tok::Punct("(") => {
                depth += 1;
                continue;
            }
            Tok::Punct(")") => {
                depth -= 1;
                continue;
            }
            Tok::Punct("*") if depth > 0 => {
                let star = match i.checked_sub(1).map(|j| &toks[j]) {
                    Some(Tok::Word(w)) => w == "select" || w == "distinct" || w == "all",
                    Some(Tok::Punct("," | ".")) => true,
                    _ => false,
                };
                // `EXISTS (SELECT * ...)` hands no value out
                let exists = matches!(
                    i.checked_sub(3).map(|j| &toks[j..i]),
                    Some([Tok::Word(e), Tok::Punct("("), Tok::Word(s)]) if e == "exists" && s == "select"
                );
                if star && !exists {
                    return Err("`*` in a subquery can hand a BLOB column to an expression".into());
                }
                continue;
            }
            Tok::Word(w) => w.to_lowercase(),
            Tok::Quoted(q) => q.to_lowercase(),
            _ => continue,
        };
        if blob.contains(&column) && !plain.contains(&i) {
            return Err(format!(
                "BLOB column `{column}` is used as more than a plain result column"
            ));
        }
    }
    Ok(())
}

/// SQLite has no Boolean type: `(hits > 2) || ''` is the text `'0'` or `'1'`, where DuckDB's
/// concatenation turns a Boolean into `'false'` or `'true'`. So an operand of `||` that is a
/// Boolean (a parenthesized comparison or `IN`, `BETWEEN`, `IS`, `EXISTS`, `AND`, `OR`, `NOT`, or a
/// Boolean parameter) keeps the statement on SQLite; concatenation of text stays eligible.
fn concat_ok(toks: &[Tok], params: &[Value]) -> std::result::Result<(), String> {
    let boolean_group = |inner: &[Tok]| {
        inner.iter().any(|t| {
            matches!(t, Tok::Punct("=" | "<>" | "!=" | "<" | ">" | "<=" | ">="))
                || matches!(t, Tok::Word(w) if matches!(
                    w.as_str(),
                    "and" | "or" | "not" | "in" | "between" | "is" | "isnull" | "notnull" | "exists"
                ))
        })
    };
    let boolean_param = |i: usize| {
        matches!(
            params.get(toks[..i].iter().filter(|t| **t == Tok::Param).count()),
            Some(Value::Boolean(_))
        )
    };
    let refuse = || {
        Err("a Boolean beside `||` is the text 'false' or 'true' in DuckDB and '0' or '1' in SQLite"
            .to_string())
    };
    for (i, t) in toks.iter().enumerate() {
        if *t != Tok::Punct("||") {
            continue;
        }
        // the operand before: a group that ends at `i - 1`, or a parameter
        match i.checked_sub(1).map(|j| &toks[j]) {
            Some(Tok::Punct(")")) => {
                let mut depth = 0;
                for j in (0..i).rev() {
                    match &toks[j] {
                        Tok::Punct(")") => depth += 1,
                        Tok::Punct("(") => {
                            depth -= 1;
                            if depth == 0 {
                                let exists =
                                    j > 0 && matches!(&toks[j - 1], Tok::Word(w) if w == "exists");
                                if exists || boolean_group(&toks[j + 1..i - 1]) {
                                    return refuse();
                                }
                                break;
                            }
                        }
                        _ => {}
                    }
                }
            }
            Some(Tok::Param) if boolean_param(i - 1) => return refuse(),
            _ => {}
        }
        // the operand after: a group that starts at `i + 1`, a parameter, or `NOT`
        match toks.get(i + 1) {
            Some(Tok::Punct("(")) => {
                let mut depth = 0;
                for j in i + 1..toks.len() {
                    match &toks[j] {
                        Tok::Punct("(") => depth += 1,
                        Tok::Punct(")") => {
                            depth -= 1;
                            if depth == 0 {
                                if boolean_group(&toks[i + 2..j]) {
                                    return refuse();
                                }
                                break;
                            }
                        }
                        _ => {}
                    }
                }
            }
            Some(Tok::Param) if boolean_param(i + 1) => return refuse(),
            Some(Tok::Word(w)) if w == "not" || w == "exists" => return refuse(),
            _ => {}
        }
    }
    Ok(())
}

/// The operators that the two engines bind differently, as (SQLite, DuckDB) strength, a higher number binds tighter.
/// SQLite: `||`, then `*`, then `+ -`, then `< > <= >=`, then `= <> != IS IN BETWEEN` as one level. DuckDB (as
/// PostgreSQL): `*`, then `+ -`, then `||` (an operator of its own, below arithmetic), then `IN` and `BETWEEN`, then
/// `< > = <> <= >=`, then `IS`. `None` for what is no such operator.
fn grouping_level(toks: &[Tok], j: usize) -> Option<(u8, u8)> {
    match &toks[j] {
        Tok::Punct("||") => Some((6, 4)),
        Tok::Punct("*") if binary_arith(toks, j) => Some((5, 6)),
        Tok::Punct("+" | "-") if binary_arith(toks, j) => Some((4, 5)),
        Tok::Punct("<" | ">" | "<=" | ">=") => Some((3, 2)),
        Tok::Punct("=" | "<>" | "!=") => Some((2, 2)),
        Tok::Word(w) if w == "in" || w == "between" => Some((2, 3)),
        Tok::Word(w) if w == "is" => Some((2, 1)),
        _ => None,
    }
}

/// The `AND`s that belong to a `BETWEEN` (they join its bounds, they do not join two conditions).
fn between_ands(toks: &[Tok]) -> HashSet<usize> {
    let mut found = HashSet::new();
    // per bracket depth, the `BETWEEN`s that wait for their `AND`
    let mut waiting = vec![0usize];
    for (j, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct("(") => waiting.push(0),
            Tok::Punct(")") if waiting.len() > 1 => {
                waiting.pop();
            }
            Tok::Word(w) if w == "between" => *waiting.last_mut().expect("one level") += 1,
            Tok::Word(w) if w == "and" => {
                let top = waiting.last_mut().expect("one level");
                if *top > 0 {
                    *top -= 1;
                    found.insert(j);
                }
            }
            _ => {}
        }
    }
    found
}

/// Operators written side by side with no bracket between them are grouped by each parser's own strength, and the
/// two differ (#823): `i + 1 || 'x'` is `i + (1 || 'x')` in SQLite and `(i + 1) || 'x'` in DuckDB, and `i = 5 IN (0, 1)`
/// is `(i = 5) IN (0, 1)` in one and `i = (5 IN (0, 1))` in the other. One rule for the class: in one expression (up to
/// a comma, `AND`, `OR` or a clause word, within one bracket) two operators of `grouping_level` that the engines rank
/// differently stay on SQLite, and so do two comparisons (`< =`, `IN`, `BETWEEN`, `IS`), which no one writes without
/// brackets and which are chained differently.
fn grouping_ok(toks: &[Tok]) -> std::result::Result<(), String> {
    let between = between_ands(toks);
    let mut stack: Vec<Vec<(u8, u8)>> = vec![Vec::new()];
    for (j, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct("(") => stack.push(Vec::new()),
            Tok::Punct(")") if stack.len() > 1 => {
                stack.pop();
            }
            Tok::Punct("," | ";") => stack.last_mut().expect("one level").clear(),
            Tok::Word(w) if w == "and" && !between.contains(&j) => {
                stack.last_mut().expect("one level").clear()
            }
            Tok::Word(w)
                if matches!(
                    w.as_str(),
                    "or" | "where"
                        | "on"
                        | "select"
                        | "having"
                        | "when"
                        | "then"
                        | "else"
                        | "limit"
                        | "offset"
                        | "by"
                        | "from"
                        | "as"
                        | "group"
                        | "order"
                        | "join"
                ) =>
            {
                stack.last_mut().expect("one level").clear()
            }
            _ => {
                if let Some(now) = grouping_level(toks, j) {
                    let seen = stack.last_mut().expect("one level");
                    let compare = |l: (u8, u8)| l.0 <= 3 && l.1 <= 3;
                    for &before in seen.iter() {
                        let (a, b) = (before.0.cmp(&now.0), before.1.cmp(&now.1));
                        if a != b || (compare(before) && compare(now)) {
                            return Err("operators of different strength written without brackets are grouped differently in SQLite and DuckDB".into());
                        }
                    }
                    seen.push(now);
                }
            }
        }
    }
    Ok(())
}

/// What stands for a condition (a comparison, `IN`, `IS`, `EXISTS`, ...) beside an operand: the operand is then a
/// part of it, not a bare value.
fn predicate_token(t: Option<&Tok>) -> bool {
    match t {
        Some(Tok::Punct("=" | "<>" | "!=" | "<" | ">" | "<=" | ">=")) => true,
        Some(Tok::Word(w)) => matches!(
            w.as_str(),
            "in" | "between"
                | "is"
                | "isnull"
                | "notnull"
                | "like"
                | "glob"
                | "regexp"
                | "match"
                | "escape"
                | "collate"
                | "exists"
        ),
        _ => false,
    }
}

/// An operand that stands alone as a condition (the whole of a `WHERE`, `ON` or `HAVING`, or a side of `AND`, `OR`,
/// `NOT`) is a truth value to the engine. SQLite reads a text by the number it starts with (`'true'` is 0), DuckDB
/// casts it to BOOLEAN (`'true'` is true), so a bare operand is routed only when it is a number or a condition
/// itself (#823). `kind` is the kind of an operand, as for a comparison.
fn conditions_ok(
    toks: &[Tok],
    kind: &dyn Fn(std::ops::Range<usize>) -> Kind,
) -> std::result::Result<(), String> {
    let between = between_ands(toks);
    let refuse = || {
        Err("a text or another value that is no number used as a condition is read differently in SQLite and DuckDB"
            .to_string())
    };
    // an operand, or the bracketed condition that is all of it
    let judge = |r: std::ops::Range<usize>, before: Option<usize>, after: Option<usize>| {
        if r.is_empty() {
            return true;
        }
        // a part of a condition: a comparison, `IN`, `IS`, `BETWEEN`, ... is beside it (a `NOT` of `NOT IN` between)
        let next = after.and_then(|a| match toks.get(a) {
            Some(Tok::Word(n)) if n == "not" => toks.get(a + 1),
            other => other,
        });
        let prev = before.and_then(|b| match toks.get(b) {
            Some(Tok::Word(n)) if n == "not" => b.checked_sub(1).and_then(|c| toks.get(c)),
            other => other,
        });
        if predicate_token(next)
            || predicate_token(prev)
            || before.is_some_and(|b| between.contains(&b))
        {
            return true;
        }
        let mut r = r;
        // brackets that hold the whole operand (not a subquery): what is inside is judged by its own `AND`, `OR`, `NOT`
        while r.len() >= 2
            && toks[r.start] == Tok::Punct("(")
            && close_of(toks, r.start) == Some(r.end - 1)
            && !matches!(toks.get(r.start + 1), Some(Tok::Word(q)) if q == "select")
        {
            r = r.start + 1..r.end - 1;
        }
        // a condition inside the brackets is judged by its own parts
        let mut depth = 0i32;
        let inner_condition = r.clone().any(|k| {
            match &toks[k] {
                Tok::Punct("(") => depth += 1,
                Tok::Punct(")") => depth -= 1,
                _ => {}
            }
            depth == 0 && (predicate_token(toks.get(k)) || matches!(&toks[k], Tok::Word(w) if matches!(w.as_str(), "and" | "or" | "not")))
        });
        if r.is_empty() || inner_condition {
            return true;
        }
        kind(r) == Kind::Number
    };
    for (i, t) in toks.iter().enumerate() {
        let Tok::Word(w) = t else { continue };
        let (left, right) = match w.as_str() {
            "where" | "on" | "having" => (false, true),
            "and" if !between.contains(&i) => (true, true),
            "or" => (true, true),
            "not" if is_prefix_not(toks, i) => (false, true),
            _ => continue,
        };
        if right {
            let r = side_extent(toks, i, false);
            let after = (r.end < toks.len()).then_some(r.end);
            if !judge(r, None, after) {
                return refuse();
            }
        }
        if left {
            let r = side_extent(toks, i, true);
            let before = r.start.checked_sub(1);
            if !judge(r, before, None) {
                return refuse();
            }
        }
    }
    Ok(())
}

/// Whether the `NOT` at `i` is the prefix operator (`NOT x`), not the `NOT` of `x NOT IN`, `IS NOT`, `NOT BETWEEN`.
fn is_prefix_not(toks: &[Tok], i: usize) -> bool {
    match i.checked_sub(1).map(|j| &toks[j]) {
        None => true,
        Some(Tok::Word(w)) => matches!(
            w.as_str(),
            "select"
                | "where"
                | "on"
                | "having"
                | "and"
                | "or"
                | "not"
                | "when"
                | "then"
                | "else"
                | "distinct"
                | "all"
        ),
        Some(Tok::Punct(p)) => !matches!(*p, ")" | "."),
        Some(_) => false,
    }
}

/// A sign in front of a number literal in `ORDER BY` or `GROUP BY` (`ORDER BY +1`; `ORDER BY -score` is the same on both): SQLite takes it for the column of that
/// number, DuckDB for a constant that sorts nothing (#823).
fn sort_terms_ok(toks: &[Tok]) -> std::result::Result<(), String> {
    for (i, t) in toks.iter().enumerate() {
        if !matches!(t, Tok::Word(w) if w == "by") {
            continue;
        }
        let mut depth = 0i32;
        let mut term = i + 1;
        let mut k = i + 1;
        while k < toks.len() {
            match &toks[k] {
                Tok::Punct("(") => depth += 1,
                Tok::Punct(")") if depth == 0 => break,
                Tok::Punct(")") => depth -= 1,
                Tok::Punct(";") if depth == 0 => break,
                Tok::Word(w)
                    if depth == 0
                        && matches!(
                            w.as_str(),
                            "limit" | "offset" | "having" | "order" | "group"
                        ) =>
                {
                    break;
                }
                Tok::Punct(",") if depth == 0 => term = k + 1,
                _ => {}
            }
            if k == term
                && matches!(&toks[k], Tok::Punct("+" | "-"))
                && matches!(toks.get(k + 1), Some(Tok::Num(_)))
            {
                return Err("a signed number in ORDER BY or GROUP BY is a column number in SQLite and a constant in DuckDB".into());
            }
            k += 1;
        }
    }
    Ok(())
}

/// A text directly after a name, a number, a bracket or another text is an alias in SQLite (`SELECT e'x'` is the column
/// `e` named `x`), and a typed literal (`date '2020-01-01'`) or one joined text (`'a' 'b'` over a line break) in
/// DuckDB (#823). Only what stands before a text on purpose (an operator, a comma, a bracket that opens, a keyword
/// that takes an operand) lets it pass.
fn string_directly_after_ok(toks: &[Tok]) -> std::result::Result<(), String> {
    for (i, t) in toks.iter().enumerate() {
        if *t != Tok::Text || i == 0 {
            continue;
        }
        let stuck = match &toks[i - 1] {
            Tok::Text | Tok::Num(_) | Tok::Param | Tok::Quoted(_) | Tok::Punct(")") => true,
            Tok::Word(w) => !matches!(
                w.as_str(),
                "select"
                    | "distinct"
                    | "all"
                    | "where"
                    | "and"
                    | "or"
                    | "not"
                    | "in"
                    | "on"
                    | "having"
                    | "by"
                    | "is"
                    | "between"
                    | "then"
                    | "when"
                    | "else"
                    | "limit"
                    | "offset"
            ),
            Tok::Punct(_) => false,
        };
        if stuck {
            return Err("a text right after a name or another text is an alias or a typed literal, which SQLite and DuckDB read differently".into());
        }
    }
    Ok(())
}

/// What a whole operand is, for the comparison guards. SQLite compares text with a number by affinity
/// (and a number is below any text); DuckDB casts the text to the number (`'05' = 5` is true there, and
/// an error on the first row that is not one). So a comparison, `IN` and `BETWEEN` are routed only when
/// every operand is a number or every operand is text; anything that cannot be classed stays on SQLite.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Number,
    Text,
    Unsure,
}

/// The kind of the operand `range` (a whole side of a comparison, see `side_extent`): a number literal or
/// parameter, a column that is INTEGER or REAL wherever it is declared, `count`, `sum`, `avg` of something,
/// or arithmetic over numbers (a sign included) is a number; a text literal or parameter, a column that is
/// not numeric, or a `||` is text; a bracket is what it holds. Anything else (a function, an alias, `NULL`,
/// text under arithmetic) is unsure.
fn kind_of(
    toks: &[Tok],
    range: std::ops::Range<usize>,
    param_kind: &[Kind],
    names: (&HashSet<String>, &HashSet<String>),
    aliases: &HashSet<String>,
) -> Kind {
    let (numeric, text) = names;
    let (s, e) = (range.start, range.end.min(toks.len()));
    if s >= e {
        return Kind::Unsure;
    }
    // the operators outside every bracket
    let (mut depth, mut concat) = (0i32, false);
    let mut cuts = vec![s];
    for (j, t) in toks.iter().enumerate().take(e).skip(s) {
        match t {
            Tok::Punct("(") => depth += 1,
            Tok::Punct(")") => depth -= 1,
            Tok::Punct("||") if depth == 0 => concat = true,
            Tok::Punct("+" | "-" | "*" | "/" | "%") if depth == 0 => {
                cuts.push(j);
                cuts.push(j + 1);
            }
            _ => {}
        }
    }
    if depth != 0 {
        return Kind::Unsure;
    }
    if cuts.len() > 1 {
        if concat {
            return Kind::Unsure;
        }
        cuts.push(e);
        // arithmetic: every operand must be a number (a sign leaves an empty piece before it)
        let mut seen = false;
        for pair in cuts.chunks(2) {
            if pair[0] >= pair[1] {
                continue;
            }
            if kind_of(toks, pair[0]..pair[1], param_kind, names, aliases) != Kind::Number {
                return Kind::Unsure;
            }
            seen = true;
        }
        return if seen { Kind::Number } else { Kind::Unsure };
    }
    if concat {
        return Kind::Text;
    }
    let one = |j: usize| matches!(toks.get(j), Some(Tok::Word(_) | Tok::Quoted(_)));
    match &toks[s] {
        Tok::Num(_) if e == s + 1 => Kind::Number,
        Tok::Text if e == s + 1 => Kind::Text,
        Tok::Param if e == s + 1 => param_kind[s],
        Tok::Punct("(") if close_of(toks, s) == Some(e - 1) => match toks.get(s + 1) {
            // a subquery is a number only when its whole result is one `count`, `sum` or `avg`
            Some(Tok::Word(q)) if q == "select" => match toks.get(s + 2) {
                Some(Tok::Word(f))
                    if (f == "count" || f == "sum" || f == "avg")
                        // (a compound select may return text from a later arm)
                        && !toks[s..e].iter().any(|t| matches!(t, Tok::Word(w) if matches!(w.as_str(), "union" | "except" | "intersect")))
                        && toks.get(s + 3) == Some(&Tok::Punct("("))
                        && close_of(toks, s + 3).is_some_and(|c| {
                            matches!(toks.get(c + 1), Some(Tok::Word(w)) if w == "from")
                                || toks.get(c + 1) == Some(&Tok::Punct(")"))
                        }) =>
                {
                    Kind::Number
                }
                _ => Kind::Unsure,
            },
            _ => kind_of(toks, s + 1..e - 1, param_kind, names, aliases),
        },
        Tok::Word(f)
            if toks.get(s + 1) == Some(&Tok::Punct("("))
                && close_of(toks, s + 1) == Some(e - 1)
                && !SYNTAX.contains(&f.as_str()) =>
        {
            if f == "count" || f == "sum" || f == "avg" {
                Kind::Number
            } else {
                Kind::Unsure
            }
        }
        _ if one(s) => {
            // a name, qualified or not: the column is the last part
            let end = name_end(toks, s);
            if end != e {
                return Kind::Unsure;
            }
            let name = match &toks[e - 1] {
                Tok::Word(w) => w.clone(),
                Tok::Quoted(q) => q.to_lowercase(),
                _ => return Kind::Unsure,
            };
            let qualified = e - s > 1;
            let defined =
                aliases.contains(&name) && !qualified || aliases.contains(&format!(".{name}"));
            let word = matches!(&toks[e - 1], Tok::Word(w) if SYNTAX.contains(&w.as_str())
                || matches!(w.as_str(), "null" | "true" | "false" | "current_date" | "current_time" | "current_timestamp"));
            // (an alias spelled like a numeric column was checked by `alias_scope_ok`)
            if word {
                Kind::Unsure
            } else if numeric.contains(&name) {
                Kind::Number
            } else if defined || !text.contains(&name) {
                Kind::Unsure
            } else {
                Kind::Text
            }
        }
        _ => Kind::Unsure,
    }
}

/// Where SQLite compares a text column with a number, it turns the number into text; DuckDB turns the
/// text into a number or fails on the first row that is not one (`kind_of`). So a comparison, `IN` or
/// `BETWEEN` is routed only when every operand is a number or every operand is text. A REAL beside an
/// INTEGER is the second hole: SQLite compares the two exactly, DuckDB as DOUBLE.
fn compare_ok(
    toks: &[Tok],
    params: &[Value],
    numeric: &HashSet<String>,
    text: &HashSet<String>,
    real: &HashSet<String>,
    maybe_real: &HashSet<String>,
    aliases: &HashSet<String>,
) -> std::result::Result<(), String> {
    // a comparison is read operand by operand, brackets included: a bound keeps the reading from nesting deeply
    let mut open = 0usize;
    let mut deepest = 0usize;
    for t in toks {
        match t {
            Tok::Punct("(") => {
                open += 1;
                deepest = deepest.max(open);
            }
            Tok::Punct(")") => open = open.saturating_sub(1),
            _ => {}
        }
    }
    if deepest > 32 {
        return Err("brackets nested too deeply to read the operands of a comparison".into());
    }
    let mut k = 0;
    let param_kind: Vec<Kind> = toks
        .iter()
        .map(|t| {
            if *t != Tok::Param {
                return Kind::Unsure;
            }
            k += 1;
            match params.get(k - 1) {
                Some(Value::Integer(_) | Value::Real(_) | Value::Boolean(_)) => Kind::Number,
                Some(Value::Text(_) | Value::Date(_) | Value::DateTime(_)) => Kind::Text,
                _ => Kind::Unsure,
            }
        })
        .collect();
    let kind = |r: std::ops::Range<usize>| kind_of(toks, r, &param_kind, (numeric, text), aliases);
    // the other things that are judged by operand kind and operator (#823)
    grouping_ok(toks)?;
    conditions_ok(toks, &kind)?;
    sort_terms_ok(toks)?;
    string_directly_after_ok(toks)?;
    let fail = |what: &str| {
        Err(format!(
            "{what} compares a number with something that may be text, which SQLite and DuckDB do differently"
        ))
    };
    for (i, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct("=" | "<>" | "!=" | "<" | ">" | "<=" | ">=") if i > 0 => {
                // a comparison with no right operand is not a statement: SQLite reports the error
                if i + 1 >= toks.len() {
                    return Err("a comparison has no right operand".into());
                }
                let (left, right) = (side_extent(toks, i, true), side_extent(toks, i, false));
                let lk = kind(left.clone());
                if lk == Kind::Unsure || lk != kind(right.clone()) {
                    return fail("a comparison");
                }
                // a REAL beside an INTEGER (a column, arithmetic over one, a subquery): SQLite compares
                // them exactly, DuckDB as DOUBLE, which differs beyond 2^53 (#680, #690)
                let real_of =
                    |r: &std::ops::Range<usize>| may_be_real(toks, r.clone(), maybe_real, aliases);
                let int_of = |r: &std::ops::Range<usize>| {
                    may_be_int(toks, r.clone(), numeric, real, maybe_real, aliases)
                };
                // a decimal literal alone on one side is no hole: it is below 2^53 in magnitude (`safe_decimal`), and
                // DuckDB's DOUBLE of an integer, rounded to nearest, stays on the same side of it as the integer
                let lone = |r: &std::ops::Range<usize>| {
                    let t: Vec<&Tok> = toks[r.clone()]
                        .iter()
                        .skip_while(|t| matches!(t, Tok::Punct("-" | "+")))
                        .collect();
                    t.len() == 1 && *t[0] == Tok::Num(true)
                };
                if (!lone(&left) && real_of(&left) && int_of(&right))
                    || (!lone(&right) && int_of(&left) && real_of(&right))
                {
                    return Err(
                        "a REAL column or value beside an INTEGER is compared exactly in SQLite and as DOUBLE in DuckDB".into(),
                    );
                }
            }
            Tok::Word(w)
                if w == "in"
                    && toks.get(i + 1) == Some(&Tok::Punct("("))
                    && !matches!(toks.get(i + 2), Some(Tok::Word(s)) if s == "select") =>
            {
                let close = close_of(toks, i + 1).unwrap_or(toks.len());
                // a column in the list is compared by its affinity in SQLite and by a cast or as DOUBLE in
                // DuckDB: only a list of literals and parameters is routed (#651)
                if toks[i + 2..close.min(toks.len())]
                    .iter()
                    .any(|u| matches!(u, Tok::Word(_) | Tok::Quoted(_)))
                {
                    return fail("an IN list that holds a column");
                }
                let left = side_extent(toks, i, true);
                let lk = kind(left.clone());
                let mut item = i + 2;
                let (mut numbers, mut reals) = (false, false);
                for j in i + 2..=close.min(toks.len()) {
                    if j == close.min(toks.len()) || toks[j] == Tok::Punct(",") {
                        let k = kind(item..j);
                        if k != lk || (k == Kind::Unsure) {
                            return fail("an IN list");
                        }
                        numbers |= k == Kind::Number;
                        reals |= may_be_real(toks, item..j, maybe_real, aliases);
                        item = j + 1;
                    }
                }
                // a REAL column against integers: SQLite compares the two exactly, DuckDB as DOUBLE, and an integer
                // beyond 2^53 matches a REAL it is not equal to (`r IN (9007199254740993, 5)`)
                if (numbers && may_be_real(toks, left.clone(), maybe_real, aliases))
                    || (reals && may_be_int(toks, left, numeric, real, maybe_real, aliases))
                {
                    return Err(
                        "a REAL column against an IN list of numbers: SQLite compares an integer exactly, DuckDB as DOUBLE".into(),
                    );
                }
            }
            // `x IN (SELECT y ...)` compares `x` with `y` as `=` does: the select list is one operand, read as a side
            // of a comparison is
            Tok::Word(w)
                if w == "in"
                    && toks.get(i + 1) == Some(&Tok::Punct("("))
                    && matches!(toks.get(i + 2), Some(Tok::Word(s)) if s == "select") =>
            {
                let close = close_of(toks, i + 1).unwrap_or(toks.len());
                let start = match toks.get(i + 3) {
                    Some(Tok::Word(d)) if d == "distinct" || d == "all" => i + 4,
                    _ => i + 3,
                };
                let mut depth = 0i32;
                let end = (start..close)
                    .find(|&j| {
                        match &toks[j] {
                            Tok::Punct("(") => depth += 1,
                            Tok::Punct(")") => depth -= 1,
                            _ => {}
                        }
                        depth == 0
                            && matches!(&toks[j], Tok::Word(k) if matches!(k.as_str(), "from" | "as" | "where" | "group" | "having" | "order" | "limit"))
                    })
                    .unwrap_or(close);
                // (two columns, `*` and whatever else is no one operand have no kind)
                let (left, item) = (side_extent(toks, i, true), start..end);
                let k = kind(left.clone());
                if k == Kind::Unsure || kind(item.clone()) != k {
                    return fail("IN of a subquery");
                }
                let real_of =
                    |r: &std::ops::Range<usize>| may_be_real(toks, r.clone(), maybe_real, aliases);
                let int_of = |r: &std::ops::Range<usize>| {
                    may_be_int(toks, r.clone(), numeric, real, maybe_real, aliases)
                };
                if (real_of(&left) && int_of(&item)) || (int_of(&left) && real_of(&item)) {
                    return Err(
                        "a REAL against an INTEGER in `IN (SELECT ...)` is compared exactly in SQLite and as DOUBLE in DuckDB".into(),
                    );
                }
            }
            Tok::Word(w) if w == "between" => {
                // the value, the lower and the upper bound, each a whole operand
                let mut depth = 0;
                let and = (i + 1..toks.len()).find(|&j| {
                    match &toks[j] {
                        Tok::Punct("(") => depth += 1,
                        Tok::Punct(")") => depth -= 1,
                        _ => {}
                    }
                    depth == 0 && matches!(&toks[j], Tok::Word(a) if a == "and")
                });
                let Some(and) = and.filter(|_| i > 0) else {
                    return fail("BETWEEN");
                };
                let parts = [
                    side_extent(toks, i, true),
                    side_extent(toks, i, false),
                    side_extent(toks, and, false),
                ];
                let k = kind(parts[0].clone());
                if k == Kind::Unsure || parts.iter().any(|p| kind(p.clone()) != k) {
                    return fail("BETWEEN");
                }
                // an INTEGER beside a REAL (a column or a computed bound) is compared as DOUBLE in DuckDB
                if parts
                    .iter()
                    .any(|p| may_be_real(toks, p.clone(), maybe_real, aliases))
                    && parts
                        .iter()
                        .any(|p| may_be_int(toks, p.clone(), numeric, real, maybe_real, aliases))
                {
                    return fail("BETWEEN of an INTEGER and a REAL");
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// One side of the comparison at `at` as a range of tokens: from the operator to the nearest boundary (a
/// keyword that separates predicates, a comma, another comparison, or an unbalanced bracket).
fn side_extent(toks: &[Tok], at: usize, left: bool) -> std::ops::Range<usize> {
    let boundary = |t: &Tok| match t {
        Tok::Punct("," | ";" | "=" | "<>" | "!=" | "<" | ">" | "<=" | ">=") => true,
        Tok::Word(w) => matches!(
            w.as_str(),
            "and"
                | "or"
                | "not"
                | "where"
                | "on"
                | "select"
                | "having"
                | "when"
                | "then"
                | "else"
                | "case"
                | "end"
                | "in"
                | "between"
                | "like"
                | "glob"
                | "is"
                | "limit"
                | "offset"
                | "by"
                | "from"
                | "as"
                | "group"
                | "order"
                | "join"
        ),
        _ => false,
    };
    let (mut depth, mut extent) = (0i32, (usize::MAX, 0usize));
    let range: Vec<usize> = if left {
        (0..at).rev().collect()
    } else {
        (at + 1..toks.len()).collect()
    };
    for j in range {
        let (nest, leave) = if left { (")", "(") } else { ("(", ")") };
        match &toks[j] {
            Tok::Punct(p) if *p == nest => depth += 1,
            Tok::Punct(p) if *p == leave => {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            }
            t if boundary(t) && depth == 0 => break,
            _ => {}
        }
        extent = (extent.0.min(j), extent.1.max(j + 1));
    }
    if extent.0 < extent.1 {
        extent.0..extent.1
    } else {
        0..0
    }
}

/// The index of the `)` that closes the `(` at `open`.
fn close_of(toks: &[Tok], open: usize) -> Option<usize> {
    let mut depth = 0;
    for (j, t) in toks.iter().enumerate().skip(open) {
        match t {
            Tok::Punct("(") => depth += 1,
            Tok::Punct(")") => {
                depth -= 1;
                if depth == 0 {
                    return Some(j);
                }
            }
            _ => {}
        }
    }
    None
}

/// The index of the `(` that the `)` at `close` closes.
fn open_of(toks: &[Tok], close: usize) -> Option<usize> {
    let mut depth = 0;
    for j in (0..=close).rev() {
        match &toks[j] {
            Tok::Punct(")") => depth += 1,
            Tok::Punct("(") => {
                depth -= 1;
                if depth == 0 {
                    return Some(j);
                }
            }
            _ => {}
        }
    }
    None
}

/// The end (exclusive) of the dotted name that starts at `s` (`r`, `e.r`, `main.e.r`).
fn name_end(toks: &[Tok], s: usize) -> usize {
    let mut end = s + 1;
    while toks.get(end) == Some(&Tok::Punct("."))
        && matches!(toks.get(end + 1), Some(Tok::Word(_) | Tok::Quoted(_)))
    {
        end += 2;
    }
    end.min(toks.len())
}

/// The whole operand that starts after the operator at `at` (`forward`) or ends before it: a name
/// (with its qualifier), a literal, a parameter, a function call, or a parenthesized group, and a sign in
/// front on the right. The returned range is `start..end` over `toks`; an operand that cannot be read
/// (an unbalanced bracket) is the rest of the statement on that side, so the caller refuses when unsure.
fn operand_range(toks: &[Tok], at: usize, forward: bool) -> std::ops::Range<usize> {
    if forward {
        let mut s = at + 1;
        while matches!(toks.get(s), Some(Tok::Punct("-" | "+"))) {
            s += 1;
        }
        let end = match (toks.get(s), toks.get(s + 1)) {
            (Some(Tok::Punct("(")), _) | (Some(Tok::Word(_)), Some(Tok::Punct("("))) => {
                let open = if toks[s] == Tok::Punct("(") { s } else { s + 1 };
                close_of(toks, open).map_or(toks.len(), |c| c + 1)
            }
            (Some(Tok::Word(_) | Tok::Quoted(_)), Some(Tok::Punct("."))) => name_end(toks, s),
            _ => (s + 1).min(toks.len()),
        };
        at + 1..end
    } else {
        let Some(e) = at.checked_sub(1) else {
            return 0..0;
        };
        let start = match &toks[e] {
            Tok::Punct(")") => match open_of(toks, e) {
                // a function call takes its name with it
                Some(o)
                    if o > 0
                        && matches!(&toks[o - 1], Tok::Word(w) if !SYNTAX.contains(&w.as_str())) =>
                {
                    o - 1
                }
                Some(o) => o,
                None => 0,
            },
            _ => {
                // a qualified name (`main.e.r`) is one operand
                let mut b = e;
                while b >= 2 && toks[b - 1] == Tok::Punct(".") {
                    b -= 2;
                }
                b
            }
        };
        start..at
    }
}

/// Whether the name at `at` is one that the statement defines: after a dot only an alias defined inside
/// brackets counts, elsewhere any alias may stand for any expression.
fn is_alias(toks: &[Tok], at: usize, name: &str, aliases: &HashSet<String>) -> bool {
    if at > 0 && toks[at - 1] == Tok::Punct(".") {
        aliases.contains(&format!(".{name}"))
    } else {
        aliases.contains(name)
    }
}

/// The twin of `may_be_real` for the INTEGER side of a comparison: a column that is INTEGER (or may be)
/// anywhere in the operand, or a name that the statement defines. A REAL beside one is compared exactly in
/// SQLite and as DOUBLE in DuckDB (#690).
fn may_be_int(
    toks: &[Tok],
    range: std::ops::Range<usize>,
    numeric: &HashSet<String>,
    real: &HashSet<String>,
    maybe_real: &HashSet<String>,
    aliases: &HashSet<String>,
) -> bool {
    // arithmetic on integers (constants, parameters) that is no REAL: SQLite keeps an integer beyond 2^53 exact,
    // DuckDB rounds it to a DOUBLE (#709). A sign at the start or after an operator is no binary operator.
    let end = range.end.min(toks.len());
    let binary = (range.start.max(1)..end).any(|j| {
        matches!(&toks[j], Tok::Punct("+" | "-" | "*"))
            && match &toks[j - 1] {
                Tok::Num(_) | Tok::Param | Tok::Text | Tok::Quoted(_) | Tok::Punct(")") => true,
                Tok::Word(w) => !SYNTAX.contains(&w.as_str()) && !NOT_ALIAS.contains(&w.as_str()),
                _ => false,
            }
    });
    (binary && !may_be_real(toks, range.clone(), maybe_real, aliases))
        || (range.start..end).any(|j| {
            let name = match &toks[j] {
                Tok::Word(w) => w.clone(),
                Tok::Quoted(q) => q.to_lowercase(),
                _ => return false,
            };
            toks.get(j + 1) != Some(&Tok::Punct("."))
                && toks.get(j + 1) != Some(&Tok::Punct("("))
                && ((numeric.contains(&name) && !real.contains(&name))
                    || is_alias(toks, j, &name, aliases))
        })
}

/// THE question "may this operand be a REAL": for the `||` guard and the comparison guard. `columns` holds
/// the columns that are REAL in some table, `aliases` the names the statement defines (an alias may
/// stand for any expression; after a dot only an alias defined inside brackets counts, a derived table's
/// column, stored as `.name`). The operand may be a REAL when it names
/// one of them, holds a decimal literal, a subquery that is not a `count`, or a call of anything but
/// `count`, of `sum`, `min`, `max` over one column that cannot be REAL. Unsure is yes: the statement stays
/// on SQLite. A name before a dot is a qualifier, not a column.
fn may_be_real(
    toks: &[Tok],
    range: std::ops::Range<usize>,
    columns: &HashSet<String>,
    aliases: &HashSet<String>,
) -> bool {
    let named = |at: usize, name: &str| columns.contains(name) || is_alias(toks, at, name, aliases);
    let mut j = range.start;
    while j < range.end.min(toks.len()) {
        let qualifier = toks.get(j + 1) == Some(&Tok::Punct("."));
        match &toks[j] {
            Tok::Num(true) => return true,
            // a subquery: a `count` is an integer, anything else may be a REAL
            Tok::Punct("(") if matches!(toks.get(j + 1), Some(Tok::Word(w)) if w == "select") => {
                // only when the whole result is one `count(...)` (a `count(*) + max(r)` is a REAL)
                let count_alone = matches!(toks.get(j + 2), Some(Tok::Word(c)) if c == "count")
                    && toks.get(j + 3) == Some(&Tok::Punct("("))
                    && close_of(toks, j + 3).is_some_and(
                        |c| matches!(toks.get(c + 1), Some(Tok::Word(f)) if f == "from"),
                    );
                if count_alone {
                    j = close_of(toks, j).map_or(range.end, |c| c + 1);
                    continue;
                }
                return true;
            }
            Tok::Word(f)
                if toks.get(j + 1) == Some(&Tok::Punct("(")) && !SYNTAX.contains(&f.as_str()) =>
            {
                let close = close_of(toks, j + 1).unwrap_or(toks.len());
                let integer_only = match f.as_str() {
                    "count" => true,
                    "sum" | "min" | "max" => matches!(
                        (toks.get(j + 2), toks.get(j + 3)),
                        (Some(Tok::Word(c)), Some(Tok::Punct(")"))) if !named(j + 2, c)
                    ),
                    _ => false,
                };
                if !integer_only {
                    return true;
                }
                j = close + 1;
                continue;
            }
            Tok::Word(w) if !qualifier && named(j, w) => return true,
            Tok::Quoted(q) if !qualifier && named(j, &q.to_lowercase()) => return true,
            // the column of a derived table that was an unnamed aggregate (`"max(r)"`) may be a REAL
            Tok::Quoted(q) if !qualifier && q.contains('(') => return true,
            _ => {}
        }
        j += 1;
    }
    false
}

/// A literal with a point or an exponent is a REAL in SQLite and an exact DECIMAL in DuckDB:
/// `0.1 + 0.2 = 0.3` is false in SQLite and true in DuckDB. The text for DuckDB writes each one as a DOUBLE
/// (`exact_form`), which is the same number when the literal is `safe_decimal`; the lexer refuses any other.
/// A statement with a REAL parameter, or an integer parameter past 2^53, stays on SQLite.
fn decimals_ok(params: &[Value]) -> std::result::Result<(), String> {
    // a REAL parameter is the same: DuckDB turns an INTEGER column into DOUBLE beside it and loses
    // an integer beyond 2^53, which SQLite compares exactly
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

/// Whether the parenthesis opened at `open` has a comma at its own depth.
fn top_level_comma(toks: &[Tok], open: usize) -> bool {
    let mut depth = 0;
    for t in &toks[open..] {
        match t {
            Tok::Punct("(") => depth += 1,
            Tok::Punct(")") => {
                depth -= 1;
                if depth == 0 {
                    return false;
                }
            }
            Tok::Punct(",") if depth == 1 => return true,
            _ => {}
        }
    }
    false
}

/// Whether the word at `at` (`LIMIT` or `OFFSET`) is followed by one integer literal or one integer
/// parameter and then the end of the count.
fn integer_count(toks: &[Tok], params: &[Value], at: usize) -> bool {
    let first = match toks.get(at + 1) {
        Some(Tok::Num(false)) => true,
        Some(Tok::Param) => {
            let k = toks[..=at + 1].iter().filter(|t| **t == Tok::Param).count() - 1;
            matches!(params.get(k), Some(Value::Integer(_)))
        }
        _ => false,
    };
    first
        && match toks.get(at + 2) {
            None | Some(Tok::Punct(")" | ";")) => true,
            Some(Tok::Word(w)) => w == "offset",
            _ => false,
        }
}

/// Whether a comma follows `LIMIT` at its own depth before the statement or the subquery ends.
fn limit_comma(toks: &[Tok], at: usize) -> bool {
    let mut depth = 0;
    for t in &toks[at + 1..] {
        match t {
            Tok::Punct("(") => depth += 1,
            Tok::Punct(")") if depth == 0 => return false,
            Tok::Punct(")") => depth -= 1,
            Tok::Punct(",") if depth == 0 => return true,
            _ => {}
        }
    }
    false
}

/// The statement as DuckDB gets it. Each form that the closed list lets through but that DuckDB reads
/// differently is written so that it gives SQLite's answer, or raises (the read then runs on SQLite):
///
/// * `sum(x)` and `avg(x)` of one bare column become the aggregates of `exact_sum.rs`, which return SQLite's bits
///   or raise (#678); `sum` of an INTEGER column is `humemdb_sum_int` (#627);
/// * `a / b` of integers is `a // NULLIF(b, 0)`: both truncate, a zero divisor is NULL in SQLite where
///   DuckDB raises, and `-2^63 / -1` raises in DuckDB where SQLite gives a REAL (#627);
/// * a decimal literal is `CAST('0.1' AS DOUBLE)`, a DOUBLE where DuckDB reads a DECIMAL (#627);
/// * an expression of `+ - *` that may be a REAL is `humemdb_nan_null(expr)`: `0 * inf` and `inf - inf` have
///   no value, which is NULL in SQLite and NaN in DuckDB, where NaN is a value that sorts last, equals itself and is
///   counted (#737). NaN passes through `+ - *`, so one wrap around the whole chain is the NULL that SQLite
///   passes along (`real_chains`).
///
/// The names of the result columns are SQLite's, not DuckDB's (`same_shape`). Only the forms that
/// `meaning_kept` lets through are looked for.
pub(crate) fn exact_form(sql: &str, facts: &Facts) -> String {
    let Ok((toks, starts)) = lex(sql) else {
        return sql.to_string();
    };
    let traced = trace_aliases(&toks, facts);
    let eff = |c: &str| match traced.get(c) {
        Some(Tok::Word(b)) => b.clone(),
        Some(Tok::Quoted(b)) => b.to_lowercase(),
        _ => c.to_string(),
    };
    let chars: Vec<char> = sql.chars().collect();
    let at = |j: usize| starts.get(j).copied().unwrap_or(chars.len());
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    // a REAL expression that has no value is NULL in SQLite and NaN in DuckDB (#737). `meaning_kept` has
    // let the statement through, so each chain is one that `real_chains` can name. Chains that start or end
    // at one place nest: the outer one opens first and closes last, and the edits keep their order
    let aliases = defined_names(&toks, &traced);
    let ttoks = traced_tokens(toks.clone(), &traced);
    if let Ok(mut chains) = real_chains(&ttoks, facts, &aliases) {
        chains.sort_by_key(|r| (r.start, std::cmp::Reverse(r.end)));
        for r in &chains {
            edits.push((at(r.start), at(r.start), "humemdb_nan_null(".into()));
        }
        chains.sort_by_key(|r| (r.end, std::cmp::Reverse(r.start)));
        for r in &chains {
            // right after the last token, not after the blank that follows it
            let mut end = at(r.end);
            while end > 0 && chars[end - 1].is_whitespace() {
                end -= 1;
            }
            edits.push((end, end, ")".into()));
        }
    }
    for i in 0..toks.len() {
        match &toks[i] {
            Tok::Num(true) => {
                let end = number_end(&chars, starts[i]);
                let lit: String = chars[starts[i]..end].iter().collect();
                edits.push((starts[i], end, format!("CAST('{lit}' AS DOUBLE)")));
            }
            Tok::Punct("/") => {
                let end = operand_range(&toks, i, true).end;
                edits.push((starts[i], starts[i] + 1, "//".into()));
                edits.push((at(i + 1), at(i + 1), "NULLIF(".into()));
                edits.push((at(end), at(end), ", 0)".into()));
            }
            Tok::Word(f) if i + 3 < toks.len() => {
                let (Tok::Punct("("), Tok::Word(c), Tok::Punct(")")) =
                    (&toks[i + 1], &toks[i + 2], &toks[i + 3])
                else {
                    continue;
                };
                if i > 0 && toks[i - 1] == Tok::Punct(".") {
                    continue;
                }
                let name = eff(c);
                let real = facts.real.contains(&name);
                let int = facts.numeric.contains(&name) && !facts.maybe_real.contains(&name);
                let func = match f.as_str() {
                    "sum" if real => "humemdb_sum_real",
                    "sum" if int => "humemdb_sum_int",
                    "avg" if real => "humemdb_avg_real",
                    "avg" if int => "humemdb_avg_int",
                    _ => continue,
                };
                // the function name only: the rest of the call is kept as written
                edits.push((starts[i], starts[i + 1], func.to_string()));
            }
            _ => {}
        }
    }
    // the last edit first, so that the places of the earlier ones stay as measured; at one place an
    // insertion goes before a replacement that starts there
    edits.sort_by_key(|e| (e.0, e.1));
    let mut out = chars;
    for (from, to, text) in edits.into_iter().rev() {
        out.splice(from..to, text.chars());
    }
    out.into_iter().collect()
}

/// The end (in characters) of the number that starts at `start`, as the lexer reads it.
fn number_end(b: &[char], start: usize) -> usize {
    let mut i = start;
    while i < b.len() {
        let d = b[i];
        if d.is_ascii_alphanumeric() || d == '.' || d == '_' {
            let exp = (d == 'e' || d == 'E') && matches!(b.get(i + 1), Some('+' | '-'));
            i += if exp { 2 } else { 1 };
        } else {
            break;
        }
    }
    i
}

/// A decimal literal that both engines read as the same double: at most 15 significant digits and a net
/// power of ten within 22 (the digits are exact in a double, and so is the power, so the one multiplication
/// or division that reads the number rounds once, in SQLite and in DuckDB's cast of the text).
fn safe_decimal(lit: &str) -> bool {
    let lit = lit.to_ascii_lowercase();
    let (mant, exp) = match lit.split_once('e') {
        Some((m, e)) => match e.parse::<i32>() {
            Ok(x) => (m, x),
            Err(_) => return false,
        },
        None => (lit.as_str(), 0),
    };
    let (whole, frac) = mant.split_once('.').unwrap_or((mant, ""));
    if whole.is_empty() && frac.is_empty()
        || !whole
            .chars()
            .chain(frac.chars())
            .all(|c| c.is_ascii_digit())
    {
        return false;
    }
    let digits: String = whole.chars().chain(frac.chars()).collect();
    let digits = digits.trim_start_matches('0');
    let trimmed = digits.trim_end_matches('0');
    let dropped = (digits.len() - trimmed.len()) as i32;
    if trimmed.len() > 15 {
        return false;
    }
    let power = i64::from(exp) - frac.len() as i64 + i64::from(dropped);
    // below 10^15, so below 2^53: an INTEGER beside the literal then compares alike as a DOUBLE and exactly
    trimmed.is_empty() || ((-22..=22).contains(&power) && trimmed.len() as i64 + power <= 15)
}

/// Names that the statement gives to a plain column in the select list of a subquery (`SELECT p.age AS c0`
/// inside brackets), with the token of that column: such a name is read as the column, so a comparison on it
/// is judged by what the column is (#627). Only a name that is defined once, is no column of the schema
/// itself, and stands for a column that is not itself defined by the statement. Where the statement has one
/// `SELECT` there is nothing to look at.
fn trace_aliases(toks: &[Tok], facts: &Facts) -> std::collections::HashMap<String, Tok> {
    let mut out = std::collections::HashMap::new();
    if toks
        .iter()
        .filter(|t| matches!(t, Tok::Word(w) if w == "select"))
        .count()
        < 2
    {
        return out;
    }
    let defs = alias_names(toks);
    let mut times: std::collections::HashMap<&str, usize> = std::collections::HashMap::new();
    for (_, n) in &defs {
        *times.entry(n.as_str()).or_default() += 1;
    }
    for (at, name) in &defs {
        if times[name.as_str()] != 1 || facts.columns.contains(name) {
            continue;
        }
        // inside brackets
        let depth = toks[..*at].iter().fold(0i32, |d, t| match t {
            Tok::Punct("(") => d + 1,
            Tok::Punct(")") => d - 1,
            _ => d,
        });
        let end = if matches!(&toks[*at - 1], Tok::Word(w) if w == "as") {
            at.checked_sub(2)
        } else {
            at.checked_sub(1)
        };
        let Some(end) = end else { continue };
        if depth <= 0 || !matches!(&toks[end], Tok::Word(_) | Tok::Quoted(_)) {
            continue;
        }
        // the item is one name, qualified or not, in the select list of the subquery
        let mut s = end;
        while s >= 2
            && toks[s - 1] == Tok::Punct(".")
            && matches!(&toks[s - 2], Tok::Word(_) | Tok::Quoted(_))
        {
            s -= 2;
        }
        if !matches!(
            s.checked_sub(1).map(|j| &toks[j]),
            Some(Tok::Word(w)) if w == "select" || w == "distinct"
        ) && s.checked_sub(1).map(|j| &toks[j]) != Some(&Tok::Punct(","))
        {
            continue;
        }
        let mut nest = 0usize;
        let mut in_list = false;
        for j in (0..s).rev() {
            match &toks[j] {
                Tok::Punct(")") => nest += 1,
                Tok::Punct("(") if nest == 0 => break,
                Tok::Punct("(") => nest -= 1,
                Tok::Word(w) if nest == 0 && w == "select" => {
                    in_list = true;
                    break;
                }
                Tok::Word(w)
                    if nest == 0
                        && matches!(
                            w.as_str(),
                            "from"
                                | "where"
                                | "on"
                                | "group"
                                | "having"
                                | "order"
                                | "limit"
                                | "join"
                        ) =>
                {
                    break;
                }
                _ => {}
            }
        }
        let base = match &toks[end] {
            Tok::Word(w) => w.clone(),
            Tok::Quoted(q) => q.to_lowercase(),
            _ => continue,
        };
        if !in_list
            || base.contains('(')
            || defs.iter().any(|(_, n)| *n == base)
            || !(facts.numeric.contains(&base) || facts.text.contains(&base))
        {
            continue;
        }
        out.insert(name.clone(), Tok::Word(base));
    }
    out
}

/// A `/` that both engines divide alike: every operand around it, up to the boundary of the expression, is
/// an integer (an INTEGER column in every table, an integer literal, an integer parameter, a `count`), joined
/// by `+ - *` and brackets. SQLite truncates integers, divides REALs as REALs and reads the number in a text;
/// DuckDB's `/` gives a decimal, and `exact_form` writes `//` for it.
fn division_ok(
    toks: &[Tok],
    at: usize,
    params: &[Value],
    facts: &Facts,
    aliases: &HashSet<String>,
) -> std::result::Result<(), String> {
    let no = || {
        Err(
            "a `/` of anything but integers is another division in DuckDB (REAL, text, a function)"
                .to_string(),
        )
    };
    let (left, right) = (side_extent(toks, at, true), side_extent(toks, at, false));
    if left.is_empty() || right.is_empty() {
        return no();
    }
    let mut depth = 0i32;
    let mut j = left.start;
    while j < right.end {
        match &toks[j] {
            Tok::Num(false) => {}
            Tok::Param => {
                let k = toks[..j].iter().filter(|t| **t == Tok::Param).count();
                if !matches!(params.get(k), Some(Value::Integer(_))) {
                    return no();
                }
            }
            Tok::Punct("(") => depth += 1,
            Tok::Punct(")") => depth -= 1,
            Tok::Punct("+" | "-" | "*" | "/" | ".") => {}
            // the end of an ORDER BY term
            Tok::Word(w) if depth == 0 && matches!(w.as_str(), "asc" | "desc" | "nulls") => break,
            Tok::Word(w) if w == "count" && toks.get(j + 1) == Some(&Tok::Punct("(")) => {
                j = close_of(toks, j + 1).unwrap_or(toks.len());
            }
            Tok::Word(_) | Tok::Quoted(_) => {
                let name = match &toks[j] {
                    Tok::Word(w) => w.clone(),
                    Tok::Quoted(q) => q.to_lowercase(),
                    _ => unreachable!(),
                };
                let qualifier = toks.get(j + 1) == Some(&Tok::Punct("."));
                if !qualifier
                    && !(facts.numeric.contains(&name)
                        && !facts.maybe_real.contains(&name)
                        && !is_alias(toks, j, &name, aliases))
                {
                    return no();
                }
            }
            _ => return no(),
        }
        j += 1;
    }
    Ok(())
}

fn tokens(sql: &str) -> std::result::Result<Vec<Tok>, String> {
    lex(sql).map(|(toks, _)| toks)
}

/// The tokens and the index (in characters) where each one starts.
fn lex(sql: &str) -> std::result::Result<(Vec<Tok>, Vec<usize>), String> {
    let b: Vec<char> = sql.chars().collect();
    let mut out = Vec::new();
    let mut starts = Vec::new();
    let (mut i, mut last) = (0, 0);
    while i < b.len() {
        // the token that the last turn pushed started where that turn began
        while starts.len() < out.len() {
            starts.push(last);
        }
        last = i;
        let c = b[i];
        let at = |j: usize| b.get(j).copied();
        if c.is_whitespace() {
            i += 1;
        } else if c == '-' && at(i + 1) == Some('-') || c == '/' && at(i + 1) == Some('*') {
            return Err("a comment".into());
        } else if c == '\'' || c == '"' {
            let mut text = String::new();
            i += 1;
            loop {
                match b.get(i) {
                    None => return Err("an unterminated quote".into()),
                    Some(&q) if q == c && b.get(i + 1) == Some(&c) => {
                        text.push(c);
                        i += 2;
                    }
                    Some(&q) if q == c => {
                        i += 1;
                        break;
                    }
                    Some(&x) => {
                        text.push(x);
                        i += 1;
                    }
                }
            }
            out.push(if c == '\'' {
                Tok::Text
            } else {
                Tok::Quoted(text)
            });
        } else if c == '`' || c == '[' {
            return Err("an identifier quoted with backticks or brackets".into());
        } else if c.is_ascii_digit() || c == '.' && at(i + 1).is_some_and(|d| d.is_ascii_digit()) {
            let start = i;
            while i < b.len() {
                let d = b[i];
                if d.is_ascii_alphanumeric() || d == '.' || d == '_' {
                    // an exponent sign belongs to the number
                    let exp = (d == 'e' || d == 'E') && matches!(at(i + 1), Some('+' | '-'));
                    i += if exp { 2 } else { 1 };
                } else {
                    break;
                }
            }
            let lit: String = b[start..i].iter().collect();
            if lit.contains(['x', 'X', '_']) {
                return Err("a hex or underscored number".into());
            }
            if lit.chars().all(|d| d.is_ascii_digit()) && lit.len() >= 19 {
                return Err("an integer literal that may not fit 64 bits".into());
            }
            // from 16 digits an integer may pass 2^53: beside a REAL column SQLite compares it exactly and
            // DuckDB as DOUBLE (`r >= 9007199254740993`), so the statement stays on SQLite
            if lit.chars().all(|d| d.is_ascii_digit()) && lit.len() >= 16 {
                return Err("an integer literal that may pass 2^53 is compared exactly beside a REAL in SQLite and as DOUBLE in DuckDB".into());
            }
            let decimal = lit.contains(['.', 'e', 'E']);
            if decimal && !safe_decimal(&lit) {
                return Err(format!(
                    "the decimal literal `{lit}` may be read as another double by one of the engines"
                ));
            }
            out.push(Tok::Num(decimal));
        } else if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < b.len() && (b[i].is_alphanumeric() || b[i] == '_' || b[i] == '$') {
                i += 1;
            }
            let w: String = b[start..i].iter().collect::<String>().to_lowercase();
            if w == "x" && b.get(i) == Some(&'\'') {
                return Err("a blob literal".into());
            }
            out.push(Tok::Word(w));
        } else if c == '?' {
            if at(i + 1).is_some_and(|d| d.is_ascii_digit()) {
                return Err("a numbered parameter".into());
            }
            out.push(Tok::Param);
            i += 1;
        } else {
            let two: String = b[i..(i + 2).min(b.len())].iter().collect();
            let three: String = b[i..(i + 3).min(b.len())].iter().collect();
            if three == "->>" || matches!(two.as_str(), "==" | "<<" | ">>" | "->") {
                return Err(format!("the operator `{two}`"));
            }
            let punct = match two.as_str() {
                "||" => Some(("||", 2)),
                "<=" => Some(("<=", 2)),
                ">=" => Some((">=", 2)),
                "<>" => Some(("<>", 2)),
                "!=" => Some(("!=", 2)),
                _ => None,
            };
            if let Some((p, n)) = punct {
                out.push(Tok::Punct(p));
                i += n;
                continue;
            }
            let p = match c {
                '(' => "(",
                ')' => ")",
                ',' => ",",
                '.' => ".",
                '*' => "*",
                '/' => "/",
                '+' => "+",
                '-' => "-",
                '=' => "=",
                '<' => "<",
                '>' => ">",
                ';' => ";",
                other => return Err(format!("the character `{other}`")),
            };
            out.push(Tok::Punct(p));
            i += 1;
        }
    }
    while starts.len() < out.len() {
        starts.push(last);
    }
    Ok((out, starts))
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
        };
        memo.record(LOOKUP, Some(est), true, 0);
        memo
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
                catalog.add(table.into(), name.to_string(), declared);
            }
        }
        Facts {
            collation: false,
            by_binding: false,
            unfaithful: Default::default(),
            numeric: Default::default(),
            text: Default::default(),
            real: Default::default(),
            maybe_real: Default::default(),
            blob: Default::default(),
            columns: Default::default(),
            catalog,
            verdicts: Default::default(),
            plans: Default::default(),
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
            .map(|d| d.to_string())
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
    fn only_sum_and_avg_of_one_bare_column_are_rewritten() {
        let f = typed_columns();
        assert_eq!(
            duck(
                "SELECT g, AVG( i ) AS a, sum(r), avg(r), count(*) FROM t GROUP BY g HAVING avg(i) > 1",
                &[],
                &f
            )
            .unwrap(),
            "SELECT g, humemdb_avg_int(i) AS a, humemdb_sum_real(r), humemdb_avg_real(r), count(*) FROM t GROUP BY g HAVING (humemdb_avg_int(i) > 1)"
        );
        // a column of a subquery has the type of what it holds, not of a column elsewhere that has its name
        assert_eq!(
            duck(
                "SELECT sum(r), avg(r) FROM (SELECT i AS r FROM t) q",
                &[],
                &f
            )
            .unwrap(),
            "SELECT humemdb_sum_int(r), humemdb_avg_int(r) FROM (SELECT i AS r FROM t) AS q"
        );
        assert_eq!(
            duck(
                "SELECT sum(x) FROM (SELECT r * 1000 AS x FROM t) q",
                &[],
                &f
            )
            .unwrap(),
            "SELECT humemdb_sum_real(x) FROM (SELECT humemdb_nan_null(r * 1000) AS x FROM t) AS q"
        );
        for no in [
            "SELECT avg(DISTINCT r) FROM t",
            "SELECT sum(DISTINCT i) FROM t",
            "SELECT avg(t.i) FROM t",
            "SELECT sum(\"r\") FROM t",
            "SELECT sum(i + 1) FROM t",
            "SELECT sum(g) FROM t",
            "SELECT sum(c) FROM (SELECT i = 1 AS c FROM t) q",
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
                "SELECT {}, (- r) FROM t WHERE ({} > 1) ORDER BY {}, (i * 2)",
                w("s * ((i * r))"),
                w("r - s"),
                w("r + 1")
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
                "SELECT max({}), (SELECT min({}) FROM t) FROM t WHERE ((- ({})) < 0)",
                w("r * s"),
                w("r - s"),
                w("r * s")
            ),
        );
        // a sign belongs to its operand, also in the middle of a chain
        assert_eq!(
            duck("SELECT r * -s + 1, s - -r FROM t", &[], &f).unwrap(),
            format!("SELECT {}, {} FROM t", w("(r * (- s)) + 1"), w("s - (- r)"))
        );
        // a literal chain may overflow too (1e14 * 1e14 ... * 0): it is wrapped, and DuckDB folds it
        assert_eq!(
            duck("SELECT 0.5 * 2", &[], &f).unwrap(),
            format!("SELECT {}", w("CAST('0.5' AS DOUBLE) * 2"))
        );
        // integers, a sign and `count(*)` have no NaN
        for same in [
            "SELECT i * j + 2, -i, count(*), 2 * 3 FROM t WHERE i - j > 1",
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
            "SELECT i, j FROM t LIMIT 2 OFFSET 3",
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
        let q = "SELECT ? || 'x', a FROM (SELECT a FROM t WHERE s = ? ) q JOIN u ON u.a = ? AND u.s = ? WHERE q.a > ? LIMIT ?";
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
    fn closed_list() {
        for ok in [
            "SELECT count(*), max(a) FROM t WHERE b > 5 GROUP BY c HAVING count(*) > 1 ORDER BY 2 DESC, 1;",
            "select max(a) from t where s = 'it''s a ; -- not a comment'",
            "SELECT t.a, count(DISTINCT t.b) FROM t JOIN u ON u.id = t.a WHERE t.c IN (1, 2) LIMIT 5 OFFSET 2",
            "SELECT a FROM t WHERE a > 3 AND b IS NOT NULL",
            "SELECT \"a b\" FROM t WHERE x BETWEEN 1 AND 2",
            // integer division, a decimal literal and the sum of an INTEGER column are written for DuckDB (#627)
            "SELECT 5 / 2, a / b FROM t",
            "SELECT 0.1 + 0.2 = 0.3",
            "SELECT sum(a) FROM t",
            "SELECT a FROM t WHERE 0.5 < a",
            // written again from the tree, so a comment and another spelling are gone
            "SELECT a FROM t -- note",
            "SELECT a FROM t WHERE a == 1",
            "SELECT `a`, [b] FROM t",
        ] {
            assert!(kept(ok), "{ok}");
        }
        for no in [
            "SELECT a % 2 FROM t",
            "SELECT a / 2.0 FROM t",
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
            "SELECT a FROM t UNION SELECT b FROM u",
            "SELECT \"max\"(1, 2)",
            "SELECT a FROM t WHERE a = '5.5'",
            "SELECT a FROM t WHERE x BETWEEN 1 AND 2e-3",
            "SELECT a FROM t WHERE a = 0.1 * 3",
            "SELECT 0x10",
            "SELECT x'00'",
            "SELECT a & 1 FROM t",
            "SELECT CAST(a AS TEXT) FROM t",
            "WITH c AS (SELECT 1) SELECT * FROM c",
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
        // GROUP BY, HAVING, a larger ORDER BY term, a subquery use and the outer use of an inner alias
        for sql in [
            "SELECT b AS hits FROM t WHERE hits = 5",
            "SELECT count(*) FROM (SELECT b AS hits WHERE hits > 1) s",
            "SELECT b AS hits FROM t ORDER BY 5 IN (0, hits, 2), b",
            "SELECT count(*) AS hits FROM t GROUP BY hits",
            "SELECT a, avg(importance) AS importance FROM t GROUP BY a HAVING importance > 1",
            "SELECT a, avg(importance) AS importance FROM t GROUP BY a ORDER BY importance + 1",
            "SELECT a, avg(importance) AS importance FROM t GROUP BY a ORDER BY -importance",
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
        assert!(duck("SELECT count(*), a * 2 FROM t", &[], &u).is_ok());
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
