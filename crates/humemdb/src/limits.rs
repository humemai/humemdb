//! A time limit, a row limit, and a size limit for what runs on one thread ([`Limits`], #998).

use std::cell::{Cell, RefCell};
use std::marker::PhantomData;
use std::time::{Duration, Instant};

/// Limits for the calls made inside [`Limits::run`] or while a [`LimitsScope`] is held, on the
/// thread that holds it. `None` is no limit, and with no limit at all nothing changes. Added after
/// 0.7.0.
///
/// ```
/// let db = humemdb::Database::open_in_memory()?;
/// let mut limits = humemdb::Limits::default();
/// limits.rows = Some(2);
/// let rows = limits.run(|| db.query("VALUES (1), (2), (3)", &[]))?;
/// assert_eq!((rows.len(), rows.truncated), (2, true));
/// # Ok::<(), humemdb::Error>(())
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Limits {
    /// How long, counted from [`Limits::enter`]. It covers the wait for the writer and for a free
    /// reader, and stops SQLite and DuckDB with [`crate::Error::Timeout`]. A call that fails so
    /// has stored nothing: once it has committed a write, no time limit stops it. In a
    /// transaction block, it rolls the block's transaction back unless what it stops is SQL that
    /// only reads.
    pub time: Option<Duration>,
    /// The most rows of one result. The rows after it are cut and [`crate::Rows::truncated`] is
    /// set. A read stops there; a statement that writes runs to its end.
    pub rows: Option<usize>,
    /// The most bytes of one result: those of its texts and blobs, and 8 for each other value;
    /// a list, map, node, or relationship counts what is in it, its keys and labels as texts. The
    /// row that would pass it, and every row after, is cut, as with [`Limits::rows`].
    pub bytes: Option<usize>,
}

/// How many instructions of a statement SQLite runs between two looks at the clock, on a connection whose caller
/// has no check of its own.
pub(crate) const LIMIT_EVERY: i32 = 1000;

/// The most instructions between two calls, whatever the caller's check asks for ([`crate::Progress::every`]).
pub(crate) const LIMIT_EVERY_MAX: i32 = 10_000;

/// The limits in force on a thread.
#[derive(Clone, Copy)]
pub(crate) struct Active {
    deadline: Option<Instant>,
    pub(crate) rows: usize,
    pub(crate) bytes: usize,
    /// The time limit has stopped something. It stops one statement: what cleans up after it is
    /// not stopped, and a later call fails before it starts.
    fired: bool,
    /// The call has committed a write: from here on no time limit stops it, so that a call that
    /// reports [`crate::Error::Timeout`] has stored nothing.
    committed: bool,
}

const NONE: Active = Active {
    deadline: None,
    rows: usize::MAX,
    bytes: usize::MAX,
    fired: false,
    committed: false,
};

thread_local! {
    static ACTIVE: Cell<Active> = const { Cell::new(NONE) };
    /// The limits of each scope that is held, so that they can be dropped in any order.
    static SCOPES: RefCell<Vec<(u64, Active)>> = const { RefCell::new(Vec::new()) };
    static NEXT: Cell<u64> = const { Cell::new(0) };
}

/// Holds the limits until it is dropped.
#[must_use = "the limits hold only while this is kept"]
pub struct LimitsScope {
    id: u64,
    /// The limits are a thread's.
    _not_send: PhantomData<*const ()>,
}

impl Drop for LimitsScope {
    fn drop(&mut self) {
        SCOPES.with_borrow_mut(|scopes| scopes.retain(|(id, _)| *id != self.id));
        apply();
    }
}

/// Put in force the tightest of what the held scopes ask for.
fn apply() {
    let mut now = SCOPES.with_borrow(|scopes| {
        scopes.iter().fold(NONE, |a, (_, b)| Active {
            deadline: match (a.deadline, b.deadline) {
                (Some(x), Some(y)) => Some(x.min(y)),
                (x, y) => x.or(y),
            },
            rows: a.rows.min(b.rows),
            bytes: a.bytes.min(b.bytes),
            fired: false,
            committed: false,
        })
    });
    let before = ACTIVE.get();
    now.fired = before.fired && before.deadline == now.deadline;
    now.committed = before.committed;
    ACTIVE.set(now);
}

impl Limits {
    /// Hold these limits on this thread until the scope is dropped. With other scopes held, the
    /// tightest of each limit holds.
    pub fn enter(&self) -> LimitsScope {
        let id = NEXT.replace(NEXT.get() + 1);
        let own = Active {
            deadline: self.time.and_then(|t| Instant::now().checked_add(t)),
            rows: self.rows.unwrap_or(usize::MAX),
            bytes: self.bytes.unwrap_or(usize::MAX),
            fired: false,
            committed: false,
        };
        SCOPES.with_borrow_mut(|scopes| scopes.push((id, own)));
        apply();
        // a new scope is a new call: what was stopped before it does not count for it
        let mut now = ACTIVE.get();
        now.fired = false;
        now.committed = false;
        ACTIVE.set(now);
        LimitsScope {
            id,
            _not_send: PhantomData,
        }
    }

    /// Run `f` with these limits.
    pub fn run<T>(&self, f: impl FnOnce() -> T) -> T {
        let _scope = self.enter();
        f()
    }
}

/// Cut the rows that this thread builds as `of` does: for a thread that builds a result for
/// another. Its time is watched by the thread that waits for it.
#[cfg(feature = "analytics")]
pub(crate) fn cut_as(of: Active) {
    ACTIVE.set(Active {
        deadline: None,
        fired: false,
        ..of
    });
}

pub(crate) fn active() -> Active {
    ACTIVE.get()
}

/// Whether there is a time limit.
#[cfg(feature = "analytics")]
pub(crate) fn timed() -> bool {
    ACTIVE.get().deadline.is_some()
}

/// A call, or a statement of a block, starts: what was committed before it does not count.
pub(crate) fn begin_call() {
    let mut active = ACTIVE.get();
    active.committed = false;
    ACTIVE.set(active);
}

/// SQLite is about to commit a write (its commit hook): the call runs to its end.
pub(crate) fn committed() {
    let mut active = ACTIVE.get();
    active.committed = true;
    ACTIVE.set(active);
}

/// Run a write of HumemDB's own, whose commit is not the call's.
#[cfg(feature = "analytics")]
pub(crate) fn aside<T>(f: impl FnOnce() -> T) -> T {
    let before = ACTIVE.get().committed;
    let out = f();
    let mut active = ACTIVE.get();
    active.committed = before;
    ACTIVE.set(active);
    out
}

/// How long is left, where there is a time limit that can still stop the call.
pub(crate) fn left() -> Option<Duration> {
    let active = ACTIVE.get();
    let deadline = active.deadline.filter(|_| !active.committed)?;
    Some(deadline.saturating_duration_since(Instant::now()))
}

/// Whether the time is up.
pub(crate) fn expired() -> bool {
    left().is_some_and(|l| l.is_zero())
}

/// Before a call starts, or goes on waiting: the error once the time is up.
pub(crate) fn check() -> crate::Result<()> {
    if expired() {
        fire();
        return Err(crate::Error::timeout());
    }
    Ok(())
}

/// Asked while a statement runs: `true`, once, when the time is up.
pub(crate) fn stop_now() -> bool {
    if ACTIVE.get().fired || !expired() {
        return false;
    }
    fire();
    true
}

fn fire() {
    let mut active = ACTIVE.get();
    active.fired = true;
    ACTIVE.set(active);
    // as a stop that the caller's check asks for: nothing runs in the statement's place
    #[cfg(feature = "analytics")]
    crate::routing::note(Some(crate::routing::Note::Stopped));
}

/// Whether the time limit is what stopped the call.
pub(crate) fn fired() -> bool {
    ACTIVE.get().fired
}

/// Run a query of HumemDB's own, whose rows no limit cuts.
pub(crate) fn uncut<T>(f: impl FnOnce() -> T) -> T {
    let before = ACTIVE.get();
    ACTIVE.set(Active {
        rows: usize::MAX,
        bytes: usize::MAX,
        ..before
    });
    let out = f();
    let now = ACTIVE.get();
    ACTIVE.set(Active {
        rows: before.rows,
        bytes: before.bytes,
        ..now
    });
    out
}
