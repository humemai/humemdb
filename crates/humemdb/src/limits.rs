//! A time limit, a row limit, and a size limit for what runs on one thread ([`Limits`], #998).

use std::cell::Cell;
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
    /// reader, and stops SQLite and DuckDB with [`crate::Error::Timeout`]. A write that it stops
    /// is rolled back whole (in a transaction block, the block's transaction is).
    pub time: Option<Duration>,
    /// The most rows of one result. The rows after it are cut and [`crate::Rows::truncated`] is
    /// set. A read stops there; a statement that writes runs to its end.
    pub rows: Option<usize>,
    /// The most bytes of one result: those of its texts and blobs, and 8 for each other value. The
    /// row that would pass it, and every row after, is cut, as with [`Limits::rows`].
    pub bytes: Option<usize>,
}

/// The limits in force on a thread.
#[derive(Clone, Copy)]
pub(crate) struct Active {
    deadline: Option<Instant>,
    pub(crate) rows: usize,
    pub(crate) bytes: usize,
    /// The time limit has stopped something. It stops one statement: what cleans up after it is
    /// not stopped, and a later call fails before it starts.
    fired: bool,
}

const NONE: Active = Active {
    deadline: None,
    rows: usize::MAX,
    bytes: usize::MAX,
    fired: false,
};

thread_local! {
    static ACTIVE: Cell<Active> = const { Cell::new(NONE) };
}

/// Holds the limits until it is dropped, which puts back those that were in force before.
#[must_use = "the limits hold only while this is kept"]
pub struct LimitsScope {
    before: Active,
    /// The limits are a thread's.
    _not_send: PhantomData<*const ()>,
}

impl Drop for LimitsScope {
    fn drop(&mut self) {
        ACTIVE.set(self.before);
    }
}

impl Limits {
    /// Hold these limits on this thread until the scope is dropped. Inside another scope, the
    /// tighter of each limit holds.
    pub fn enter(&self) -> LimitsScope {
        let before = ACTIVE.get();
        let deadline = self.time.and_then(|t| Instant::now().checked_add(t));
        ACTIVE.set(Active {
            deadline: match (before.deadline, deadline) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            },
            rows: before.rows.min(self.rows.unwrap_or(usize::MAX)),
            bytes: before.bytes.min(self.bytes.unwrap_or(usize::MAX)),
            fired: false,
        });
        LimitsScope {
            before,
            _not_send: PhantomData,
        }
    }

    /// Run `f` with these limits.
    pub fn run<T>(&self, f: impl FnOnce() -> T) -> T {
        let _scope = self.enter();
        f()
    }
}

pub(crate) fn active() -> Active {
    ACTIVE.get()
}

/// Whether there is a time limit.
pub(crate) fn timed() -> bool {
    ACTIVE.get().deadline.is_some()
}

/// How long is left, where there is a time limit.
pub(crate) fn left() -> Option<Duration> {
    let deadline = ACTIVE.get().deadline?;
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
