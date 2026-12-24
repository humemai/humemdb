//! What a thread of the caller waits on in a build with DuckDB, without parking (#912). One wait is left: a thread that
//! meets a one-time setup (`Once`, `OnceLock`) while another thread runs it. A program that forks runs them all first
//! ([`crate::init_for_fork`]; the Python module does at import).
//!
//! On Apple systems `std::thread::park` waits on a dispatch semaphore that the thread keeps for life, and a
//! forked child's one thread keeps the parent's, which the child cannot wait on: the first such wait ends the
//! process with `SIGTRAP`. `mpsc` channels, the queue `RwLock`, and `Once` all wait that way there. `Mutex` and
//! `Condvar` are pthread's and do not. A thread that HumemDB itself starts is new in its process, so this is
//! only about the threads that call in.

use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

#[derive(Debug, Default)]
struct State {
    ended: Mutex<bool>,
    changed: Condvar,
}

/// Held by the work that another thread waits for. Dropping it, however the work ends, wakes the waiter.
#[derive(Debug)]
pub(crate) struct Done(Arc<State>);

/// The waiting side of a [`Done`].
#[derive(Debug)]
pub(crate) struct Ended(Arc<State>);

pub(crate) fn done() -> (Done, Ended) {
    let state = Arc::new(State::default());
    (Done(Arc::clone(&state)), Ended(state))
}

impl Drop for Done {
    fn drop(&mut self) {
        *self.0.ended.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.0.changed.notify_all();
    }
}

impl Ended {
    /// Wait until the [`Done`] is dropped, at most `limit`. Whether it was.
    pub(crate) fn wait(&self, limit: Duration) -> bool {
        let ended = self.0.ended.lock().unwrap_or_else(PoisonError::into_inner);
        let (ended, _) = self
            .0
            .changed
            .wait_timeout_while(ended, limit, |ended| !*ended)
            .unwrap_or_else(PoisonError::into_inner);
        *ended
    }
}

// Where the standard library's `RwLock` is a futex (and on Windows, which has no fork) it is used as it is.
// Elsewhere (macOS) it parks the threads that wait, and a forked child that unlocks what the fork held would
// wake threads that it does not have: there the lock is a `Mutex`, and readers take turns.
#[cfg(any(
    windows,
    target_os = "linux",
    target_os = "android",
    target_os = "freebsd",
    target_os = "openbsd"
))]
pub(crate) use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

#[cfg(not(any(
    windows,
    target_os = "linux",
    target_os = "android",
    target_os = "freebsd",
    target_os = "openbsd"
)))]
pub(crate) use in_turns::{Guard as RwLockReadGuard, Guard as RwLockWriteGuard, Lock as RwLock};

#[cfg(not(any(
    windows,
    target_os = "linux",
    target_os = "android",
    target_os = "freebsd",
    target_os = "openbsd"
)))]
mod in_turns {
    use std::sync::{LockResult, Mutex, MutexGuard};

    #[derive(Debug, Default)]
    pub(crate) struct Lock<T>(Mutex<T>);
    pub(crate) type Guard<'a, T> = MutexGuard<'a, T>;

    impl<T> Lock<T> {
        pub(crate) const fn new(value: T) -> Self {
            Lock(Mutex::new(value))
        }
        pub(crate) fn read(&self) -> LockResult<Guard<'_, T>> {
            self.0.lock()
        }
        pub(crate) fn write(&self) -> LockResult<Guard<'_, T>> {
            self.0.lock()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    #[test]
    fn a_wait_ends_when_the_work_drops_its_side_and_not_before() {
        let (done, ended) = super::done();
        assert!(!ended.wait(Duration::from_millis(1)));
        let work = std::thread::spawn(move || drop(done));
        assert!(ended.wait(Duration::from_secs(60)));
        work.join().unwrap();
    }
}
