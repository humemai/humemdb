//! The life of the background thread that builds or catches up the analytical copy (#777, feature `analytics`).
//!
//! The thread uses DuckDB, whose global objects C++ destroys when the process ends. A thread that still runs then
//! touches destroyed objects and the process dies with a segmentation fault after all its work succeeded. One
//! mechanism stops it, for every way a process ends:
//!
//! - Every thread is listed in [`LIVE`] before it starts, with the interrupt handles of the DuckDB and SQLite
//!   connections it opens, and a flag that the build reads at each page start (`abandon`).
//! - [`stop_all`] sets the flags, interrupts those connections again and again until the threads are gone, and gives
//!   up after [`MAX_WAIT`]. It abandons the work and does not finish it: a rebuild is made in a staging file that
//!   replaces the copy at the end, and a catch-up is one DuckDB transaction, so an interrupted copy is the old valid
//!   one or is rebuilt (the crash tests at the named points of #158 cover the same states).
//! - It runs when the last handle of the database is dropped (`Drop for Database`), so that a close waits briefly.
//! - A program that ends with the handle open (a Python script that never closes, `std::process::exit`) is stopped by
//!   [`AtEnd`], a thread-local value of the main thread: `exit` destroys those of the thread that calls it before it
//!   runs any `atexit` function and any destructor of a C++ static. The order matters: DuckDB builds some statics
//!   late (its table of keywords at the first flush of an appender), and those are destroyed before an `atexit`
//!   function that was registered earlier runs, under the thread that uses them.
//! - An `atexit` hook stays for what [`AtEnd`] does not see: `exit` called on another thread, and Windows. It is
//!   registered when a thread starts and again after its first DuckDB connection is open, so it runs before the
//!   destructors of all that DuckDB built until then, but not of what it builds later.
//! - The thread never waits for itself: a drop on the worker thread (it holds the last handle when the user's is
//!   gone) only stops. A thread that panics leaves the list by a guard, so the wait never hangs on it. A forked
//!   child has no such thread, only its copy of the list: [`stop_all`] gives up there after the same bound.
//!
//! This is the practice of the engines that keep threads of their own (RocksDB's `Close` and `CancelAllBackgroundWork`
//! with a wait, DuckDB's `duckdb_interrupt`, and the `atexit` shutdown of Abseil and Python's `Py_Finalize`): stop and
//! join the background work before the process tears the library down, not after.

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use crate::{Database, lock};

/// The longest that a close or the end of the process waits for the threads.
const MAX_WAIT: Duration = Duration::from_secs(5);
/// How often the waiter interrupts again: an interrupt that arrives between two statements is lost.
const TICK: Duration = Duration::from_millis(5);
/// The `atexit` registrations that are made (the list of the process is long, and these are few).
const MAX_HOOKS: usize = 16;

/// One background thread.
pub(crate) struct Live {
    /// The database it works for: the address of its shared state.
    key: usize,
    /// The process that listed it: a forked child has the list but not the threads.
    pid: u32,
    stop: AtomicBool,
    duck: Mutex<Vec<Arc<duckdb::InterruptHandle>>>,
    lite: Mutex<Vec<rusqlite::InterruptHandle>>,
    hooked: AtomicBool,
}

static LIVE: Mutex<Vec<Arc<Live>>> = Mutex::new(Vec::new());
static GONE: Condvar = Condvar::new();
/// How many threads are on [`LIVE`], written only under its lock: [`stop_all`] reads it so that closing a statement's
/// handle takes no lock while there is no thread.
static LISTED: AtomicUsize = AtomicUsize::new(0);
/// Set when the process starts to end, under the lock of [`LIVE`]: until when all the calls of [`stop_all`] that the
/// end of the process makes may wait together. A thread that is listed after that is stopped from its start.
static END: OnceLock<Instant> = OnceLock::new();
static HOOKS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// Set on a background thread.
    static CURRENT: RefCell<Option<Arc<Live>>> = const { RefCell::new(None) };
    /// Set while this thread holds [`LIVE`] across a fork ([`lock_list`]): it must not lock it again.
    static FORKING: Cell<bool> = const { Cell::new(false) };
}

unsafe extern "C" {
    fn atexit(cb: extern "C" fn()) -> std::os::raw::c_int;
}

extern "C" fn at_exit() {
    stop_all(None);
}

/// On the main thread, stops the threads when it is destroyed, which is when the process ends. On any other thread
/// it does nothing: that thread ends while the program goes on.
struct AtEnd {
    main: bool,
}

thread_local! {
    static AT_END: AtEnd = AtEnd { main: on_main_thread() };
}

impl Drop for AtEnd {
    fn drop(&mut self) {
        if self.main {
            stop_all(None);
        }
    }
}

#[cfg(target_os = "linux")]
fn on_main_thread() -> bool {
    // "<process>/task/<thread>": the main thread has the number of the process
    std::fs::read_link("/proc/thread-self").is_ok_and(|p| {
        let mut parts = p.iter();
        let process = parts.next();
        process.is_some() && process == parts.next_back()
    })
}

#[cfg(target_vendor = "apple")]
fn on_main_thread() -> bool {
    unsafe extern "C" {
        fn pthread_main_np() -> std::os::raw::c_int;
    }
    // SAFETY: takes nothing and only reads which thread calls it
    unsafe { pthread_main_np() != 0 }
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
fn on_main_thread() -> bool {
    false
}

/// Called when a database is opened and when a background thread is about to start: from then on the end of the
/// process stops the threads, when this is the main thread ([`AtEnd`]).
pub(crate) fn watch_end() {
    let _ = AT_END.try_with(|_| ());
}

/// Test only: how many background threads of this process have not ended.
pub fn copy_threads() -> usize {
    lock(&LIVE).len()
}

/// Register the hook unless `limit` registrations were made: a thread start may use half of them, so that the ones
/// after a DuckDB connection is open (the ones that matter for the order) are always left.
fn register_hook(limit: usize) {
    if HOOKS.load(Ordering::Relaxed) < limit {
        HOOKS.fetch_add(1, Ordering::Relaxed);
        // SAFETY: `at_exit` is a plain function with the C ABI that stays valid for the life of the process
        unsafe { atexit(at_exit) };
    }
}

impl Live {
    fn interrupt(&self) {
        self.stop.store(true, Ordering::Relaxed);
        for h in lock(&self.duck).iter() {
            h.interrupt();
        }
        for h in lock(&self.lite).iter() {
            h.interrupt();
        }
    }
}

/// A thread on the list. It is made before the thread starts and moved into it: when the thread ends (a panic too),
/// or never starts, dropping it takes the thread off the list.
pub(crate) struct Guard(Arc<Live>);

impl Guard {
    /// List a thread that is about to start for the database whose shared state is at `key`.
    pub(crate) fn enter(key: usize) -> Guard {
        let mut list = lock(&LIVE);
        let live = Arc::new(Live {
            key,
            pid: std::process::id(),
            stop: AtomicBool::new(END.get().is_some()),
            duck: Mutex::new(Vec::new()),
            lite: Mutex::new(Vec::new()),
            hooked: AtomicBool::new(false),
        });
        list.push(live.clone());
        LISTED.store(list.len(), Ordering::Relaxed);
        drop(list);
        watch_end();
        register_hook(MAX_HOOKS / 2);
        Guard(live)
    }

    /// Called first on the thread: its connections are interrupted by [`stop_all`] from now on.
    pub(crate) fn attach(&self) {
        CURRENT.with(|c| *c.borrow_mut() = Some(self.0.clone()));
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = CURRENT.try_with(|c| *c.borrow_mut() = None);
        let mut list = lock(&LIVE);
        list.retain(|l| !Arc::ptr_eq(l, &self.0));
        LISTED.store(list.len(), Ordering::Relaxed);
        drop(list);
        GONE.notify_all();
    }
}

/// The list, locked: what [`crate::lock_for_fork`] holds. A database that closes while threads are listed locks it
/// too, so a forked child that inherits it locked waits for ever.
pub(crate) struct ListLock {
    _list: MutexGuard<'static, Vec<Arc<Live>>>,
}

/// Lock the list and mark this thread. Another library's fork handler may run HumemDB on this thread while the list
/// is held, and the lock is not reentrant: see [`forking`].
pub(crate) fn lock_list() -> ListLock {
    let list = lock(&LIVE);
    FORKING.set(true);
    ListLock { _list: list }
}

impl Drop for ListLock {
    fn drop(&mut self) {
        FORKING.set(false);
    }
}

/// Whether this thread holds the list for a fork: then nothing is listed, stopped, or waited for on it.
pub(crate) fn forking() -> bool {
    FORKING.get()
}

/// Whether this is a background thread of the copy.
pub(crate) fn on_worker() -> bool {
    current().is_some()
}

/// Whether this is a background thread that was asked to stop.
pub(crate) fn stopping() -> bool {
    current().is_some_and(|l| l.stop.load(Ordering::Relaxed))
}

fn current() -> Option<Arc<Live>> {
    // at exit the key may be destroyed already: then this is no worker
    CURRENT.try_with(|c| c.borrow().clone()).ok().flatten()
}

/// A DuckDB connection opened or taken over on this thread: interrupted by [`stop_all`]. A no-op on any other thread.
pub(crate) fn duck_opened(handle: Arc<duckdb::InterruptHandle>) {
    if let Some(live) = current() {
        lock(&live.duck).push(handle);
        if live.stop.load(Ordering::Relaxed) {
            live.interrupt();
        }
        // DuckDB has now built most of what it keeps for the process: a hook registered here runs before its destructors
        if !live.hooked.swap(true, Ordering::Relaxed) {
            register_hook(MAX_HOOKS);
        }
    }
}

/// A SQLite connection used on this thread: interrupted by [`stop_all`]. A no-op on any other thread.
pub(crate) fn lite_used(handle: rusqlite::InterruptHandle) {
    if let Some(live) = current() {
        lock(&live.lite).push(handle);
        if live.stop.load(Ordering::Relaxed) {
            live.interrupt();
        }
    }
}

/// Stop the threads of the database at `key` (all of them for `None`), and wait until they are gone or [`MAX_WAIT`]
/// has passed. Does nothing on a background thread (it would wait for itself), nor on a thread that is forking
/// ([`forking`]): a thread of a database closed then ends on its own, as it holds the last handle.
pub(crate) fn stop_all(key: Option<usize>) {
    if current().is_some() || forking() {
        return;
    }
    // With nothing listed there is nothing to stop. A thread of this database cannot be missed: the holder of a handle
    // lists it before the thread starts, so before that handle is released, and the fence makes what was done before
    // a release seen here by the thread that reads the handle count after it. `None` always locks: END is set under it.
    if key.is_some() {
        fence(Ordering::Acquire);
        if LISTED.load(Ordering::Relaxed) == 0 {
            return;
        }
    }
    let pid = std::process::id();
    let mine = |l: &Arc<Live>| l.pid == pid && key.is_none_or(|k| l.key == k);
    let mut list = lock(&LIVE);
    let mut deadline = Instant::now() + MAX_WAIT;
    if key.is_none() {
        deadline = *END.get_or_init(|| deadline);
    }
    loop {
        let todo: Vec<Arc<Live>> = list.iter().filter(|l| mine(l)).cloned().collect();
        if todo.is_empty() {
            return;
        }
        for l in &todo {
            l.interrupt();
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        list = GONE
            .wait_timeout(list, left.min(TICK))
            .unwrap_or_else(|e| e.into_inner())
            .0;
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        // this handle and the thread's are the only ones: the database is closed, and the thread has nothing left to do
        if Arc::strong_count(&self.shared) == 2 {
            stop_all(Some(Arc::as_ptr(&self.shared) as usize));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::TryLockError;

    use super::*;

    // Another library's fork handler may run a statement on the thread that holds the list: none of the paths that
    // lock it may do so then. A second lock never returns, so the test waits with a limit.
    #[test]
    fn a_thread_that_holds_the_list_for_a_fork_does_not_lock_it_again() {
        let dir = std::env::temp_dir().join(format!("humemdb-forking-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("x.db");
        let (done, wait) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let db = Database::open(&file).unwrap();
            // a thread of some other database: the list is not empty, so a close must look at it
            let listed = Guard::enter(1);
            let held = lock_list();
            // as the end of a statement: a clone of the handle is dropped
            drop(db.clone());
            let started = db.start_build(0);
            drop(held);
            drop(listed);
            // closed before the folder goes
            drop(db);
            done.send(matches!(started, crate::analytics::Started::Forking))
                .unwrap();
        });
        let refused = wait.recv_timeout(Duration::from_secs(20));
        assert_eq!(refused, Ok(true), "the list was locked a second time");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // What a forked child needs: no other thread is inside the list while the locks for a fork are held.
    #[test]
    fn the_locks_for_a_fork_hold_the_list_until_they_are_dropped() {
        let free_elsewhere = || {
            std::thread::spawn(|| !matches!(LIVE.try_lock(), Err(TryLockError::WouldBlock)))
                .join()
                .unwrap()
        };
        let held = crate::lock_for_fork();
        assert!(!free_elsewhere(), "the list is not held");
        drop(held);
        // other tests of this process take the list for a moment: wait for it, with a limit
        let (done, wait) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(lock(&LIVE));
            done.send(()).unwrap();
        });
        let taken = wait.recv_timeout(Duration::from_secs(20));
        assert_eq!(taken, Ok(()), "the list is still held");
    }
}
