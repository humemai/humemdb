//! Named points inside the crate where a test can abort the process or make the call fail
//! (#158). Compiled in only with the cargo feature `failpoints`: without it [`hit`] is an empty
//! function that returns `Ok(())` and the compiler removes the calls, so the library that is
//! published has no hook, no environment read, and no lock.
//!
//! With the feature, one point is armed at a time, by the environment variable
//! `HUMEMDB_FAILPOINT=name:action:nth` (read at the first hit of the process) or by [`arm`]:
//! at the `nth` hit (counted from 1) of the point `name`, `abort` ends the process at once, as
//! `SIGKILL` does (no destructor runs, nothing is flushed that SQLite has not written), and
//! `error` makes the call return an I/O error, once, as a failing disk would. The points are
//! the names in [`POINTS`], each a place between two things that the file shows no difference
//! for, or a place where a real call can fail.

use crate::Result;

#[cfg(not(feature = "failpoints"))]
#[inline(always)]
pub(crate) fn hit(_name: &'static str) -> Result<()> {
    Ok(())
}

#[cfg(feature = "failpoints")]
pub(crate) use on::hit;
#[cfg(feature = "failpoints")]
pub use on::{Action, POINTS, arm, disarm, hits, humemdb_failpoint};

#[cfg(feature = "failpoints")]
mod on {
    use super::Result;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Every point, in the order the write path reaches them.
    pub const POINTS: [&str; 12] = [
        "tx.begin",
        "tx.statement",
        "program.step",
        "tx.before_commit",
        "tx.after_commit",
        "tx.before_rollback",
        "tx.after_rollback",
        "checkpoint.before",
        "checkpoint.after",
        // inside the checkpoint, from the page map of the checksum VFS (#418): before the entry
        // of a page is written to the map, before the map is synced (ahead of the database
        // file's sync), and after it
        "map.entry",
        "map.before_sync",
        "map.after_sync",
    ];

    /// What happens at the armed hit.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Action {
        /// End the process now, as `SIGKILL` does.
        Abort,
        /// Return an I/O error from the call, once.
        Error,
    }

    #[derive(Debug)]
    struct Armed {
        name: String,
        action: Action,
        nth: u64,
        hits: u64,
    }

    static ARMED: AtomicBool = AtomicBool::new(false);
    static STATE: Mutex<Option<Armed>> = Mutex::new(None);
    static ENV: std::sync::Once = std::sync::Once::new();

    fn state() -> std::sync::MutexGuard<'static, Option<Armed>> {
        STATE.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Arm `name` to act at its `nth` hit from now (1 is the next one). Replaces what was armed.
    pub fn arm(name: &str, action: Action, nth: u64) {
        assert!(POINTS.contains(&name), "{name} is not a failpoint");
        assert!(nth >= 1, "nth counts from 1");
        *state() = Some(Armed {
            name: name.to_owned(),
            action,
            nth,
            hits: 0,
        });
        ARMED.store(true, Ordering::SeqCst);
    }

    /// Disarm, and forget the environment variable too.
    pub fn disarm() {
        ENV.call_once(|| {});
        *state() = None;
        ARMED.store(false, Ordering::SeqCst);
    }

    /// The hits of the armed point since it was armed (0 when none is).
    pub fn hits() -> u64 {
        state().as_ref().map_or(0, |a| a.hits)
    }

    fn from_env() {
        let Ok(spec) = std::env::var("HUMEMDB_FAILPOINT") else {
            return;
        };
        let parts: Vec<&str> = spec.split(':').collect();
        let action = match parts.get(1).copied() {
            Some("abort") => Action::Abort,
            Some("error") => Action::Error,
            _ => panic!("HUMEMDB_FAILPOINT={spec}: expected name:abort|error:nth"),
        };
        let nth = parts.get(2).and_then(|n| n.parse().ok());
        arm(
            parts[0],
            action,
            nth.unwrap_or_else(|| panic!("HUMEMDB_FAILPOINT={spec}: nth is not a number")),
        );
    }

    /// End the process as a kill does: `SIGKILL` to itself, so that nothing runs (no destructor,
    /// no `atexit`) and no core file is written (an abort took about a second each on a machine
    /// with a core handler).
    #[cfg(unix)]
    fn die() -> ! {
        unsafe extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
            fn getpid() -> i32;
        }
        // SAFETY: two plain libc calls with integers
        unsafe {
            kill(getpid(), 9);
        }
        std::process::abort()
    }

    #[cfg(not(unix))]
    fn die() -> ! {
        std::process::abort()
    }

    /// The call of the page map in `cksumvfs.c` (compiled with `HUMEMDB_FAILPOINTS`): non-zero
    /// is an injected I/O error for the VFS to return. An abort ends the process here.
    #[unsafe(no_mangle)]
    ///
    /// # Safety
    /// `name` is a NUL-terminated string.
    pub unsafe extern "C" fn humemdb_failpoint(name: *const std::ffi::c_char) -> std::ffi::c_int {
        // SAFETY: the C code passes one of its own string literals
        let name = unsafe { std::ffi::CStr::from_ptr(name) }
            .to_str()
            .unwrap_or("");
        let Some(point) = POINTS.iter().copied().find(|p| *p == name) else {
            return 0;
        };
        std::ffi::c_int::from(hit(point).is_err())
    }

    pub(crate) fn hit(name: &'static str) -> Result<()> {
        ENV.call_once(from_env);
        if !ARMED.load(Ordering::SeqCst) {
            return Ok(());
        }
        let action = {
            let mut guard = state();
            let Some(a) = guard.as_mut().filter(|a| a.name == name) else {
                return Ok(());
            };
            a.hits += 1;
            if a.hits != a.nth {
                return Ok(());
            }
            a.action
        };
        match action {
            Action::Abort => die(),
            Action::Error => {
                // the point is spent: the next call goes through
                ARMED.store(false, Ordering::SeqCst);
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                    Some(format!("failpoint {name}: injected I/O error")),
                )
                .into())
            }
        }
    }
}
