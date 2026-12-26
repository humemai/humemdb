//! A power-cut file layer for the crash test ([#158](https://github.com/humemai/humemdb/issues/158)):
//! a SQLite VFS that wraps the default one, watches the database file and the write-ahead log,
//! and can end a run at a chosen write or sync as a power cut would.
//!
//! A `SIGKILL` leaves everything the process wrote, because the operating system keeps the page
//! cache. A power cut keeps only what was synced, plus any part of what was written after. The
//! shim keeps, for each watched file, the writes and truncations since its last `fsync`, with
//! the bytes they replaced. At the cut every later write, sync, truncation, and delete fails
//! (the process is gone as far as the file goes), and [`power_cut`], once the connections are
//! closed, rewrites each file to a state a real disk could hold: the last synced image, plus a
//! subset of the unsynced work, in 512-byte sectors. That is the model of SQLite's own crash
//! tests: a sector is written whole or not at all, and the order between sectors is not kept.
//!
//! The shim is registered as the default VFS of the process, so the crate under test opens
//! its files through it without a change. It is process-global: a test binary that uses it
//! runs its tests one after the other.

use std::collections::HashMap;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::mem::size_of;
use std::path::Path;
use std::sync::{Mutex, MutexGuard, Once};

use libsqlite3_sys as ffi;

/// The sector the model keeps whole or drops whole.
pub const SECTOR: u64 = 512;

enum Op {
    Write {
        off: u64,
        data: Vec<u8>,
        pre: Vec<u8>,
    },
    Truncate {
        to: u64,
        tail: Vec<u8>,
    },
}

#[derive(Default)]
struct Unsynced {
    size_before: u64,
    ops: Vec<Op>,
}

#[derive(Clone, Copy)]
struct Fail {
    at: u64,
    count: u64,
    partial: bool,
}

#[derive(Default)]
struct State {
    /// After the cut: every change to a file fails.
    dead: bool,
    /// Writes, syncs, and truncations of watched files since `arm`.
    ops: u64,
    cut_at: Option<u64>,
    failed: u64,
    /// Reads of watched files since `arm`, and the read errors to inject (`fail_reads`).
    reads: u64,
    fail_reads: Option<(u64, u64)>,
    reads_failed: u64,
    /// An error and not a cut: the operations from the `at`th on, `count` of them, fail with an
    /// I/O error, and the process lives on. `partial`: a write that fails has written its first
    /// half.
    fail: Option<Fail>,
    /// A disk that reports a sync done and keeps the data in its cache.
    lying: bool,
    /// Syncs of watched files since `arm`, and the syncs to fail (`fail_syncs`): from the `at`th
    /// sync on, `count` of them. With `forget`, a failed sync is the one Linux reports after
    /// it dropped the dirty pages (fsyncgate): the writes it was to flush stay in the page cache,
    /// so the process reads them, and a later sync reports success, but they never reach the
    /// disk, and a power cut loses them (`lost`: the file, the offset, the bytes, the bytes
    /// they replaced).
    syncs: u64,
    fail_syncs: Option<(u64, u64)>,
    syncs_failed: u64,
    forget: bool,
    lost: Vec<(String, u64, Vec<u8>, Vec<u8>)>,
    files: HashMap<String, Unsynced>,
}

static STATE: Mutex<Option<State>> = Mutex::new(None);

fn state() -> MutexGuard<'static, Option<State>> {
    STATE.lock().unwrap_or_else(|e| e.into_inner())
}

/// What a [`power_cut`] did to the files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cut {
    pub mode: &'static str,
    /// Unsynced writes and truncations found.
    pub unsynced: usize,
    /// Sectors (and truncations) that kept their new content.
    pub kept: usize,
    /// Sectors (and truncations) that went back to the synced image.
    pub dropped: usize,
    /// Writes of a failed sync (`fail_syncs` with `forget`) taken back, which the process had read.
    pub forgotten: usize,
}

/// Register the shim as the default VFS. Once per process; later calls do nothing.
pub fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| unsafe {
        let base = ffi::sqlite3_vfs_find(std::ptr::null());
        assert!(!base.is_null(), "SQLite has no default VFS");
        let b = &*base;
        let shim = Box::leak(Box::new(ffi::sqlite3_vfs {
            iVersion: 2,
            szOsFile: (b.szOsFile as usize + round8(size_of::<Shim>())) as c_int,
            mxPathname: b.mxPathname,
            pNext: std::ptr::null_mut(),
            zName: CString::new("humemdb-cut").unwrap().into_raw(),
            pAppData: base.cast(),
            xOpen: Some(v_open),
            xDelete: Some(v_delete),
            xAccess: Some(v_access),
            xFullPathname: Some(v_full_pathname),
            xDlOpen: Some(v_dl_open),
            xDlError: Some(v_dl_error),
            xDlSym: Some(v_dl_sym),
            xDlClose: Some(v_dl_close),
            xRandomness: Some(v_randomness),
            xSleep: Some(v_sleep),
            xCurrentTime: Some(v_current_time),
            xGetLastError: Some(v_get_last_error),
            xCurrentTimeInt64: Some(v_current_time_int64),
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        }));
        let rc = ffi::sqlite3_vfs_register(shim, 1);
        assert_eq!(rc, ffi::SQLITE_OK, "registering the VFS");
    });
    let mut s = state();
    if s.is_none() {
        *s = Some(State::default());
    }
}

/// Start a run: forget what was written before, and cut at the `cut_at`th write, sync, or
/// truncation of a watched file from now on (`None`: never).
pub fn arm(cut_at: Option<u64>) {
    install();
    let mut s = state();
    let lying = s.as_ref().is_some_and(|s| s.lying);
    *s = Some(State {
        cut_at,
        lying,
        ..State::default()
    });
}

/// From now on a sync of a watched file reports success and syncs nothing: the disk that lies
/// about flushing. A cut then loses commits that were acknowledged, which shows that the
/// checks see it (`tests/power.rs`).
pub fn lie_about_sync(on: bool) {
    install();
    if let Some(st) = state().as_mut() {
        st.lying = on;
    }
}

/// Make the `count` operations from the `at`th on (watched writes, syncs, truncations since
/// [`arm`]) fail with an I/O error, the process living on. A failed sync syncs nothing; a failed
/// truncation truncates nothing; a failed write writes nothing, or with `partial` its first
/// half.
pub fn fail(at: u64, count: u64, partial: bool) {
    install();
    if let Some(st) = state().as_mut() {
        st.fail = Some(Fail { at, count, partial });
    }
}

/// Make the `count` reads of watched files from the `at`th on (since [`arm`]) fail with an I/O
/// error. Reads are counted apart from the writes, syncs, and truncations that [`fail`] and the
/// cut count.
pub fn fail_reads(at: u64, count: u64) {
    install();
    if let Some(st) = state().as_mut() {
        st.fail_reads = Some((at, count));
    }
}

/// Reads of watched files since [`arm`], and how many of them failed by [`fail_reads`].
pub fn reads() -> (u64, u64) {
    state()
        .as_ref()
        .map_or((0, 0), |s| (s.reads, s.reads_failed))
}

/// Make the `count` syncs of watched files from the `at`th on (since [`arm`], counting syncs
/// only) fail with an I/O error, the process living on. With `forget`, the writes that a failed
/// sync was to flush are lost for good even if a later sync reports success: what Linux does
/// after a failed `fsync` (the dirty pages are marked clean), which PostgreSQL met as
/// "fsyncgate". Set it after [`arm`], which clears it.
pub fn fail_syncs(at: u64, count: u64, forget: bool) {
    install();
    if let Some(st) = state().as_mut() {
        st.fail_syncs = Some((at, count));
        st.forget = forget;
    }
}

/// Syncs of watched files since [`arm`], and how many of them failed by [`fail_syncs`].
pub fn syncs() -> (u64, u64) {
    state()
        .as_ref()
        .map_or((0, 0), |s| (s.syncs, s.syncs_failed))
}

/// Operations that failed so far, by [`fail`].
pub fn failed() -> u64 {
    state().as_ref().map_or(0, |s| s.failed)
}

/// Writes, syncs, and truncations of watched files since [`arm`].
pub fn ops() -> u64 {
    state().as_ref().map_or(0, |s| s.ops)
}

/// Whether the cut happened.
pub fn is_dead() -> bool {
    state().as_ref().is_some_and(|s| s.dead)
}

/// Apply the power cut to the files: every watched file goes back to its last synced image,
/// then keeps some of the work after it. `seed` picks the mode and the sectors. Call it after
/// every connection is closed. The shared-memory files go too (SQLite rebuilds the index from
/// the log). The shim is armed again, with no cut, for the check that follows.
pub fn power_cut(seed: u64) -> Result<Cut, String> {
    let mut rng = crate::Rng::new(seed ^ 0x9e37_79b9_7f4a_7c15);
    let files = {
        let mut s = state();
        let st = s.as_mut().ok_or("power_cut before install")?;
        st.dead = false;
        st.cut_at = None;
        st.fail = None;
        st.fail_syncs = None;
        (std::mem::take(&mut st.files), std::mem::take(&mut st.lost))
    };
    let (files, lost) = files;
    let mode = rng.below(4);
    let mut cut = Cut {
        mode: ["drop all", "keep all", "random sectors", "prefix"][mode as usize],
        unsynced: 0,
        kept: 0,
        dropped: 0,
        forgotten: 0,
    };
    for (path, un) in files {
        cut.unsynced += un.ops.len();
        let io = |e: std::io::Error| format!("{path}: {e}");
        if !Path::new(&path).exists() {
            continue;
        }
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(io)?;
        // back to the last synced image
        for op in un.ops.iter().rev() {
            match op {
                Op::Write { off, pre, .. } => {
                    f.seek(SeekFrom::Start(*off)).map_err(io)?;
                    f.write_all(pre).map_err(io)?;
                }
                Op::Truncate { to, tail } => {
                    f.seek(SeekFrom::Start(*to)).map_err(io)?;
                    f.write_all(tail).map_err(io)?;
                }
            }
        }
        f.set_len(un.size_before).map_err(io)?;
        // the pieces, in the order they were written: a sector of a write, or a truncation
        enum Piece<'a> {
            Sector(u64, &'a [u8]),
            Truncate(u64),
        }
        let mut pieces = Vec::new();
        for op in &un.ops {
            match op {
                Op::Write { off, data, .. } => {
                    let (mut at, end) = (*off, *off + data.len() as u64);
                    while at < end {
                        let next = ((at / SECTOR) + 1) * SECTOR;
                        let stop = next.min(end);
                        pieces.push(Piece::Sector(
                            at,
                            &data[(at - off) as usize..(stop - off) as usize],
                        ));
                        at = stop;
                    }
                }
                Op::Truncate { to, .. } => pieces.push(Piece::Truncate(*to)),
            }
        }
        let prefix = if pieces.is_empty() {
            0
        } else {
            rng.below(pieces.len() as u64 + 1) as usize
        };
        for (i, piece) in pieces.iter().enumerate() {
            let keep = match mode {
                0 => false,
                1 => true,
                2 => rng.below(2) == 0,
                _ => i < prefix,
            };
            if !keep {
                cut.dropped += 1;
                continue;
            }
            cut.kept += 1;
            match piece {
                Piece::Sector(off, data) => {
                    f.seek(SeekFrom::Start(*off)).map_err(io)?;
                    f.write_all(data).map_err(io)?;
                }
                Piece::Truncate(to) => f.set_len(*to).map_err(io)?,
            }
        }
        f.sync_all().map_err(io)?;
        // the shared-memory index does not survive a power cut
        let _ = std::fs::remove_file(format!("{path}-shm"));
    }
    // the writes of a failed sync never reached the disk: back to the bytes they replaced, unless
    // a later write made those bytes something else
    for (path, off, data, pre) in lost.iter().rev() {
        let io = |e: std::io::Error| format!("{path}: {e}");
        if !Path::new(path).exists() {
            continue;
        }
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(io)?;
        let mut now = vec![0u8; data.len()];
        f.seek(SeekFrom::Start(*off)).map_err(io)?;
        let read = std::io::Read::read(&mut f, &mut now).map_err(io)?;
        if read == data.len() && now == *data {
            f.seek(SeekFrom::Start(*off)).map_err(io)?;
            f.write_all(pre).map_err(io)?;
            f.sync_all().map_err(io)?;
            cut.forgotten += 1;
        }
    }
    Ok(cut)
}

// ---------------------------------------------------------------------------------------------
// the VFS: everything passes through to the default one, and the writes of the database file and
// the log are recorded

fn round8(n: usize) -> usize {
    n.div_ceil(8) * 8
}

/// The file of this VFS: the SQLite header, the name when watched (null when not), then, at the
/// next multiple of 8, the file of the default VFS.
#[repr(C)]
struct Shim {
    base: ffi::sqlite3_file,
    watched: *mut String,
}

unsafe fn real(f: *mut ffi::sqlite3_file) -> *mut ffi::sqlite3_file {
    unsafe { f.cast::<u8>().add(round8(size_of::<Shim>())).cast() }
}

unsafe fn base_vfs(v: *mut ffi::sqlite3_vfs) -> *mut ffi::sqlite3_vfs {
    unsafe { (*v).pAppData.cast() }
}

unsafe fn watched<'a>(f: *mut ffi::sqlite3_file) -> Option<&'a str> {
    let w = unsafe { (*f.cast::<Shim>()).watched };
    if w.is_null() {
        None
    } else {
        Some(unsafe { &*w }.as_str())
    }
}

static METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 2,
    xClose: Some(f_close),
    xRead: Some(f_read),
    xWrite: Some(f_write),
    xTruncate: Some(f_truncate),
    xSync: Some(f_sync),
    xFileSize: Some(f_file_size),
    xLock: Some(f_lock),
    xUnlock: Some(f_unlock),
    xCheckReservedLock: Some(f_check_reserved_lock),
    xFileControl: Some(f_file_control),
    xSectorSize: Some(f_sector_size),
    xDeviceCharacteristics: Some(f_device_characteristics),
    xShmMap: Some(f_shm_map),
    xShmLock: Some(f_shm_lock),
    xShmBarrier: Some(f_shm_barrier),
    xShmUnmap: Some(f_shm_unmap),
    xFetch: None,
    xUnfetch: None,
};

/// The one name of an existing file. Connections of one process may spell its path in two ways
/// (on Windows `C:\RUNNER~1\x` and `\\?\C:\runneradmin\x`), and a sync through one of them flushes
/// the writes of all.
unsafe fn one_name(name: *const c_char) -> String {
    let given = unsafe { CStr::from_ptr(name) }.to_string_lossy();
    std::fs::canonicalize(&*given)
        .map_or_else(|_| given.to_string(), |p| p.to_string_lossy().into_owned())
}

unsafe extern "C" fn v_open(
    v: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    unsafe {
        let b = base_vfs(v);
        let shim = file.cast::<Shim>();
        (*shim).base.pMethods = std::ptr::null();
        (*shim).watched = std::ptr::null_mut();
        let rc = ((*b).xOpen.unwrap())(b, name, real(file), flags, out_flags);
        if rc != ffi::SQLITE_OK {
            return rc;
        }
        if !name.is_null() && flags & (ffi::SQLITE_OPEN_MAIN_DB | ffi::SQLITE_OPEN_WAL) != 0 {
            let n = one_name(name);
            (*shim).watched = Box::into_raw(Box::new(n));
        }
        (*shim).base.pMethods = &METHODS;
        ffi::SQLITE_OK
    }
}

unsafe extern "C" fn v_delete(v: *mut ffi::sqlite3_vfs, name: *const c_char, sync: c_int) -> c_int {
    unsafe {
        let b = base_vfs(v);
        let path = one_name(name);
        if let Some(st) = state().as_mut() {
            if st.dead {
                return ffi::SQLITE_IOERR_DELETE;
            }
            st.files.remove(&path);
        }
        ((*b).xDelete.unwrap())(b, name, sync)
    }
}

unsafe extern "C" fn v_access(
    v: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    unsafe {
        let b = base_vfs(v);
        ((*b).xAccess.unwrap())(b, name, flags, out)
    }
}

unsafe extern "C" fn v_full_pathname(
    v: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    n: c_int,
    out: *mut c_char,
) -> c_int {
    unsafe {
        let b = base_vfs(v);
        ((*b).xFullPathname.unwrap())(b, name, n, out)
    }
}

unsafe extern "C" fn v_dl_open(v: *mut ffi::sqlite3_vfs, name: *const c_char) -> *mut c_void {
    unsafe {
        let b = base_vfs(v);
        ((*b).xDlOpen.unwrap())(b, name)
    }
}

unsafe extern "C" fn v_dl_error(v: *mut ffi::sqlite3_vfs, n: c_int, msg: *mut c_char) {
    unsafe {
        let b = base_vfs(v);
        ((*b).xDlError.unwrap())(b, n, msg)
    }
}

unsafe extern "C" fn v_dl_sym(
    v: *mut ffi::sqlite3_vfs,
    handle: *mut c_void,
    sym: *const c_char,
) -> Option<unsafe extern "C" fn(*mut ffi::sqlite3_vfs, *mut c_void, *const c_char)> {
    unsafe {
        let b = base_vfs(v);
        ((*b).xDlSym.unwrap())(b, handle, sym)
    }
}

unsafe extern "C" fn v_dl_close(v: *mut ffi::sqlite3_vfs, handle: *mut c_void) {
    unsafe {
        let b = base_vfs(v);
        ((*b).xDlClose.unwrap())(b, handle)
    }
}

unsafe extern "C" fn v_randomness(v: *mut ffi::sqlite3_vfs, n: c_int, out: *mut c_char) -> c_int {
    unsafe {
        let b = base_vfs(v);
        ((*b).xRandomness.unwrap())(b, n, out)
    }
}

unsafe extern "C" fn v_sleep(v: *mut ffi::sqlite3_vfs, us: c_int) -> c_int {
    unsafe {
        let b = base_vfs(v);
        ((*b).xSleep.unwrap())(b, us)
    }
}

unsafe extern "C" fn v_current_time(v: *mut ffi::sqlite3_vfs, out: *mut f64) -> c_int {
    unsafe {
        let b = base_vfs(v);
        ((*b).xCurrentTime.unwrap())(b, out)
    }
}

unsafe extern "C" fn v_get_last_error(
    v: *mut ffi::sqlite3_vfs,
    n: c_int,
    out: *mut c_char,
) -> c_int {
    unsafe {
        let b = base_vfs(v);
        ((*b).xGetLastError.unwrap())(b, n, out)
    }
}

unsafe extern "C" fn v_current_time_int64(v: *mut ffi::sqlite3_vfs, out: *mut i64) -> c_int {
    unsafe {
        let b = base_vfs(v);
        ((*b).xCurrentTimeInt64.unwrap())(b, out)
    }
}

unsafe extern "C" fn f_close(f: *mut ffi::sqlite3_file) -> c_int {
    unsafe {
        let r = real(f);
        let rc = match (*r).pMethods.as_ref().and_then(|m| m.xClose) {
            Some(close) => close(r),
            None => ffi::SQLITE_OK,
        };
        let shim = f.cast::<Shim>();
        if !(*shim).watched.is_null() {
            drop(Box::from_raw((*shim).watched));
            (*shim).watched = std::ptr::null_mut();
        }
        rc
    }
}

unsafe fn rm(f: *mut ffi::sqlite3_file) -> &'static ffi::sqlite3_io_methods {
    unsafe { &*(*real(f)).pMethods }
}

unsafe extern "C" fn f_read(
    f: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    n: c_int,
    off: i64,
) -> c_int {
    unsafe {
        if watched(f).is_some()
            && let Some(st) = state().as_mut()
            && !st.dead
        {
            st.reads += 1;
            if let Some((at, count)) = st.fail_reads
                && st.reads >= at
                && st.reads < at + count
            {
                st.reads_failed += 1;
                return ffi::SQLITE_IOERR_READ;
            }
        }
        (rm(f).xRead.unwrap())(real(f), buf, n, off)
    }
}

/// The size of the file now, through the default VFS.
unsafe fn size_of_file(f: *mut ffi::sqlite3_file) -> u64 {
    let mut size = 0i64;
    unsafe { (rm(f).xFileSize.unwrap())(real(f), &mut size) };
    size.max(0) as u64
}

/// The bytes now in `[off, off + n)` of the file, as far as the file reaches.
unsafe fn bytes_at(f: *mut ffi::sqlite3_file, off: u64, n: u64) -> Vec<u8> {
    let size = unsafe { size_of_file(f) };
    let len = n.min(size.saturating_sub(off)) as usize;
    let mut buf = vec![0u8; len];
    if len > 0 {
        unsafe {
            (rm(f).xRead.unwrap())(real(f), buf.as_mut_ptr().cast(), len as c_int, off as i64)
        };
    }
    buf
}

enum Verdict {
    Go,
    /// The cut is now or was before: the change does not happen.
    Cut,
    /// An injected I/O error.
    Fail(Fail),
}

/// Count one change to a watched file and say whether it happens.
fn count(st: &mut State) -> Verdict {
    if st.dead {
        return Verdict::Cut;
    }
    st.ops += 1;
    if st.cut_at == Some(st.ops) {
        st.dead = true;
        return Verdict::Cut;
    }
    match st.fail {
        Some(f) if st.ops >= f.at && st.ops < f.at + f.count => {
            st.failed += 1;
            Verdict::Fail(f)
        }
        _ => Verdict::Go,
    }
}

unsafe extern "C" fn f_write(
    f: *mut ffi::sqlite3_file,
    buf: *const c_void,
    n: c_int,
    off: i64,
) -> c_int {
    unsafe {
        let Some(path) = watched(f) else {
            return (rm(f).xWrite.unwrap())(real(f), buf, n, off);
        };
        let mut s = state();
        let Some(st) = s.as_mut() else {
            return (rm(f).xWrite.unwrap())(real(f), buf, n, off);
        };
        // the bytes that get written: all, the first half of a failing write, or none
        let (n, failing) = match count(st) {
            Verdict::Go => (n, false),
            Verdict::Cut => return ffi::SQLITE_IOERR_WRITE,
            Verdict::Fail(f) if f.partial && n >= 2 => (n / 2, true),
            Verdict::Fail(_) => return ffi::SQLITE_IOERR_WRITE,
        };
        let (o, len) = (off as u64, n as u64);
        let before = size_of_file(f);
        let mut pre = bytes_at(f, o, len);
        // a page that a failed sync dropped is dirty again with this write: the disk still holds
        // its old bytes, which this write replaces, and the page is flushed whole by the next
        // sync (a write over part of it makes the whole entry current)
        st.lost.retain(|(p, lo, ld, lpre)| {
            let (a, b) = (*lo.max(&o), (lo + ld.len() as u64).min(o + len));
            if p != path || a >= b {
                return true;
            }
            for i in a..b {
                if let Some(x) = pre.get_mut((i - o) as usize) {
                    *x = lpre[(i - lo) as usize];
                }
            }
            false
        });
        let rc = (rm(f).xWrite.unwrap())(real(f), buf, n, off);
        if rc == ffi::SQLITE_OK {
            let data = std::slice::from_raw_parts(buf.cast::<u8>(), n as usize).to_vec();
            let un = st.files.entry(path.to_string()).or_default();
            if un.ops.is_empty() {
                un.size_before = before;
            }
            un.ops.push(Op::Write { off: o, data, pre });
        }
        if failing {
            return ffi::SQLITE_IOERR_WRITE;
        }
        rc
    }
}

unsafe extern "C" fn f_truncate(f: *mut ffi::sqlite3_file, size: i64) -> c_int {
    unsafe {
        let Some(path) = watched(f) else {
            return (rm(f).xTruncate.unwrap())(real(f), size);
        };
        let mut s = state();
        let Some(st) = s.as_mut() else {
            return (rm(f).xTruncate.unwrap())(real(f), size);
        };
        if !matches!(count(st), Verdict::Go) {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        let to = size as u64;
        let before = size_of_file(f);
        let tail = bytes_at(f, to, before.saturating_sub(to));
        let rc = (rm(f).xTruncate.unwrap())(real(f), size);
        if rc == ffi::SQLITE_OK {
            let un = st.files.entry(path.to_string()).or_default();
            if un.ops.is_empty() {
                un.size_before = before;
            }
            un.ops.push(Op::Truncate { to, tail });
        }
        rc
    }
}

/// The writes since the last sync of `path` stay in the page cache and never reach the disk.
fn forget_pending(st: &mut State, path: &str) {
    if let Some(un) = st.files.remove(path) {
        for op in un.ops {
            if let Op::Write { off, data, mut pre } = op {
                // past the old end of the file the disk holds zeros
                pre.resize(data.len(), 0);
                st.lost.push((path.to_string(), off, data, pre));
            }
        }
    }
}

unsafe extern "C" fn f_sync(f: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    unsafe {
        let Some(path) = watched(f) else {
            return (rm(f).xSync.unwrap())(real(f), flags);
        };
        let mut s = state();
        let Some(st) = s.as_mut() else {
            return (rm(f).xSync.unwrap())(real(f), flags);
        };
        match count(st) {
            Verdict::Go => {}
            Verdict::Fail(_) if st.forget => {
                forget_pending(st, path);
                return ffi::SQLITE_IOERR_FSYNC;
            }
            _ => return ffi::SQLITE_IOERR_FSYNC,
        }
        st.syncs += 1;
        if let Some((at, n)) = st.fail_syncs
            && st.syncs >= at
            && st.syncs < at + n
        {
            st.syncs_failed += 1;
            if st.forget {
                forget_pending(st, path);
            }
            return ffi::SQLITE_IOERR_FSYNC;
        }
        if st.lying {
            return ffi::SQLITE_OK;
        }
        let rc = (rm(f).xSync.unwrap())(real(f), flags);
        if rc == ffi::SQLITE_OK {
            st.files.remove(path);
        }
        rc
    }
}

unsafe extern "C" fn f_file_size(f: *mut ffi::sqlite3_file, out: *mut i64) -> c_int {
    unsafe { (rm(f).xFileSize.unwrap())(real(f), out) }
}

unsafe extern "C" fn f_lock(f: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    unsafe { (rm(f).xLock.unwrap())(real(f), level) }
}

unsafe extern "C" fn f_unlock(f: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    unsafe { (rm(f).xUnlock.unwrap())(real(f), level) }
}

unsafe extern "C" fn f_check_reserved_lock(f: *mut ffi::sqlite3_file, out: *mut c_int) -> c_int {
    unsafe { (rm(f).xCheckReservedLock.unwrap())(real(f), out) }
}

unsafe extern "C" fn f_file_control(
    f: *mut ffi::sqlite3_file,
    op: c_int,
    arg: *mut c_void,
) -> c_int {
    unsafe { (rm(f).xFileControl.unwrap())(real(f), op, arg) }
}

unsafe extern "C" fn f_sector_size(f: *mut ffi::sqlite3_file) -> c_int {
    unsafe { (rm(f).xSectorSize.unwrap())(real(f)) }
}

unsafe extern "C" fn f_device_characteristics(f: *mut ffi::sqlite3_file) -> c_int {
    unsafe { (rm(f).xDeviceCharacteristics.unwrap())(real(f)) }
}

unsafe extern "C" fn f_shm_map(
    f: *mut ffi::sqlite3_file,
    page: c_int,
    size: c_int,
    extend: c_int,
    out: *mut *mut c_void,
) -> c_int {
    unsafe { (rm(f).xShmMap.unwrap())(real(f), page, size, extend, out) }
}

unsafe extern "C" fn f_shm_lock(
    f: *mut ffi::sqlite3_file,
    off: c_int,
    n: c_int,
    flags: c_int,
) -> c_int {
    unsafe { (rm(f).xShmLock.unwrap())(real(f), off, n, flags) }
}

unsafe extern "C" fn f_shm_barrier(f: *mut ffi::sqlite3_file) {
    unsafe { (rm(f).xShmBarrier.unwrap())(real(f)) }
}

unsafe extern "C" fn f_shm_unmap(f: *mut ffi::sqlite3_file, delete: c_int) -> c_int {
    unsafe { (rm(f).xShmUnmap.unwrap())(real(f), delete) }
}
