//! Which file a path names: the identity that a connection of the pool checks before it opens
//! the path again, so that a file that was deleted or replaced is never opened as a new database
//! under the old one.

use std::path::Path;

/// The file's volume and index: the device and inode on Unix, the volume serial number and file
/// index on Windows. Two hard links of one file have the same identity.
pub type FileId = (u64, u64);

/// The identity of the file at `path`, or `None` when no file is there (or the platform has no
/// such identity).
#[cfg(unix)]
pub fn file_identity(path: &Path) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

#[cfg(windows)]
pub fn file_identity(path: &Path) -> Option<FileId> {
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_FLAG_BACKUP_SEMANTICS, GetFileInformationByHandle,
    };
    // no access, every share mode: this only asks the file system who the file is
    let file = std::fs::OpenOptions::new()
        .access_mode(0)
        .share_mode(0x7)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
        .ok()?;
    // SAFETY: the handle is open for the whole call and the struct is plain data that the call
    // fills in.
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle().cast(), &mut info) };
    if ok == 0 {
        return None;
    }
    Some((
        u64::from(info.dwVolumeSerialNumber),
        (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    ))
}

#[cfg(not(any(unix, windows)))]
pub fn file_identity(_path: &Path) -> Option<FileId> {
    None
}

/// The error of a path whose file is not the one that is open.
pub fn replaced(path: &Path) -> crate::Error {
    crate::Error::Open(crate::Message::fix_from(
        format!(
            "{}: the file was replaced or deleted while a connection to it is open: close every \
         connection to it first, then connect again",
            path.display()
        ),
        "close every",
    ))
}
