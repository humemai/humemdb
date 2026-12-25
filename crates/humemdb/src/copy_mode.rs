//! Who may read the copy. It holds the database's rows, and DuckDB creates its files (the copy, its logs, its
//! temporary folder) with what the umask leaves of `0666`, again after each checkpoint, so their modes cannot be set
//! before the first row is in them. Instead there is a copy only where a file that this process creates is readable
//! by no one who cannot read the database. SQLite gives its own `-wal` and `-shm` the database's mode.
//!
//! On Windows a file takes the rights of its folder, as SQLite's files do, and there is nothing to check.

use std::path::Path;

/// How a refusal begins.
pub(crate) const REFUSED: &str = "there is no analytical copy";

/// Whether this process may keep a copy.
#[derive(Debug, Clone, PartialEq)]
// Windows has only the first of these
#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) enum Verdict {
    Allowed,
    /// A file that it creates would be readable by more users than the database.
    Refused(String),
    /// It could not be looked up this time: the copy is left unused, and as it is.
    Unknown(String),
}

/// What a verdict holds for: the database's mode and group. `None` when the file cannot be looked at.
#[cfg(unix)]
pub(crate) fn key(file: &Path) -> Option<(u32, u32)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(file).ok().map(|m| (m.mode(), m.gid()))
}

/// Whether the mode that [`key`] gave lets everyone read the database: then no copy of it has more readers.
pub(crate) fn everyone_reads(key: Option<(u32, u32)>) -> bool {
    key.is_some_and(|(mode, _)| mode & 0o044 == 0o044)
}

#[cfg(unix)]
pub(crate) fn verdict(file: &Path, copy: &Path) -> Verdict {
    use std::os::unix::fs::OpenOptionsExt;
    use std::sync::atomic::{AtomicU64, Ordering};

    let unknown = |e: std::io::Error| {
        Verdict::Unknown(format!(
            "{REFUSED} this time: the permissions of a new file beside {} cannot be compared with its own: {e}",
            file.display()
        ))
    };
    let database = match std::fs::metadata(file) {
        Ok(m) => m,
        Err(e) => return unknown(e),
    };
    if readable_by_all(&database) {
        return Verdict::Allowed;
    }
    // what the umask and the folder leave of a new file is learned from one, which holds nothing
    static NEXT: AtomicU64 = AtomicU64::new(0);
    loop {
        let mut probe = copy.as_os_str().to_owned();
        probe.push(format!(
            ".mode-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let probe = Path::new(&probe);
        let made = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o666)
            .open(probe);
        let new = match made {
            Ok(f) => f.metadata(),
            // left by a killed process that had this process's number: the next name
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return unknown(e),
        };
        let _ = std::fs::remove_file(probe);
        return match new {
            Ok(new) if !wider(&new, &database) => Verdict::Allowed,
            Ok(_) => Verdict::Refused(format!(
                "{REFUSED}: a new file here would have wider permissions than the database {}, and the copy \
                 holds its rows",
                file.display()
            )),
            Err(e) => unknown(e),
        };
    }
}

/// Whether one of `paths` is there and readable by someone who cannot read `file`: left by a process with another
/// umask, or from before the database's permissions were narrowed.
#[cfg(unix)]
pub(crate) fn any_wider(file: &Path, paths: &[std::path::PathBuf]) -> bool {
    std::fs::metadata(file).is_ok_and(|database| {
        !readable_by_all(&database)
            && paths
                .iter()
                .any(|p| std::fs::metadata(p).is_ok_and(|m| wider(&m, &database)))
    })
}

#[cfg(unix)]
fn readable_by_all(database: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    database.mode() & 0o044 == 0o044
}

/// Whether someone can read `other` who cannot read `database`, by their mode bits and groups (POSIX ACLs are not
/// read, as SQLite does not for its own files). With two different groups, only a database that everyone can read
/// allows a group or others to read the other file.
#[cfg(unix)]
fn wider(other: &std::fs::Metadata, database: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    let (new, of) = (other.mode(), database.mode());
    if other.gid() != database.gid() {
        return new & 0o044 != 0;
    }
    (new & 0o004 != 0 && of & 0o044 != 0o044) || (new & 0o040 != 0 && of & 0o040 == 0)
}

#[cfg(not(unix))]
pub(crate) fn key(_file: &Path) -> Option<(u32, u32)> {
    // no look at the file: its folder's rights decide, as for SQLite's files
    Some((0o444, 0))
}

#[cfg(not(unix))]
pub(crate) fn verdict(_file: &Path, _copy: &Path) -> Verdict {
    Verdict::Allowed
}

#[cfg(not(unix))]
pub(crate) fn any_wider(_file: &Path, _paths: &[std::path::PathBuf]) -> bool {
    false
}
