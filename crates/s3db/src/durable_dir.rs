//! Directories that are still there after a power loss.
//!
//! The fsync of a file says nothing about its name, nor that of a directory about its own:
//! each is an entry of the directory above, which has to be synced too. Without that a
//! write that was acknowledged can go with the whole directory it is in.

use std::fs::{DirBuilder, File};
use std::io::{self, ErrorKind};
use std::path::Path;

/// Creates `dir` and its missing parents with `builder` (not a recursive one), and makes
/// their names durable, that of `dir` also if it was there already.
///
/// One by one from the top, each synced before the next is created. So of the directories
/// that a process which died here left, only the last can lack its sync, and whoever finds
/// that one makes up for it.
pub(crate) fn create_dir(dir: &Path, builder: &DirBuilder) -> io::Result<()> {
    let is_missing = |dir: &&Path| !dir.as_os_str().is_empty() && !dir.is_dir();
    let missing: Vec<&Path> = dir.ancestors().take_while(is_missing).collect();
    let top = missing.last().map_or(Some(dir), |first| first.parent());
    if let Some(found) = top {
        sync_found(parent_of(found))?;
    }
    for dir in missing.into_iter().rev() {
        match builder.create(dir) {
            Ok(()) => {}
            // Somebody else was faster, and may not have synced it yet.
            Err(e) if e.kind() == ErrorKind::AlreadyExists && dir.is_dir() => {}
            Err(e) => return Err(e),
        }
        if let Err(e) = sync_dir(parent_of(dir)) {
            // So that the next attempt fails as well, instead of finding a directory that
            // nobody could sync. One that is in use by now isn't empty and stays.
            let _ = std::fs::remove_dir(dir);
            return Err(e);
        }
    }
    Ok(())
}

/// Makes the names created, renamed and removed in `dir` so far durable.
#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(or_current(dir))?.sync_all()
}

/// Only Unix can open a directory to sync it.
#[cfg(not(unix))]
pub(crate) fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

/// [`sync_dir`] for a `dir` whose entries this process may have nothing to do with, as the
/// one that a bucket is mounted in. One that can't be read, or is on a file system that
/// syncs no directory, is left alone: here nothing is created without a sync.
pub(crate) fn sync_found(dir: &Path) -> io::Result<()> {
    use ErrorKind::{InvalidInput, PermissionDenied, ReadOnlyFilesystem, Unsupported};
    match sync_dir(dir) {
        Err(e)
            if matches!(
                e.kind(),
                InvalidInput | PermissionDenied | ReadOnlyFilesystem | Unsupported
            ) =>
        {
            Ok(())
        }
        synced => synced,
    }
}

fn parent_of(dir: &Path) -> &Path {
    dir.parent().unwrap_or(dir)
}

fn or_current(dir: &Path) -> &Path {
    if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    }
}
