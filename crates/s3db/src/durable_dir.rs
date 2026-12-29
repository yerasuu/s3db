//! Directories that are still there after a power loss.
//!
//! The fsync of a file says nothing about its name, nor that of a directory about its own:
//! each is an entry of the directory above, which has to be synced too. Without that a
//! write that was acknowledged can go with the whole directory it is in.
//!
//! Some file systems, SMB shares among them, refuse to sync a directory. What this process
//! creates there fails, but what it finds may have been there for years, so that only gets
//! a warning. One that takes the sync and does nothing can't be told from the others.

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
/// one that a bucket is mounted in. One that can't be read is left alone as well: here
/// nothing is created without a sync.
pub(crate) fn sync_found(dir: &Path) -> io::Result<()> {
    match sync_if_possible(dir) {
        Err(e) if e.kind() == ErrorKind::PermissionDenied => Ok(()),
        synced => synced,
    }
}

/// [`sync_dir`], except that a file system which syncs no directory only gets a warning.
pub(crate) fn sync_if_possible(dir: &Path) -> io::Result<()> {
    match sync_dir(dir) {
        // Nothing is waiting to be written there.
        Err(e) if e.kind() == ErrorKind::ReadOnlyFilesystem => Ok(()),
        Err(e) if matches!(e.kind(), ErrorKind::InvalidInput | ErrorKind::Unsupported) => {
            // Its path can have the parts of a key in it, see `redact`.
            tracing::debug!(target: "s3db::detail", dir = %dir.display(), "the directory of the next warning");
            tracing::warn!(
                target: "s3db::durable_dir",
                cause = %e.kind(),
                "the file system refuses to sync a directory that is in use: a power loss can take files away that \
                 were created there, even after their write was confirmed. Move the data to a local file system such \
                 as ext4, XFS or Btrfs. The debug log of `s3db::detail` has the path"
            );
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
