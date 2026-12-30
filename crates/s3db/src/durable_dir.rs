//! Directories that are still there after a power loss.
//!
//! The fsync of a file says nothing about its name, nor that of a directory about its own:
//! each is an entry of the directory above, which has to be synced too. Without that a
//! write that was acknowledged can go with the whole directory it is in.
//!
//! Some file systems, SMB shares among them, refuse to sync a directory. No write can be
//! confirmed there, so whoever is about to make one asks [`require_sync`] first, while there
//! is nothing to undo yet. What is there already can still be read, with a warning. One that
//! takes the sync and does nothing can't be told from the others.

use crate::backend::permanent;
use crate::error::ErrorKind as Class;
use anyhow::Result;
use std::collections::HashSet;
use std::fs::{DirBuilder, File};
use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::{Mutex, PoisonError};

/// Fails, for good, if the file system that `dir` is in, or would be created in, refuses to
/// sync directories. Any other trouble is left for the write itself to find.
pub(crate) fn require_sync(dir: &Path) -> Result<()> {
    SyncingFileSystems::default().require(dir)
}

/// The file systems that were seen to sync a directory, by device: asking costs an fsync, and
/// one answer goes for all the directories of each.
#[derive(Debug, Default)]
pub(crate) struct SyncingFileSystems(Mutex<HashSet<u64>>);

impl SyncingFileSystems {
    /// [`require_sync`], once for each file system.
    pub(crate) fn require(&self, dir: &Path) -> Result<()> {
        let found = dir.ancestors().map(or_current).find_map(|dir| {
            let found = std::fs::metadata(dir).ok().filter(std::fs::Metadata::is_dir)?;
            Some((dir, device_of(&found)))
        });
        let Some((dir, device)) = found else {
            return Ok(());
        };
        // Not held during the sync, which can take long: at worst it is done twice.
        if self.0.lock().unwrap_or_else(PoisonError::into_inner).contains(&device) {
            return Ok(());
        }
        match sync_dir(dir) {
            Ok(()) => {
                self.0.lock().unwrap_or_else(PoisonError::into_inner).insert(device);
                Ok(())
            }
            Err(e) if is_unsyncable(&e) => Err(refusal(dir)),
            Err(_) => Ok(()),
        }
    }
}

#[cfg(unix)]
fn device_of(found: &std::fs::Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::dev(found)
}

/// All the same one, as [`sync_dir`] never fails here.
#[cfg(not(unix))]
fn device_of(_found: &std::fs::Metadata) -> u64 {
    0
}

/// What a write ends in where [`require_sync`] fails. `Config`, and not refused by the store:
/// moving the directory mends it, so what is queued for it must be kept.
pub(crate) fn refusal(dir: &Path) -> anyhow::Error {
    Class::Config.tag(permanent(anyhow::anyhow!(
        "the file system of {} refuses to sync a directory, so a power loss could take away what is written \
         there: nothing was written. Move the data to a local file system such as ext4, XFS or Btrfs; what is \
         there can still be read",
        dir.display()
    )))
}

fn is_unsyncable(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::InvalidInput | ErrorKind::Unsupported)
}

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

/// [`sync_dir`], except that a file system which syncs no directory only gets a warning. For
/// reads, and for the directory above one that is on another file system.
pub(crate) fn sync_if_possible(dir: &Path) -> io::Result<()> {
    match sync_dir(dir) {
        // Nothing is waiting to be written there.
        Err(e) if e.kind() == ErrorKind::ReadOnlyFilesystem => Ok(()),
        Err(e) if is_unsyncable(&e) => {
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
