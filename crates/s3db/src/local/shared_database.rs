//! Opens a redb file so several processes can use it at once — a server and
//! the git hooks it starts — without letting in a version of redb that can't
//! tell the file is shared.
//!
//! `ConcurrencyMode::MultiWriter` coordinates through byte-range locks. redb
//! 4.2 and earlier (s3db up to 0.5.0) lock the file with an exclusive
//! `flock` instead, and on Linux the two kinds of lock don't see each other:
//! both processes would write, each over the other's commits, with no error.
//! So every process here also holds a shared `flock` for as long as it has
//! the file open. Shared ones coexist; one of ours and an old exclusive one
//! don't, whichever comes first.

use anyhow::{Context, Result, bail};
use redb::backends::FileBackend;
use redb::{ConcurrencyMode, Database, DatabaseError, StorageBackend, StorageError};
use std::fs::{File, TryLockError};
use std::ops::{Bound, Deref};
use std::path::Path;
use std::time::Duration;

/// One refusal doesn't prove there is a process that keeps the file to itself:
/// an exclusive open by redb 5 takes and drops an exclusive `flock` to look for
/// old versions, and a `files` backend looks into the file before each
/// operation.
const LOCK_ATTEMPTS: u32 = 20;
const LOCK_RETRY: Duration = Duration::from_millis(25);

/// A [`Database`] and the lock that keeps old versions out while it is open.
pub(super) struct SharedDatabase {
    // Declared first so it closes, and stops writing, before the lock goes.
    db: Database,
    _old_versions_out: Option<SharedFlock>,
}

impl std::fmt::Debug for SharedDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.db.fmt(f)
    }
}

impl Deref for SharedDatabase {
    type Target = Database;

    fn deref(&self) -> &Database {
        &self.db
    }
}

impl SharedDatabase {
    /// Opens the database at `path`, creating it if it's missing or empty.
    /// Blocks while another process is in a write transaction.
    pub(super) fn create(path: &Path) -> Result<Self> {
        let old_versions_out = SharedFlock::acquire(path)?;
        match open(path, ConcurrencyMode::MultiWriter) {
            Ok(db) => Ok(SharedDatabase {
                db,
                _old_versions_out: old_versions_out,
            }),
            // No byte-range locks on this platform or filesystem: one process
            // at a time, under the whole-file lock redb falls back to -- a
            // `flock` that ours would refuse.
            Err(DatabaseError::Storage(StorageError::Unsupported)) => {
                drop(old_versions_out);
                Ok(SharedDatabase {
                    db: open(path, ConcurrencyMode::ExclusiveWriter).map_err(explain)?,
                    _old_versions_out: None,
                })
            }
            Err(e) => Err(explain(e)),
        }
    }
}

fn open(path: &Path, mode: ConcurrencyMode) -> Result<Database, DatabaseError> {
    let mut builder = Database::builder();
    builder.set_concurrency_mode(mode);
    for _ in 1..LOCK_ATTEMPTS {
        match builder.create(path) {
            Err(DatabaseError::DatabaseAlreadyOpen) => std::thread::sleep(LOCK_RETRY),
            opened => return opened,
        }
    }
    builder.create(path)
}

fn explain(error: DatabaseError) -> anyhow::Error {
    let in_use = matches!(error, DatabaseError::DatabaseAlreadyOpen);
    let error = anyhow::Error::from(error);
    if in_use {
        error.context("another process has it open and can't share it; stop that process first")
    } else {
        error
    }
}

struct SharedFlock(File);

impl SharedFlock {
    /// `None` where the lock isn't needed, because an old version's `flock`
    /// already conflicts with redb's byte ranges. It would do harm there: it
    /// would conflict with our own writes too, and they would wait for it
    /// forever.
    fn acquire(path: &Path) -> Result<Option<Self>> {
        if !cfg!(target_os = "linux") {
            return Ok(None);
        }
        let dir = path.parent().context("a database file has a parent directory")?;
        if flock_conflicts_with_byte_ranges(dir)? {
            return Ok(None);
        }
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        for attempt in 1..=LOCK_ATTEMPTS {
            match file.try_lock_shared() {
                Ok(()) => return Ok(Some(SharedFlock(file))),
                Err(TryLockError::WouldBlock) if attempt < LOCK_ATTEMPTS => std::thread::sleep(LOCK_RETRY),
                Err(TryLockError::WouldBlock) => break,
                Err(TryLockError::Error(e)) => return Err(e).context("locking against older versions"),
            }
        }
        bail!("a process running an older version has it open and can't share it; stop that process first")
    }
}

impl Drop for SharedFlock {
    /// Closing the file isn't enough: a child forked but not yet `exec`ed has
    /// a copy of the descriptor, which would keep the lock.
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Whether `dir`'s filesystem implements `flock` as a byte-range lock over
/// the whole file, as NFS and SMB do. Tried on a scratch file, because on the
/// database itself another process's locks would look the same.
fn flock_conflicts_with_byte_ranges(dir: &Path) -> Result<bool> {
    let scratch = tempfile::NamedTempFile::new_in(dir).context("creating a file to test locks on")?;
    if let Err(TryLockError::Error(e)) = scratch.as_file().try_lock_shared() {
        return Err(e).context("testing locks");
    }
    let other_handle = FileBackend::new(scratch.reopen().context("reopening the lock test file")?);
    let first_byte = Bound::Included(0);
    match other_handle.query_lock_range(first_byte, first_byte) {
        Ok(conflicts) => Ok(conflicts),
        // `create` finds out the same about the database, and falls back.
        Err(redb::BackendError::Unsupported) => Ok(false),
        Err(e) => Err(e).context("testing locks"),
    }
}
