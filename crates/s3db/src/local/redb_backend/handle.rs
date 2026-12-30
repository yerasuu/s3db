//! The open database of a [`super::RedbBackend`], and opening it again after a failure.
//!
//! Once a read, write, resize or sync of its file fails, `redb` answers nothing more until the
//! database is closed and opened: only then does it find out what the file holds. So a job that
//! ends in an error tries whether the database still works, and if it doesn't, the next call
//! closes it and opens it again.
//!
//! Every job holds a [`Lease`] until it ends, also if nobody waits for it any more, and closing
//! needs them all back. So the locks last as long as whatever may still write, and the file is
//! never open twice from here.
//!
//! What a database opened again shows is on disk, a commit that failed halfway included: `redb`
//! writes its header anew and syncs it before it answers.

use super::{FilesData, open_database};
use crate::blocking;
use crate::error::ErrorKind;
use crate::local::DB_FILENAME;
use crate::local::shared_database::SharedDatabase;
use anyhow::{Context, Result};
use redb::{Database, TransactionError};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

#[derive(Debug)]
pub(super) struct Handle {
    root: PathBuf,
    cache_bytes: usize,
    slot: Arc<RwLock<Slot>>,
}

#[derive(Debug, Default)]
struct Slot {
    opened: Option<Opened>,
    /// The file that was open the first time.
    file: Option<FileId>,
}

#[derive(Debug)]
pub(super) struct Opened {
    pub(super) db: SharedDatabase,
    /// Whether the file system syncs directories. Where it doesn't, the name of the database
    /// may never have got to disk, and no commit can be confirmed. Reading it is fine.
    pub(super) takes_writes: bool,
    pub(super) failed: AtomicBool,
}

/// The device and number of its inode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileId(u64, u64);

impl FileId {
    fn of(path: &Path) -> std::io::Result<Self> {
        std::fs::metadata(path).map(|found| FileId(found.dev(), found.ino()))
    }
}

impl Handle {
    pub(super) fn new(root: PathBuf, cache_bytes: usize) -> Self {
        Handle {
            root,
            cache_bytes,
            slot: Arc::default(),
        }
    }

    pub(super) fn root(&self) -> &Path {
        &self.root
    }

    pub(super) async fn lease(&self, files_data: FilesData) -> Result<Lease> {
        let slot = Arc::clone(&self.slot).read_owned().await;
        if slot.works() {
            return Lease::of(slot);
        }
        drop(slot);
        let mut slot = Arc::clone(&self.slot).write_owned().await;
        // Unless another call did it while this one waited.
        if !slot.works() {
            let (root, cache_bytes) = (self.root.clone(), self.cache_bytes);
            // The job has the slot, so it isn't opened again beside a call that was given up.
            slot = blocking::run(move || slot.open(&root, cache_bytes, files_data).map(|()| slot))
                .await
                .context("redb open task panicked")??;
        }
        Lease::of(slot.downgrade())
    }
}

impl Slot {
    fn works(&self) -> bool {
        self.opened
            .as_ref()
            .is_some_and(|opened| !opened.failed.load(Ordering::Acquire))
    }

    fn open(&mut self, root: &Path, cache_bytes: usize, files_data: FilesData) -> Result<()> {
        let path = root.join(DB_FILENAME);
        let reopens = self.opened.take().is_some();
        if let Some(file) = self.file {
            ensure_same(file, &path)?;
        }
        let opened = open_database(root, cache_bytes, files_data)?;
        self.file = Some(FileId::of(&path).with_context(|| format!("looking at {}", path.display()))?);
        self.opened = Some(opened);
        if reopens {
            tracing::warn!(target: "s3db::local::redb", "opened the database again, after a read or write of its file failed");
        }
        Ok(())
    }
}

/// With its disk gone, a new and empty database would be created in the directory that the disk
/// was mounted on, and pass for the bucket.
fn ensure_same(file: FileId, path: &Path) -> Result<()> {
    let found = match FileId::of(path) {
        Ok(found) => Some(found),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e).with_context(|| format!("looking at {}", path.display())),
    };
    if found == Some(file) {
        return Ok(());
    }
    Err(ErrorKind::Config.tag(anyhow::anyhow!(
        "{} is gone or is another file than the one that was open until a read or write of it failed: put it back, \
         or make a new backend to use what is there now",
        path.display()
    )))
}

/// The database, open for as long as this is held.
pub(super) struct Lease(OwnedRwLockReadGuard<Slot, Opened>);

impl Lease {
    fn of(slot: OwnedRwLockReadGuard<Slot>) -> Result<Self> {
        OwnedRwLockReadGuard::try_map(slot, |slot| slot.opened.as_ref())
            .map(Lease)
            .map_err(|_| anyhow::anyhow!("the redb database isn't open"))
    }

    pub(super) fn takes_writes(&self) -> bool {
        self.0.takes_writes
    }

    /// Runs `work` where it may block. It goes on to its end if this future is dropped.
    pub(super) async fn run<T: Send + 'static>(
        self,
        work: impl FnOnce(&Database) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        blocking::run(move || {
            let done = work(&self.0.db);
            if let Err(error) = &done
                && matches!(ErrorKind::of(error), ErrorKind::Other | ErrorKind::Unconfirmed)
                && !works(&self.0.db)
            {
                self.0.failed.store(true, Ordering::Release);
            }
            done
        })
        .await
        // What it was doing isn't known.
        .map_err(|e| ErrorKind::Unconfirmed.context(e, "redb task panicked"))?
    }
}

impl Drop for Lease {
    /// What a panic leaves locked in the database stays so until it is opened again.
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.failed.store(true, Ordering::Release);
        }
    }
}

/// Whether `db` still takes transactions. It asks instead of going by the error, which can be of
/// a page that is damaged: opening the file again wouldn't mend that, and reads it whole.
fn works(db: &Database) -> bool {
    matches!(db.try_begin_write(), Ok(_) | Err(TransactionError::WouldBlock))
}
