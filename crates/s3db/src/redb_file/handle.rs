//! An open database, and opening it again after a failure.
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

use crate::blocking;
use crate::error::ErrorKind;
use anyhow::{Context, Result};
use redb::{Database, TransactionError};
use std::ops::Deref;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

/// `T` is the database with whatever is to be known of it while it is open.
#[derive(Debug)]
pub(crate) struct Handle<T> {
    slot: Arc<RwLock<Slot<T>>>,
}

#[derive(Debug)]
struct Slot<T> {
    opened: Option<Opened<T>>,
    /// Whether it ever was open.
    was_open: bool,
}

#[derive(Debug)]
struct Opened<T> {
    db: T,
    failed: AtomicBool,
}

impl<T> Default for Handle<T> {
    fn default() -> Self {
        Handle {
            slot: Arc::new(RwLock::new(Slot {
                opened: None,
                was_open: false,
            })),
        }
    }
}

impl<T: Deref<Target = Database> + Send + Sync + 'static> Handle<T> {
    pub(crate) fn opened(db: T) -> Self {
        Handle {
            slot: Arc::new(RwLock::new(Slot {
                opened: Some(Opened::new(db)),
                was_open: true,
            })),
        }
    }

    /// The database, opened with `open` if it isn't open or no longer works. What was open is
    /// closed by then.
    pub(crate) async fn lease(&self, open: impl FnOnce() -> Result<T> + Send + 'static) -> Result<Lease<T>> {
        let slot = Arc::clone(&self.slot).read_owned().await;
        if slot.works() {
            return Lease::of(slot);
        }
        drop(slot);
        let mut slot = Arc::clone(&self.slot).write_owned().await;
        // Unless another call did it while this one waited.
        if !slot.works() {
            // The job has the slot, so it isn't opened again beside a call that was given up.
            slot = blocking::run(move || slot.open(open).map(|()| slot))
                .await
                .context("redb open task panicked")??;
        }
        Lease::of(slot.downgrade())
    }

    /// Has the next [`Self::lease`] open it again, for a file that isn't to be trusted any more though it answers.
    pub(crate) async fn give_up(&self) {
        if let Some(opened) = &self.slot.read().await.opened {
            opened.failed.store(true, Ordering::Release);
        }
    }

    /// The database, for the last thing to be done with it. `None` if it isn't open, doesn't work,
    /// or a job that nobody waits for has it: that one closes it.
    pub(crate) fn into_working(self) -> Option<T> {
        let slot = Arc::try_unwrap(self.slot).ok()?.into_inner();
        if !slot.works() {
            return None;
        }
        Some(slot.opened?.db)
    }
}

impl<T> Opened<T> {
    fn new(db: T) -> Self {
        Opened {
            db,
            failed: AtomicBool::new(false),
        }
    }
}

impl<T> Slot<T> {
    fn works(&self) -> bool {
        self.opened
            .as_ref()
            .is_some_and(|opened| !opened.failed.load(Ordering::Acquire))
    }

    fn open(&mut self, open: impl FnOnce() -> Result<T>) -> Result<()> {
        drop(self.opened.take());
        self.opened = Some(Opened::new(open()?));
        if self.was_open {
            tracing::warn!(target: "s3db::redb_file", database = std::any::type_name::<T>(), "opened a database again, after its file failed");
        }
        self.was_open = true;
        Ok(())
    }
}

/// Which file a database is in, to open that one again and no other.
#[derive(Debug, Default)]
pub(crate) struct SameFile(OnceLock<FileId>);

/// The device and number of its inode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileId(u64, u64);

impl FileId {
    fn of(path: &Path) -> std::io::Result<Self> {
        std::fs::metadata(path).map(|found| FileId(found.dev(), found.ino()))
    }
}

impl SameFile {
    /// Takes the file at `path` for the one, unless it is known already.
    pub(crate) fn remember(&self, path: &Path) -> Result<()> {
        let found = FileId::of(path).with_context(|| format!("looking at {}", path.display()))?;
        self.0.get_or_init(|| found);
        Ok(())
    }

    /// Fails if another file than the one remembered is at `path`, or none. With its disk gone, a
    /// new and empty database would be created in the directory that the disk was mounted on, and
    /// pass for the one there was.
    pub(crate) fn check(&self, path: &Path) -> Result<()> {
        let Some(file) = self.0.get() else {
            return Ok(());
        };
        let found = match FileId::of(path) {
            Ok(found) => Some(found),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e).with_context(|| format!("looking at {}", path.display())),
        };
        if found.as_ref() == Some(file) {
            return Ok(());
        }
        Err(ErrorKind::Config.tag(anyhow::anyhow!(
            "{} is gone or is another file than the one that was open: put it back, or make a new backend to use \
             what is there now",
            path.display()
        )))
    }
}

/// The database, open for as long as this is held.
pub(crate) struct Lease<T>(OwnedRwLockReadGuard<Slot<T>, Opened<T>>);

impl<T: Deref<Target = Database> + Send + Sync + 'static> Lease<T> {
    fn of(slot: OwnedRwLockReadGuard<Slot<T>>) -> Result<Self> {
        OwnedRwLockReadGuard::try_map(slot, |slot| slot.opened.as_ref())
            .map(Lease)
            .map_err(|_| anyhow::anyhow!("the redb database isn't open"))
    }

    pub(crate) fn database(&self) -> &T {
        &self.0.db
    }

    /// Runs `work` where it may block. It goes on to its end if this future is dropped.
    pub(crate) async fn run<R: Send + 'static>(self, work: impl FnOnce(&T) -> Result<R> + Send + 'static) -> Result<R> {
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

impl<T> Drop for Lease<T> {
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
