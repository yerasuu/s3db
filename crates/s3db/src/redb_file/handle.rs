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
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use tokio::sync::Notify;

/// `T` is the database with whatever is to be known of it while it is open.
#[derive(Debug)]
pub(crate) struct Handle<T> {
    slot: Arc<Slot<T>>,
}

/// Nobody waits in here for something that a call has: a call may be left halfway for good, see [`crate::pulse`]. Only
/// jobs have the database, or are opening it, and those always end. Those who wait look for themselves once
/// anything changes, and nothing is handed to them, as they may have stopped too.
#[derive(Debug)]
struct Slot<T> {
    state: Mutex<State<T>>,
    changed: Notify,
}

#[derive(Debug)]
struct State<T> {
    opened: Option<Arc<Opened<T>>>,
    /// How many have it.
    leases: usize,
    is_opening: bool,
    /// Whether it ever was open.
    was_open: bool,
}

#[derive(Debug)]
struct Opened<T> {
    db: T,
    failed: AtomicBool,
}

impl<T> Opened<T> {
    fn works(&self) -> bool {
        !self.failed.load(Ordering::Acquire)
    }
}

impl<T> Default for Handle<T> {
    fn default() -> Self {
        Handle::with(None)
    }
}

/// What there is to do for one who wants the database.
enum Next<T> {
    Have(Lease<T>),
    Wait,
    Open(Opening<T>),
}

impl<T> Handle<T> {
    fn with(db: Option<T>) -> Self {
        let state = State {
            was_open: db.is_some(),
            opened: db.map(|db| Arc::new(Opened::new(db))),
            leases: 0,
            is_opening: false,
        };
        Handle {
            slot: Arc::new(Slot {
                state: Mutex::new(state),
                changed: Notify::new(),
            }),
        }
    }

    fn next(&self) -> Next<T> {
        let mut state = self.slot.state();
        if let Some(opened) = state.opened.clone().filter(|opened| opened.works()) {
            state.leases += 1;
            return Next::Have(Lease {
                opened,
                _left: Left(Arc::clone(&self.slot)),
            });
        }
        if state.is_opening || state.leases > 0 {
            return Next::Wait;
        }
        state.is_opening = true;
        Next::Open(Opening {
            old: state.opened.take(),
            new: None,
            slot: Arc::clone(&self.slot),
        })
    }
}

impl<T: Deref<Target = Database> + Send + Sync + 'static> Handle<T> {
    pub(crate) fn opened(db: T) -> Self {
        Handle::with(Some(db))
    }

    /// The database, opened with `open` if it isn't open or no longer works. What was open is
    /// closed by then.
    ///
    /// The lease is for [`Lease::run`], at once: until then nobody else can open the database again.
    pub(crate) async fn lease(&self, open: impl Fn() -> Result<T> + Clone + Send + 'static) -> Result<Lease<T>> {
        loop {
            let changed = self.slot.changed.notified();
            tokio::pin!(changed);
            // Before looking, so that no change in between is missed.
            changed.as_mut().enable();
            match self.next() {
                Next::Have(lease) => return Ok(lease),
                Next::Wait => changed.await,
                Next::Open(opening) => {
                    let open = open.clone();
                    // It is there for whoever looks first, and not for this call alone, which may not get to it.
                    blocking::run(move || opening.run(open))
                        .await
                        .context("redb open task panicked")??;
                }
            }
        }
    }

    /// Has the next [`Self::lease`] open it again, for a file that isn't to be trusted any more though it answers.
    pub(crate) fn give_up(&self) {
        if let Some(opened) = &self.slot.state().opened {
            opened.failed.store(true, Ordering::Release);
        }
    }

    /// The database, for the last thing to be done with it. `None` if it isn't open, doesn't work,
    /// or a job that nobody waits for has it: that one closes it.
    pub(crate) fn into_working(self) -> Option<T> {
        let slot = Arc::try_unwrap(self.slot).ok()?;
        let state = slot.state.into_inner().unwrap_or_else(PoisonError::into_inner);
        let opened = Arc::try_unwrap(state.opened?).ok()?;
        opened.works().then_some(opened.db)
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
    fn state(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The right to open the database, which one has at a time. It ends with this, also if the job never runs.
struct Opening<T> {
    old: Option<Arc<Opened<T>>>,
    new: Option<Arc<Opened<T>>>,
    slot: Arc<Slot<T>>,
}

impl<T> Opening<T> {
    fn run(mut self, open: impl FnOnce() -> Result<T>) -> Result<()> {
        // Nobody else has it, so this closes it.
        drop(self.old.take());
        self.new = Some(Arc::new(Opened::new(open()?)));
        Ok(())
    }
}

impl<T> Drop for Opening<T> {
    fn drop(&mut self) {
        // Closed before anybody else can open the file.
        drop(self.old.take());
        let mut state = self.slot.state();
        state.is_opening = false;
        if let Some(opened) = self.new.take() {
            state.opened = Some(opened);
            if state.was_open {
                tracing::warn!(target: "s3db::redb_file", database = std::any::type_name::<T>(), "opened a database again, after its file failed");
            }
            state.was_open = true;
        }
        drop(state);
        self.slot.changed.notify_waiters();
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
pub(crate) struct Lease<T> {
    // Declared first, so that it is let go of by the time that it counts as given back.
    opened: Arc<Opened<T>>,
    _left: Left<T>,
}

/// Counts one lease less when dropped.
struct Left<T>(Arc<Slot<T>>);

impl<T> Drop for Left<T> {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.leases -= 1;
        // They only wait for this if it doesn't work.
        let is_waited_for = state.leases == 0 && state.opened.as_ref().is_some_and(|opened| !opened.works());
        drop(state);
        if is_waited_for {
            self.0.changed.notify_waiters();
        }
    }
}

impl<T: Deref<Target = Database> + Send + Sync + 'static> Lease<T> {
    pub(crate) fn database(&self) -> &T {
        &self.opened.db
    }

    /// Runs `work` where it may block. It goes on to its end if this future is dropped.
    pub(crate) async fn run<R: Send + 'static>(self, work: impl FnOnce(&T) -> Result<R> + Send + 'static) -> Result<R> {
        blocking::run(move || {
            let done = work(&self.opened.db);
            if let Err(error) = &done
                && matches!(ErrorKind::of(error), ErrorKind::Other | ErrorKind::Unconfirmed)
                && !works(&self.opened.db)
            {
                self.opened.failed.store(true, Ordering::Release);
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
            self.opened.failed.store(true, Ordering::Release);
        }
    }
}

/// Whether `db` still takes transactions. It asks instead of going by the error, which can be of
/// a page that is damaged: opening the file again wouldn't mend that, and reads it whole.
fn works(db: &Database) -> bool {
    matches!(db.try_begin_write(), Ok(_) | Err(TransactionError::WouldBlock))
}
