//! One file of the queue, that of this instance or one it has adopted.
//!
//! It is this process's from when it is opened until it is closed, also while its disk fails and
//! `redb` has to open it again: a sweep of another process would otherwise take it for one that
//! was left behind, and send what this one has in hand.

use super::TABLE;
use super::rejected::remove_unfinished;
use crate::blocking;
use crate::durable_dir;
use crate::redb_file::{self, Handle, KeptFile, Lease, SIDE_FILE_CACHE_BYTES, SameFile};
use anyhow::{Context, Result, ensure};
use redb::{BackendError, ConcurrencyMode, Database, DatabaseError, ReadableDatabase, ReadableTable, StorageBackend};
use std::fs::File;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Around the name that a file is to have, until it is a whole database. It isn't that of a spool file, for
/// other versions either.
const UNFINISHED: (&str, &str) = (".s3db-spool-", ".tmp");

/// Deletes from `root` the files that processes which died while creating theirs left. Nothing was queued in them.
pub(super) fn remove_half_made(root: &Path) -> std::io::Result<()> {
    remove_unfinished(root, UNFINISHED)
}

#[derive(Debug)]
pub(super) struct SpoolFile {
    path: Arc<Path>,
    db: Handle<Opened>,
    kept: KeptFile,
    same: Arc<SameFile>,
}

#[derive(Debug)]
pub(super) struct Opened {
    db: Database,
    /// What its writes take, for the file of this instance: only it changes that one, so nobody
    /// else has to be asked. With the database, as after a failure only the file tells whether
    /// the last commit is in it.
    queued_bytes: Mutex<u64>,
}

impl Deref for Opened {
    type Target = Database;

    fn deref(&self) -> &Database {
        &self.db
    }
}

impl Opened {
    pub(super) fn queued_bytes(&self) -> MutexGuard<'_, u64> {
        self.queued_bytes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl SpoolFile {
    /// Creates `path`, which nobody else has a name for yet, for good.
    ///
    /// Under another name until it is a whole database: a process that is killed meanwhile leaves one that no
    /// sweep has to look into, as nothing is queued in a file that doesn't have its own name.
    pub(super) fn create(path: PathBuf) -> Result<Self> {
        let root = path.parent().context("a spool file has a parent directory")?;
        // Before creating a database that nobody would use.
        durable_dir::require_sync(root)?;
        durable_dir::create_dir(root, &std::fs::DirBuilder::new())
            .with_context(|| format!("creating {}", root.display()))?;
        let stem = path.file_stem().context("a spool file has a name")?.to_string_lossy();
        let half_made = root.join(format!("{}{stem}{}", UNFINISHED.0, UNFINISHED.1));
        let created = Self::initialize(&half_made, &path).and_then(|file| {
            // Its commits only sync the file, not its name.
            durable_dir::sync_dir(root).with_context(|| format!("syncing {}", root.display()))?;
            Ok(file)
        });
        if created.is_err() {
            // Nothing was queued in it yet. It has one of the two names.
            let _ = std::fs::remove_file(&half_made);
            let _ = std::fs::remove_file(&path);
        }
        created
    }

    fn initialize(half_made: &Path, path: &Path) -> Result<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        let opening = || format!("opening {}", half_made.display());
        // It holds pending write bodies and key names, so only its owner may read it.
        let mut options = File::options();
        let file = options
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(half_made);
        let kept = KeptFile::new(file.with_context(opening)?);
        // Synced by `redb`, so the name never gets to a file that isn't whole.
        let db = open(&kept).with_context(opening)?;
        // If it took so long that a sweep has removed the file, this fails, and nothing is queued.
        std::fs::rename(half_made, path).with_context(|| format!("moving a file to {}", path.display()))?;
        Self::holding(path, kept, db)
    }

    /// `None` when another owner still holds `path` open — a live process's
    /// spool, not an orphan.
    pub(super) async fn open_if_unlocked(path: PathBuf) -> Result<Option<Self>> {
        blocking::run(move || {
            let opening = || format!("opening orphaned spool {}", path.display());
            let file = File::options().read(true).write(true).open(&path);
            let kept = KeptFile::new(file.with_context(opening)?);
            match open_orphan(&kept) {
                Ok(db) => Self::holding(&path, kept, db).map(Some),
                Err(DatabaseError::DatabaseAlreadyOpen) => Ok(None),
                Err(e) => Err(e).with_context(opening),
            }
        })
        .await
        .context("spool open task panicked")?
    }

    fn holding(path: &Path, kept: KeptFile, db: Database) -> Result<Self> {
        let same = SameFile::default();
        same.remember(path)?;
        let queued_bytes = Mutex::default();
        Ok(SpoolFile {
            path: path.into(),
            db: Handle::opened(Opened { db, queued_bytes }),
            kept,
            same: Arc::new(same),
        })
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    async fn lease(&self) -> Result<Lease<Opened>> {
        let (path, kept, same) = (Arc::clone(&self.path), self.kept.clone(), Arc::clone(&self.same));
        self.db
            .lease(move || {
                let opening = || format!("opening {}", path.display());
                same.check(&path)?;
                ensure_not_empty(&kept).with_context(opening)?;
                let db = open(&kept).with_context(opening)?;
                let queued_bytes = Mutex::new(size_of_writes(&db).with_context(opening)?);
                Ok(Opened { db, queued_bytes })
            })
            .await
    }

    /// Runs `work` where it may block. It goes on to its end if this future is dropped.
    pub(super) async fn run<R: Send + 'static>(
        &self,
        work: impl FnOnce(&Opened) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.lease().await?.run(work).await
    }

    /// [`Self::run`] for what queues a write: if the file is gone from its directory, nobody would
    /// find the write once this process ends.
    pub(super) async fn run_if_there<R: Send + 'static>(
        &self,
        work: impl FnOnce(&Opened) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let (path, same) = (Arc::clone(&self.path), Arc::clone(&self.same));
        self.run(move |db| {
            same.check(&path)?;
            work(db)
        })
        .await
    }

    /// `redb` can panic while closing a damaged file, so the last handle is dropped
    /// where that turns into an error for this file alone.
    pub(super) async fn close(self) -> Result<()> {
        blocking::run(move || drop(self))
            .await
            .context("closing the spool file panicked, it is damaged")
    }

    /// Closes the file, and removes it if it is known that nothing is queued in it.
    pub(super) fn close_and_tidy(self) {
        let SpoolFile { path, db, kept, same } = self;
        // Still in use by an in-flight blocking task: not ours to close.
        let Some(db) = db.into_working() else {
            return;
        };
        let empty = super::is_empty(&db).unwrap_or(false);
        drop(db);
        if empty
            && same.check(&path).is_ok()
            && let Err(e) = std::fs::remove_file(&path)
        {
            tracing::warn!(target: "s3db::spool", path = %path.display(), error = %e, "removing empty spool file");
        }
        // Not before, or somebody could be sweeping the file by then.
        drop(kept);
    }
}

fn open(kept: &KeptFile) -> Result<Database, DatabaseError> {
    redb_file::builder(ConcurrencyMode::ExclusiveWriter, SIDE_FILE_CACHE_BYTES).create_with_backend(kept.clone())
}

/// [`open`] for the file of a process that is gone, which up to 0.8.x was created under the name it was to keep.
/// One that its process didn't finish is made a database with nothing in it, which is what it was to be.
fn open_orphan(kept: &KeptFile) -> Result<Database, DatabaseError> {
    match open(kept) {
        Err(DatabaseError::DatabaseAlreadyOpen) => Err(DatabaseError::DatabaseAlreadyOpen),
        // Locked by now, also after the error: whoever was creating it is gone, and nobody else is at it.
        Err(e) if was_never_finished(kept)? => {
            tracing::info!(target: "s3db::spool", error = %e, "a process left the file of its queue half made, with nothing in it");
            kept.set_len(0)?;
            open(kept)
        }
        opened => opened,
    }
}

/// Whether the file shows by itself that nothing was ever queued in it: `redb` writes [`MAGIC_LEN`] bytes that
/// say what it is as the last thing of creating it, and no byte after the header is anything but zero, so
/// there is no write there either. Without the first alone it may be a damaged one.
fn was_never_finished(kept: &KeptFile) -> Result<bool, BackendError> {
    const MAGIC_LEN: usize = 9;
    const HEADER_LEN: usize = 320;
    let len = StorageBackend::len(kept)?;
    let mut buffer = vec![0; 64 * 1024];
    let mut at = 0;
    while at < len {
        let part = usize::try_from(len - at).map_or(buffer.len(), |left| left.min(buffer.len()));
        let part = &mut buffer[..part];
        kept.read(at, part)?;
        let is_zero = |bytes: &[u8]| bytes.iter().all(|byte| *byte == 0);
        let unused = if at == 0 {
            is_zero(&part[..MAGIC_LEN.min(part.len())]) && is_zero(&part[HEADER_LEN.min(part.len())..])
        } else {
            is_zero(part)
        };
        if !unused {
            return Ok(false);
        }
        at += part.len() as u64;
    }
    Ok(true)
}

/// For a file that had been open: `redb` would make a new database in an empty one, as if nothing had been
/// queued.
fn ensure_not_empty(kept: &KeptFile) -> Result<()> {
    let len = StorageBackend::len(kept).map_err(DatabaseError::from)?;
    ensure!(len > 0, "the file is empty");
    Ok(())
}

fn size_of_writes(db: &Database) -> Result<u64> {
    let read_txn = db.begin_read().context("beginning spool read transaction")?;
    let table = match read_txn.open_table(TABLE) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(0),
        Err(e) => return Err(e).context("opening spool table"),
    };
    let mut size = 0;
    for entry in table.iter().context("scanning spool")? {
        size += entry.context("reading spool entry")?.1.value().len() as u64;
    }
    Ok(size)
}
