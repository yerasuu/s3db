//! The new engine: a database over a log of commits shared by every process that writes to
//! it.
//!
//! **Under construction, not for real data yet.** Rows are written and read by key. A handle
//! keeps those that are only in the log in memory, until [`Database::flush`] moves them out of it, and commits
//! wait for that [at some point](Options::with_max_unflushed_bytes). A
//! [`Batch`] over 64 KiB has its rows in an object of its own from the start.
//! Opening a database reads every commit since the last [`Database::checkpoint`], and those whose rows
//! weren't flushed by then. [`Database::trim`] drops the commits that nobody has to read any more. The
//! protocol is `docs/s3db-commit-log.md` in the repository.
//!
//! A database is a root in a bucket: a prefix with everything of it below, next to
//! whatever else the bucket holds. Nothing else may write or delete there, bucket
//! lifecycle rules included.
//!
//! [`Database::destroy`] is the only way to delete one.
//!
//! It works on every driver but the deprecated `files` engine of `local`, which fails with
//! [`crate::ErrorKind::Config`]: move those buckets to `redb` with `s3db-local-migrate`.
//!
//! ```
//! use s3db::db::{Batch, Database, NewDatabase, Options};
//! use s3db::{Backend, Cipher, LocalBackend, LocalEngine, LocalParams};
//! use std::sync::Arc;
//! use std::time::Duration;
//!
//! # #[tokio::main]
//! # async fn main() -> anyhow::Result<()> {
//! # let dir = tempfile::tempdir()?;
//! # let path = dir.path().to_string_lossy();
//! let backend: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams::new(path, LocalEngine::Redb)));
//! let cipher = Arc::new(Cipher::derive("a long passphrase", &[7; s3db::cipher::SALT_LEN])?);
//! let new = NewDatabase::new(1_000_000);
//! let database = Database::open_or_create(backend, cipher, "app/main", new, Options::default()).await?;
//!
//! let timeout = Duration::from_secs(10);
//! database.create_table("users", timeout).await?;
//! let mut batch = Batch::new();
//! batch.put("users", "ada", "Ada Lovelace").delete("users", "bob");
//! let version = database.commit(batch, timeout).await?;
//!
//! let row = database.snapshot().get("users", "ada").await?.expect("it was just written");
//! assert_eq!((row.value.as_slice(), row.version), (b"Ada Lovelace".as_slice(), version));
//! # Ok(())
//! # }
//! ```

mod adopt;
mod ahead;
mod batch;
mod bin;
mod blocks;
mod checkpoint;
mod committer;
mod destroy;
mod drive;
mod error;
mod flush;
mod format;
mod forms;
mod keys;
mod leftovers;
mod log;
mod lookup;
mod merge;
mod patience;
mod presence;
mod queue;
mod record;
mod relay;
mod relocated;
mod rows;
mod snapshot;
mod spare;
mod sst;
mod state;
mod thread;
mod ticket;
mod trim;
mod upload;

/// How many bytes an SSTable of this engine has behind its sealed footer. The first eight are its length.
pub(crate) const SST_TAIL_BYTES: usize = forms::SST_TAIL_BYTES;

pub use batch::Batch;
pub use destroy::DatabaseId;
pub use error::Unknown;
pub use snapshot::{Row, Snapshot, Version};

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::error::check;
use adopt::Adoption;
use anyhow::Result;
use batch::MAX_BATCH_BYTES;
use committer::Committer;
use destroy::{Demolition, Remains};
use drive::in_runtime;
use format::{Creator, Place, creation_in_doubt, is_refusal};
use keys::Root;
use log::Log;
pub(crate) use presence::is_data_key;
#[cfg(feature = "rest")]
pub(crate) use presence::is_database_key;
pub(crate) use presence::{
    Trace, find_database, hidden_objects, is_called_format, may_reach_database, may_take_for_entries, refuse_databases,
    refuse_databases_in, refuse_deleting_databases, trace_in_key, trace_in_store, trace_in_value,
};
use state::Shared;
use std::sync::Arc;
use std::time::Duration;

/// The sealed part of `object`, and what it is sealed as, if it is one of a database that is sealed whole, and
/// undamaged. The rest of it is in the clear.
pub(crate) fn sealed_in_object<'a>(key: &str, object: &'a [u8]) -> Option<(String, &'a [u8])> {
    let is_of_database = forms::root_of_data(key).is_some() || forms::root_of_format(key).is_some();
    if !is_of_database || is_sst_key(key) {
        return None;
    }
    let whole = || forms::before_digest(object).map(|sealed| (key.to_string(), sealed));
    trim::sealed_in_remnant(key, object).or_else(whole)
}

/// Whether `key` is that of an SSTable of this engine, which is only ever read by range.
pub(crate) fn is_sst_key(key: &str) -> bool {
    // Of the keys of a database, only those of its SSTables end like this.
    key.ends_with(".sst") && forms::root_of_data(key).is_some()
}

/// What is decided when a database is created, and stored in it: every process that opens
/// it has to go by the same values, so they are not [`Options`].
///
/// Both values count commits, not time.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NewDatabase {
    key_window: u64,
    retention: u64,
}

impl NewDatabase {
    const DEFAULT_RETENTION: u64 = 1000;

    /// `key_window` is for how many commits the idempotency key of a transaction is
    /// remembered: repeating one later may apply it twice. Those of the last `key_window` commits are in the memory
    /// of every process with the database open and in each checkpoint, some 100 bytes each, and never more
    /// than those. 1 at least, which is checked when it is used. It has no default, as it can't be guessed.
    #[must_use]
    pub fn new(key_window: u64) -> Self {
        NewDatabase {
            key_window,
            retention: Self::DEFAULT_RETENTION,
        }
    }

    /// For how many commits, at least, the data that was replaced is kept, for the reads still using it. 1000 if
    /// not set, and 1 at least, which is checked when it is used.
    ///
    /// It is kept for that many records of the log too, and commits that are asked for at once share one, so a busy
    /// database keeps it for more commits.
    #[must_use]
    pub fn with_retention(mut self, commits: u64) -> Self {
        self.retention = commits;
        self
    }
}

/// How this process uses a database. Another one may open it with others.
///
/// ```
/// use s3db::db::Options;
/// use std::time::Duration;
///
/// // For commits made one after another, which have nobody to share a request with.
/// let options = Options::default().with_batch_wait(Duration::ZERO);
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Options {
    batch_wait: Duration,
    max_queued_bytes: usize,
    max_queued_commits: usize,
    max_unflushed_bytes: usize,
    max_block_cache_bytes: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            batch_wait: Duration::from_millis(5),
            max_queued_bytes: 64 * 1024 * 1024,
            max_queued_commits: 10_000,
            max_unflushed_bytes: 256 * 1024 * 1024,
            max_block_cache_bytes: 32 * 1024 * 1024,
        }
    }
}

impl Options {
    /// For how long a commit waits for others to go to the store with it, in one request. 5 ms if
    /// not set. The time it spent behind another request counts.
    ///
    /// It has to be well below the timeouts of the commits: one whose timeout ends first is never
    /// sent.
    #[must_use]
    pub fn with_batch_wait(mut self, wait: Duration) -> Self {
        self.batch_wait = wait;
        self
    }

    /// How many bytes of keys and values the commits of a handle and its clones may hold while
    /// they wait or are on their way, not counting the copies that are being sent. 64 MiB if not set, and 16 MiB at least, which is what a
    /// [`Batch`] can have. A commit for which there is no room waits for it.
    #[must_use]
    pub fn with_max_queued_bytes(mut self, bytes: usize) -> Self {
        self.max_queued_bytes = bytes;
        self
    }

    /// The same for how many commits there may be, tables being created included. 10 000 if not
    /// set, and 1 at least.
    #[must_use]
    pub fn with_max_queued_commits(mut self, commits: usize) -> Self {
        self.max_queued_commits = commits;
        self
    }

    /// How much memory the rows may take up that aren't [flushed](Database::flush), whoever wrote them. 256 MiB
    /// if not set, and 16 MiB at least, so that any [`Batch`] fits.
    ///
    /// **A commit that doesn't fit waits for a flush**, of any process, and fails with
    /// [`ErrorKind::Overloaded`](crate::ErrorKind::Overloaded) if there is none within its timeout. Nothing
    /// flushes by itself. All else goes on meanwhile: reads, [`Database::flush`], [`Database::create_table`] and
    /// [`Database::settle`].
    ///
    /// What counts is what this handle has in memory: keys, values and some 230 bytes for each row, also of the
    /// rows that were flushed or replaced and that a [`Snapshot`] still needs. A batch over 64 KiB, whose rows
    /// aren't in memory, counts as little more than 1 MiB whatever its size: a flush needs a part of each at once.
    ///
    /// Give the same to every process that writes to a database. A handle has to know what the others wrote,
    /// also if it takes up more than its own limit, and only commits again once that is flushed.
    #[must_use]
    pub fn with_max_unflushed_bytes(mut self, bytes: usize) -> Self {
        self.max_unflushed_bytes = bytes;
        self
    }

    /// How much memory a handle and its clones may use to keep what they read last of the rows that were
    /// [flushed](Database::flush), or are of a batch over 64 KiB, so as not to ask the store for it again. 32 MiB if
    /// not set, and 0 to keep nothing.
    ///
    /// It goes by blocks of some 64 KiB, or as large as a row that has more. One that takes more than all of this
    /// isn't kept. A read has the block that it needs in memory anyway, whatever the limit.
    ///
    /// What tells which rows an object has counts too, and is needed to look for a row in it: some 2 bytes for each
    /// row, and two keys and 150 bytes for each block. If the limit has no room for that of all the objects that are
    /// read, a read asks the store for it again: raise it for a database of many gigabytes.
    #[must_use]
    pub fn with_max_block_cache_bytes(mut self, bytes: usize) -> Self {
        self.max_block_cache_bytes = bytes;
        self
    }

    fn validate(&self) -> Result<()> {
        check!(
            InvalidInput,
            self.max_queued_bytes >= MAX_BATCH_BYTES && self.max_queued_commits > 0,
            "the queue of a database has room for {MAX_BATCH_BYTES} bytes and one commit at least"
        );
        check!(
            InvalidInput,
            self.max_unflushed_bytes >= MAX_BATCH_BYTES,
            "the rows of a database that aren't flushed have room for {MAX_BATCH_BYTES} bytes at least"
        );
        Ok(())
    }
}

/// An open database. Cloning it is cheap, and the clones are the same handle.
///
/// A handle knows of the commits of others when it commits, and when [`Self::latest`] is
/// called. It doesn't look for them on its own.
#[derive(Clone)]
pub struct Database(Arc<Committer>);

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let log = &self.0.log;
        f.debug_struct("Database")
            .field("root", &log.root.as_str())
            .field("id", &log.database)
            .field("backend", &log.backend)
            .field("cipher", &log.cipher)
            .finish()
    }
}

impl Database {
    /// Opens the database at `root`, creating it if there is none. Several processes may do
    /// it at once: they all end up with the same one.
    ///
    /// **`new` is not applied to a database that exists**, which keeps the values it was
    /// created with. A mistyped `root` creates an empty database; where one is expected to
    /// be there, use [`Self::open`].
    ///
    /// `root` is 1 to 8 parts separated by `/`, each of 1 to 64 characters of
    /// `[A-Za-z0-9_-]`. From the second on, none can be `FORMAT`, `log`, `ckpt`, `sst` or
    /// `blob`, which are the names that a database at a shorter root uses.
    ///
    /// # Errors
    ///
    /// [`ErrorKind`](crate::ErrorKind):
    ///
    /// - `InvalidInput`: `root`, `new` or `options` is not valid, or the call was polled outside of a runtime of
    ///   tokio with timers.
    /// - `Config`: a newer version of this crate made the database, or `backend` is the
    ///   `files` engine.
    /// - `Refused`: there is an object at `root` or at a prefix of it (`a` for `a/b`), the
    ///   database there was [destroyed](Self::destroy) or [isn't whole yet](Self::adopt), or the store turned the
    ///   request down.
    /// - `Corrupt`: the database can't be read, by damage or with this `cipher`, or has data
    ///   and lost its `FORMAT` object, or a record of its log. Also if it is a copy of the database at another
    ///   root: it only opens at that one, in whatever bucket, and [`Self::adopt`] makes another database out of it. A damaged checkpoint isn't enough
    ///   for that: it is passed over, with a warning, for the one before it.
    /// - `Unconfirmed`: the store kept failing, or the runtime of the call was shut down halfway. The database may
    ///   have been created: call this again.
    pub async fn open_or_create(
        backend: Arc<dyn Backend>,
        cipher: Arc<Cipher>,
        root: &str,
        new: NewDatabase,
        options: Options,
    ) -> Result<Self> {
        check!(
            InvalidInput,
            new.key_window > 0 && new.retention > 0,
            "the key window and the retention of a database are 1 at least"
        );
        in_runtime(Self::load(backend, cipher, root, Some(&new), options)).await
    }

    /// Opens the database at `root`, which has to exist. What it shows has every commit that was confirmed
    /// before the call, and it ends also while others go on writing, as [`Self::latest`].
    ///
    /// # Errors
    ///
    /// [`ErrorKind::NotFound`](crate::ErrorKind::NotFound) if there is none. The rest, as in
    /// [`Self::open_or_create`].
    pub async fn open(backend: Arc<dyn Backend>, cipher: Arc<Cipher>, root: &str, options: Options) -> Result<Self> {
        in_runtime(Self::load(backend, cipher, root, None, options)).await
    }

    async fn load(
        backend: Arc<dyn Backend>,
        cipher: Arc<Cipher>,
        root: &str,
        new: Option<&NewDatabase>,
        options: Options,
    ) -> Result<Self> {
        options.validate()?;
        let root = Root::new(root)?;
        let place = Place {
            backend: backend.as_ref(),
            cipher: &cipher,
            root: &root,
        };
        let (format, creator) = place.load(new).await?;
        let state = Shared::new(format.key_window, format.retention);
        let kept = options.max_block_cache_bytes;
        let log = Arc::new(Log::new((backend, cipher), root, format.database, state, kept));
        if creator != Creator::ThisCall {
            log.read_whole().await.map_err(|error| match creator {
                // A refusal says that nothing was written.
                Creator::Unknown if is_refusal(&error) => creation_in_doubt(&log.root, &error),
                _ => error,
            })?;
        }
        Ok(Database(Arc::new(Committer::new(log, options))))
    }

    /// Which database it is, for [`Self::destroy`].
    #[must_use]
    pub fn id(&self) -> DatabaseId {
        DatabaseId(self.0.log.database)
    }

    /// The [`Self::id`] of the database at `root` without opening it, so also of one that is too damaged
    /// for that, or that is being [destroyed](Self::destroy).
    ///
    /// Where `FORMAT` is missing, its log tells, if all that is left of it can be read and is of the same
    /// database. That reads the whole log. Without any of it, the checkpoints and the objects with rows tell, if
    /// each of them can be read and all are of the same one.
    ///
    /// # Errors
    ///
    /// As in [`Self::open`]. `Corrupt` only if `FORMAT` can't be read, or is missing where there is
    /// data that doesn't tell.
    pub async fn id_at(backend: &dyn Backend, cipher: &Cipher, root: &str) -> Result<DatabaseId> {
        let root = Root::new(root)?;
        let place = Place {
            backend,
            cipher,
            root: &root,
        };
        let look = async {
            match place.stored().await? {
                Some((stored, _)) => Ok(DatabaseId(stored.database())),
                None => place.database_by_leftovers().await.map(DatabaseId),
            }
        };
        in_runtime(look).await
    }

    /// Makes a database of its own at `root` out of `copy`, a copy of the one that was at `copied_from`, and returns its
    /// id, which is a new one. [`Self::open`] opens it then, with all that the copy has: tables, rows, versions and
    /// idempotency keys.
    ///
    /// For a backup that has to live next to the database that it was made of, or for a second one to go on from the
    /// same data. A copy that takes the place of its original, which is gone or never to be used again, needs none of
    /// this: it opens at `copied_from`, in whatever bucket.
    ///
    /// `copy` is the root where every object of the database was copied to, in the bucket of `backend`. It can be
    /// `copied_from` itself, if that was in another bucket. `root` can be neither of them: a process that still has the
    /// original open could write to the new one if they shared a root.
    ///
    /// **The copy is only read.** So nothing is lost if `copy` is the original by mistake, and what the
    /// new database gets is what was there. The copy stays as it was. It is still the database that it was copied
    /// from: where it opens, which is at `copied_from`, whoever has it open goes on writing to it, and never to the new
    /// one. Delete it when it isn't needed any more, with [`Self::destroy`] there, or with the tools of the store where
    /// it is at another root.
    ///
    /// Before anything is written it reads the log of the copy, and sees that no commit nor any object with rows is
    /// missing. Those are checked to the last byte as they are written again, sealed for the new database. Until
    /// all of it is there the new database can't be opened (`Refused`). Dropping this or dying halfway is fine, and so are several calls at once:
    /// call it again with the same `copy`, and it goes on from where it was. Once it is whole, that gives the same id
    /// again. To give up instead, [`Self::destroy`] the half that there is: [`Self::id_at`] tells its id.
    ///
    /// It takes as long as the copy is large: a request or two for each commit that there ever was, 32 of them at a time,
    /// and three for each object with rows. The commits that weren't [flushed](Self::flush) go one after another, so
    /// flush before copying. It needs the memory that opening the copy takes, and some 300 MiB more.
    ///
    /// An [`Unknown`] of the original can be [settled](Self::settle) on the new one if its commit was flushed by then.
    /// For a later one it says that it can't tell.
    ///
    /// ```
    /// # async fn adopt(backend: std::sync::Arc<dyn s3db::Backend>, cipher: std::sync::Arc<s3db::Cipher>) -> anyhow::Result<()> {
    /// use s3db::db::{Database, Options};
    /// use std::sync::Arc;
    ///
    /// // `app/main/` was copied to `restored/main/` with the tools of the store.
    /// let id = Database::adopt(Arc::clone(&backend), Arc::clone(&cipher), "app/second", "restored/main", "app/main").await?;
    /// let database = Database::open(backend, cipher, "app/second", Options::default()).await?;
    /// assert_eq!(database.id(), id);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// After any but the first three, part of the new database may be there. [`ErrorKind`](crate::ErrorKind):
    ///
    /// - `InvalidInput`: one of the roots is not valid, `root` is one of the others, or the call was polled outside of a
    ///   runtime of tokio with timers.
    /// - `NotFound`: there is no database at `copy`.
    /// - `Corrupt`: the copy isn't one of `copied_from`, isn't whole, is damaged, or can't be read with this `cipher`. Also if
    ///   there is something of another database at `root` that lost its `FORMAT`, or what an earlier call left there
    ///   is damaged.
    /// - `Refused`: there is another database at `root`, or it was destroyed, or there is an object at `root` or at a prefix
    ///   of it. Or the copy isn't as it was when an earlier call began, as somebody has written to it: destroy the half and
    ///   start again. Or the store turned a request down.
    /// - `Config`: a newer version of this crate made the database, or `backend` is the `files` engine.
    /// - `Unconfirmed`: the store kept failing, or the runtime of the call was shut down halfway. Call this again.
    pub async fn adopt(
        backend: Arc<dyn Backend>,
        cipher: Arc<Cipher>,
        root: &str,
        copy: &str,
        copied_from: &str,
    ) -> Result<DatabaseId> {
        let adoption = Adoption::new(root, copy, copied_from)?;
        in_runtime(adoption.run(backend, cipher)).await.map(DatabaseId)
    }

    /// **Deletes the database at `root` with all that it has, for good.** `id` has to be its
    /// [`Self::id`], so that a mistyped root, or one where there is another database by now, isn't taken
    /// for it. What is below `root` and isn't of the database stays.
    ///
    /// **From then on no handle anywhere can commit to it**, however long it was stopped: every
    /// [`Self::commit`] fails with `Refused`. For that an object of some 200 bytes stays for each commit there
    /// was, without any data, and `FORMAT`, and no other database can be created at `root`.
    /// [`Self::destroy_leaving_nothing`] deletes those as well, now or later.
    ///
    /// The database can be damaged, or open anywhere. The first thing this does is to end the log. What was
    /// confirmed before is destroyed with the rest. Then the database can't be opened any more, and only
    /// then is anything deleted. A [`Snapshot`] still has the rows in memory, and reading any other one fails.
    ///
    /// Dropping it or dying halfway is fine, and so are several calls at once: call it again with the
    /// same `id` until it ends as `Ok`. Meanwhile the database is as before or can't be opened, and it
    /// never looks empty. It takes as long as the log is: two requests for each commit that wasn't trimmed.
    ///
    /// A handle that was storing rows or a checkpoint meanwhile may leave an object that nobody goes by.
    /// Calling this again deletes it. An object with the name of a commit far behind the last one, which
    /// can't be read as one, stays.
    ///
    /// On a store that keeps old versions of its objects, those stay until the store drops them.
    ///
    /// ```
    /// # async fn retire(backend: std::sync::Arc<dyn s3db::Backend>, cipher: std::sync::Arc<s3db::Cipher>) -> anyhow::Result<()> {
    /// use s3db::db::Database;
    ///
    /// // As the application keeps it, or as an operator typed it: asking for it here would confirm nothing.
    /// let id = "00112233445566778899aabbccddeeff".parse()?;
    /// Database::destroy(backend, cipher, "app/main", id).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// After any but the first two the database may be destroyed in part. Call this again.
    /// [`ErrorKind`](crate::ErrorKind):
    ///
    /// - `InvalidInput`: `root` is not valid, the database there has another id, or the call was polled outside of a
    ///   runtime of tokio with timers. Nothing was changed.
    /// - `NotFound`: there is no database at `root`, or nothing of it is left.
    /// - `Refused`: the store turned a request down, or leaves some of the objects out of its listings
    ///   because there is another one above them. The text says which one to delete.
    /// - `Corrupt`: `FORMAT` is damaged, sealed under another key or copied from another root, or it is missing
    ///   and what is left doesn't tell which database it was, as for [`Self::id_at`]. Nothing was changed. Or a commit is damaged:
    ///   what keeps its position can't be made, and only [`Self::destroy_leaving_nothing`] can go on.
    /// - `Config`: a newer version of this crate made the database, or `backend` is the `files` engine.
    /// - `Unconfirmed`: the store kept failing, or the runtime of the call was shut down halfway.
    pub async fn destroy(backend: Arc<dyn Backend>, cipher: Arc<Cipher>, root: &str, id: DatabaseId) -> Result<()> {
        let demolition = Demolition::new(backend, cipher, Root::new(root)?, id);
        in_runtime(demolition.run(Remains::Fence)).await
    }

    /// [`Self::destroy`], but leaves nothing at `root`, where another database can be created then. Also of
    /// one that was destroyed before.
    ///
    /// **Only for when no process has the database open any more, nor will create another one there until this
    /// has ended.** Nothing can check that. A handle that was left open can take a position of the log
    /// that is free by then: its commit ends as `Ok` and is lost, and a new database at the same root would be
    /// damaged by it. If in doubt, use [`Self::destroy`].
    ///
    /// Where the store has no conditional deletes, as R2 and MinIO, a marker of 20 bytes stays at `FORMAT`,
    /// which this crate takes for no object.
    ///
    /// # Errors
    ///
    /// As in [`Self::destroy`], but a damaged commit is none.
    pub async fn destroy_leaving_nothing(
        backend: Arc<dyn Backend>,
        cipher: Arc<Cipher>,
        root: &str,
        id: DatabaseId,
    ) -> Result<()> {
        let demolition = Demolition::new(backend, cipher, Root::new(root)?, id);
        in_runtime(demolition.run(Remains::Nothing)).await
    }

    /// Creates the table `name`, unless there is one already, which is fine too: also one that
    /// another process creates at the same time.
    ///
    /// `name` is 1 to 64 characters of `[A-Za-z0-9_-]`, where case matters. A database has 4096
    /// tables at most, and none can be deleted or renamed yet.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for the name or the number of tables. The rest, as in [`Self::commit`].
    pub async fn create_table(&self, name: &str, timeout: Duration) -> Result<()> {
        self.0.create_table(name, timeout).await
    }

    /// Writes all of `batch` or nothing, and returns once it is stored for good.
    ///
    /// Commits of a handle and its clones that are asked for at once go to the store in one
    /// request, but each still ends on its own. So make them at once rather than one after
    /// another where there are many. How long they wait for each other is
    /// [`Options::with_batch_wait`].
    ///
    /// The commits of a handle and of its clones go one after another, in the order in which
    /// these calls are first polled. None overtakes another, not even one that is still
    /// insisting. Those of other handles and processes go in between.
    ///
    /// It goes on insisting while the store fails, until `timeout` is over. Dropping the call
    /// is like that: what wasn't sent yet never is, and what was may be stored. Either way no
    /// later commit of this handle gets before it.
    ///
    /// The writing is done by a task of the runtime that polls the call. If that one is shut down, one of the
    /// calls that wait from another one has its own runtime go on with all of it. Also if it is only left
    /// without anybody driving it, as one of a single thread is once its `block_on` returns: then it takes half
    /// a second or so to find out, or a few seconds if it happens over and over.
    ///
    /// With a clock of tokio that is paused, as in tests, `timeout` may be over early for a batch of
    /// several MiB, as in [`Self::flush`].
    ///
    /// # Errors
    ///
    /// With `Unconfirmed` the batch may be stored, or be stored a moment later: the error has an
    /// [`Unknown`], for [`Self::settle`]. **With any other nothing of it is stored, and never
    /// will be.** None of them stays with the handle. [`ErrorKind`](crate::ErrorKind):
    ///
    /// - `InvalidInput`: `batch` is empty or breaks one of the limits of [`Batch`], or the call was polled
    ///   outside of a runtime of tokio with timers.
    /// - `NotFound`: there is no table of that name.
    /// - `Conflict`: one of the conditions of `batch` doesn't hold, also after looking for the
    ///   commits of others. [`Self::snapshot`] has what broke it.
    /// - `Overloaded`: the queue of the handle was full for all of `timeout`, or there was no room for its rows
    ///   in memory with those that aren't flushed: see [`Options::with_max_unflushed_bytes`].
    /// - `Unavailable`: `timeout` was over, or the store kept failing, before anything was sent.
    ///   Also if the circuit breaker of [`crate::ThrottledBackend`] is open.
    /// - `Refused`: the store turned it down, or the database was [destroyed](Self::destroy).
    /// - `Config`: a newer version of this crate writes to the database.
    /// - `Corrupt`: the log can't be read, by damage.
    /// - `Unconfirmed`: `timeout` was over with a request on its way, the store turned one down
    ///   after another without an answer, or what is stored in its place can't be read or isn't
    ///   what was sent.
    pub async fn commit(&self, batch: Batch, timeout: Duration) -> Result<Version> {
        self.0.commit(batch, timeout).await
    }

    /// Moves the rows that are only in the log to objects of their own, where they are read from
    /// when they are needed. That frees their memory, in every handle once it learns of this one.
    /// `false` if there was nothing to do, or if another process did it first.
    ///
    /// Commits without rows, as those that create a table, are done with too: it writes that down for
    /// [`Self::trim`], and returns `true`.
    ///
    /// Nothing does it by itself, so call it now and then where a database is written to: once
    /// [`Options::with_max_unflushed_bytes`] is reached, commits wait for it and fail. It doesn't
    /// stop the commits, nor wait for those that wait for it, and what is committed meanwhile is left for the
    /// next one. Two at once are fine, but one of them works in vain.
    ///
    /// It needs memory for 192 MiB more than the rows, or more after thousands of batches over 64 KiB,
    /// as it reads some of each at once. `timeout` is also for storing them all.
    ///
    /// Of many rows some work is done in a thread that the runtime knows nothing of. A clock of tokio that
    /// is paused, as in tests, doesn't wait for it and may go on to `timeout` at once.
    ///
    /// # Errors
    ///
    /// As in [`Self::commit`]: with `Unconfirmed` they may have been moved, and with any other they
    /// haven't. No row is lost either way, nor is there anything to repair: call this again. What was
    /// stored in vain stays in the bucket for now.
    pub async fn flush(&self, timeout: Duration) -> Result<bool> {
        self.0.flush(timeout).await
    }

    /// Stores what this handle knows of the database besides its rows, with the commits of others up
    /// to the end of the log, so that opening it doesn't have to read all of them. Returns the
    /// position that it is of, or 0 if there are no commits, and then nothing is stored.
    ///
    /// Nothing does it by itself. The best moment is right after a [`Self::flush`]: whoever opens the
    /// database reads the commits whose rows were still in the log, and those that came later. It
    /// doesn't stop the commits, and several at once are fine.
    ///
    /// With the log trimmed, the database can only be opened from a checkpoint, so there should be two. If the others are
    /// damaged or lost and nobody has committed since the newest one, this adds a commit without changes and stores
    /// another one, whose position it returns. A damaged one stays until [`Self::trim`] deletes it.
    ///
    /// It has no timeout of its own. If you put one around it in a runtime whose clock is paused, as in
    /// tests, it may be over early: a checkpoint that lists more than some 1000 things (tables, objects and
    /// idempotency keys) is sealed in a thread that such a clock doesn't wait for. That does no harm, as
    /// with the errors below.
    ///
    /// # Errors
    ///
    /// None of them has any effect on what is committed. After one it may be stored all the same,
    /// which does no harm; call this again. [`ErrorKind`](crate::ErrorKind):
    ///
    /// - `Unconfirmed`: the store kept failing, or the runtime of the call was shut down halfway.
    /// - `Refused`: it turned a request down.
    /// - `Corrupt`: the log can't be read, by damage, or there is a checkpoint of that position that says
    ///   something else, or that is sealed under a key that this handle doesn't have. It stays as it is, and
    ///   is no obstacle once there is another commit. One that is damaged is replaced.
    /// - `Config`: a newer version of this crate writes to the database.
    /// - `InvalidInput`: the call was polled outside of a runtime of tokio with timers.
    pub async fn checkpoint(&self) -> Result<u64> {
        in_runtime(self.0.checkpoint()).await
    }

    /// Drops from the log the commits that nobody has to read any more, and returns how many. What they
    /// wrote stays: it is in the objects that [`Self::flush`] stored, and in the last two checkpoints, the
    /// newest one being that which this handle stored, or that it started from when the database was opened.
    /// Two of them, so that the database can still be opened if one is damaged. So it goes up to the last
    /// flush before the older [`Self::checkpoint`], and with one alone it does nothing: the commits of a
    /// flush are dropped the next time around. The checkpoints before those two are deleted.
    ///
    /// Before that it reads from the store, whole and some 4 MiB at a time, the objects with the rows of those
    /// commits, as from then on nothing else has them.
    ///
    /// Each commit leaves an object of some 200 bytes in its place for good, so that no write that
    /// arrives late takes it.
    ///
    /// Nothing does it by itself. It doesn't stop the commits, several at once are fine, and dropping it
    /// halfway too. A handle that hadn't read those commits yet goes on from the checkpoint, and
    /// snapshots don't change.
    ///
    /// ```
    /// # async fn maintain(database: s3db::db::Database) -> anyhow::Result<()> {
    /// database.flush(std::time::Duration::from_secs(60)).await?;
    /// database.checkpoint().await?;
    /// database.trim().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Some may be trimmed by then, and nothing is lost: call this again.
    /// [`ErrorKind`](crate::ErrorKind):
    ///
    /// - `Corrupt`: a commit that was to be trimmed, or the newest checkpoint, is damaged, missing or isn't
    ///   the one that was there. Nothing after it is trimmed. An older checkpoint that is damaged only doesn't
    ///   count as one of the two. Or an object with flushed rows is missing or
    ///   damaged: then nothing is, as the log may be the last thing that has them. The text names it.
    /// - `Unconfirmed`: the store kept failing, or didn't delete an old checkpoint, or the runtime of the call was
    ///   shut down halfway.
    /// - `InvalidInput`: the call was polled outside of a runtime of tokio with timers.
    /// - `Refused`: it turned a request down.
    /// - `Config`: a newer version of this crate wrote the checkpoint that took the place of the one
    ///   known.
    pub async fn trim(&self) -> Result<u64> {
        in_runtime(self.0.log.trim()).await
    }

    /// Whether the commit that ended in `unknown` is stored: `true` if it is, for good, and
    /// `false` if it isn't and never will be. Any handle on the same database can tell, of
    /// whatever process.
    ///
    /// If nothing is in its position yet, this puts a record without changes there, so that it
    /// can't arrive any more. If it was this handle that sent it, and couldn't find out, it is
    /// sent again instead, and ends stored unless somebody else gets there first.
    ///
    /// It goes by the identifier of the record and by the digest of its bytes. If something altered the record
    /// in the store, which encryption prevents, it can never be told: neither answer would be true.
    ///
    /// # Errors
    ///
    /// **None of them says that it isn't stored.** [`ErrorKind`](crate::ErrorKind):
    ///
    /// - `Unconfirmed`: it still isn't known, for whatever reason, which the text has. The error
    ///   has the same [`Unknown`] again. If the text says that the record was altered, asking again doesn't
    ///   help: read what is there.
    /// - `Corrupt`: the log ends before that position. It lost records, or `unknown` is of
    ///   another database.
    /// - `InvalidInput`: no log has that position.
    pub async fn settle(&self, unknown: &Unknown, timeout: Duration) -> Result<bool> {
        self.0.settle(*unknown, timeout).await
    }

    /// The database as this handle knows it: with every commit that it has confirmed, and those
    /// of others up to the last one it has seen. It sends no request.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        Snapshot::new(&self.0.log)
    }

    /// The database with every commit that anybody had confirmed when this was called.
    ///
    /// It ends also while others go on writing, however fast: it may have some of what is committed
    /// meanwhile, and doesn't wait for the rest. Dropping it halfway is fine, and [`Self::snapshot`] has what was
    /// read until then.
    ///
    /// # Errors
    ///
    /// [`ErrorKind`](crate::ErrorKind) `Refused`, `Config` and `Corrupt` as in
    /// [`Self::commit`], `InvalidInput` if it is polled outside of a runtime of tokio with timers, and `Unconfirmed` if the
    /// store kept failing or that runtime was shut down halfway. [`Self::snapshot`] goes on working.
    pub async fn latest(&self) -> Result<Snapshot> {
        in_runtime(self.0.log.follow()).await?;
        Ok(self.snapshot())
    }
}
