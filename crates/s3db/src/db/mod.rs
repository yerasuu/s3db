//! The new engine: a database over a log of commits shared by every process that writes to
//! it.
//!
//! **Under construction.** A database can be created and opened, and nothing else yet.
//! Its protocol is `docs/s3db-commit-log.md` in the repository.
//!
//! A database is a root in a bucket: a prefix with everything of it below, next to
//! whatever else the bucket holds. Nothing else may write or delete there, bucket
//! lifecycle rules included.
//!
//! It works on every driver but the deprecated `files` engine of `local`, which fails with
//! [`crate::ErrorKind::Config`]: move those buckets to `redb` with `s3db-local-migrate`.
//!
//! ```
//! use s3db::db::{Database, NewDatabase, Options};
//! use s3db::{Backend, Cipher};
//! use std::sync::Arc;
//!
//! async fn start(backend: Arc<dyn Backend>, cipher: Arc<Cipher>) -> anyhow::Result<Database> {
//!     let new = NewDatabase::new(1_000_000, 100_000);
//!     Database::open_or_create(backend, cipher, "app/main", new, Options::default()).await
//! }
//! ```

mod format;
mod keys;
mod presence;

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::error::check;
use anyhow::Result;
use format::{Id, Place};
use keys::Root;
pub(crate) use presence::{refuse_databases, trace_in_key, trace_in_store};
use std::sync::Arc;

/// What is decided when a database is created, and stored in it: every process that opens
/// it has to go by the same values, so they are not [`Options`].
///
/// There is no default, as they can't be guessed. Both count commits, not time.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NewDatabase {
    key_window: u64,
    retention: u64,
}

impl NewDatabase {
    /// `key_window` is for how many commits the idempotency key of a transaction is
    /// remembered: repeating one later may apply it twice. `retention` is for how many the
    /// data that was replaced is kept, for the reads still using it.
    ///
    /// Both have to be 1 at least, which is checked when they are used.
    #[must_use]
    pub fn new(key_window: u64, retention: u64) -> Self {
        NewDatabase { key_window, retention }
    }
}

/// How this process uses a database. Another one may open it with others. There is none
/// yet.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Options {}

/// An open database. Cloning it is cheap, and the clones are the same handle.
#[derive(Clone)]
pub struct Database(Arc<Inner>);

struct Inner {
    backend: Arc<dyn Backend>,
    cipher: Arc<Cipher>,
    root: Root,
    id: Id,
}

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database")
            .field("root", &self.0.root.as_str())
            .field("id", &self.0.id)
            .field("backend", &self.0.backend)
            .field("cipher", &self.0.cipher)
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
    /// - `InvalidInput`: `root` or `new` is not valid.
    /// - `Config`: a newer version of this crate made the database, or `backend` is the
    ///   `files` engine.
    /// - `Refused`: there is an object at `root` or at a prefix of it (`a` for `a/b`), or
    ///   the store turned the request down.
    /// - `Corrupt`: the database can't be read, by damage or with this `cipher`, or has data
    ///   and lost its `FORMAT` object.
    /// - `Unconfirmed`: the store kept failing. The database may have been created: call this
    ///   again.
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
        Self::load(backend, cipher, root, Some(&new), options).await
    }

    /// Opens the database at `root`, which has to exist.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::NotFound`](crate::ErrorKind::NotFound) if there is none. The rest, as in
    /// [`Self::open_or_create`].
    pub async fn open(backend: Arc<dyn Backend>, cipher: Arc<Cipher>, root: &str, options: Options) -> Result<Self> {
        Self::load(backend, cipher, root, None, options).await
    }

    async fn load(
        backend: Arc<dyn Backend>,
        cipher: Arc<Cipher>,
        root: &str,
        new: Option<&NewDatabase>,
        Options {}: Options,
    ) -> Result<Self> {
        let root = Root::new(root)?;
        let place = Place {
            backend: backend.as_ref(),
            cipher: &cipher,
            root: &root,
        };
        let id = place.load(new).await?.database;
        Ok(Database(Arc::new(Inner {
            backend,
            cipher,
            root,
            id,
        })))
    }
}
