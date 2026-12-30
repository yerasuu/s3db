//! Every `redb` file that this crate opens, whatever it is for, is opened and committed to through
//! here: the buckets of the local driver, the queues of [`crate::spool`] and the files of
//! [`crate::cache`]. By itself `redb` keeps up to 1 GiB of each in memory, and after one read or
//! write that fails it answers nothing more until the file is opened again (see [`handle`]).

mod handle;
mod kept;
mod unsynced;

pub(crate) use handle::{Handle, Lease, SameFile};
pub(crate) use kept::KeptFile;
pub(crate) use unsynced::Unsynced;

use crate::error::ErrorKind;
use anyhow::{Context, Result};
use redb::{Builder, CommitError, ConcurrencyMode, Database, DatabaseError, ReadOnlyDatabase, WriteTransaction};
use std::path::Path;

/// The page cache of a file that isn't a bucket: the system caches it too, and each process may have
/// several open.
pub(crate) const SIDE_FILE_CACHE_BYTES: usize = 8 * 1024 * 1024;

/// `cache_bytes` bounds the memory that `redb` keeps pages in. A write can go beyond it by its own
/// size.
pub(crate) fn builder(mode: ConcurrencyMode, cache_bytes: usize) -> Builder {
    let mut builder = Builder::new();
    builder.set_cache_size(cache_bytes);
    builder.set_concurrency_mode(mode);
    builder
}

/// To look at a file that somebody else may have open, which is then an error.
pub(crate) fn open_read_only(path: &Path) -> Result<ReadOnlyDatabase, DatabaseError> {
    builder(ConcurrencyMode::ExclusiveWriter, SIDE_FILE_CACHE_BYTES).open_read_only(path)
}

/// A transaction for what has to be on disk once it is committed.
pub(crate) fn begin_write(db: &Database) -> Result<WriteTransaction> {
    let mut write_txn = db.begin_write().context("beginning redb write transaction")?;
    // What it does anyway where processes share the file. With a single sync for the pages and
    // the header that names them, one that fails can leave the header on disk and not the pages,
    // which the system then shows until it forgets them.
    write_txn.set_two_phase_commit(true);
    Ok(write_txn)
}

/// An error is [`ErrorKind::Unconfirmed`] unless nothing was stored for sure.
pub(crate) fn commit(write_txn: WriteTransaction, doing: &'static str) -> Result<()> {
    write_txn.commit().map_err(|error| match error {
        // Rolled back.
        CommitError::TransactionPoisoned => anyhow::Error::new(error).context(doing),
        // It may have failed after the commit was on disk.
        _ => ErrorKind::Unconfirmed.context(error, format!("{doing}, which may have been stored or not")),
    })
}
