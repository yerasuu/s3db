//! A file whose locks outlast the database that is open in it.
//!
//! `redb` lets go of its locks as it closes. When a database is closed only to be opened again,
//! somebody else could take the file in between, for as long as the disk goes on failing.

use redb::backends::FileBackend;
use redb::{BackendError, StorageBackend};
use std::fs::File;
use std::ops::Bound;
use std::sync::Arc;

/// Locked by the first database that is opened over it, until the last clone is dropped. The
/// locks go with the open file, so another database opened over a clone takes them again.
#[derive(Debug, Clone)]
pub(crate) struct KeptFile(Arc<Held>);

#[derive(Debug)]
struct Held(FileBackend);

impl Drop for Held {
    /// Closing the file isn't enough: a child forked but not yet `exec`ed has a copy of the
    /// descriptor, which would keep the locks.
    fn drop(&mut self) {
        if let Err(e) = self.0.close() {
            tracing::debug!(target: "s3db::redb_file", error = %e, "couldn't unlock a file, closing it does");
        }
    }
}

impl KeptFile {
    pub(crate) fn new(file: File) -> Self {
        KeptFile(Arc::new(Held(FileBackend::new(file))))
    }
}

impl StorageBackend for KeptFile {
    fn len(&self) -> Result<u64, BackendError> {
        self.0.0.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.0.0.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.0.0.set_len(len)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        self.0.0.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.0.0.write(offset, data)
    }

    /// Not yet: see [`Held`].
    fn close(&self) -> Result<(), BackendError> {
        Ok(())
    }

    fn try_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<bool, BackendError> {
        self.0.0.try_lock_range(start, end)
    }

    fn try_lock_shared_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<bool, BackendError> {
        self.0.0.try_lock_shared_range(start, end)
    }

    fn lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.0.0.lock_range(start, end)
    }

    fn lock_shared_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.0.0.lock_shared_range(start, end)
    }

    fn unlock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.0.0.unlock_range(start, end)
    }

    fn query_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<bool, BackendError> {
        self.0.0.query_lock_range(start, end)
    }
}
