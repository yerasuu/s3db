//! A file that is never synced, for what doesn't outlive the process that has it open.

use redb::backends::FileBackend;
use redb::{BackendError, StorageBackend};
use std::fs::File;

/// Without a sync nobody is told that the disk lost a write, and it may give back what was there before. So
/// what is read has to be checked against something kept elsewhere. Nor is the file locked.
#[derive(Debug)]
pub(crate) struct Unsynced(FileBackend);

impl Unsynced {
    pub(crate) fn new(file: File) -> Self {
        Unsynced(FileBackend::new(file))
    }
}

impl StorageBackend for Unsynced {
    fn len(&self) -> Result<u64, BackendError> {
        self.0.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.0.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.0.set_len(len)
    }

    /// `redb` can go without durability by itself, but then it doesn't use the room of what was removed
    /// again until a commit that has it.
    fn sync_data(&self) -> Result<(), BackendError> {
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.0.write(offset, data)
    }
}
