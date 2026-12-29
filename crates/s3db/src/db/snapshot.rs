//! Reads as of one position of the log, section 7.3 of `docs/s3db-commit-log.md`.

use super::state::{Shared, Tables, no_table};
use anyhow::Result;
use std::sync::Arc;

/// Where a commit is in the order of all of them, and which commit wrote a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    // In this order, which is that of the derived `Ord`.
    pub(super) lsn: u64,
    pub(super) index: u32,
}

impl Version {
    /// The position of its record in the log, the first one being 1.
    #[must_use]
    pub fn lsn(self) -> u64 {
        self.lsn
    }

    /// The position of its transaction within the record, from 0.
    #[must_use]
    pub fn index(self) -> u32 {
        self.index
    }
}

/// A row as a [`Snapshot`] has it.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Row {
    pub value: Vec<u8>,
    /// Of the commit that wrote it.
    pub version: Version,
}

impl std::fmt::Debug for Row {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Not the value: it may end up in a log.
        f.debug_struct("Row")
            .field("bytes", &self.value.len())
            .field("version", &self.version)
            .finish()
    }
}

/// The database after one of its commits. It never changes, whoever writes meanwhile.
///
/// The rows that are replaced while it exists stay in memory for it, so don't keep one for
/// longer than it is read.
pub struct Snapshot {
    state: Arc<Shared>,
    lsn: u64,
    tables: Arc<Tables>,
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("lsn", &self.lsn)
            .finish_non_exhaustive()
    }
}

impl Snapshot {
    pub(super) fn new(state: &Arc<Shared>) -> Self {
        let (lsn, tables) = state.hold();
        Snapshot {
            state: Arc::clone(state),
            lsn,
            tables,
        }
    }

    /// The position of the last record it has, or 0 if there was none.
    #[must_use]
    pub fn lsn(&self) -> u64 {
        self.lsn
    }

    /// The row of `key`, or `None` if there is none.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::NotFound`](crate::ErrorKind::NotFound) if `table` didn't exist as of this snapshot.
    pub async fn get(&self, table: &str, key: impl AsRef<[u8]>) -> Result<Option<Row>> {
        let Some(id) = self.tables.id(table) else {
            return Err(no_table(table));
        };
        let row = self.state.row(self.lsn, id, key.as_ref());
        Ok(row.map(|(version, value)| Row { value, version }))
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.state.release(self.lsn);
    }
}
