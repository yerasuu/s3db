//! Reads as of one position of the log, section 7.3 of `docs/s3db-commit-log.md`.

use super::bin::Bin;
use super::drive::in_runtime;
use super::log::Log;
use super::lookup::{Failure, Wanted};
use super::state::{View, no_table};
use crate::error::ErrorKind;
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
/// The rows that are replaced or flushed while it exists stay in memory for it, so don't keep one
/// for longer than it is read.
pub struct Snapshot {
    pub(super) log: Arc<Log>,
    pub(super) view: View,
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("lsn", &self.view.lsn)
            .finish_non_exhaustive()
    }
}

impl Snapshot {
    pub(super) fn new(log: &Arc<Log>) -> Self {
        Snapshot {
            log: Arc::clone(log),
            view: log.state.hold(),
        }
    }

    /// The position of the last record it has, or 0 if there was none.
    #[must_use]
    pub fn lsn(&self) -> u64 {
        self.view.lsn
    }

    /// The row of `key`, or `None` if there is none.
    ///
    /// A row that [`Database::flush`](super::Database::flush) moved out of the log is read from the
    /// store, and so is one of a [`Batch`](super::Batch) over 64 KiB. Any other is in memory. If the
    /// store fails, it goes on trying for some seconds.
    ///
    /// Each handle keeps what it read last of the store, up to 32 MiB, and reads it again from there. It
    /// was checked by then, but it doesn't tell whether the object is still in the store.
    ///
    /// # Errors
    ///
    /// **None of them says that there is no row.** [`ErrorKind`](crate::ErrorKind):
    ///
    /// - `NotFound`: `table` didn't exist as of this snapshot.
    /// - `Corrupt`: an object with rows is damaged, was replaced or is missing.
    /// - `Conflict`: this snapshot is too old, and an object that it needs was deleted since. Take
    ///   another one.
    /// - `Unconfirmed`: the store kept failing, or the runtime of the call was shut down halfway.
    /// - `InvalidInput`: the store has to be asked, and the call was polled outside of a runtime of tokio with timers.
    /// - `Refused`: it turned the request down.
    /// - `Config`: a newer version of this crate wrote what has to be read.
    pub async fn get(&self, table: &str, key: impl AsRef<[u8]>) -> Result<Option<Row>> {
        let Some(id) = self.view.tables.id(table) else {
            return Err(no_table(table));
        };
        let at = (id, key.as_ref());
        let held = self.log.state.row(&self.view, at);
        // A large transaction may have written it since.
        let rows = [Wanted {
            at,
            after: held.as_ref().map(|(version, _)| *version),
        }];
        let found = match self.view.objects.may_have(&rows[0]) {
            // Only what is asked of the store needs a runtime.
            true => in_runtime(self.look_up(&rows)).await?,
            false => None,
        };
        let row = found
            .map(|(version, value)| (version, value.map(|value| value.0)))
            .or(held);
        Ok(row.and_then(|(version, value)| value.map(|value| Row { value, version })))
    }

    /// What the objects have of the only one of `rows`.
    async fn look_up(&self, rows: &[Wanted<'_>; 1]) -> Result<Option<(Version, Option<Bin>)>> {
        let found = self.log.look_up(&self.view.objects, rows, |row| row.value.clone());
        let found = found.await.map_err(|failure| match failure {
            Failure::Other(error) => error,
            Failure::TooOld => ErrorKind::Conflict.tag(anyhow::anyhow!(
                "the snapshot of position {} is too old: an object that it needs was deleted",
                self.view.lsn
            )),
        })?;
        Ok(found.into_iter().next().flatten())
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.log.state.release(&self.view);
    }
}
