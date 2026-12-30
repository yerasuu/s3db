//! How a commit fails, section 10 of `docs/s3db-commit-log.md`: either nothing of it is
//! stored, and never will be, or nobody can tell.

use super::bin::{Digest, Id};
use super::patience::is_definitive;
use crate::backend::{is_permanent, permanent};
use crate::error::ErrorKind;
use anyhow::{Result, bail};
use std::fmt::Display;

/// The error of a commit that may be stored, or be stored a moment later, but only at the
/// position [`Self::lsn`]. [`ErrorKind::of`] gives [`ErrorKind::Unconfirmed`] for it.
///
/// [`Database::settle`](super::Database::settle) finds out, also from another process and later
/// on: keep what [`Self::lsn`], [`Self::record`] and [`Self::digest`] return, and build it again
/// with [`Self::new`].
///
/// ```
/// use s3db::db::{Batch, Database, Unknown};
/// use std::time::Duration;
///
/// /// Whether `batch` is stored. With an error of the class `Unconfirmed` that isn't known yet.
/// async fn is_committed(database: &Database, batch: Batch) -> anyhow::Result<bool> {
///     let timeout = Duration::from_secs(10);
///     let Err(error) = database.commit(batch, timeout).await else {
///         return Ok(true);
///     };
///     match error.downcast_ref::<Unknown>() {
///         Some(unknown) => database.settle(unknown, timeout).await,
///         None => Err(error),
///     }
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unknown {
    lsn: u64,
    record: Id,
    digest: Digest,
}

impl Unknown {
    /// The one that had this [`Self::lsn`], [`Self::record`] and [`Self::digest`].
    #[must_use]
    pub fn new(lsn: u64, record: [u8; 16], digest: [u8; 32]) -> Self {
        Self::of(lsn, record.into(), digest.into())
    }

    pub(super) fn of(lsn: u64, record: Id, digest: Digest) -> Self {
        Unknown { lsn, record, digest }
    }

    /// The only position of the log where it can be.
    #[must_use]
    pub fn lsn(&self) -> u64 {
        self.lsn
    }

    /// The identifier of its record, which no other one has.
    #[must_use]
    pub fn record(&self) -> [u8; 16] {
        self.record.bytes()
    }

    /// The SHA-256 of its record as it was sent. The identifier alone doesn't tell whether what is
    /// stored still says what was asked for, which without encryption nothing else would.
    #[must_use]
    pub fn digest(&self) -> [u8; 32] {
        self.digest.bytes()
    }

    pub(super) fn id(&self) -> Id {
        self.record
    }

    pub(super) fn sent(&self) -> Digest {
        self.digest
    }

    /// Whether the record that is or was at its position, with these `id` and `digest`, is the one that was
    /// sent.
    ///
    /// # Errors
    ///
    /// It is, but its bytes were changed, so neither answer would be true.
    pub(super) fn is(&self, id: Id, digest: Digest) -> Result<bool> {
        if id == self.record && digest != self.digest {
            bail!("its record was altered, and may say something else");
        }
        Ok(id == self.record)
    }

    /// As the error of a call. Of `cause` only the text is kept: its class, or its mark of a
    /// permanent error, would read as "nothing was written".
    pub(super) fn because(self, cause: impl Display) -> anyhow::Error {
        anyhow::Error::new(self).context(format!("couldn't tell whether it is stored: {cause:#}"))
    }
}

impl Display for Unknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Unknown { lsn, record, .. } = self;
        write!(f, "the record {record:?} may be at position {lsn} of the log")
    }
}

impl std::error::Error for Unknown {}

/// `error` for one more of those it is the answer to: its class, its text and whether it is
/// permanent. An error can't be cloned.
pub(super) fn same_failure(error: &anyhow::Error) -> anyhow::Error {
    let text = anyhow::anyhow!("{error:#}");
    let same = if is_permanent(error) { permanent(text) } else { text };
    ErrorKind::of(error).tag(same)
}

/// `error` for a caller whose write was never sent, or can't be stored any more. A request that
/// got no answer was another one, so it can't leave this one in doubt.
pub(super) fn not_stored(error: anyhow::Error) -> anyhow::Error {
    let kind = match ErrorKind::of(&error) {
        ErrorKind::Refused | ErrorKind::Config | ErrorKind::Corrupt => return error,
        // Not the class the store gave it: `NotFound` would be of a table.
        _ if is_definitive(&error) => ErrorKind::Refused,
        _ => ErrorKind::Unavailable,
    };
    kind.context(error, "nothing was written")
}
