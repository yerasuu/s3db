//! The second checkpoint that a trimmed log needs, section 8.2 of `docs/s3db-commit-log.md`.

use super::checkpoint::{Checkpoint, Placed, warn_of_damage};
use super::committer::Committer;
use super::log::Log;
use super::patience::insist;
use super::queue::Size;
use super::record::is_remnant;
use super::ticket::Work;
use super::trim::missing;
use crate::error::{ErrorKind, is_corrupt};
use anyhow::Result;
use std::sync::Arc;
use std::time::Duration;

/// For a record without changes. The call has no timeout of its own, and the queue needs one.
const RECORD_TIMEOUT: Duration = Duration::from_secs(60);

impl Committer {
    /// Stores the state of the log. The position that it is of, or 0 if there are no records.
    ///
    /// Of one position there can only be one checkpoint. So if it is the only one that the database can be opened
    /// from, and nobody commits, there would be no way to get a second one: this adds a record without changes
    /// for it. Whatever is wrong with the others, they are left as they are.
    pub(super) async fn checkpoint(self: &Arc<Self>) -> Result<u64> {
        let lsn = match self.log.checkpoint().await? {
            // A log that goes on gets its second one by itself, and this costs nothing.
            Placed::New(lsn) => return Ok(lsn),
            Placed::Known(lsn) => lsn,
        };
        if lsn == 0 || !self.log.lacks_another_checkpoint(lsn).await? {
            return Ok(lsn);
        }
        let done = self.ask(Work::Close(lsn + 1), Size::default(), RECORD_TIMEOUT).await;
        done.map_err(|error| without_another(error, lsn))?;
        let (Placed::New(next) | Placed::Known(next)) = self.log.checkpoint().await?;
        Ok(next)
    }
}

/// The error of the record that was to be for the second checkpoint. Nobody has to ask what became of that one, as it
/// says nothing, so its [`Unknown`](super::Unknown) is left out.
fn without_another(error: anyhow::Error, lsn: u64) -> anyhow::Error {
    let kind = match ErrorKind::of(&error) {
        ErrorKind::Unavailable | ErrorKind::Overloaded => ErrorKind::Unconfirmed,
        kind => kind,
    };
    let text = format!("the checkpoint of position {lsn} is stored, and it is the only good one: {error:#}");
    kind.tag(anyhow::anyhow!(text))
}

impl Log {
    /// Whether the checkpoint `lsn`, which is stored, is the only one that the database can be opened from.
    /// Not if the log is whole, as then it is enough.
    async fn lacks_another_checkpoint(&self, lsn: u64) -> Result<bool> {
        if !self.is_trimmed_at(1).await? {
            return Ok(false);
        }
        for before in self.checkpoints_before(lsn).await?.into_iter().rev() {
            let key = self.root.checkpoint(before);
            let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
            if etag.is_none() {
                continue;
            }
            let flushed = match Checkpoint::open(self, &key, &stored, before) {
                Ok((checkpoint, _)) => checkpoint.flushed,
                Err(error) if is_corrupt(&error) => {
                    warn_of_damage(&key, &error);
                    continue;
                }
                // Whoever has that version can open the database from it.
                Err(error) if ErrorKind::of(&error) == ErrorKind::Config => return Ok(false),
                Err(error) => return Err(error),
            };
            // Its rows are in the log from there on.
            if !self.is_trimmed_at(flushed + 1).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn is_trimmed_at(&self, lsn: u64) -> Result<bool> {
        let key = self.root.log(lsn);
        let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        match etag {
            Some(_) => Ok(is_remnant(&stored)),
            None => Err(missing(&key)),
        }
    }
}
