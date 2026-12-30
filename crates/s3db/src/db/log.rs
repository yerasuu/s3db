//! Reading the log, sections 7.1 and 7.2 of `docs/s3db-commit-log.md`.

use super::bin::{Digest, Id};
use super::blocks::Blocks;
use super::checkpoint::PAGE_KEYS;
use super::format::{FIRST_LSN, Place, has_ssts};
use super::keys::Root;
use super::patience::insist;
use super::record::{Opened, is_remnant};
use super::state::Shared;
use super::trim::Past;
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::error::{ErrorKind, check, fail, is_corrupt};
use anyhow::Result;
use std::sync::Arc;

/// The log of a database, and what this handle has read of it.
pub(super) struct Log {
    pub(super) backend: Arc<dyn Backend>,
    pub(super) cipher: Arc<Cipher>,
    pub(super) root: Root,
    pub(super) database: Id,
    pub(super) state: Arc<Shared>,
    pub(super) past: Past,
    pub(super) blocks: Blocks,
}

/// What was at the next position.
#[derive(PartialEq, Eq)]
enum Next {
    /// At this one, when it was looked at. The committer of this handle may have gone past it since.
    Nothing(u64),
    Record,
    /// What is left of a record that was trimmed. The state is of a later position by now.
    Remnant,
}

impl Log {
    /// Where its `FORMAT` is.
    pub(super) fn place(&self) -> Place<'_> {
        Place {
            backend: self.backend.as_ref(),
            cipher: &self.cipher,
            root: &self.root,
        }
    }

    /// Reads what there is of it, for a handle that is about to be given out.
    pub(super) async fn read_whole(&self) -> Result<()> {
        let read = self.read_all().await;
        if read.as_ref().is_err_and(|error| !is_corrupt(error)) {
            return read;
        }
        // Of a database that is destroyed since `FORMAT` was read, what is gone looks like the end of the log,
        // or like damage. `FORMAT` says so before anything of it is deleted, and is deleted last.
        let is_there = self.place().still_has(self.database).await;
        match (read, is_there) {
            (_, Ok(false)) => fail!(
                Refused,
                "the database at {:?} was destroyed while it was being opened",
                self.root.as_str()
            ),
            (Ok(()), Err(error)) => Err(error),
            // That the store fails now, or that `FORMAT` is damaged as well, says less than the first error.
            (Err(_), Err(gone)) if ErrorKind::of(&gone) == ErrorKind::Refused => Err(gone),
            (read, _) => read,
        }
    }

    async fn read_all(&self) -> Result<()> {
        self.start().await?;
        if self.state.applied() > 0 {
            return Ok(());
        }
        let ssts = self.root.ssts();
        if !insist(&ssts, || has_ssts(self.backend.as_ref(), &self.root)).await? {
            return Ok(());
        }
        // Somebody may have written to the database since that look, and then the log has it by now.
        self.start().await?;
        check!(
            Corrupt,
            self.state.applied() > 0,
            "{} is missing, and there are objects under {ssts} that were stored after it: the log was lost, restore \
             it from a backup",
            self.root.log(FIRST_LSN)
        );
        Ok(())
    }

    /// Goes on to the newest checkpoint, and from there to the end of the log.
    async fn start(&self) -> Result<()> {
        self.load_checkpoint(self.state.applied(), 0).await?;
        self.follow_from(true).await
    }

    /// [`Self::follow`]. `is_new` is whether the state is of a position whose next ones nobody has
    /// looked at.
    async fn follow_from(&self, mut is_new: bool) -> Result<()> {
        loop {
            let empty = match self.advance().await? {
                Next::Record => continue,
                Next::Remnant => {
                    is_new = true;
                    continue;
                }
                Next::Nothing(_) if !is_new => return self.reaches_checkpoints(),
                Next::Nothing(lsn) => lsn,
            };
            // The log ends at the first empty position, unless its record was lost: then there
            // are others behind it.
            let next = self.root.log(empty);
            if !self.has_record_after(&next).await? {
                return self.reaches_checkpoints();
            }
            // They may also have been written since, and that one before them: by others, or by this
            // handle, which then is past it.
            check!(
                Corrupt,
                self.advance().await? != Next::Nothing(empty),
                "{next} is missing, and there are records after it: restore it from a backup"
            );
        }
    }

    /// An error if the log, which was read to its end, is shorter than when a checkpoint that was found
    /// damaged was stored: there was a record where it is of. One that can be read is checked as it is loaded.
    fn reaches_checkpoints(&self) -> Result<()> {
        let (end, damaged) = (self.state.applied(), self.past.damaged());
        check!(
            Corrupt,
            end >= damaged,
            "{} is damaged, and the log ends at {end}, before it: restore what is missing from a backup",
            self.root.checkpoint(damaged)
        );
        Ok(())
    }

    /// Whether the listing shows any record after `key`. Something else can be there: whoever is about to
    /// destroy the database puts an object in `log/` to check its listing with, and may die right then.
    async fn has_record_after(&self, key: &str) -> Result<bool> {
        let records = self.root.records();
        let mut from = Some(key.to_string());
        while let Some(after) = from {
            let page = insist(&records, || self.backend.list_page(&records, Some(&after), PAGE_KEYS)).await?;
            if page.entries.iter().any(|(key, _)| self.root.record_of(key).is_some()) {
                return Ok(true);
            }
            from = page.next_after;
        }
        Ok(false)
    }

    /// Applies what others have written, up to the first empty position. On return the state
    /// has every commit that was confirmed before the call.
    pub(super) async fn follow(&self) -> Result<()> {
        self.follow_from(false).await
    }

    /// [`Self::follow`], but no further than the position `lsn`.
    pub(super) async fn follow_to(&self, lsn: u64) -> Result<()> {
        while self.state.applied() < lsn && !matches!(self.advance().await?, Next::Nothing(_)) {}
        Ok(())
    }

    /// The identifier and the digest of the record at the position `lsn`, also if it was trimmed. `None` if
    /// there never was one.
    pub(super) async fn name_at(&self, lsn: u64) -> Result<Option<(Id, Digest)>> {
        let key = self.root.log(lsn);
        let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        if etag.is_none() {
            return Ok(None);
        }
        if is_remnant(&stored) {
            return self.name_in_remnant(&key, &stored, lsn).map(Some);
        }
        let id = Opened::new(&key, &stored, &self.cipher)?.id_at(self.database, lsn)?;
        Ok(Some((id, Digest::of(&stored))))
    }

    /// Applies the next record, if there is one.
    async fn advance(&self) -> Result<Next> {
        let lsn = self.state.applied() + 1;
        let key = self.root.log(lsn);
        // A cache may remember that nothing was there.
        let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        if etag.is_none() {
            return Ok(Next::Nothing(lsn));
        }
        if is_remnant(&stored) {
            let applied = self.state.applied();
            // Another call may have gone past it meanwhile, to the newest checkpoint: then there is
            // none after it.
            if applied < lsn {
                self.load_checkpoint(applied, lsn).await?;
            }
            return Ok(Next::Remnant);
        }
        let opened = Opened::new(&key, &stored, &self.cipher)?;
        self.apply(&key, &opened, lsn, &stored).await?;
        Ok(Next::Record)
    }

    pub(super) async fn apply(&self, key: &str, opened: &Opened<'_>, lsn: u64, stored: &[u8]) -> Result<()> {
        let record = opened.record(self.database, lsn)?;
        let digest = Digest::of(stored);
        let losing = self.state.losing(key, &record, digest).await?;
        self.state.apply(key, record, digest, &losing)
    }
}
