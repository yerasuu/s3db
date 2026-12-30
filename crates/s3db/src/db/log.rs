//! Reading the log, sections 7.1 and 7.2 of `docs/s3db-commit-log.md`.

use super::bin::{Digest, Id};
use super::keys::Root;
use super::patience::insist;
use super::record::{Opened, is_remnant};
use super::state::Shared;
use super::trim::Past;
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::error::check;
use anyhow::Result;
use std::sync::Arc;

/// The log of a database, and what this handle has read of it.
pub(super) struct Log {
    pub(super) backend: Arc<dyn Backend>,
    pub(super) cipher: Arc<Cipher>,
    pub(super) root: Root,
    pub(super) database: Id,
    pub(super) state: Shared,
    pub(super) past: Past,
}

/// What was at the next position.
#[derive(PartialEq, Eq)]
enum Next {
    Nothing,
    Record,
    /// What is left of a record that was trimmed. The state is that of a later checkpoint by now.
    Remnant,
}

impl Log {
    /// Reads what there is of it, for a handle that is about to be given out.
    pub(super) async fn read_whole(&self) -> Result<()> {
        self.load_checkpoint(self.state.applied(), 0).await?;
        self.follow_from(true).await
    }

    /// [`Self::follow`]. `is_new` is whether the state is of a position whose next ones nobody has
    /// looked at.
    async fn follow_from(&self, mut is_new: bool) -> Result<()> {
        loop {
            match self.advance().await? {
                Next::Record => continue,
                Next::Remnant => {
                    is_new = true;
                    continue;
                }
                Next::Nothing if !is_new => return Ok(()),
                Next::Nothing => {}
            }
            // The log ends at the first empty position, unless its record was lost: then there
            // are others behind it.
            let next = self.root.log(self.state.applied() + 1);
            let records = self.root.records();
            let behind = insist(&records, || self.backend.list_page(&records, Some(&next), 1)).await?;
            if behind.entries.is_empty() {
                return Ok(());
            }
            // They may also have been written since, and that one before them.
            check!(
                Corrupt,
                self.advance().await? != Next::Nothing,
                "{next} is missing, and there are records after it: restore it from a backup"
            );
        }
    }

    /// Applies what others have written, up to the first empty position. On return the state
    /// has every commit that was confirmed before the call.
    pub(super) async fn follow(&self) -> Result<()> {
        self.follow_from(false).await
    }

    /// [`Self::follow`], but no further than the position `lsn`.
    pub(super) async fn follow_to(&self, lsn: u64) -> Result<()> {
        while self.state.applied() < lsn && self.advance().await? != Next::Nothing {}
        Ok(())
    }

    /// The identifier of the record at the position `lsn`, also if it was trimmed. `None` if there never
    /// was one.
    pub(super) async fn id_at(&self, lsn: u64) -> Result<Option<Id>> {
        let key = self.root.log(lsn);
        let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        if etag.is_none() {
            return Ok(None);
        }
        if is_remnant(&stored) {
            return self.id_in_remnant(&key, &stored, lsn).map(Some);
        }
        Opened::new(&key, &stored, &self.cipher)?
            .id_at(self.database, lsn)
            .map(Some)
    }

    /// Applies the next record, if there is one.
    async fn advance(&self) -> Result<Next> {
        let lsn = self.state.applied() + 1;
        let key = self.root.log(lsn);
        // A cache may remember that nothing was there.
        let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        if etag.is_none() {
            return Ok(Next::Nothing);
        }
        if is_remnant(&stored) {
            self.load_checkpoint(self.state.applied(), lsn).await?;
            return Ok(Next::Remnant);
        }
        let opened = Opened::new(&key, &stored, &self.cipher)?;
        self.apply(&key, &opened, lsn, &stored)?;
        Ok(Next::Record)
    }

    pub(super) fn apply(&self, key: &str, opened: &Opened<'_>, lsn: u64, stored: &[u8]) -> Result<()> {
        let record = opened.record(self.database, lsn)?;
        self.state.apply(key, record, Digest::of(stored))
    }
}
