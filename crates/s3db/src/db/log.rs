//! Reading the log, sections 7.1 and 7.2 of `docs/s3db-commit-log.md`.

use super::bin::{Digest, Id};
use super::keys::Root;
use super::patience::insist;
use super::record::{Opened, is_remnant};
use super::state::Shared;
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
    pub(super) state: Arc<Shared>,
}

impl Log {
    /// Reads all of it, for a handle that is about to be given out.
    pub(super) async fn read_whole(&self) -> Result<()> {
        loop {
            self.follow().await?;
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
                self.advance().await?,
                "{next} is missing, and there are records after it: restore it from a backup"
            );
        }
    }

    /// Applies what others have written, up to the first empty position. On return the state
    /// has every commit that was confirmed before the call.
    pub(super) async fn follow(&self) -> Result<()> {
        while self.advance().await? {}
        Ok(())
    }

    /// [`Self::follow`], but no further than the position `lsn`.
    pub(super) async fn follow_to(&self, lsn: u64) -> Result<()> {
        while self.state.applied() < lsn && self.advance().await? {}
        Ok(())
    }

    /// The identifier of the record at the position `lsn`, if there is one.
    pub(super) async fn id_at(&self, lsn: u64) -> Result<Option<Id>> {
        let key = self.root.log(lsn);
        let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        if etag.is_none() {
            return Ok(None);
        }
        check_not_trimmed(&key, &stored)?;
        Opened::new(&key, &stored, &self.cipher)?
            .id_at(self.database, lsn)
            .map(Some)
    }

    /// Applies the next record, if there is one.
    async fn advance(&self) -> Result<bool> {
        let lsn = self.state.applied() + 1;
        let key = self.root.log(lsn);
        // A cache may remember that nothing was there.
        let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        if etag.is_none() {
            return Ok(false);
        }
        check_not_trimmed(&key, &stored)?;
        let opened = Opened::new(&key, &stored, &self.cipher)?;
        self.apply(&key, &opened, lsn, &stored)?;
        Ok(true)
    }

    pub(super) fn apply(&self, key: &str, opened: &Opened<'_>, lsn: u64, stored: &[u8]) -> Result<()> {
        let record = opened.record(self.database, lsn)?;
        self.state.apply(key, record, Digest::of(stored))
    }
}

fn check_not_trimmed(key: &str, stored: &[u8]) -> Result<()> {
    check!(
        Config,
        !is_remnant(stored),
        "{key} was trimmed, and this version of s3db can't start from a checkpoint: use a newer one"
    );
    Ok(())
}
