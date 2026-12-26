//! The object that says when an entry of a [`Collection`] was created, under
//! `<prefix>/.created/` as [`crate::record_keys`] says.

use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::collection::{Collection, CreatedAt, MAX_UPDATE_ATTEMPTS};
use crate::naming::validate_path;
use crate::payload::{delete_unchanged, get_record};
use crate::record_keys::{self, Found, Layout, Read, RecordKey, may_lack_room, needs_hashed};
use anyhow::Result;

impl Collection {
    /// Where every creation time is.
    pub(crate) fn created_prefix(&self) -> String {
        format!("{}/.created/", self.prefix)
    }

    /// What is stored now as the creation times of `name`.
    pub(crate) async fn find_creation<'a>(&self, backend: &dyn Backend, name: &'a str) -> Result<Found<'a>> {
        validate_path(name, "entity name")?;
        record_keys::find(backend, &self.created_prefix(), name, Read::Uncached).await
    }

    /// [`Self::find_creation`] where an answer from a cache will do.
    pub(crate) async fn find_creation_cached<'a>(&self, backend: &dyn Backend, name: &'a str) -> Result<Found<'a>> {
        validate_path(name, "entity name")?;
        record_keys::find(backend, &self.created_prefix(), name, Read::Cached).await
    }

    /// Stores `record` as the creation times of `name`. [`Cas::Conflict`] if it has
    /// some already.
    pub(crate) async fn store_creation(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        record: &CreatedAt,
    ) -> Result<Cas> {
        validate_path(name, "entity name")?;
        let at = |layout| RecordKey::new(&self.created_prefix(), name, layout);
        // Only the store tells of what is at the key written to, not at the other one.
        if may_lack_room(name) && self.find_creation(backend, name).await?.etag.is_some() {
            return Ok(Cas::Conflict);
        }
        match at(Layout::Usual).put(backend, cipher, record, None).await {
            Err(error) if needs_hashed(name, &error) => at(Layout::Hashed).put(backend, cipher, record, None).await,
            stored => stored,
        }
    }

    /// Moves the creation times of `name` that are at their hashed key, if any are, to
    /// their usual one, for [`crate::compat::Step::MoveTimes`]. Into those already there:
    /// the entry may have been created again since, where only that key is looked at.
    ///
    /// Nobody deletes these records, so with both there nothing is lost if this dies.
    ///
    /// # Errors
    ///
    /// Among others, a [clash](crate::backend::clash) if they can't be at the usual key.
    /// Nothing has changed then.
    pub(crate) async fn move_creation(&self, backend: &dyn Backend, cipher: &Cipher, name: &str) -> Result<()> {
        validate_path(name, "entity name")?;
        let at = |layout| RecordKey::new(&self.created_prefix(), name, layout);
        let (usual, hashed) = (at(Layout::Usual), at(Layout::Hashed));
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            let Some((times, etag)) = get_record::<CreatedAt>(backend, &hashed.key, cipher).await? else {
                return Ok(());
            };
            let stored = get_record::<CreatedAt>(backend, &usual.key, cipher).await?;
            let merged = stored.as_ref().map_or(times, |(stored, _)| stored.merged(times));
            if stored.as_ref().is_none_or(|(stored, _)| *stored != merged) {
                let stored_etag = stored.as_ref().map(|(_, etag)| etag.as_str());
                if usual.put_here(backend, cipher, &merged, stored_etag).await? == Cas::Conflict {
                    continue;
                }
            }
            // Changed by a call that had found it before the other one was there.
            if delete_unchanged(backend, &hashed.key, &etag).await? == Cas::Ok {
                return Ok(());
            }
        }
        crate::error::fail!(
            Conflict,
            "{}: kept changing while it was being moved, try again",
            hashed.key
        )
    }
}
