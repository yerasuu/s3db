//! The object that says when an entry of a [`Collection`] was created, under
//! `<prefix>/.created/` as [`crate::record_keys`] says.

use crate::backend::{Backend, Cas, delete_marking};
use crate::cipher::Cipher;
use crate::collection::{Collection, CreatedAt, MAX_UPDATE_ATTEMPTS};
use crate::doubt::or_look_again;
use crate::naming::validate_path;
use crate::nesting::ENTRY_SUFFIX;
use crate::payload::get_record;
use crate::record_keys::{self, Found, Layout, Read, RecordKey, may_lack_room, needs_hashed};
use anyhow::Result;
use serde::{Deserialize, Serialize};

/// The keys that the entry of a creation record has been created at, for [`crate::run_update`] to tell them from an object
/// of the application. The place of the record only has its prefix and its name.
///
/// More than one if collections with the same prefix and different layouts have an entry of that name: they share the
/// record. None if it doesn't say, as in every record up to 0.8. It is taken to be of `<prefix>/<name>.json` then, so
/// one of an entry that is there, as most are, needs to say nothing.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct EntryKeys(Vec<String>);

impl EntryKeys {
    /// `usual` is the [`Collection::usual_key`] of the entry, here and below.
    pub(crate) fn only(key: &str, usual: &str) -> Self {
        EntryKeys(if key == usual {
            Vec::new()
        } else {
            vec![key.to_string()]
        })
    }

    pub(crate) fn is_unsaid(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn has(&self, key: &str, usual: &str) -> bool {
        match self.0.as_slice() {
            [] => key == usual,
            keys => keys.iter().any(|known| known == key),
        }
    }

    /// Those of both. One that doesn't say may be of an entry at the usual key, which has to stay known.
    pub(crate) fn and(&self, other: &EntryKeys, usual: &str) -> Self {
        if self.is_unsaid() && other.is_unsaid() {
            return EntryKeys::default();
        }
        let said = |keys: &EntryKeys| match keys.is_unsaid() {
            true => vec![usual.to_string()],
            false => keys.0.clone(),
        };
        let mut keys = said(self);
        for key in said(other) {
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        EntryKeys(keys)
    }
}

impl Collection {
    /// The key that `name` has in a collection with this prefix and the default layout.
    pub(crate) fn usual_key(&self, name: &str) -> String {
        format!("{}/{name}{ENTRY_SUFFIX}", self.prefix)
    }

    /// The key that `name` has in this one, to be stored.
    pub(crate) fn entry_keys(&self, name: &str) -> Result<EntryKeys> {
        Ok(EntryKeys::only(&self.key(name)?, &self.usual_key(name)))
    }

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
            let merged = match &stored {
                Some((stored, _)) => stored.merged(&times, &self.usual_key(name)),
                None => times,
            };
            if stored.as_ref().is_none_or(|(stored, _)| *stored != merged) {
                let stored_etag = stored.as_ref().map(|(_, etag)| etag.as_str());
                if or_look_again(usual.put_here(backend, cipher, &merged, stored_etag).await)? == Cas::Conflict {
                    continue;
                }
            }
            // Changed by a call that had found it before the other one was there.
            if or_look_again(delete_marking(backend, &hashed.key, &etag).await)? == Cas::Ok {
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
