//! The object that says when an entry of a [`Collection`] was created: where it is.
//!
//! It is `<prefix>/.created/<name>.json`. A store may take the name as a path
//! component and not with `.json` after it (the `files` engine with one over 241
//! bytes): there it is `<prefix>/.created/<name>/.time`, which fits wherever an
//! archived version does. No name has a component starting with a dot, so it can't be
//! the key of another one.
//!
//! As with [`crate::history_times`], the short key is for when the usual one is
//! refused, and a bucket can be moved to where either fits.

use crate::backend::{Backend, Cas, is_refused};
use crate::cipher::Cipher;
use crate::collection::{Collection, CreatedAt};
use crate::naming::validate_path;
use crate::payload::{list_all_keys, put_json};
use anyhow::Result;
use std::collections::BTreeSet;

const USUAL_SUFFIX: &str = ".json";
const SHORT_SUFFIX: &str = "/.time";

/// A component up to this many bytes has room for `.json` in every store there is, so
/// looking for its time takes no second read.
const ROOMY_COMPONENT_BYTES: usize = 100;

fn may_lack_room(name: &str) -> bool {
    name.rsplit('/')
        .next()
        .is_some_and(|last| last.len() > ROOMY_COMPONENT_BYTES)
}

/// The creation times of one entry as stored, sealed.
pub(crate) struct CreationRecord {
    pub(crate) key: String,
    pub(crate) sealed: Vec<u8>,
    /// `None` if there is no such object.
    pub(crate) etag: Option<String>,
}

#[derive(Clone, Copy)]
enum Read {
    Cached,
    Uncached,
}

async fn read(backend: &dyn Backend, key: &str, how: Read) -> Result<(Vec<u8>, Option<String>)> {
    match how {
        Read::Cached => backend.get(key).await,
        Read::Uncached => backend.get_uncached(key).await,
    }
}

impl Collection {
    /// Where every creation time is.
    pub(crate) fn created_prefix(&self) -> String {
        format!("{}/.created/", self.prefix)
    }

    pub(crate) fn created_at_key(&self, name: &str) -> Result<String> {
        validate_path(name, "entity name")?;
        Ok(format!("{}{name}{USUAL_SUFFIX}", self.created_prefix()))
    }

    /// For a store that refuses [`Self::created_at_key`].
    fn short_created_at_key(&self, name: &str) -> Result<String> {
        validate_path(name, "entity name")?;
        Ok(format!("{}{name}{SHORT_SUFFIX}", self.created_prefix()))
    }

    /// What is stored now as the creation times of `name`.
    pub(crate) async fn find_creation(&self, backend: &dyn Backend, name: &str) -> Result<CreationRecord> {
        self.look_for_creation(backend, name, Read::Uncached).await
    }

    /// [`Self::find_creation`] where an answer from a cache will do.
    pub(crate) async fn find_creation_cached(&self, backend: &dyn Backend, name: &str) -> Result<CreationRecord> {
        self.look_for_creation(backend, name, Read::Cached).await
    }

    async fn look_for_creation(&self, backend: &dyn Backend, name: &str, how: Read) -> Result<CreationRecord> {
        let key = self.created_at_key(name)?;
        match read(backend, &key, how).await {
            Ok((sealed, etag)) if etag.is_some() || !may_lack_room(name) => {
                return Ok(CreationRecord { key, sealed, etag });
            }
            Err(error) if !is_refused(&error) => return Err(error),
            Ok(_) | Err(_) => {}
        }
        let key = self.short_created_at_key(name)?;
        let (sealed, etag) = read(backend, &key, how).await?;
        Ok(CreationRecord { key, sealed, etag })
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
        // Only the store tells of what is at the key written to, not at the other one.
        if may_lack_room(name) && self.find_creation(backend, name).await?.etag.is_some() {
            return Ok(Cas::Conflict);
        }
        match put_json(backend, &self.created_at_key(name)?, record, None, cipher).await {
            Err(error) if is_refused(&error) => {
                put_json(backend, &self.short_created_at_key(name)?, record, None, cipher).await
            }
            stored => stored,
        }
    }

    /// Every name with a creation time.
    pub(crate) async fn created_names(&self, backend: &dyn Backend) -> Result<BTreeSet<String>> {
        let prefix = self.created_prefix();
        let keys = list_all_keys(backend, &prefix).await?;
        let names = keys.iter().filter_map(|key| {
            let record = key.strip_prefix(&prefix)?;
            let name = record
                .strip_suffix(USUAL_SUFFIX)
                .or_else(|| record.strip_suffix(SHORT_SUFFIX))?;
            validate_path(name, "entity name").is_ok().then(|| name.to_string())
        });
        Ok(names.collect())
    }
}
