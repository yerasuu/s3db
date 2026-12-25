//! A blob whose name leaves no room for the key a backup usually has it at, or can't have
//! that key next to those of other names.
//!
//! It is a blob all the same, under a prefix of its own and named after the hash, as
//! [`crate::record_keys`] has the records of such names: `.by-hash/<SHA-256>.json` for its
//! manifest, with the name in it, and `.by-hash/.parts/<SHA-256>/` for its parts.

use super::BlobSource;
use crate::backend::{is_clash, is_refused};
use crate::blob::Blob;
use crate::error::{ErrorKind, fail};
use crate::migrate::digest;
use crate::record_keys::{self, Whose, hashed_prefix, recorded};
use anyhow::{Result, anyhow};
use std::borrow::Cow;
use std::collections::BTreeMap;

/// Whether a blob goes there after `error`, from writing it at its usual key. Whatever the
/// length of its name is, unlike with [`record_keys::needs_hashed`]: a backup is only read
/// by listing it.
pub(super) fn needs_long(error: &anyhow::Error) -> bool {
    is_refused(error) || is_clash(error)
}

/// All of them in the backup seen as `view`.
fn long_blobs(view: &Blob) -> Blob {
    let prefix = hashed_prefix(&format!("{}/", view.prefix()));
    view.with_prefix(Cow::Owned(prefix.trim_end_matches('/').to_string()))
}

/// Where a backup has the blob of some name.
pub(super) struct LongBlob {
    pub(super) blobs: Blob,
    pub(super) hash: String,
}

impl LongBlob {
    pub(super) fn new(view: &Blob, name: &str) -> Self {
        LongBlob {
            blobs: long_blobs(view),
            hash: digest(name.as_bytes()),
        }
    }

    /// What [`Blob::list_names`] of the backup says for it.
    pub(super) fn listed(&self) -> String {
        format!("{}{}", hashed_prefix(""), self.hash)
    }
}

/// What a backup of blobs holds, by the names they had.
pub(super) struct HeldBlobs<'a> {
    view: &'a Blob,
    source: BlobSource<'a>,
    backup_id: &'a str,
    /// With where it is, if that isn't its usual key.
    names: BTreeMap<String, Option<LongBlob>>,
}

impl<'a> HeldBlobs<'a> {
    /// Of `listed`, what [`Blob::list_names`] says of `view`. Reads those that aren't at
    /// their usual key whole.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Corrupt`] if one can't be read, isn't the one its key says, or is
    /// there twice.
    pub(super) async fn check(
        source: BlobSource<'a>,
        view: &'a Blob,
        backup_id: &'a str,
        listed: Vec<String>,
    ) -> Result<Self> {
        let prefix = format!("{}/", view.prefix());
        let mut held = HeldBlobs {
            view,
            source,
            backup_id,
            names: BTreeMap::new(),
        };
        for listed in listed {
            let key = format!("{prefix}{listed}.json");
            let (name, long) = match recorded(&key, &prefix) {
                Some(Whose::Name(name)) => (name.to_string(), None),
                Some(Whose::Hash(hash)) => {
                    let name = record_keys::name_at(source.backend.as_ref(), source.cipher, &key, hash)
                        .await?
                        .ok_or_else(|| held.vanished(&listed))?;
                    let long = LongBlob::new(view, &name);
                    held.read_at(&name, Some(&long)).await?;
                    (name, Some(long))
                }
                None => fail!(Corrupt, "{key}: not the key of a blob in backup {backup_id}"),
            };
            // Whichever came last would win, and one of them isn't what was backed up.
            if held.names.insert(name, long).is_some() {
                fail!(Corrupt, "{key}: the backup has another blob of the same name");
            }
        }
        Ok(held)
    }

    pub(super) fn names(&self) -> impl Iterator<Item = &String> {
        self.names.keys()
    }

    pub(super) fn has(&self, name: &str) -> bool {
        self.names.contains_key(name)
    }

    pub(super) async fn read(&self, name: &str) -> Result<Vec<u8>> {
        self.read_at(name, self.names.get(name).and_then(Option::as_ref)).await
    }

    async fn read_at(&self, name: &str, long: Option<&LongBlob>) -> Result<Vec<u8>> {
        let (blobs, at) = match long {
            Some(long) => (&long.blobs, long.hash.as_str()),
            None => (self.view, name),
        };
        // Uncached: `delete_backup` frees an id, so what is cached under it may belong to a
        // backup that is gone.
        let (body, _) = blobs.get_uncached(self.source.backend, self.source.cipher, at).await?;
        body.ok_or_else(|| self.vanished(name))
    }

    fn vanished(&self, name: &str) -> anyhow::Error {
        ErrorKind::Corrupt.tag(anyhow!("blob {name}: vanished from backup {}", self.backup_id))
    }
}
