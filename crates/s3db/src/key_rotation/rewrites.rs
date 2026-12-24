//! Keeps the deletes that were under way while [`super::reencrypt`] rewrote
//! their entries.

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::collection::{Archived, Collection, PurgeState, Tombstone};
use crate::payload::put_json;
use crate::txn::sealed_hash;
use anyhow::{Context, Result};
use std::collections::HashMap;

const TOMBSTONE_DIR: &str = "/.deleted/";

/// The collection and the name of the entry that the tombstone at `key` is for,
/// if it is one's.
pub(super) fn tombstone_of(key: &str) -> Option<(&str, &str)> {
    let (collection, name) = key.split_once(TOMBSTONE_DIR)?;
    Some((collection, name.strip_suffix(".json")?))
}

struct Rewrite {
    key: String,
    /// [`sealed_hash`] of what was written.
    hash: String,
}

/// What a run has rewritten, to find the deletes that lost track of it.
///
/// A delete names the version it is for by its etag. One that starts during the
/// run and isn't confirmed leaves that name in its tombstone, for a sweep to
/// finish. Rewriting the entry changes the etag, and the sweep would take it
/// for another value, stored after the delete: it would record the delete as
/// done and the entry would stay.
///
/// Sweeps recognise it by its nonce, also after a run that was killed. This is
/// for those of v0.7.1 and older, which don't.
#[derive(Default)]
pub(super) struct Rewrites {
    by_old_etag: HashMap<String, Vec<Rewrite>>,
    /// The tombstones from before the run. Up to v0.6.3 the `local` engines
    /// reused etags, so one of these may name the etag of an entry created
    /// after the delete it stands for.
    earlier: HashMap<String, Tombstone>,
}

impl Rewrites {
    pub(super) fn add_earlier_tombstone(&mut self, key: &str, tombstone: Tombstone) {
        self.earlier.insert(key.to_string(), tombstone);
    }

    /// To be called before the write, which can land and still report an error.
    pub(super) fn add(&mut self, key: &str, old_etag: String, resealed: &[u8]) {
        self.by_old_etag.entry(old_etag).or_default().push(Rewrite {
            key: key.to_string(),
            hash: sealed_hash(resealed),
        });
    }

    /// Makes the tombstones left during the run name what their entries were
    /// rewritten as. Deleting it is still up to the sweep.
    ///
    /// # Errors
    ///
    /// The first failure, once every tombstone has been tried.
    pub(super) async fn keep_deletes_owed(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        if self.by_old_etag.is_empty() {
            return Ok(());
        }
        let mut first_failure = None;
        for (key, _size) in backend.list_prefix("").await? {
            let Some((collection, name)) = tombstone_of(&key) else {
                continue;
            };
            if let Err(error) = self.keep_owed(backend, cipher, &key, collection, name).await {
                first_failure.get_or_insert(error.context(format!("updating the tombstone {key}")));
            }
        }
        first_failure.map_or(Ok(()), Err)
    }

    async fn keep_owed(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        tombstone_key: &str,
        collection: &str,
        name: &str,
    ) -> Result<()> {
        let (sealed, tombstone_etag) = backend.get_uncached(tombstone_key).await?;
        // One that doesn't open is in the report already, or somebody else's.
        let Some(tombstone) = cipher
            .open(tombstone_key, &sealed)
            .ok()
            .and_then(|plain| crate::msgpack::from_slice::<Tombstone>(&plain).ok())
        else {
            return Ok(());
        };
        let Some(old_etag) = tombstone.restore_etag.as_deref() else {
            return Ok(());
        };
        let is_earlier = self.earlier.get(tombstone_key).is_some_and(|earlier| {
            earlier.deleted_at_ms == tombstone.deleted_at_ms && earlier.restore_etag == tombstone.restore_etag
        });
        if is_earlier {
            return Ok(());
        }
        let owner = Collection::new_owned(collection.to_string());
        let rewrites = self.by_old_etag.get(old_etag).into_iter().flatten();
        for rewrite in rewrites.filter(|rewrite| is_entry(&rewrite.key, collection, name, old_etag)) {
            // Still there as it was rewritten, so the delete never landed, even
            // if a sweep has recorded it as done in the meantime.
            let (entry, Some(etag)) = backend.get_uncached(&rewrite.key).await? else {
                continue;
            };
            if sealed_hash(&entry) != rewrite.hash {
                continue;
            }
            let plain = cipher
                .open(&rewrite.key, &entry)
                .with_context(|| format!("couldn't open {}", rewrite.key))?;
            let archive_key = owner.history_key(name, old_etag)?;
            let (archive, _) = backend.get_uncached(&archive_key).await?;
            if cipher.open(&archive_key, &archive).ok().as_ref() != Some(&plain) {
                continue;
            }
            // Before the tombstone, because `restore` looks for the archive
            // under the etag that one names.
            let archived = Archived {
                plain,
                times: owner.version_times(backend, cipher, name, old_etag).await?,
            };
            if owner.archive_beside(backend, cipher, name, &etag, 1, &archived).await? != etag {
                continue;
            }
            let owed = Tombstone {
                purge_state: PurgeState::Pending,
                restore_etag: Some(etag),
                ..tombstone
            };
            // A conflict is a restore, a sweep or a new delete, and all of them
            // know better than this.
            let _ = put_json(backend, tombstone_key, &owed, tombstone_etag.as_deref(), cipher).await?;
            return Ok(());
        }
        Ok(())
    }
}

/// Whether `key` is where `collection` stores `name`, as far as can be told
/// without its suffix and hash prefix, which aren't stored.
fn is_entry(key: &str, collection: &str, name: &str, etag: &str) -> bool {
    let Some(rest) = key.strip_prefix(collection).and_then(|rest| rest.strip_prefix('/')) else {
        return false;
    };
    let after_hash = rest
        .split_once('/')
        .filter(|(hash, _)| hash.len() >= 4 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .map(|(_, after)| after);
    // Up to v0.6.3 the `local` engines numbered every entry from 1, so two can
    // have the same etag and only a suffix that can't be part of a longer name
    // will do. An etag of S3 names a single object.
    let is_number = etag.bytes().all(|byte| byte.is_ascii_digit());
    [Some(rest), after_hash]
        .into_iter()
        .flatten()
        .filter_map(|rest| rest.strip_prefix(name))
        .any(|suffix| suffix == ".json" || suffix.starts_with("/.") || !is_number)
}
