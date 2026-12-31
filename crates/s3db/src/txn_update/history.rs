//! What a transaction records in the history of the entries it writes, for the ops that
//! say which entry their key is of: those of [`Collection::put_op`].

use super::{Unwritten, UpdateOp};
use crate::backend::{Backend, Cas, is_permanent};
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::error::{ErrorKind, is_corrupt};
use crate::naming::validate_path;
use anyhow::Result;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::pin::pin;

/// Entries archived, or whose creation is recorded, at a time. The locks are held meanwhile, but
/// each one keeps the value it archives in memory.
const CONCURRENT_ENTRIES: usize = 8;

/// The entry that the key of an op is of. In the record of the transaction too, for whoever finishes it.
///
/// Nothing says that the collection is without history: an op of one doesn't have this.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Entry {
    prefix: String,
    /// What a hash prefix puts between the prefix and the name, with its `/`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    bucket: String,
    name: String,
    suffix: String,
}

impl Entry {
    /// `None` if `key` isn't the one that `collection` gives `name`.
    pub(super) fn new(collection: &Collection, name: &str, key: &str) -> Option<Self> {
        let bucket = key
            .strip_prefix(collection.prefix.as_ref())?
            .strip_prefix('/')?
            .strip_suffix(collection.suffix)?
            .strip_suffix(name)?;
        Some(Entry {
            prefix: collection.prefix.to_string(),
            bucket: bucket.to_string(),
            name: name.to_string(),
            suffix: collection.suffix.to_string(),
        })
    }

    /// Whether `key` is that of this entry. [`UpdateOp::key`] can be changed by its owner, and a record by
    /// whoever writes to a bucket without encryption: the history of another entry must not get this value.
    pub(super) fn is_at(&self, key: &str) -> bool {
        let parts = [&self.prefix, "/", &self.bucket, &self.name, &self.suffix];
        let rest = parts.iter().try_fold(key, |rest, part| rest.strip_prefix(*part));
        rest == Some("") && validate_path(&self.name, "entity name").is_ok()
    }

    /// Good for what is kept about its entries, which goes by the prefix alone. Not for
    /// [`Collection::key`]: a suffix that was read can't be one of its own.
    fn collection(&self) -> Collection {
        Collection::new_owned(self.prefix.clone())
    }
}

/// Archives what `ops` are to replace, as [`Collection::put`] does. `Conflict` if one of the entries
/// no longer has the version its op expects.
///
/// Before the transaction commits: a value that can't be archived isn't replaced, and past that point
/// there is no going back. An archive of one that ends up not being replaced does no harm.
pub(super) async fn archive_expected(backend: &dyn Backend, cipher: &Cipher, ops: &[UpdateOp]) -> Result<Cas> {
    let mut archives = Vec::new();
    for op in ops {
        if let (Some(entry), Some(etag)) = (op.entry(), op.expected_etag.as_deref()) {
            archives.push(async move {
                let place = (entry.name.as_str(), op.key.as_str());
                entry.collection().archive_replaced(backend, cipher, place, etag).await
            });
        }
    }
    let mut archived = pin!(futures::stream::iter(archives).buffer_unordered(CONCURRENT_ENTRIES));
    while let Some(archived) = archived.next().await {
        if archived? == Cas::Conflict {
            return Ok(Cas::Conflict);
        }
    }
    Ok(Cas::Ok)
}

/// Archives `plain`, which a committed `op` finds under `etag` and is about to replace. If that is the
/// version it expects, which [`archive_expected`] archived, this moves its time up to now: a snapshot
/// opened since then has to find it.
pub(super) async fn archive_found(
    backend: &dyn Backend,
    cipher: &Cipher,
    op: &UpdateOp,
    etag: &str,
    plain: &[u8],
) -> Result<(), Unwritten> {
    let Some(entry) = op.entry() else { return Ok(()) };
    let place = (entry.name.as_str(), op.key.as_str());
    match entry
        .collection()
        .archive_read(backend, cipher, place, etag, plain)
        .await
    {
        Ok(_) => Ok(()),
        // The value itself is in the archive from before the commit, or in the copy. For want of
        // more, the key must not stay locked for good.
        Err(error) if is_permanent(&error) || is_corrupt(&error) || ErrorKind::of(&error) == ErrorKind::Conflict => {
            tracing::warn!(
                target: "s3db::txn_update",
                key = %crate::redact::key(&op.key),
                cause = %crate::redact::cause(error.as_ref()),
                "couldn't archive a value that a committed transaction replaces"
            );
            Ok(())
        }
        Err(error) => Err(Unwritten::Copy(error)),
    }
}

/// An entry that a transaction created, and a moment before that.
pub(super) struct Creation {
    entry: Entry,
    key: String,
    at_ms: u64,
}

impl Creation {
    /// `None` if `op` doesn't tell its entry.
    pub(super) fn of(op: &UpdateOp, at_ms: u64) -> Option<Self> {
        op.entry().cloned().map(|entry| Creation {
            entry,
            key: op.key.clone(),
            at_ms,
        })
    }
}

/// Best-effort, as for a [`Collection::put`]. Once the locks are released, for nobody to wait for it.
pub(super) async fn record_creations(backend: &dyn Backend, cipher: &Cipher, created: Vec<Creation>) {
    let records = created.into_iter().map(|Creation { entry, key, at_ms }| async move {
        entry
            .collection()
            .record_creation(backend, cipher, (&entry.name, &key), at_ms)
            .await;
    });
    futures::stream::iter(records)
        .buffer_unordered(CONCURRENT_ENTRIES)
        .collect::<()>()
        .await;
}
