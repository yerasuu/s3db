//! Logical backup/restore of one [`Collection`] (or [`Blob`], see
//! [`backup_blobs`]) at a time -- a `scroll`
//! (list + read every entity) copied to a destination, not a storage-level
//! snapshot (no reliance on any driver-specific point-in-time feature, so it
//! works identically across every [`crate::backend::Backend`]).
//!
//! **Not a point-in-time backup.** [`BackupConsistency::FuzzySnapshot`] is
//! the one variant today, and it says so explicitly rather than leaving the
//! reader to assume more than this actually gives: the scroll runs with no
//! coordination against concurrent writes, so while any *individual* entity
//! is read whole (never a torn read), the overall backup can mix states
//! from different instants anywhere within `[started_at_ms, finished_at_ms]`.
//! A real point-in-time guarantee would need something like MVCC, which
//! this crate deliberately doesn't have (see [`crate::snapshot`]'s own
//! module doc for the same honesty at the single-entity scale a
//! `ReadSnapshot` operates at). [`restore_collection`]'s result carries the
//! same manifest, so a caller restoring from a backup sees the identical
//! caveat rather than assuming more precision than the mechanism gives.
//!
//! **Not everything around an entity.** Archived versions (`.history/`) come
//! along, so a deleted entry can still be brought back after a restore, and so do
//! creation times (`.created/`) and expiry deadlines. None of the three is in a
//! backup taken by 0.6.3 or earlier, whose tombstones only lead somewhere if the
//! destination has the archives itself.
//!
//! **One backup id, one backup.** A finished backup is never written to again;
//! only one that was interrupted before its manifest can be run again under
//! the same id. Several collections may share an id.
//!
//! **A collection, not a bucket.** Secondary, multi and sharded indexes, LSM
//! tables and `.conf/encryption.json` are not part of it. In a restored bucket
//! every lookup by an indexed value misses, and a unique one can be claimed by
//! somebody else, until its index is made again from the entries: call
//! [`crate::SecondaryIndex::reindex`], [`crate::MultiIndex::reindex`] or
//! [`crate::ShardedIndex::reindex`] for each (`reindex_<field>` with
//! `#[derive(Entity)]`) before letting writers in. A backup sealed under
//! a bucket's own cipher can't be opened without that bucket's
//! `.conf/encryption.json`: keep a copy elsewhere.
//!
//! **Databases of [`crate::db`] aren't part of it either**, and have no backup call yet. Their
//! objects (`<root>/FORMAT` and what is under `<root>/log/`, `ckpt/`, `sst/` and `blob/`) are
//! not leftovers: without them the database is lost, or opens without part of what it had.
//! To copy one, stop every process that uses it and copy every object under `<root>/` byte
//! for byte, with the tools of the store, under the same key: with encryption each object only
//! opens under its own, and needs the same `.conf/encryption.json`. The copy has the same
//! database id as the original (section 11 of `docs/s3db-commit-log.md`): a process that
//! still has the database open when an older copy is put back would write after a state that
//! no longer exists, and nothing detects that the copy is older, or lacks the last commits.
//! [`crate::db::Database::adopt`] makes a database with an id of its own out of a copy.
//!
//! **Into an empty place, unless told otherwise.** A restore refuses a destination
//! that already holds entries. [`OnExisting::Overwrite`] makes it write over a live
//! entry of the same name, once the value it replaces is archived, and leave alone
//! entries the backup doesn't have.
//!
//! **What is written meanwhile isn't lost.** An entry that the application writes while the
//! restore runs, or before an interrupted one is run again, stays or is archived, as
//! [`OnExisting`] says, and one that it deletes stays deleted. The [`RestoreReport`] has their
//! names. Still, the entries are then of two moments: keep writers out until the restore returns
//! if they have to agree with each other.
//!
//! **Long names.** A backup has an entry at `<name>.json`. The destination may have no
//! room for that, as the `files` engine with more than 241 bytes after the last `/` of
//! the name, or no way to have it next to another, as that engine with `a` and `a.json/b`:
//! the second one written goes elsewhere. The value, the tombstone and the times of such
//! an entry are then under `.by-hash/<SHA-256 of the name>`, with the name in the record,
//! which a restore checks against the key before it writes anything. Releases up to v0.7.1 can't restore a
//! backup that has any. The collection restored into needs room for the entry itself:
//! on that engine, one whose keys end in `.json` has none.
//!
//! [`backup_blobs`] does the same with a blob, manifest and parts, whenever the destination
//! can't hold its `<name>.json`. That includes a name with any component over 255 bytes on
//! the `files` engine, and there one of `a` and `a.json/b`. [`restore_blobs`] reads those
//! whole before it writes anything. It needs a destination that has room for the names
//! themselves, which are those the blobs came from: S3, R2 or the `redb` engine.
//!
//! **Stores that don't list everything**, as MinIO with `a.json/b` next to `a`, see
//! [`crate::Backend::hides_nested_keys`]. A backup kept in one has every name with a part
//! before a `/` that ends in `.json` under its hash too. Restoring such a name into one is
//! refused before anything is written. A backup *of* one lacks the entries it doesn't list,
//! and logs a warning.

mod blobs;
mod create;
mod delete;
mod long_blobs;
mod long_entries;
mod objects;
mod options;
mod restore;
mod verify;

pub use blobs::{backup_blobs, restore_blobs};
pub use create::backup_collection;
pub use delete::delete_backup;
pub use options::{BackupOptions, BlobSource, Destination, OnExisting, RestoreOptions, Source};
pub use restore::{RestorePhase, RestoreProgress, RestoreReport, abandon_restore, restore_collection};

use crate::backend::{Backend, Cas};
#[cfg(doc)]
use crate::blob::Blob;
use crate::cipher::Cipher;
#[cfg(doc)]
use crate::collection::Collection;
use crate::index::Segment;
use crate::naming::validate_segment;
#[cfg(doc)]
use crate::payload::get_json;
use crate::payload::get_record;
use crate::record_format::RecordFormat;
use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum BackupConsistency {
    /// `scroll` run without coordination against concurrent writes. Every
    /// entity individually consistent (read whole), but the set as a whole
    /// may mix states from different instants within `[started_at_ms,
    /// finished_at_ms]` -- not a cross-entity atomic point-in-time.
    #[default]
    FuzzySnapshot,
}

/// What a backup holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum BackupKind {
    /// Taken by [`backup_collection`], for [`restore_collection`].
    Collection,
    /// Taken by [`backup_blobs`], for [`restore_blobs`].
    Blobs,
}

/// `Default` only to satisfy [`get_json`]'s `T: DeserializeOwned +
/// Default` bound for "doesn't exist yet" -- [`restore_collection`] always
/// checks the returned etag before touching a `Default`-constructed
/// manifest's fields.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub struct BackupManifest {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub format: RecordFormat,
    pub backup_id: String,
    /// `None` in a backup taken by 0.7.x or earlier, which didn't record it.
    #[serde(default)]
    pub kind: Option<BackupKind>,
    pub collection_prefix: String,
    pub started_at_ms: u64,
    pub finished_at_ms: u64,
    pub consistency: BackupConsistency,
    /// `false` only if a caller explicitly opted out via
    /// [`BackupOptions::without_tombstones`], since omitting tombstones silently loses the entire audit/
    /// recovery trail soft-delete exists to provide, at exactly the moment
    /// (disaster recovery) it's most needed.
    pub includes_tombstones: bool,
    pub entity_count: usize,
    pub tombstone_count: usize,
    /// Entities versions up to 0.6.3 found already stored under this
    /// `backup_id` and left as they were. Always 0 in a newer backup, which
    /// writes every entity it counts.
    #[serde(default)]
    pub entity_conflicts: usize,
    #[serde(default)]
    pub tombstone_conflicts: usize,
    /// `false` in a backup taken by 0.6.3 or earlier, and in one of blobs, which
    /// have no history.
    #[serde(default)]
    pub includes_history: bool,
    /// Objects the backup holds under `.history/`: archived versions, and the
    /// time each was archived where that is known.
    #[serde(default)]
    pub history_objects: usize,
    /// Whether creation times and expiry deadlines were looked for, so that an
    /// entry without one here had none. `false` as for [`Self::includes_history`].
    #[serde(default)]
    pub includes_times: bool,
    /// Names with a creation time, those of deleted entries included.
    #[serde(default)]
    pub creation_times: usize,
    /// Names with an expiry deadline, likewise.
    #[serde(default)]
    pub expiry_deadlines: usize,
}

/// Where a backup's objects go. `backup_id` is interpolated straight into an
/// object key, so it goes through the same check every other caller-supplied
/// name does — without it an id like `"../repos"` doesn't produce an
/// odd-looking backup, it writes into live data's namespace (see
/// [`crate::naming`]).
///
/// A collection prefix with a `/` in it becomes a single component of its own
/// namespace. Used as is, the backup of `a/b` would sit inside the one of `a`,
/// whose restore can't tell the two apart.
fn backup_prefix(backup_id: &str, collection_prefix: &str) -> Result<String> {
    if collection_prefix.contains('/') {
        let encoded = Segment::Base64.encode(collection_prefix)?;
        Ok(format!("{}.nested/{encoded}", id_prefix(backup_id)?))
    } else {
        verbatim_prefix(backup_id, collection_prefix)
    }
}

/// [`backup_prefix`] as versions up to 0.6.3 built it for every collection.
fn verbatim_prefix(backup_id: &str, collection_prefix: &str) -> Result<String> {
    Ok(format!("{}{collection_prefix}", id_prefix(backup_id)?))
}

/// What every object stored under `backup_id` begins with, whatever collection or
/// blobs it is of.
fn id_prefix(backup_id: &str) -> Result<String> {
    validate_segment(backup_id, "backup id")?;
    Ok(format!(".conf/backups/{backup_id}/"))
}

/// What [`manifest_key`] ends every manifest with.
const MANIFEST_SUFFIX: &str = ".manifest.json";

/// Deliberately a sibling of, not nested inside, the backup's own
/// directory: the entities themselves are scanned via
/// `Collection::list_names` over that prefix, which can't tell a real
/// entity apart from a same-shaped `{name}.json` sitting in the same
/// directory -- this stays out of that namespace entirely instead of being
/// filtered out of it.
fn manifest_key(prefix: &str) -> String {
    format!("{prefix}{MANIFEST_SUFFIX}")
}

/// The manifest of a finished backup and the prefix its objects are under,
/// wherever the version that took it put them. Uncached: a backup taken as
/// missing is written over.
async fn find_backup(
    backend: &dyn Backend,
    cipher: &Cipher,
    backup_id: &str,
    collection_prefix: &str,
) -> Result<Option<(BackupManifest, String)>> {
    let current = backup_prefix(backup_id, collection_prefix)?;
    let older = verbatim_prefix(backup_id, collection_prefix)?;
    let older = (older != current).then_some(older);
    for prefix in [current].into_iter().chain(older) {
        if let Some((manifest, _)) = get_record::<BackupManifest>(backend, &manifest_key(&prefix), cipher).await? {
            return Ok(Some((manifest, prefix)));
        }
    }
    Ok(None)
}

fn already_used(backup_id: &str, prefix: &str) -> anyhow::Error {
    crate::error::ErrorKind::Conflict.tag(anyhow!(
        "backup id {backup_id} already names a finished backup of {prefix}, use another one"
    ))
}

/// CAS-with-reread, not a single blind attempt: the caller means to replace
/// whatever is at `key`, but no etag it holds is atomic with the write, so a
/// write landing in between must not silently win.
async fn write_over(backend: &dyn Backend, key: &str, sealed: &[u8], mut expected_etag: Option<String>) -> Result<()> {
    for _ in 0..3 {
        match backend.put_cas(key, sealed.to_vec(), expected_etag.as_deref()).await? {
            Cas::Ok => return Ok(()),
            Cas::Conflict => expected_etag = backend.get(key).await?.1,
        }
    }
    crate::error::fail!(
        Conflict,
        "{key}: too many CAS conflicts writing it (giving up after 3 attempts)"
    )
}
