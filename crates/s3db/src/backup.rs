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
//! `.conf/encryption.json`: keep a copy elsewhere. Restoring writes over a live
//! entry of the same name without archiving the value it replaces, and leaves
//! alone entries the backup doesn't have.

use crate::backend::{Backend, Cas};
use crate::blob::Blob;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::clock::now_ms;
use crate::collection::{Archived, Collection, CreatedAt, Tombstone};
use crate::index::Segment;
use crate::naming::{validate_path, validate_segment};
use crate::payload::{delete_confirmed, get_json, get_json_uncached, list_all_keys, open_json, put_json, sweep_prefix};
use crate::ttl::{self, ExpiryAt};
use anyhow::{Context, Result, anyhow, bail};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

/// Entities/tombstones restored per page, and per cursor checkpoint --
/// same reasoning as [`crate::migrate`]'s `MIGRATE_PAGE`: a crash loses at
/// most one page's worth of already-redone work, and the checkpoint write
/// is noise next to the page it covers.
const RESTORE_PAGE: usize = 200;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum BackupConsistency {
    /// `scroll` run without coordination against concurrent writes. Every
    /// entity individually consistent (read whole), but the set as a whole
    /// may mix states from different instants within `[started_at_ms,
    /// finished_at_ms]` -- not a cross-entity atomic point-in-time.
    #[default]
    FuzzySnapshot,
}

/// `Default` only to satisfy [`get_json`]'s `T: DeserializeOwned +
/// Default` bound for "doesn't exist yet" -- [`restore_collection`] always
/// checks the returned etag before touching a `Default`-constructed
/// manifest's fields.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct BackupManifest {
    pub backup_id: String,
    pub collection_prefix: String,
    pub started_at_ms: u64,
    pub finished_at_ms: u64,
    pub consistency: BackupConsistency,
    /// `false` only if a caller explicitly opted out via
    /// [`backup_collection`]'s `include_tombstones: false` -- default
    /// `true`, since omitting tombstones silently loses the entire audit/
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
        let (manifest, etag) = get_json_uncached::<BackupManifest>(backend, &manifest_key(&prefix), cipher).await?;
        if etag.is_some() {
            return Ok(Some((manifest, prefix)));
        }
    }
    Ok(None)
}

fn already_used(backup_id: &str, prefix: &str) -> anyhow::Error {
    anyhow!("backup id {backup_id} already names a finished backup of {prefix}, use another one")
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
    bail!("{key}: too many CAS conflicts writing it (giving up after 3 attempts)")
}

/// Copies the object at `key` to `dest_key`, sealed for its new place. `false`
/// if it is gone: something listed may be deleted before it is read.
async fn copy_object(
    (src_backend, src_cipher): (&dyn Backend, &Cipher),
    key: &str,
    (dest_backend, dest_cipher): (&dyn Backend, &Cipher),
    dest_key: &str,
) -> Result<bool> {
    let (sealed, etag) = src_backend.get(key).await?;
    if etag.is_none() {
        return Ok(false);
    }
    let plain = src_cipher
        .open(key, &sealed)
        .with_context(|| format!("couldn't open {key}"))?;
    let resealed = dest_cipher.seal(dest_key, &plain, CompressionStrategy::None)?;
    write_over(dest_backend, dest_key, &resealed, None).await?;
    Ok(true)
}

/// Writes `value` to the backup at `key`.
async fn write_record<T: Serialize>((backend, cipher): (&dyn Backend, &Cipher), key: &str, value: &T) -> Result<()> {
    let plain = rmp_serde::to_vec_named(value).with_context(|| format!("serializing {key}"))?;
    let sealed = cipher.seal(key, &plain, CompressionStrategy::None)?;
    write_over(backend, key, &sealed, None).await
}

/// The name `key` belongs to among the records under `prefix`, `None` if this
/// crate didn't write it.
fn recorded_name<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    let name = key.strip_prefix(prefix)?.strip_suffix(".json")?;
    validate_path(name, "entity name").is_ok().then_some(name)
}

/// Every name with a record under `prefix`.
async fn recorded_names(backend: &dyn Backend, prefix: &str) -> Result<Vec<String>> {
    let keys = list_all_keys(backend, prefix).await?;
    let names = keys.iter().filter_map(|key| recorded_name(key, prefix));
    Ok(names.map(str::to_string).collect())
}

/// Backs up every live entity, every archived version, creation time and expiry
/// deadline (and, by default, every tombstone) in `collection` from `(src_backend, src_cipher)` to `(dest_backend,
/// dest_cipher)` -- the two can be the same backend/cipher (a backup
/// alongside the live data) or genuinely different ones (a separate bucket,
/// a different encryption key); either way each entity is decrypted under
/// its source key and re-sealed under its destination key, never copied as
/// raw ciphertext (which would carry the wrong AAD for its new location).
///
/// # Errors
///
/// When `backup_id` already names a finished backup of this collection, which
/// is left as it was. Also when an interrupted one left entries that are gone
/// from the collection by now: a restore would bring those back, and they are
/// not deleted here because nothing proves that nobody else needs them. Both
/// need another id.
///
/// Also when an entity, an archived version, a creation time or a deadline can't
/// be opened. A damaged version nobody needs goes with
/// [`Collection::forget_history_version`]; a damaged time, by deleting the object
/// the error names.
pub async fn backup_collection(
    src_backend: &dyn Backend,
    src_cipher: &Cipher,
    dest_backend: &dyn Backend,
    dest_cipher: &Cipher,
    collection: &Collection,
    backup_id: &str,
    include_tombstones: bool,
) -> Result<BackupManifest> {
    let started_at_ms = now_ms();
    let prefix = backup_prefix(backup_id, &collection.prefix)?;
    if find_backup(dest_backend, dest_cipher, backup_id, &collection.prefix)
        .await?
        .is_some()
    {
        return Err(already_used(backup_id, &collection.prefix));
    }

    let src = (src_backend, src_cipher);
    let dest = (dest_backend, dest_cipher);
    let mut written = HashSet::new();
    let mut entity_count = 0;
    for name in collection.list_names(src_backend).await? {
        let key = collection.key(&name)?;
        let dest_key = format!("{prefix}/{name}.json");
        if copy_object(src, &key, dest, &dest_key).await? {
            written.insert(dest_key);
            entity_count += 1;
        }
    }

    let mut tombstone_count = 0;
    if include_tombstones {
        for (name, tombstone) in collection.list_tombstones(src_backend, src_cipher).await? {
            let dest_key = format!("{prefix}/.deleted/{name}.json");
            write_record(dest, &dest_key, &tombstone).await?;
            written.insert(dest_key);
            tombstone_count += 1;
        }
    }

    // After the tombstones: each one is written once the version it names is
    // archived, so every version named by one copied above is listed here.
    let mut history_objects = 0;
    for key in list_all_keys(src_backend, &format!("{}/.history/", collection.prefix)).await? {
        if collection.history_object(&key).is_none() {
            continue; // not this crate's
        }
        let dest_key = format!("{prefix}{}", &key[collection.prefix.len()..]);
        if copy_object(src, &key, dest, &dest_key).await? {
            written.insert(dest_key);
            history_objects += 1;
        }
    }

    let view = Collection::new_owned(prefix.clone());
    let mut creation_times = 0;
    for name in recorded_names(src_backend, &collection.created_prefix()).await? {
        if let Some(creation) = collection.creation(src_backend, src_cipher, &name).await? {
            let dest_key = view.created_at_key(&name)?;
            write_record(dest, &dest_key, &creation).await?;
            written.insert(dest_key);
            creation_times += 1;
        }
    }
    let mut expiry_deadlines = 0;
    for name in recorded_names(src_backend, &ttl::expiry_at_prefix(collection)).await? {
        if let Some(expiry) = ttl::expiry_to_back_up(src_backend, src_cipher, collection, &name).await? {
            let dest_key = ttl::expiry_at_key(&view, &name)?;
            write_record(dest, &dest_key, &expiry).await?;
            written.insert(dest_key);
            expiry_deadlines += 1;
        }
    }

    // Checked last, so it also covers an entry that vanished halfway through
    // this run and that an interrupted one had already copied.
    if let Some(stray) = list_all_keys(dest_backend, &format!("{prefix}/"))
        .await?
        .into_iter()
        .find(|key| !written.contains(key))
    {
        bail!("{stray}: left by another run under backup id {backup_id} and not part of this one, use another id");
    }

    let manifest = BackupManifest {
        backup_id: backup_id.to_string(),
        collection_prefix: collection.prefix.to_string(),
        started_at_ms,
        finished_at_ms: now_ms(),
        consistency: BackupConsistency::FuzzySnapshot,
        includes_tombstones: include_tombstones,
        entity_count,
        tombstone_count,
        entity_conflicts: 0,
        tombstone_conflicts: 0,
        includes_history: true,
        history_objects,
        includes_times: true,
        creation_times,
        expiry_deadlines,
    };
    if put_json(dest_backend, &manifest_key(&prefix), &manifest, None, dest_cipher).await? == Cas::Conflict {
        return Err(already_used(backup_id, &collection.prefix));
    }
    Ok(manifest)
}

/// Which part of a restore a [`RestoreProgress`] cursor belongs to, in the
/// order they run (the same [`backup_collection`] itself writes them in), so a
/// crash during entities never has to also redo tombstones that hadn't started
/// yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum RestorePhase {
    #[default]
    Entities,
    Tombstones,
    History,
    /// Creation times and deadlines of names without an entry in the backup. The
    /// others go with their entry, in [`Self::Entities`].
    Times,
}

/// [`restore_collection`]'s own resume cursor, mirroring
/// [`crate::migrate::InProgress`]'s reasoning: a crash partway through a
/// large restore must not require redoing everything, and must not leave
/// the destination in a state indistinguishable from a clean, complete
/// one. Persisted at `<collection.prefix>/.restore.json` on the
/// *destination* -- its mere existence marks "a restore is in progress or
/// was interrupted here", and it's deleted only once every entity and
/// tombstone the manifest says should exist has been accounted for (see
/// [`restore_collection`]'s post-restore check).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RestoreProgress {
    pub backup_id: String,
    pub started_at_ms: u64,
    pub phase: RestorePhase,
    /// Last entity name restored, for [`RestorePhase::Entities`]. A resume
    /// continues strictly after this one via [`Collection::list_names_page`].
    pub last_name: Option<String>,
    /// Last *key* restored, for every other phase -- a raw backend key, not a bare name, since
    /// those phases resume via [`Backend::list_page`] directly rather than a
    /// `Collection` view.
    pub last_key: Option<String>,
    pub entities_restored: u64,
    pub tombstones_restored: u64,
    /// Counts what [`BackupManifest::history_objects`] does.
    #[serde(default)]
    pub history_restored: u64,
    /// Creation times and deadlines gone through, those restored with their entry
    /// included. `None` if the version that began this restore doesn't restore
    /// them.
    #[serde(default)]
    pub times_restored: Option<u64>,
}

fn restore_progress_key(collection: &Collection) -> String {
    format!("{}/.restore.json", collection.prefix)
}

/// Writes the resume cursor and returns its new etag -- a conflict means a
/// second restore runner is active against the same destination
/// collection, which is not something to retry into: two runners racing
/// the same entities would each see the other's writes as the state they
/// started from.
async fn checkpoint_restore(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    progress: &RestoreProgress,
    expected_etag: Option<&str>,
) -> Result<Option<String>> {
    if put_json(backend, key, progress, expected_etag, cipher).await? == Cas::Conflict {
        bail!("restore: {key} changed underneath this run -- another restore runner is active");
    }
    let (_progress, etag) = get_json::<RestoreProgress>(backend, key, cipher).await?;
    Ok(etag)
}

/// Everything one [`restore_collection`] call shares across every entity
/// and tombstone it restores -- bundled so `restore_one_entity`/
/// `restore_one_tombstone` take one context argument instead of six
/// positional ones for what is, per call, always the same fixed set.
struct RestoreCtx<'a> {
    backup_backend: &'a dyn Backend,
    backup_cipher: &'a Cipher,
    dest_backend: &'a dyn Backend,
    dest_cipher: &'a Cipher,
    collection: &'a Collection,
    backup_id: &'a str,
    /// The backup's own objects, seen as a collection.
    backup_view: &'a Collection,
    includes_history: bool,
    includes_times: bool,
    /// When the backup was started.
    started_at_ms: u64,
}

/// Restores one entity from the backup into `ctx.collection`, overwriting the
/// destination key unconditionally *by intent*: a deliberate, caller-initiated
/// overwrite, not a CAS-protected merge.
///
/// The tombstone of a delete made since the backup goes once the entry is back,
/// in the order [`Collection::restore`] does it and for the same reason. It would
/// call a live entry deleted, and undoing it would be refused. An older one was
/// there when the backup was taken, next to the live entry, and stays.
async fn restore_one_entity(ctx: &RestoreCtx<'_>, name: &str) -> Result<()> {
    let plain = read_object(ctx, &ctx.backup_view.key(name)?).await?;
    let dest_key = ctx.collection.key(name)?;
    let resealed = ctx.dest_cipher.seal(&dest_key, &plain, CompressionStrategy::None)?;
    let mut creation = None;
    if ctx.includes_times {
        let (backend, cipher) = (ctx.backup_backend, ctx.backup_cipher);
        creation = ctx.backup_view.creation(backend, cipher, name).await?;
        let expiry = ttl::expiry_of(backend, cipher, ctx.backup_view, name).await?;
        // Before the entry is written: a sweep going by the deadline of the one
        // there now would delete what the backup brings back.
        ttl::restore_expiry(ctx.dest_backend, ctx.dest_cipher, ctx.collection, name, expiry).await?;
    }
    let (_, current_etag) = ctx.dest_backend.get_uncached(&dest_key).await?;
    let came_back_at = current_etag.is_none().then(now_ms);
    ctx.collection
        .restore_creation(ctx.dest_backend, ctx.dest_cipher, name, creation, came_back_at)
        .await?;
    // Read before the entry is written: only by this etag is it known not to be
    // the tombstone of a delete made after that.
    let tombstone_key = ctx.collection.tombstone_key(name)?;
    let undone = later_tombstone(ctx, &tombstone_key).await?;
    write_over(ctx.dest_backend, &dest_key, &resealed, current_etag).await?;
    if let Some(etag) = undone {
        // A `Conflict` is that later delete's.
        ctx.dest_backend
            .delete_cas(&tombstone_key, &etag)
            .await
            .with_context(|| format!("removing {tombstone_key}, whose entry was restored"))?;
    }
    Ok(())
}

/// The etag of the tombstone at `key` in the destination, if it is of a delete
/// made since the backup was started.
async fn later_tombstone(ctx: &RestoreCtx<'_>, key: &str) -> Result<Option<String>> {
    let (sealed, etag) = ctx.dest_backend.get_uncached(key).await?;
    if etag.is_none() {
        return Ok(None);
    }
    match open_json::<Tombstone>(key, (sealed, etag), ctx.dest_cipher) {
        Ok((tombstone, etag)) => Ok(etag.filter(|_| tombstone.deleted_at_ms >= ctx.started_at_ms)),
        // Nothing says when that delete was. Failing would leave the restore
        // unfinished for good, over an object it doesn't need.
        Err(e) => {
            tracing::warn!(target: "s3db::backup", key = %crate::redact::key(key), cause = %crate::redact::cause(e.as_ref()), "couldn't read the tombstone of a restored entry, leaving it");
            Ok(None)
        }
    }
}

/// The content of one of the backup's objects.
async fn read_object(ctx: &RestoreCtx<'_>, key: &str) -> Result<Vec<u8>> {
    let (sealed, backup_etag) = ctx.backup_backend.get(key).await?;
    // Unlike `backup_collection`'s own scroll (where a vanished entity is
    // just a live write racing the backup), a backup is meant to be
    // immutable once taken -- so listed-but-unreadable here means the
    // backup itself is corrupt or was modified since, and silently
    // skipping it would restore an incomplete collection with no signal
    // that anything was wrong.
    backup_etag.with_context(|| {
        format!(
            "{key}: listed as part of backup {} but vanished before it could be read",
            ctx.backup_id
        )
    })?;
    ctx.backup_cipher
        .open(key, &sealed)
        .with_context(|| format!("couldn't open {key}"))
}

/// Puts one archived version into the collection's history, next to whatever is
/// there already: an etag is only unique within the bucket it comes from, so
/// the destination may have archived another value under it. Returns the version
/// it can be read back by, or `None` if the backup doesn't have it.
async fn restore_version(ctx: &RestoreCtx<'_>, name: &str, version: &str) -> Result<Option<String>> {
    let key = ctx.backup_view.history_key(name, version)?;
    let (sealed, found) = ctx.backup_backend.get(&key).await?;
    if found.is_none() {
        return Ok(None);
    }
    let archived = Archived {
        plain: ctx
            .backup_cipher
            .open(&key, &sealed)
            .with_context(|| format!("couldn't open {key}"))?,
        times: ctx
            .backup_view
            .version_times(ctx.backup_backend, ctx.backup_cipher, name, version)
            .await?,
    };
    let stored = ctx
        .collection
        .archive_beside(ctx.dest_backend, ctx.dest_cipher, name, version, 1, &archived)
        .await?;
    Ok(Some(stored))
}

/// Whether nothing is stored at `key` in the destination.
async fn is_free(ctx: &RestoreCtx<'_>, key: &str) -> Result<bool> {
    Ok(ctx.dest_backend.get_uncached(key).await?.1.is_none())
}

fn vanished(ctx: &RestoreCtx<'_>, key: &str) -> String {
    format!("{key}: vanished from backup {}", ctx.backup_id)
}

/// Brings back the creation time at `key` if `name` has no entry. If it has one,
/// either that came from the backup, and its time with it, or it isn't the
/// backup's to date.
async fn restore_creation_of_absent(ctx: &RestoreCtx<'_>, key: &str, name: &str) -> Result<()> {
    if !is_free(ctx, &ctx.collection.key(name)?).await? {
        return Ok(());
    }
    let creation = ctx
        .backup_view
        .creation(ctx.backup_backend, ctx.backup_cipher, name)
        .await?
        .with_context(|| vanished(ctx, key))?;
    // A `Conflict` is a time the destination has already.
    let dest_key = ctx.collection.created_at_key(name)?;
    put_json(ctx.dest_backend, &dest_key, &creation, None, ctx.dest_cipher).await?;
    Ok(())
}

/// [`restore_creation_of_absent`] for the deadline at `key`. It is kept for when
/// the deleted entry is restored. One that has passed is not: no sweep needs it,
/// and until the next one it would delete whatever is created under that name.
async fn restore_expiry_of_absent(ctx: &RestoreCtx<'_>, key: &str, name: &str) -> Result<()> {
    if !is_free(ctx, &ctx.collection.key(name)?).await?
        || !is_free(ctx, &ttl::expiry_at_key(ctx.collection, name)?).await?
    {
        return Ok(());
    }
    let expires_at_ms = ttl::expiry_of(ctx.backup_backend, ctx.backup_cipher, ctx.backup_view, name)
        .await?
        .with_context(|| vanished(ctx, key))?;
    if expires_at_ms > now_ms() {
        ttl::set_expiry(ctx.dest_backend, ctx.dest_cipher, ctx.collection, name, expires_at_ms).await?;
    }
    Ok(())
}

/// Restores what is at `key`, one of the backup's objects other than an entity.
async fn restore_one_key(ctx: &RestoreCtx<'_>, key: &str, progress: &mut RestoreProgress) -> Result<()> {
    let tombstones_prefix = tombstones_prefix(ctx.backup_view);
    if let Some(name) = key
        .strip_prefix(&tombstones_prefix)
        .and_then(|s| s.strip_suffix(".json"))
    {
        restore_one_tombstone(ctx, key, name).await?;
        progress.tombstones_restored = progress.tombstones_restored.saturating_add(1);
    } else if let Some(object) = ctx.backup_view.history_object(key) {
        // A timestamp goes with its version, which decides where it belongs.
        if !object.is_timestamp {
            restore_version(ctx, object.name, object.version)
                .await?
                .with_context(|| vanished(ctx, key))?;
        }
        progress.history_restored = progress.history_restored.saturating_add(1);
    } else if let Some(name) = recorded_name(key, &ctx.backup_view.created_prefix()) {
        restore_creation_of_absent(ctx, key, name).await?;
        count_time(progress);
    } else if let Some(name) = recorded_name(key, &ttl::expiry_at_prefix(ctx.backup_view)) {
        restore_expiry_of_absent(ctx, key, name).await?;
        count_time(progress);
    }
    // Anything else is a foreign key -- left alone, not guessed at.
    Ok(())
}

fn count_time(progress: &mut RestoreProgress) {
    progress.times_restored = Some(progress.times_restored.unwrap_or(0).saturating_add(1));
}

fn tombstones_prefix(backup_view: &Collection) -> String {
    format!("{}/.deleted/", backup_view.prefix)
}

fn history_prefix(backup_view: &Collection) -> String {
    format!("{}/.history/", backup_view.prefix)
}

/// [`restore_one_entity`]'s tombstone counterpart -- same immutable-backup
/// reasoning for a vanished read, same CAS-with-reread for the write.
async fn restore_one_tombstone(ctx: &RestoreCtx<'_>, key: &str, name: &str) -> Result<()> {
    // `name` is a raw backend key stripped of its prefix/suffix, not a name
    // that's been through `Collection::key`/`tombstone_key` yet -- unlike
    // `restore_one_entity`, which gets that validation for free from
    // `backup_view.key`/`ctx.collection.key`. Skipping it here would let a
    // `/`, leading-`.`, or `..` component in a backup's own tombstone key
    // relocate the restored object into a sibling namespace on `dest_backend`
    // instead of refusing it outright.
    validate_path(name, "entity name")?;
    let mut tombstone = read_record::<Tombstone>(ctx, key).await?;
    // Created again since the backup, or deleted while it was being taken. The
    // tombstone would call a live entry deleted, and keep naming an older
    // archived version as the way back to it.
    let entry_key = ctx.collection.key(name)?;
    if ctx.dest_backend.get_uncached(&entry_key).await?.1.is_some() {
        return Ok(());
    }
    // Its version goes first, since what the tombstone has to name is where that
    // one ends up. If the backup has none, one under that etag here is another
    // value.
    if ctx.includes_history
        && let Some(version) = tombstone.restore_etag.take()
    {
        tombstone.restore_etag = restore_version(ctx, name, &version).await?;
    }
    let dest_tombstone_key = format!("{}/.deleted/{name}.json", ctx.collection.prefix);
    let (_, mut current_etag) = ctx.dest_backend.get(&dest_tombstone_key).await?;
    for _ in 0..3 {
        match put_json(
            ctx.dest_backend,
            &dest_tombstone_key,
            &tombstone,
            current_etag.as_deref(),
            ctx.dest_cipher,
        )
        .await?
        {
            Cas::Ok => return Ok(()),
            Cas::Conflict => current_etag = ctx.dest_backend.get(&dest_tombstone_key).await?.1,
        }
    }
    bail!("{dest_tombstone_key}: too many CAS conflicts restoring it (giving up after 3 attempts)")
}

/// [`read_object`] for one that isn't the caller's data.
async fn read_record<T: DeserializeOwned + Default>(ctx: &RestoreCtx<'_>, key: &str) -> Result<T> {
    let (record, backup_etag) = get_json::<T>(ctx.backup_backend, key, ctx.backup_cipher).await?;
    backup_etag.with_context(|| {
        format!(
            "{key}: listed as part of backup {} but vanished before it could be read",
            ctx.backup_id
        )
    })?;
    Ok(record)
}

/// What [`check_count`] calls [`BackupManifest::history_objects`].
const HISTORY_OBJECTS: &str = "history objects";

/// What it calls [`expected_times`].
const TIMES: &str = "creation times and expiry deadlines";

fn check_count(backup_id: &str, what: &str, expected: u64, found: u64) -> Result<()> {
    if found != expected {
        bail!("restore: backup {backup_id}'s manifest accounts for {expected} {what} but {found} were found");
    }
    Ok(())
}

/// How many entities a restore has to find. A backup taken by 0.6.3 or earlier
/// counted apart the names it found already occupied; those are real objects
/// under its prefix too.
fn expected_entities(manifest: &BackupManifest) -> u64 {
    manifest.entity_count.saturating_add(manifest.entity_conflicts) as u64
}

/// [`expected_entities`] for tombstones.
fn expected_tombstones(manifest: &BackupManifest) -> u64 {
    manifest.tombstone_count.saturating_add(manifest.tombstone_conflicts) as u64
}

fn expected_times(manifest: &BackupManifest) -> u64 {
    manifest.creation_times.saturating_add(manifest.expiry_deadlines) as u64
}

/// Opens everything the backup holds and counts it against its manifest, while
/// the destination is still untouched. Found out halfway, a missing or damaged
/// object would leave the collection half overwritten and closed to every other
/// backup, by a restore that can never finish.
async fn check_backup(ctx: &RestoreCtx<'_>, manifest: &BackupManifest) -> Result<()> {
    let view = ctx.backup_view;
    let names = view.list_names(ctx.backup_backend).await?;
    check_count(
        ctx.backup_id,
        "entities",
        expected_entities(manifest),
        names.len() as u64,
    )?;
    let mut tombstones = Vec::new();
    if manifest.includes_tombstones {
        tombstones = list_all_keys(ctx.backup_backend, &tombstones_prefix(view)).await?;
        tombstones.retain(|key| key.ends_with(".json"));
        let found = tombstones.len() as u64;
        check_count(ctx.backup_id, "tombstones", expected_tombstones(manifest), found)?;
    }
    let mut history = Vec::new();
    if manifest.includes_history {
        history = list_all_keys(ctx.backup_backend, &history_prefix(view)).await?;
        history.retain(|key| view.history_object(key).is_some());
        let found = history.len() as u64;
        check_count(ctx.backup_id, HISTORY_OBJECTS, manifest.history_objects as u64, found)?;
    }
    let (mut created, mut expiring) = (Vec::new(), Vec::new());
    if manifest.includes_times {
        created = recorded_names(ctx.backup_backend, &view.created_prefix()).await?;
        expiring = recorded_names(ctx.backup_backend, &ttl::expiry_at_prefix(view)).await?;
        let found = created.len().saturating_add(expiring.len()) as u64;
        check_count(ctx.backup_id, TIMES, expected_times(manifest), found)?;
    }
    for name in &names {
        read_object(ctx, &view.key(name)?).await?;
    }
    for name in &created {
        read_record::<CreatedAt>(ctx, &view.created_at_key(name)?).await?;
    }
    for name in &expiring {
        read_record::<ExpiryAt>(ctx, &ttl::expiry_at_key(view, name)?).await?;
    }
    for key in &tombstones {
        read_record::<Tombstone>(ctx, key).await?;
    }
    for key in &history {
        read_object(ctx, key).await?;
    }
    Ok(())
}

/// [`restore_one_key`] for every key under `keys_prefix` past the cursor,
/// with a checkpoint per page.
async fn restore_keys(
    ctx: &RestoreCtx<'_>,
    keys_prefix: &str,
    progress_key: &str,
    progress: &mut RestoreProgress,
    progress_etag: &mut Option<String>,
) -> Result<()> {
    let mut after = progress.last_key.clone();
    loop {
        let page = ctx
            .backup_backend
            .list_page(keys_prefix, after.as_deref(), RESTORE_PAGE)
            .await?;
        let Some((last_key, _size)) = page.entries.last() else {
            return Ok(());
        };
        for (key, _size) in &page.entries {
            restore_one_key(ctx, key, progress).await?;
        }
        progress.last_key = Some(last_key.clone());
        *progress_etag = checkpoint_restore(
            ctx.dest_backend,
            ctx.dest_cipher,
            progress_key,
            progress,
            progress_etag.as_deref(),
        )
        .await?;
        match page.next_after {
            Some(next) => after = Some(next),
            None => return Ok(()),
        }
    }
}

/// Restores every entity, tombstone, archived version, creation time and expiry
/// deadline (whichever the backup has) from a prior [`backup_collection`] call back into `collection` at
/// `(dest_backend, dest_cipher)`. Returns the original manifest, unchanged
/// -- a caller restoring from this inherits the exact same
/// `BackupConsistency::FuzzySnapshot` caveat the backup itself was taken
/// under, and should treat the restored result with the same care, not
/// assume a restore somehow adds precision the backup never had.
///
/// Resumable and self-verifying, via [`RestoreProgress`]: a crash partway
/// through picks back up from its last checkpoint on the next call with
/// the same `backup_id` (a different `backup_id` while one is already in
/// progress is refused, not silently overridden), and this only returns
/// `Ok` once the number of entities and tombstones actually restored
/// matches what the manifest recorded -- never on a guess that reaching
/// the end of a listing meant everything landed.
///
/// The whole backup is read once before the first write, so one that is
/// incomplete or damaged is refused with the collection as it was.
///
/// Over a collection that isn't empty, entries the backup doesn't have are left
/// alone: one created again after the delete the backup recorded stays, and
/// doesn't get that tombstone. Archived versions are added to those already
/// there; if one is under the same etag with another value, the backup's becomes
/// `<etag>.2`, or the next free number. An entry deleted after the backup comes
/// back and the tombstone of that delete goes; the value it deleted is still an
/// archived version.
///
/// A restored entry has the deadline it had in the backup, or none if it had
/// none there, whatever it has now. One that has passed meanwhile still counts:
/// the next [`ttl::expire_due`] deletes the entry, unless [`ttl::set_expiry`] or
/// [`ttl::clear_expiry`] comes first. If a sweep is deleting an entry just then, or
/// died doing so, this fails; run it again after a sweep. A backup without
/// deadlines leaves those of the collection alone.
///
/// [`Collection::created_at`] is what it was in the backup. To a
/// [`crate::ReadSnapshot`] of the destination, an entry that wasn't there exists
/// since the restore.
///
/// The indexes over the collection are not restored: see this module's doc for
/// making them again.
///
/// A restore can only be finished with the same backup. If that one is damaged or
/// lost halfway through, [`abandon_restore`] gives it up.
pub async fn restore_collection(
    backup_backend: &dyn Backend,
    backup_cipher: &Cipher,
    dest_backend: &dyn Backend,
    dest_cipher: &Cipher,
    collection: &Collection,
    backup_id: &str,
) -> Result<BackupManifest> {
    let (manifest, prefix) = find_backup(backup_backend, backup_cipher, backup_id, &collection.prefix)
        .await?
        .with_context(|| format!("no backup {backup_id} found for collection {}", collection.prefix))?;
    // A `Collection` over the backup's own nested prefix. `backup_collection`
    // always writes `{prefix}/{name}.json`, flat, whatever suffix or key
    // entropy the live collection has, so this must not inherit either: with
    // them, no backup key matched and restore found nothing, without error.
    let backup_view = Collection::new_owned(prefix);
    let ctx = RestoreCtx {
        backup_backend,
        backup_cipher,
        dest_backend,
        dest_cipher,
        collection,
        backup_id,
        backup_view: &backup_view,
        includes_history: manifest.includes_history,
        includes_times: manifest.includes_times,
        started_at_ms: manifest.started_at_ms,
    };

    let progress_key = restore_progress_key(collection);
    let (existing, existing_etag) = get_json::<RestoreProgress>(dest_backend, &progress_key, dest_cipher).await?;
    let mut progress_etag;
    let mut progress = if existing_etag.is_some() {
        if existing.backup_id != backup_id {
            bail!(
                "{progress_key}: an unfinished restore of backup {} is already in progress for this \
                 collection -- finish it, or give it up with abandon_restore, before restoring a different backup here",
                existing.backup_id
            );
        }
        progress_etag = existing_etag;
        if manifest.includes_times && existing.times_restored.is_none() {
            // Begun by a version that left these behind, with no way to know now
            // which entries had some: go through them all again.
            RestoreProgress {
                backup_id: existing.backup_id,
                started_at_ms: existing.started_at_ms,
                times_restored: Some(0),
                ..RestoreProgress::default()
            }
        } else {
            existing
        }
    } else {
        check_backup(&ctx, &manifest).await?;
        let fresh = RestoreProgress {
            backup_id: backup_id.to_string(),
            started_at_ms: now_ms(),
            times_restored: Some(0),
            ..RestoreProgress::default()
        };
        progress_etag = checkpoint_restore(dest_backend, dest_cipher, &progress_key, &fresh, None).await?;
        fresh
    };

    if progress.phase == RestorePhase::Entities {
        let mut after = progress.last_name.clone();
        loop {
            let (names, next_after) = backup_view
                .list_names_page(backup_backend, after.as_deref(), RESTORE_PAGE)
                .await?;
            for name in &names {
                restore_one_entity(&ctx, name).await?;
                progress.entities_restored += 1;
            }
            progress.last_name = names.last().cloned().or(progress.last_name);
            progress_etag = checkpoint_restore(
                dest_backend,
                dest_cipher,
                &progress_key,
                &progress,
                progress_etag.as_deref(),
            )
            .await?;
            match next_after {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        progress.phase = RestorePhase::Tombstones;
        progress_etag = checkpoint_restore(
            dest_backend,
            dest_cipher,
            &progress_key,
            &progress,
            progress_etag.as_deref(),
        )
        .await?;
    }

    if progress.phase == RestorePhase::Tombstones {
        if manifest.includes_tombstones {
            let tombstones = tombstones_prefix(&backup_view);
            restore_keys(&ctx, &tombstones, &progress_key, &mut progress, &mut progress_etag).await?;
        }
        if manifest.includes_history {
            progress.phase = RestorePhase::History;
            progress.last_key = None;
            progress_etag = checkpoint_restore(
                dest_backend,
                dest_cipher,
                &progress_key,
                &progress,
                progress_etag.as_deref(),
            )
            .await?;
        }
    }
    if progress.phase == RestorePhase::History {
        let history = history_prefix(&backup_view);
        restore_keys(&ctx, &history, &progress_key, &mut progress, &mut progress_etag).await?;
    }
    if manifest.includes_times && progress.phase != RestorePhase::Times {
        progress.phase = RestorePhase::Times;
        progress.last_key = None;
        progress_etag = checkpoint_restore(
            dest_backend,
            dest_cipher,
            &progress_key,
            &progress,
            progress_etag.as_deref(),
        )
        .await?;
    }
    if progress.phase == RestorePhase::Times {
        // In key order, so that one cursor serves both.
        for times in [backup_view.created_prefix(), ttl::expiry_at_prefix(&backup_view)] {
            restore_keys(&ctx, &times, &progress_key, &mut progress, &mut progress_etag).await?;
        }
    }

    // Checked again: a resumed restore didn't go through `check_backup`, and
    // the backup may have lost something since.
    check_count(
        backup_id,
        "entities",
        expected_entities(&manifest),
        progress.entities_restored,
    )?;
    if manifest.includes_tombstones {
        check_count(
            backup_id,
            "tombstones",
            expected_tombstones(&manifest),
            progress.tombstones_restored,
        )?;
    }
    if manifest.includes_history {
        let expected = manifest.history_objects as u64;
        check_count(backup_id, HISTORY_OBJECTS, expected, progress.history_restored)?;
    }
    if manifest.includes_times {
        let restored = progress.times_restored.unwrap_or(0);
        check_count(backup_id, TIMES, expected_times(&manifest), restored)?;
    }

    // Left behind, it would make the next restore of this backup resume from the
    // end: report success having restored nothing.
    delete_confirmed(dest_backend, &progress_key).await?;
    Ok(manifest)
}

/// Gives up the unfinished restore of `collection`: forgets its cursor and
/// returns it. This is the way out when its backup is damaged or gone, since until
/// then no other backup can be restored here.
///
/// Nothing is put back: what was restored so far stays, next to the entries it
/// didn't get to, and nothing stored says so afterwards. Restore another backup,
/// which starts from its first entry. A restore still running fails at its next
/// checkpoint.
///
/// # Errors
///
/// No restore of `collection` is unfinished, its record can't be read, or it
/// changed while this ran; nothing was changed in any of those cases.
pub async fn abandon_restore(
    dest_backend: &dyn Backend,
    dest_cipher: &Cipher,
    collection: &Collection,
) -> Result<RestoreProgress> {
    let key = restore_progress_key(collection);
    let (abandoned, etag) = get_json_uncached::<RestoreProgress>(dest_backend, &key, dest_cipher).await?;
    let etag = etag.with_context(|| format!("abandon_restore: {} has no unfinished restore", collection.prefix))?;
    if dest_backend.delete_cas(&key, &etag).await? == Cas::Conflict {
        bail!("abandon_restore: {key} changed underneath this call, nothing was abandoned");
    }
    Ok(abandoned)
}

/// Deletes everything stored under `backup_id` in `backend`, for good: the backup
/// of every collection and blobs that shares the id, finished or not.
///
/// The manifests go first, and nothing else until they are confirmed gone. So
/// after a deletion cut off halfway, a backup under this id is either still whole
/// or one that no restore accepts. Call this again to finish it.
///
/// Don't run it next to a backup under the same id, nor to a restore from it,
/// which would be left unfinished (see [`abandon_restore`]).
///
/// # Errors
///
/// `backup_id` isn't a valid id, nothing is stored under it, or the backend didn't
/// confirm every delete.
pub async fn delete_backup(backend: &dyn Backend, backup_id: &str) -> Result<()> {
    let prefix = id_prefix(backup_id)?;
    let mut manifests = list_all_keys(backend, &prefix).await?;
    if manifests.is_empty() {
        bail!("delete_backup: nothing is stored under backup id {backup_id}");
    }
    // An entry named `x.manifest` passes for one, which does no harm: whatever
    // backup loses it either loses its manifest too or no longer adds up to it.
    manifests.retain(|key| key.ends_with(MANIFEST_SUFFIX));
    if !manifests.is_empty() {
        let outcome = backend.delete_many(&manifests).await?;
        if !outcome.all_confirmed() {
            bail!("delete_backup: {backup_id}: the backend didn't confirm the delete of every manifest, call it again");
        }
    }
    let report = sweep_prefix(backend, &prefix).await?;
    if !report.is_complete() {
        bail!(
            "delete_backup: {backup_id}: {} objects are still there, call it again",
            report.remaining
        );
    }
    Ok(())
}

/// `blobs` as its backup holds it. A namespace of its own keeps
/// [`restore_collection`] from finding it: that would bring back manifests
/// whose parts don't exist.
fn backup_view_of(blobs: &Blob, backup_id: &str) -> Result<Blob> {
    let encoded = Segment::Base64.encode(&blobs.prefix)?;
    Ok(Blob {
        prefix: Cow::Owned(format!("{}.blobs/{encoded}", id_prefix(backup_id)?)),
        ..blobs.clone()
    })
}

/// [`Blob::get`], again if it fails: a write that replaces the blob meanwhile
/// sweeps the parts this read was promised.
async fn read_blob(
    blobs: &Blob,
    backend: &Arc<dyn Backend>,
    cipher: &Arc<Cipher>,
    name: &str,
) -> Result<Option<Vec<u8>>> {
    for _ in 0..2 {
        if let Ok((body, _)) = blobs.get(backend, cipher, name).await {
            return Ok(body);
        }
    }
    Ok(blobs.get(backend, cipher, name).await?.0)
}

/// [`write_over`] for a blob.
async fn write_blob_over(blobs: &Blob, backend: &dyn Backend, cipher: &Cipher, name: &str, body: &[u8]) -> Result<()> {
    for _ in 0..3 {
        let (_, etag) = blobs.head(backend, cipher, name).await?;
        if blobs.put_any_name(backend, cipher, name, body, etag.as_deref()).await? == Cas::Ok {
            return Ok(());
        }
    }
    bail!("blob {name}: too many CAS conflicts writing it (giving up after 3 attempts)")
}

/// [`backup_collection`] for every blob under `blobs`, parts included. One
/// blob at a time is held in memory. The manifest counts blobs in
/// `entity_count`; a blob has no tombstones.
///
/// # Errors
///
/// As [`backup_collection`], and when a blob can't be read whole.
pub async fn backup_blobs(
    src_backend: &Arc<dyn Backend>,
    src_cipher: &Arc<Cipher>,
    dest_backend: &dyn Backend,
    dest_cipher: &Cipher,
    blobs: &Blob,
    backup_id: &str,
) -> Result<BackupManifest> {
    let started_at_ms = now_ms();
    let view = backup_view_of(blobs, backup_id)?;
    let manifest_key = manifest_key(&view.prefix);
    // Uncached, or one another process has finished since would be written over.
    if dest_backend.get_uncached(&manifest_key).await?.1.is_some() {
        return Err(already_used(backup_id, &blobs.prefix));
    }

    let mut written = HashSet::new();
    for name in blobs.list_names(src_backend.as_ref()).await? {
        let Some(body) = read_blob(blobs, src_backend, src_cipher, &name).await? else {
            continue; // deleted since it was listed
        };
        write_blob_over(&view, dest_backend, dest_cipher, &name, &body).await?;
        written.insert(name);
    }
    // Last for the same reason as in `backup_collection`. Orphan parts are not
    // looked for: no restore ever sees those.
    if let Some(stray) = view
        .list_names(dest_backend)
        .await?
        .into_iter()
        .find(|name| !written.contains(name))
    {
        bail!("blob {stray}: left by another run under backup id {backup_id} and not part of this one, use another id");
    }

    let manifest = BackupManifest {
        backup_id: backup_id.to_string(),
        collection_prefix: blobs.prefix.to_string(),
        started_at_ms,
        finished_at_ms: now_ms(),
        entity_count: written.len(),
        ..BackupManifest::default()
    };
    if put_json(dest_backend, &manifest_key, &manifest, None, dest_cipher).await? == Cas::Conflict {
        return Err(already_used(backup_id, &blobs.prefix));
    }
    Ok(manifest)
}

/// Writes every blob of a prior [`backup_blobs`] back into `blobs`, over
/// whatever is there under the same names. Not resumable, unlike
/// [`restore_collection`]: after a failure, running it again starts over.
///
/// # Errors
///
/// When the backup doesn't exist or doesn't hold as many blobs as its manifest
/// says, before anything is written, and when a blob can't be read whole.
pub async fn restore_blobs(
    backup_backend: &Arc<dyn Backend>,
    backup_cipher: &Arc<Cipher>,
    dest_backend: &dyn Backend,
    dest_cipher: &Cipher,
    blobs: &Blob,
    backup_id: &str,
) -> Result<BackupManifest> {
    let view = backup_view_of(blobs, backup_id)?;
    let (manifest, etag) =
        get_json::<BackupManifest>(backup_backend.as_ref(), &manifest_key(&view.prefix), backup_cipher).await?;
    etag.with_context(|| format!("no backup {backup_id} found for blobs {}", blobs.prefix))?;

    let names = view.list_names(backup_backend.as_ref()).await?;
    if names.len() != manifest.entity_count {
        bail!(
            "restore: backup {backup_id}'s manifest accounts for {} blobs but {} were found",
            manifest.entity_count,
            names.len()
        );
    }
    for name in names {
        let body = view.get(backup_backend, backup_cipher, &name).await?.0;
        let body = body.with_context(|| format!("blob {name}: vanished from backup {backup_id}"))?;
        write_blob_over(blobs, dest_backend, dest_cipher, &name, &body).await?;
    }
    Ok(manifest)
}

#[cfg(test)]
#[path = "../tests/unit/backup.rs"]
mod tests;
