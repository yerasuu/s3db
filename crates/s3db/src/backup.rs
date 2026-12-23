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
//! **Not everything around an entity.** Archived versions (`.history/`),
//! creation times (`.created/`) and expiry deadlines stay behind, so a restored
//! tombstone records that an entry was deleted without being able to bring it
//! back anywhere its archive isn't.
//!
//! **One backup id, one backup.** A finished backup is never written to again;
//! only one that was interrupted before its manifest can be run again under
//! the same id. Several collections may share an id.
//!
//! **A collection, not a bucket.** Secondary, multi and sharded indexes, LSM
//! tables and `.conf/encryption.json` are not part of it. A backup sealed under
//! a bucket's own cipher can't be opened without that bucket's
//! `.conf/encryption.json`: keep a copy elsewhere. Restoring writes over a live
//! entry of the same name without archiving the value it replaces, and leaves
//! alone entries the backup doesn't have.

use crate::backend::{Backend, Cas};
use crate::blob::Blob;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::clock::now_ms;
use crate::collection::{Collection, Tombstone};
use crate::index::Segment;
use crate::naming::{validate_path, validate_segment};
use crate::payload::{delete_confirmed, get_json, list_all_keys, put_json};
use anyhow::{Context, Result, anyhow, bail};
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
        validate_segment(backup_id, "backup id")?;
        let encoded = Segment::Base64.encode(collection_prefix)?;
        Ok(format!(".conf/backups/{backup_id}/.nested/{encoded}"))
    } else {
        verbatim_prefix(backup_id, collection_prefix)
    }
}

/// [`backup_prefix`] as versions up to 0.6.3 built it for every collection.
fn verbatim_prefix(backup_id: &str, collection_prefix: &str) -> Result<String> {
    validate_segment(backup_id, "backup id")?;
    Ok(format!(".conf/backups/{backup_id}/{collection_prefix}"))
}

/// Deliberately a sibling of, not nested inside, the backup's own
/// directory: the entities themselves are scanned via
/// `Collection::list_names` over that prefix, which can't tell a real
/// entity apart from a same-shaped `{name}.json` sitting in the same
/// directory -- this stays out of that namespace entirely instead of being
/// filtered out of it.
fn manifest_key(prefix: &str) -> String {
    format!("{prefix}.manifest.json")
}

/// The manifest of a finished backup and the prefix its objects are under,
/// wherever the version that took it put them.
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
        let (manifest, etag) = get_json::<BackupManifest>(backend, &manifest_key(&prefix), cipher).await?;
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

/// Backs up every live entity (and, by default, every tombstone) in
/// `collection` from `(src_backend, src_cipher)` to `(dest_backend,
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

    let mut written = HashSet::new();
    let mut entity_count = 0;
    for name in collection.list_names(src_backend).await? {
        let key = collection.key(&name)?;
        let (sealed, etag) = src_backend.get(&key).await?;
        if etag.is_none() {
            continue; // vanished between list_names and this read -- skip, not an error
        }
        let plain = src_cipher.open(&key, &sealed)?;
        let dest_key = format!("{prefix}/{name}.json");
        let resealed = dest_cipher.seal(&dest_key, &plain, CompressionStrategy::None)?;
        write_over(dest_backend, &dest_key, &resealed, None).await?;
        written.insert(dest_key);
        entity_count += 1;
    }

    let mut tombstone_count = 0;
    if include_tombstones {
        for (name, tombstone) in collection.list_tombstones(src_backend, src_cipher).await? {
            let dest_key = format!("{prefix}/.deleted/{name}.json");
            let plain = rmp_serde::to_vec_named(&tombstone).with_context(|| format!("serializing {dest_key}"))?;
            let sealed = dest_cipher.seal(&dest_key, &plain, CompressionStrategy::None)?;
            write_over(dest_backend, &dest_key, &sealed, None).await?;
            written.insert(dest_key);
            tombstone_count += 1;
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
    };
    if put_json(dest_backend, &manifest_key(&prefix), &manifest, None, dest_cipher).await? == Cas::Conflict {
        return Err(already_used(backup_id, &collection.prefix));
    }
    Ok(manifest)
}

/// Which half of a restore a [`RestoreProgress`] cursor belongs to.
/// Entities restore before tombstones (the same order [`backup_collection`]
/// itself writes them in), so a crash during entities never has to also
/// redo tombstones that hadn't started yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum RestorePhase {
    #[default]
    Entities,
    Tombstones,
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
    /// Last tombstone *key* restored, for [`RestorePhase::Tombstones`] --
    /// a raw backend key, not a bare name, since that phase resumes via
    /// [`Backend::list_page`] directly rather than a `Collection` view.
    pub last_key: Option<String>,
    pub entities_restored: u64,
    pub tombstones_restored: u64,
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
}

/// Restores one entity from the backup into `ctx.collection`, overwriting the
/// destination key unconditionally *by intent*: a deliberate, caller-initiated
/// overwrite, not a CAS-protected merge.
async fn restore_one_entity(ctx: &RestoreCtx<'_>, backup_view: &Collection, name: &str) -> Result<()> {
    let plain = read_entity(ctx, backup_view, name).await?;
    let dest_key = ctx.collection.key(name)?;
    let resealed = ctx.dest_cipher.seal(&dest_key, &plain, CompressionStrategy::None)?;
    let (_, current_etag) = ctx.dest_backend.get(&dest_key).await?;
    write_over(ctx.dest_backend, &dest_key, &resealed, current_etag).await
}

/// One entity's content, out of the backup.
async fn read_entity(ctx: &RestoreCtx<'_>, backup_view: &Collection, name: &str) -> Result<Vec<u8>> {
    let key = backup_view.key(name)?;
    let (sealed, backup_etag) = ctx.backup_backend.get(&key).await?;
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
    ctx.backup_cipher.open(&key, &sealed)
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
    let tombstone = read_tombstone(ctx, key).await?;
    // Created again since the backup, or deleted while it was being taken. The
    // tombstone would call a live entry deleted, and keep naming an older
    // archived version as the way back to it.
    let entry_key = ctx.collection.key(name)?;
    if ctx.dest_backend.get_uncached(&entry_key).await?.1.is_some() {
        return Ok(());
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

async fn read_tombstone(ctx: &RestoreCtx<'_>, key: &str) -> Result<Tombstone> {
    let (tombstone, backup_etag) = get_json::<Tombstone>(ctx.backup_backend, key, ctx.backup_cipher).await?;
    backup_etag.with_context(|| {
        format!(
            "{key}: listed as part of backup {} but vanished before it could be read",
            ctx.backup_id
        )
    })?;
    Ok(tombstone)
}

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

/// Opens everything the backup holds and counts it against its manifest, while
/// the destination is still untouched. Found out halfway, a missing or damaged
/// object would leave the collection half overwritten and closed to every other
/// backup, by a restore that can never finish.
async fn check_backup(
    ctx: &RestoreCtx<'_>,
    backup_view: &Collection,
    manifest: &BackupManifest,
    tombstones_prefix: &str,
) -> Result<()> {
    let names = backup_view.list_names(ctx.backup_backend).await?;
    check_count(
        ctx.backup_id,
        "entities",
        expected_entities(manifest),
        names.len() as u64,
    )?;
    let mut tombstones = Vec::new();
    if manifest.includes_tombstones {
        tombstones = list_all_keys(ctx.backup_backend, tombstones_prefix).await?;
        tombstones.retain(|key| key.ends_with(".json"));
        let found = tombstones.len() as u64;
        check_count(ctx.backup_id, "tombstones", expected_tombstones(manifest), found)?;
    }
    for name in &names {
        read_entity(ctx, backup_view, name).await?;
    }
    for key in &tombstones {
        read_tombstone(ctx, key).await?;
    }
    Ok(())
}

/// Restores every entity (and tombstone, if the backup has any) from a
/// prior [`backup_collection`] call back into `collection` at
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
/// doesn't get that tombstone. An entry deleted after the backup comes back, but
/// the tombstone of that delete stays too.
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
    let backup_view = Collection::new_owned(prefix.clone());
    let ctx = RestoreCtx {
        backup_backend,
        backup_cipher,
        dest_backend,
        dest_cipher,
        collection,
        backup_id,
    };

    let tombstones_prefix = format!("{prefix}/.deleted/");

    let progress_key = restore_progress_key(collection);
    let (existing, existing_etag) = get_json::<RestoreProgress>(dest_backend, &progress_key, dest_cipher).await?;
    let mut progress_etag;
    let mut progress = if existing_etag.is_some() {
        if existing.backup_id != backup_id {
            bail!(
                "{progress_key}: an unfinished restore of backup {} is already in progress for this \
                 collection -- finish or clear it before restoring a different backup here",
                existing.backup_id
            );
        }
        progress_etag = existing_etag;
        existing
    } else {
        check_backup(&ctx, &backup_view, &manifest, &tombstones_prefix).await?;
        let fresh = RestoreProgress {
            backup_id: backup_id.to_string(),
            started_at_ms: now_ms(),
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
                restore_one_entity(&ctx, &backup_view, name).await?;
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

    if manifest.includes_tombstones {
        let mut after = progress.last_key.clone();
        loop {
            let page = backup_backend
                .list_page(&tombstones_prefix, after.as_deref(), RESTORE_PAGE)
                .await?;
            if page.entries.is_empty() {
                break;
            }
            for (key, _size) in &page.entries {
                let Some(name) = key
                    .strip_prefix(&tombstones_prefix)
                    .and_then(|s| s.strip_suffix(".json"))
                else {
                    continue; // a foreign key under this namespace -- left alone, not guessed at
                };
                restore_one_tombstone(&ctx, key, name).await?;
                progress.tombstones_restored += 1;
            }
            progress.last_key = page.entries.last().map(|(key, _)| key.clone()).or(progress.last_key);
            progress_etag = checkpoint_restore(
                dest_backend,
                dest_cipher,
                &progress_key,
                &progress,
                progress_etag.as_deref(),
            )
            .await?;
            match page.next_after {
                Some(next) => after = Some(next),
                None => break,
            }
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

    // Left behind, it would make the next restore of this backup resume from the
    // end: report success having restored nothing.
    delete_confirmed(dest_backend, &progress_key).await?;
    Ok(manifest)
}

/// `blobs` as its backup holds it. A namespace of its own keeps
/// [`restore_collection`] from finding it: that would bring back manifests
/// whose parts don't exist.
fn backup_view_of(blobs: &Blob, backup_id: &str) -> Result<Blob> {
    validate_segment(backup_id, "backup id")?;
    let encoded = Segment::Base64.encode(&blobs.prefix)?;
    Ok(Blob {
        prefix: Cow::Owned(format!(".conf/backups/{backup_id}/.blobs/{encoded}")),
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
    if dest_backend.get(&manifest_key).await?.1.is_some() {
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
