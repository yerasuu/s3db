use super::long_blobs::{HeldBlobs, LongBlob, needs_long};
use super::{
    BackupKind, BackupManifest, BlobSource, Destination, OnExisting, RestoreOptions, already_used, id_prefix,
    manifest_key,
};
#[cfg(doc)]
use super::{backup_collection, restore_collection, write_over};
use crate::backend::{Backend, Cas};
use crate::blob::Blob;
use crate::cipher::Cipher;
use crate::clock::now_ms;
use crate::index::Segment;
use crate::nesting::{ENTRY_SUFFIX, may_create, may_nest, warn_if_hidden};
use crate::payload::{get_record, put_json};
use crate::queued_at::queued_under;
use crate::spool::Wanted;
use anyhow::{Context, Result};
use std::borrow::Cow;
use std::collections::HashSet;

/// `blobs` as its backup holds it. A namespace of its own keeps
/// [`restore_collection`] from finding it: that would bring back manifests
/// whose parts don't exist.
fn backup_view_of(blobs: &Blob, backup_id: &str) -> Result<Blob> {
    let encoded = Segment::Base64.encode(blobs.prefix())?;
    Ok(blobs.with_prefix(Cow::Owned(format!("{}.blobs/{encoded}", id_prefix(backup_id)?))))
}

/// [`Blob::get`], uncached so that the backup holds what is stored now, and
/// again if it fails: a write that replaces the blob meanwhile sweeps the parts
/// this read was promised.
async fn read_blob(blobs: &Blob, source: BlobSource<'_>, name: &str) -> Result<Option<Vec<u8>>> {
    let (backend, cipher) = (source.backend, source.cipher);
    for _ in 0..2 {
        if let Ok((body, _)) = blobs.get_uncached(backend, cipher, name).await {
            return Ok(body);
        }
    }
    Ok(blobs.get_uncached(backend, cipher, name).await?.0)
}

/// [`write_over`] for a blob. `whose` as in [`Blob::put_any_name`].
async fn write_blob_over(
    blobs: &Blob,
    (backend, cipher): (&dyn Backend, &Cipher),
    name: &str,
    whose: Option<&str>,
    body: &[u8],
) -> Result<()> {
    for _ in 0..3 {
        let (_, etag) = blobs.head(backend, cipher, name).await?;
        let put = blobs.put_any_name(backend, cipher, name, whose, body, etag.as_deref());
        if put.await? == Cas::Ok {
            return Ok(());
        }
    }
    crate::error::fail!(
        Conflict,
        "blob {name}: too many CAS conflicts writing it (giving up after 3 attempts)"
    )
}

/// Writes the blob `name` to the backup seen as `view`. Returns what a listing of that says
/// for it.
async fn back_up_blob(view: &Blob, dest: (&dyn Backend, &Cipher), name: String, body: &[u8]) -> Result<String> {
    match write_blob_over(view, dest, &name, None, body).await {
        Err(error) if needs_long(&error) => {
            let long = LongBlob::new(view, &name);
            write_blob_over(&long.blobs, dest, &long.hash, Some(&name), body).await?;
            Ok(long.listed())
        }
        written => written.map(|()| name),
    }
}

/// [`backup_collection`] for every blob under `blobs`, parts included. One
/// blob at a time is held in memory. The manifest counts blobs in
/// `entity_count`; a blob has no tombstones. One whose manifest is still
/// [queued](crate::SpooledBackend::enqueue) isn't there to copy.
///
/// # Errors
///
/// When `backup_id` already names a finished backup of these blobs, or an interrupted one
/// left some that are gone by now, as in [`backup_collection`]. Also when a blob can't be
/// read whole.
///
/// A name whose usual key the destination can't hold is no error, see [`crate::backup`].
pub async fn backup_blobs(
    source: BlobSource<'_>,
    destination: Destination<'_>,
    blobs: &Blob,
    backup_id: &str,
) -> Result<BackupManifest> {
    let (dest_backend, dest_cipher) = (destination.backend, destination.cipher);
    let started_at_ms = now_ms();
    let view = backup_view_of(blobs, backup_id)?;
    let manifest_key = manifest_key(view.prefix());
    // Uncached, or one another process has finished since would be written over.
    if dest_backend.get_uncached(&manifest_key).await?.1.is_some() {
        return Err(already_used(backup_id, blobs.prefix()));
    }

    warn_if_hidden(source.backend.as_ref(), "this backup").await;

    let mut written = HashSet::new();
    for name in blobs.list_names(source.backend.as_ref()).await? {
        let Some(body) = read_blob(blobs, source, &name).await? else {
            continue; // deleted since it was listed
        };
        written.insert(back_up_blob(&view, (dest_backend, dest_cipher), name, &body).await?);
    }
    // Last for the same reason as in `backup_collection`. Orphan parts are not
    // looked for: no restore ever sees those.
    if let Some(stray) = view
        .list_names(dest_backend)
        .await?
        .into_iter()
        .find(|name| !written.contains(name))
    {
        crate::error::fail!(
            Conflict,
            "blob {stray}: left by another run under backup id {backup_id} and not part of this one, use another id"
        );
    }

    let manifest = BackupManifest {
        backup_id: backup_id.to_string(),
        kind: Some(BackupKind::Blobs),
        collection_prefix: blobs.prefix().to_string(),
        started_at_ms,
        finished_at_ms: now_ms(),
        entity_count: written.len(),
        ..BackupManifest::default()
    };
    let written = put_json(dest_backend, &manifest_key, &manifest, None, dest_cipher);
    if written.await? == Cas::Conflict {
        return Err(already_used(backup_id, blobs.prefix()));
    }
    Ok(manifest)
}

/// Writes every blob of a prior [`backup_blobs`] back into `blobs`.
///
/// Unlike [`restore_collection`], it keeps no cursor. Run again after a failure, it
/// starts over, except that with [`OnExisting::Refuse`] it takes the blobs that are
/// already there with the very contents of the backup for restored, and doesn't
/// write them again.
///
/// # Errors
///
/// Before anything is written, when the backup doesn't exist or doesn't hold as many
/// blobs as its manifest says, when one of those it has under the hash of their name (see
/// [`crate::backup`]) can't be read whole or isn't the one its key says, and with
/// [`OnExisting::Refuse`] when `blobs` holds one that the backup doesn't have, or has with
/// other contents, or when the manifest of one is
/// [queued to be created](crate::SpooledBackend::enqueue).
/// Where [`Backend::hides_nested_keys`], `blobs` may hold some that aren't
/// listed: so each blob of the backup that isn't is also looked for by its key, on any store,
/// which takes one more read for each, and is treated as a listed one if it is there. One that
/// the backup doesn't have isn't noticed, nor written over. Also when any other blob can't be
/// read whole, when `blobs` has no room for a name, or, with [`OnExisting::Refuse`], when
/// somebody else creates one of them meanwhile.
pub async fn restore_blobs(
    source: BlobSource<'_>,
    destination: Destination<'_>,
    blobs: &Blob,
    backup_id: &str,
    options: RestoreOptions,
) -> Result<BackupManifest> {
    let view = backup_view_of(blobs, backup_id)?;
    // Uncached: `delete_backup` frees an id, so what is cached under it may belong to a
    // backup that is gone.
    let (manifest, _) =
        get_record::<BackupManifest>(source.backend.as_ref(), &manifest_key(view.prefix()), source.cipher)
            .await?
            .ok_or_else(|| {
                crate::error::ErrorKind::NotFound.tag(anyhow::anyhow!(
                    "no backup {backup_id} found for blobs {}",
                    blobs.prefix()
                ))
            })?;

    let listed = view.list_names(source.backend.as_ref()).await?;
    if listed.len() != manifest.entity_count {
        crate::error::fail!(
            Corrupt,
            "restore: backup {backup_id}'s manifest accounts for {} blobs but {} were found",
            manifest.entity_count,
            listed.len()
        );
    }
    let held = HeldBlobs::check(source, &view, backup_id, listed).await?;
    let (backend, cipher) = (destination.backend, destination.cipher);
    for name in held.names().filter(|name| may_nest(blobs.prefix(), name, ENTRY_SUFFIX)) {
        // Found out halfway, some of them would be there already. One that is there stays.
        let _ = may_create(backend, &blobs.manifest_key(name)?).await?;
    }
    match options.on_existing {
        OnExisting::Overwrite => {
            for name in held.names() {
                write_blob_over(blobs, (backend, cipher), name, None, &held.read(name).await?).await?;
            }
        }
        OnExisting::Refuse => {
            let directory = format!("{}/", blobs.prefix());
            // Before listing: one that is delivered in between is listed.
            let mut queued = queued_under(backend, &directory, Wanted::Creations).await?;
            queued.retain(|key| key.ends_with(ENTRY_SUFFIX) && !key[directory.len()..].starts_with(".parts/"));
            if let Some(key) = queued.first() {
                crate::error::fail!(
                    Conflict,
                    "restore: {} has blobs queued to be created ({key} among them); nothing of backup {backup_id} was \
                     written. Deliver them with SpooledBackend::recover_pending, or delete them, or pass \
                     OnExisting::Overwrite to have them beside those of the backup",
                    blobs.prefix()
                );
            }
            let mut there = blobs.list_names(backend).await?;
            // Not listed isn't absent, see `crate::nesting`: its create would fail after others
            // had been written.
            let mut unlisted = Vec::new();
            for name in held.names().filter(|name| there.binary_search(name).is_err()) {
                let key = blobs.manifest_key(name)?;
                let (_, etag) = backend
                    .get_uncached(&key)
                    .await
                    .with_context(|| format!("looking for {key} before restoring it"))?;
                if etag.is_some() {
                    unlisted.push(name.clone());
                }
            }
            there.extend(unlisted);
            let mut restored = HashSet::new();
            for name in there {
                if !held.has(&name) || !blobs.holds(backend, cipher, &name, &held.read(&name).await?).await? {
                    crate::error::fail!(
                        Conflict,
                        "restore: {} already holds blob {name}, which is not as in backup {backup_id}; \
                         nothing was written, pass OnExisting::Overwrite to restore over what is there",
                        blobs.prefix()
                    );
                }
                restored.insert(name);
            }
            for name in held.names().filter(|name| !restored.contains(*name)) {
                let body = held.read(name).await?;
                let put = blobs.put_any_name(backend, cipher, name, None, &body, None);
                if put.await? == Cas::Conflict {
                    crate::error::fail!(
                        Conflict,
                        "restore: blob {name} was created while backup {backup_id} was being restored"
                    );
                }
            }
        }
    }
    Ok(manifest)
}
