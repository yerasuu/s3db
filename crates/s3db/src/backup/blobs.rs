use super::{BackupManifest, already_used, id_prefix, manifest_key};
#[cfg(doc)]
use super::{backup_collection, restore_collection, write_over};
use crate::backend::{Backend, Cas};
use crate::blob::Blob;
use crate::cipher::Cipher;
use crate::clock::now_ms;
use crate::index::Segment;
use crate::payload::{get_json_uncached, put_json};
use anyhow::{Context, Result, bail};
use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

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

/// [`Blob::get`], uncached so that the backup holds what is stored now, and
/// again if it fails: a write that replaces the blob meanwhile sweeps the parts
/// this read was promised.
async fn read_blob(
    blobs: &Blob,
    backend: &Arc<dyn Backend>,
    cipher: &Arc<Cipher>,
    name: &str,
) -> Result<Option<Vec<u8>>> {
    for _ in 0..2 {
        if let Ok((body, _)) = blobs.get_uncached(backend, cipher, name).await {
            return Ok(body);
        }
    }
    Ok(blobs.get_uncached(backend, cipher, name).await?.0)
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
    // Uncached, here and for each blob: `delete_backup` frees an id, so what is
    // cached under it may belong to a backup that is gone.
    let (manifest, etag) =
        get_json_uncached::<BackupManifest>(backup_backend.as_ref(), &manifest_key(&view.prefix), backup_cipher)
            .await?;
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
        let body = view.get_uncached(backup_backend, backup_cipher, &name).await?.0;
        let body = body.with_context(|| format!("blob {name}: vanished from backup {backup_id}"))?;
        write_blob_over(blobs, dest_backend, dest_cipher, &name, &body).await?;
    }
    Ok(manifest)
}
