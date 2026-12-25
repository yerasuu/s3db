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
use crate::payload::{get_record, put_json};
use anyhow::Result;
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

/// [`write_over`] for a blob.
async fn write_blob_over(blobs: &Blob, backend: &dyn Backend, cipher: &Cipher, name: &str, body: &[u8]) -> Result<()> {
    for _ in 0..3 {
        let (_, etag) = blobs.head(backend, cipher, name).await?;
        if blobs.put_any_name(backend, cipher, name, body, etag.as_deref()).await? == Cas::Ok {
            return Ok(());
        }
    }
    crate::error::fail!(
        Conflict,
        "blob {name}: too many CAS conflicts writing it (giving up after 3 attempts)"
    )
}

/// [`backup_collection`] for every blob under `blobs`, parts included. One
/// blob at a time is held in memory. The manifest counts blobs in
/// `entity_count`; a blob has no tombstones.
///
/// # Errors
///
/// As [`backup_collection`], and when a blob can't be read whole.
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

    let mut written = HashSet::new();
    for name in blobs.list_names(source.backend.as_ref()).await? {
        let Some(body) = read_blob(blobs, source, &name).await? else {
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
    if put_json(dest_backend, &manifest_key, &manifest, None, dest_cipher).await? == Cas::Conflict {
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
/// blobs as its manifest says, and with [`OnExisting::Refuse`] when `blobs` holds one
/// that the backup doesn't have, or has with other contents. Also when a blob can't
/// be read whole, or, with [`OnExisting::Refuse`], when somebody else creates one of
/// them meanwhile.
pub async fn restore_blobs(
    source: BlobSource<'_>,
    destination: Destination<'_>,
    blobs: &Blob,
    backup_id: &str,
    options: RestoreOptions,
) -> Result<BackupManifest> {
    let view = backup_view_of(blobs, backup_id)?;
    // Uncached, here and for each blob: `delete_backup` frees an id, so what is
    // cached under it may belong to a backup that is gone.
    let (manifest, _) =
        get_record::<BackupManifest>(source.backend.as_ref(), &manifest_key(view.prefix()), source.cipher)
            .await?
            .ok_or_else(|| {
                crate::error::ErrorKind::NotFound.tag(anyhow::anyhow!(
                    "no backup {backup_id} found for blobs {}",
                    blobs.prefix()
                ))
            })?;

    let mut names = view.list_names(source.backend.as_ref()).await?;
    if names.len() != manifest.entity_count {
        crate::error::fail!(
            Corrupt,
            "restore: backup {backup_id}'s manifest accounts for {} blobs but {} were found",
            manifest.entity_count,
            names.len()
        );
    }
    let backed_up = async |name: &str| {
        let body = view.get_uncached(source.backend, source.cipher, name).await?.0;
        body.ok_or_else(|| {
            crate::error::ErrorKind::Corrupt.tag(anyhow::anyhow!("blob {name}: vanished from backup {backup_id}"))
        })
    };
    let (backend, cipher) = (destination.backend, destination.cipher);
    match options.on_existing {
        OnExisting::Overwrite => {
            for name in names {
                write_blob_over(blobs, backend, cipher, &name, &backed_up(&name).await?).await?;
            }
        }
        OnExisting::Refuse => {
            let known: HashSet<&String> = names.iter().collect();
            let mut restored = HashSet::new();
            for name in blobs.list_names(backend).await? {
                if !known.contains(&name) || !blobs.holds(backend, cipher, &name, &backed_up(&name).await?).await? {
                    crate::error::fail!(
                        Conflict,
                        "restore: {} already holds blob {name}, which is not as in backup {backup_id}; \
                         nothing was written, pass OnExisting::Overwrite to restore over what is there",
                        blobs.prefix()
                    );
                }
                restored.insert(name);
            }
            names.retain(|name| !restored.contains(name));
            for name in names {
                let body = backed_up(&name).await?;
                if blobs.put_any_name(backend, cipher, &name, &body, None).await? == Cas::Conflict {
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
