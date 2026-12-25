use super::{
    BackupConsistency, BackupKind, BackupManifest, BackupOptions, Destination, Source, already_used, backup_prefix,
    find_backup, manifest_key, recorded_names, write_over,
};
use crate::backend::{Backend, Cas, is_refused};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::clock::now_ms;
use crate::collection::{Collection, CreatedAt, Tombstone};
use crate::payload::{get_record_or_default, list_all_keys, put_json};
use crate::record_format::RecordFormat;
use crate::ttl;
use anyhow::{Context, Result};
use serde::Serialize;
use std::collections::HashSet;

/// Copies the object at `key` to `dest_key`, sealed for its new place. `false`
/// if it is gone: something listed may be deleted before it is read.
///
/// The source is read uncached, here and for the records copied one by one: a
/// backup must not keep what another process had replaced before it began.
async fn copy_object(
    (src_backend, src_cipher): (&dyn Backend, &Cipher),
    key: &str,
    (dest_backend, dest_cipher): (&dyn Backend, &Cipher),
    dest_key: &str,
) -> Result<bool> {
    let (sealed, etag) = src_backend.get_uncached(key).await?;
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

/// Backs up every live entity, every archived version, creation time and expiry
/// deadline (and, by default, every tombstone) in `collection` from `source` to
/// `destination` -- the two can be the same backend/cipher (a backup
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
    source: Source<'_>,
    destination: Destination<'_>,
    collection: &Collection,
    backup_id: &str,
    options: BackupOptions,
) -> Result<BackupManifest> {
    let (src_backend, src_cipher) = (source.backend, source.cipher);
    let (dest_backend, dest_cipher) = (destination.backend, destination.cipher);
    let include_tombstones = !options.omit_tombstones;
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
            // The key says the name here, as in every backup so far, and there is
            // no other to compare the order with.
            let tombstone = Tombstone {
                name: String::new(),
                seen: 0,
                ..tombstone
            };
            let dest_key = format!("{prefix}/.deleted/{name}.json");
            write_record(dest, &dest_key, &tombstone).await?;
            written.insert(dest_key);
            tombstone_count += 1;
        }
    }

    // After the tombstones: each one is written once the version it names is
    // archived, so every version named by one copied above is listed here.
    let view = Collection::new_owned(prefix.clone());
    let mut history_objects = 0;
    for key in list_all_keys(src_backend, &format!("{}/.history/", collection.prefix)).await? {
        let Some(object) = collection.history_object(&key) else {
            continue; // not this crate's
        };
        let mut dest_key = format!("{prefix}{}", &key[collection.prefix.len()..]);
        if written.contains(&dest_key) {
            continue; // of two times of one version, the one that counts is listed first
        }
        let copied = match copy_object(src, &key, dest, &dest_key).await {
            // The backup's own prefix may leave no room for the usual key.
            Err(error) if object.is_timestamp && is_refused(&error) => {
                dest_key = view.short_timestamp_key(object.name, object.version)?;
                copy_object(src, &key, dest, &dest_key).await?
            }
            copied => copied?,
        };
        if copied {
            written.insert(dest_key);
            history_objects += 1;
        }
    }

    let mut creation_times = 0;
    for name in recorded_names(src_backend, &collection.created_prefix()).await? {
        let src_key = collection.created_at_key(&name)?;
        let (creation, etag) = get_record_or_default::<CreatedAt>(src_backend, &src_key, src_cipher).await?;
        if etag.is_some() {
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
        crate::error::fail!(
            Conflict,
            "{stray}: left by another run under backup id {backup_id} and not part of this one, use another id"
        );
    }

    let manifest = BackupManifest {
        format: RecordFormat::CURRENT,
        backup_id: backup_id.to_string(),
        kind: Some(BackupKind::Collection),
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
