use super::long_entries::write_long_entry;
use super::{
    BackupConsistency, BackupKind, BackupManifest, BackupOptions, Destination, Source, already_used, backup_prefix,
    find_backup, manifest_key, write_over,
};
use crate::backend::{Backend, Cas, is_refused, or_at_second_key};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::collection::{Collection, CreatedAt, HistoryTimestamp, StoredTimes, Tombstone};
use crate::db::refuse_databases_in;
use crate::naming::validate_segment;
use crate::nesting::{ENTRY_SUFFIX, ensure_listed, may_nest, warn_if_hidden};
use crate::payload::{list_all_keys, open_record, put_json};
use crate::record_format::RecordFormat;
use crate::record_keys::{self, Layout, RecordKey, needs_hashed};
use crate::store_clock::now_ms;
use crate::tombstones;
use crate::ttl;
use anyhow::{Context, Result};
use serde::Serialize;
use std::collections::{BTreeSet, HashSet};

/// The content of the object at `key`. `None` if it is gone: something listed may be
/// deleted before it is read.
///
/// The source is read uncached, here and for the records copied one by one: a
/// backup must not keep what another process had replaced before it began.
async fn read_plain((backend, cipher): (&dyn Backend, &Cipher), key: &str) -> Result<Option<Vec<u8>>> {
    let (sealed, etag) = backend.get_uncached(key).await?;
    if etag.is_none() {
        return Ok(None);
    }
    let plain = cipher
        .open(key, &sealed)
        .map_err(|e| crate::error::ErrorKind::Corrupt.context(e, format!("couldn't open {key}")))?;
    Ok(Some(plain))
}

/// Writes `plain` to the backup at `key`, sealed for that place.
async fn write_plain((backend, cipher): (&dyn Backend, &Cipher), key: &str, plain: &[u8]) -> Result<()> {
    let sealed = cipher.seal(key, plain, CompressionStrategy::None)?;
    write_over(backend, key, &sealed, None).await
}

/// Copies the object at `key` to `dest_key`. `false` if it is gone.
async fn copy_object(
    src: (&dyn Backend, &Cipher),
    key: &str,
    dest: (&dyn Backend, &Cipher),
    dest_key: &str,
) -> Result<bool> {
    let Some(plain) = read_plain(src, key).await? else {
        return Ok(false);
    };
    write_plain(dest, dest_key, &plain).await?;
    Ok(true)
}

/// Fails, as an engine does that has no room for `key` next to others, if the store may
/// not list what the backup has of `name` there: a backup is only read by listing it.
async fn refuse_unlisted(backend: &dyn Backend, key: &str, name: &str) -> Result<()> {
    if may_nest("", name, ENTRY_SUFFIX) {
        ensure_listed(backend, key).await?;
    }
    Ok(())
}

/// Writes `plain`, the value of the live entry `name`, to the backup. Returns the key it
/// is at.
async fn write_entry(dest: (&dyn Backend, &Cipher), view: &Collection, name: &str, plain: Vec<u8>) -> Result<String> {
    let usual = RecordKey::new(&format!("{}/", view.prefix), name, Layout::Usual);
    let written = async {
        refuse_unlisted(dest.0, &usual.key, name).await?;
        write_plain(dest, &usual.key, &plain).await
    };
    match usual.run(written).await {
        Err(error) if needs_hashed(name, &error) => write_long_entry(dest, view, name, plain).await,
        written => written.map(|()| usual.key),
    }
}

/// Writes `value` to the backup at `key`.
pub(super) async fn write_record<T: Serialize>(dest: (&dyn Backend, &Cipher), key: &str, value: &T) -> Result<()> {
    let plain = rmp_serde::to_vec_named(value).with_context(|| format!("serializing {key}"))?;
    write_plain(dest, key, &plain).await
}

/// Writes to the backup what the collection keeps under `prefix`, a prefix of the backup,
/// about `name`. Returns the key it is at.
async fn write_about<T: Serialize>(
    dest: (&dyn Backend, &Cipher),
    prefix: &str,
    name: &str,
    value: &T,
) -> Result<String> {
    let usual = RecordKey::new(prefix, name, Layout::Usual);
    let stored = usual.stored(value);
    let written = async {
        refuse_unlisted(dest.0, &usual.key, name).await?;
        write_record(dest, &usual.key, &stored).await
    };
    match usual.run(written).await {
        Err(error) if needs_hashed(name, &error) => {
            let hashed = RecordKey::new(prefix, name, Layout::Hashed);
            write_record(dest, &hashed.key, &hashed.stored(value)).await?;
            Ok(hashed.key)
        }
        written => written.map(|()| usual.key),
    }
}

/// Every name that the collection keeps something about under `prefix`. Fails if one can't
/// be told: the backup would be without it.
async fn names_with_record((backend, cipher): (&dyn Backend, &Cipher), prefix: &str) -> Result<BTreeSet<String>> {
    let names = record_keys::names(backend, cipher, prefix).await?;
    names.unread.map_or(Ok(names.known), Err)
}

/// Writes the `tombstone` of `name` to the backup. Returns the key it is at.
async fn write_tombstone(
    dest: (&dyn Backend, &Cipher),
    view: &Collection,
    name: String,
    tombstone: Tombstone,
) -> Result<String> {
    // The key says the name here, as in every backup so far, and there is
    // no other to compare the order with.
    let tombstone = Tombstone {
        name: String::new(),
        seen: 0,
        // Whoever is removing it there isn't doing so here.
        removed_by: None,
        ..tombstone
    };
    let usual = format!("{}/.deleted/{name}.json", view.prefix);
    let hashed = tombstones::long_name_backup_key(view, &name);
    let written = async {
        refuse_unlisted(dest.0, &usual, &name).await?;
        write_record(dest, &usual, &tombstone).await
    };
    match or_at_second_key(usual.clone(), hashed.clone(), written).await {
        Err(error) if needs_hashed(&name, &error) => {
            write_record(dest, &hashed, &Tombstone { name, ..tombstone }).await?;
            Ok(hashed)
        }
        written => written.map(|()| usual),
    }
}

/// Copies when `version` of `name` was archived. `false` if that isn't stored, or is
/// in the backup already: a version may have two such records, of which one counts.
///
/// Read, and not just copied: a record that says nothing would only be noticed by a
/// restore, when the collection may be gone.
async fn copy_times(
    (src_backend, src_cipher): (&dyn Backend, &Cipher),
    collection: &Collection,
    dest: (&dyn Backend, &Cipher),
    view: &Collection,
    (name, version): (&str, &str),
    written: &mut HashSet<String>,
) -> Result<bool> {
    let usual = view.history_timestamp_key(name, version)?;
    let short = view.short_timestamp_key(name, version)?;
    if written.contains(&usual) || written.contains(&short) {
        return Ok(false);
    }
    let (times, record) = match collection.stored_times(src_backend, src_cipher, name, version).await? {
        StoredTimes::Found { times, record } => (times, record),
        StoredTimes::Missing => return Ok(false),
        StoredTimes::Damaged { error, .. } | StoredTimes::NewerFormat(error) => return Err(error),
    };
    // Whoever is removing it there isn't doing so here.
    let times = HistoryTimestamp {
        removed_by: None,
        ..times
    };
    // Under the same one of its two keys, where an interrupted run has left it.
    let is_usual = record.key == collection.history_timestamp_key(name, version)?;
    let dest_key = if is_usual {
        match write_record(dest, &usual, &times).await {
            Ok(()) => usual,
            // The backup's own prefix may leave no room for the usual key.
            Err(error) if is_refused(&error) => {
                write_record(dest, &short, &times).await?;
                short
            }
            Err(error) => return Err(error),
        }
    } else {
        write_record(dest, &short, &times).await?;
        short
    };
    written.insert(dest_key);
    Ok(true)
}

/// If `stray`, which this run didn't write, is the time of a version that it did write
/// one for, at the other of its two keys, writes that one there too and returns `true`.
/// A run of a release that copied both was interrupted: a restore may go by either.
async fn write_twin(
    dest: (&dyn Backend, &Cipher),
    view: &Collection,
    stray: &str,
    written: &HashSet<String>,
) -> Result<bool> {
    let Some(object) = view.history_object(stray).filter(|object| object.is_timestamp) else {
        return Ok(false);
    };
    if validate_segment(object.version, "etag").is_err() {
        return Ok(false);
    }
    let twins = [
        view.history_timestamp_key(object.name, object.version)?,
        view.short_timestamp_key(object.name, object.version)?,
    ];
    match twins.iter().find(|twin| written.contains(*twin)) {
        Some(twin) => copy_object(dest, twin, dest, stray).await,
        None => Ok(false),
    }
}

/// Backs up every live entity, every archived version, creation time and expiry
/// deadline (and, by default, every tombstone) in `collection` from `source` to
/// `destination` -- the two can be the same backend/cipher (a backup
/// alongside the live data) or genuinely different ones (a separate bucket,
/// a different encryption key); either way each entity is decrypted under
/// its source key and re-sealed under its destination key, never copied as
/// raw ciphertext (which would carry the wrong AAD for its new location).
///
/// What is [queued](crate::SpooledBackend::enqueue) isn't in the collection yet, nor in
/// the backup: call [`crate::SpooledBackend::recover_pending`] first, in each process that has
/// something queued, for those writes to be in it.
///
/// # Errors
///
/// When `backup_id` already names a finished backup of this collection, which
/// is left as it was. Also when an interrupted one left entries that are gone
/// from the collection by now: a restore would bring those back, and they are
/// not deleted here because nothing proves that nobody else needs them. Both
/// need another id.
///
/// Also when an entity or an archived version can't be opened, or a time (when a
/// version was archived, when an entry was created or when it expires) can't be read.
/// A damaged version nobody needs goes with [`Collection::forget_history_version`]; a
/// damaged time, which is [`crate::ErrorKind::Corrupt`], by deleting the object the
/// error names. With [`crate::ErrorKind::Config`] a newer version of this crate wrote
/// it: leave it there, and take the backup with that version.
///
/// [`crate::ErrorKind::Refused`] if the destination can't hold one of the keys the backup
/// needs. A name that leaves no room for `.json` after it isn't such a case, nor are both
/// `a` and `a.json/b` on the `files` engine, see [`crate::backup`].
///
/// Also [`crate::ErrorKind::Refused`], with nothing written, if the collection would take the
/// objects of a database of [`crate::db`] for entries, or what is left of one. Only one whose
/// suffix is empty, or could end such a key, as `.sst` could, with a database below its prefix.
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
    let started_at_ms = now_ms(src_backend).await;
    let prefix = backup_prefix(backup_id, &collection.prefix)?;
    if find_backup(dest_backend, dest_cipher, backup_id, &collection.prefix)
        .await?
        .is_some()
    {
        return Err(already_used(backup_id, &collection.prefix));
    }

    // Before that warning, which may write to find out.
    refuse_databases_in(
        src_backend,
        src_cipher,
        collection,
        "this collection takes its objects for entries, and sealed again in another place, as a restore would do, they \
         are no database. Nothing was copied",
    )
    .await?;
    warn_if_hidden(src_backend, "this backup").await;

    let src = (src_backend, src_cipher);
    let dest = (dest_backend, dest_cipher);
    let view = Collection::new_owned(prefix.clone());
    let mut written = HashSet::new();
    let mut entity_count = 0;
    for name in &collection.list_names(src_backend).await? {
        if let Some(plain) = read_plain(src, &collection.key(name)?).await? {
            written.insert(write_entry(dest, &view, name, plain).await?);
            entity_count += 1;
        }
    }

    let mut tombstone_count = 0;
    if include_tombstones {
        for (name, tombstone) in collection.list_tombstones(src_backend, src_cipher).await? {
            written.insert(write_tombstone(dest, &view, name, tombstone).await?);
            tombstone_count += 1;
        }
    }

    // After the tombstones: each one is written once the version it names is
    // archived, so every version named by one copied above is listed here.
    let mut history_objects = 0;
    for key in list_all_keys(src_backend, &format!("{}/.history/", collection.prefix)).await? {
        let Some(object) = collection.history_object(&key) else {
            continue; // not this crate's
        };
        if object.is_timestamp {
            if validate_segment(object.version, "etag").is_ok()
                && copy_times(
                    src,
                    collection,
                    dest,
                    &view,
                    (object.name, object.version),
                    &mut written,
                )
                .await?
            {
                history_objects += 1;
            }
            continue;
        }
        let dest_key = format!("{prefix}{}", &key[collection.prefix.len()..]);
        if copy_object(src, &key, dest, &dest_key).await? {
            written.insert(dest_key);
            history_objects += 1;
        }
    }

    let mut creation_times = 0;
    for name in &names_with_record(src, &collection.created_prefix()).await? {
        let found = collection.find_creation(src_backend, name).await?;
        let (creation, etag) = open_record::<CreatedAt>(&found.at.key, (found.sealed, found.etag), src_cipher)?;
        if etag.is_some() {
            written.insert(write_about(dest, &view.created_prefix(), name, &creation).await?);
            creation_times += 1;
        }
    }
    let mut expiry_deadlines = 0;
    for name in &names_with_record(src, &ttl::expiry_at_prefix(collection)).await? {
        if let Some(expiry) = ttl::expiry_to_back_up(src_backend, src_cipher, collection, name).await? {
            written.insert(write_about(dest, &ttl::expiry_at_prefix(&view), name, &expiry).await?);
            expiry_deadlines += 1;
        }
    }

    // Checked last, so it also covers an entry that vanished halfway through
    // this run and that an interrupted one had already copied.
    for stray in list_all_keys(dest_backend, &format!("{prefix}/")).await? {
        if written.contains(&stray) {
            continue;
        }
        if write_twin(dest, &view, &stray, &written).await? {
            history_objects += 1;
            continue;
        }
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
        finished_at_ms: now_ms(src_backend).await,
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
