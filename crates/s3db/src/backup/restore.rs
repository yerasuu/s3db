#[cfg(any(doc, test))]
use super::backup_collection;
use super::long_entries::long_entries_prefix;
#[cfg(test)]
use super::objects::restore_one_tombstone;
use super::objects::{
    Outcome, RestoreCtx, history_prefix, read_object, restore_one_entity, restore_one_key, tombstones_prefix,
};
use super::verify::{
    HISTORY_OBJECTS, TIMES, check_backup, check_count, expected_entities, expected_times, expected_tombstones,
    refuse_databases,
};
use super::{BackupManifest, Destination, OnExisting, RestoreOptions, Source, find_backup};
use crate::backend::{Backend, Cas, before_removing, is_permanent};
use crate::capped::Capped;
use crate::cipher::Cipher;
use crate::collection::Collection;
#[cfg(test)]
use crate::collection::Tombstone;
use crate::payload::{delete_confirmed, delete_unchanged, get_cached_record, get_record, list_all_keys, put_json};
use crate::queued_at::queued_under;
use crate::record_format::RecordFormat;
use crate::record_keys::hashed_prefix;
use crate::spool::Wanted;
use crate::store_clock::now_ms;
use crate::ttl;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Entities/tombstones restored per page, and per cursor checkpoint --
/// same reasoning as [`crate::migrate`]'s `MIGRATE_PAGE`: a crash loses at
/// most one page's worth of already-redone work, and the checkpoint write
/// is noise next to the page it covers.
const RESTORE_PAGE: usize = 200;

/// How many bytes of names a [`RestoreProgress`] keeps. It has to fit in
/// [`crate::payload::MAX_OBJECT_BYTES`], or the restore could never go on.
const MAX_NAMES_BYTES: usize = 128 * 1024;

/// Which part of a restore a [`RestoreProgress`] cursor belongs to, in the
/// order they run (the same [`backup_collection`] itself writes them in), so a
/// crash during entities never has to also redo tombstones that hadn't started
/// yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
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
#[non_exhaustive]
pub struct RestoreProgress {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub format: RecordFormat,
    pub backup_id: String,
    pub started_at_ms: u64,
    pub phase: RestorePhase,
    /// Last entity name restored, for [`RestorePhase::Entities`]. A resume
    /// continues strictly after this one via [`Collection::list_names_page`].
    pub last_name: Option<String>,
    /// Last *key* restored, for every other phase -- a raw backend key, not a bare name, since
    /// those phases resume via [`Backend::list_page`] directly rather than a
    /// `Collection` view. In [`RestorePhase::Entities`] too once only the entries are
    /// left that the backup has at a key without their name.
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
    /// What [`RestoreReport::undated_versions`] will say, so far.
    #[serde(default)]
    pub undated_versions: u64,
    /// What the restore was begun with, which is what it goes on with. `None` if a version up
    /// to 0.8 began it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_existing: Option<OnExisting>,
    /// What [`RestoreReport::kept`] will say, so far. It may omit names sooner, as the other two.
    #[serde(default, skip_serializing_if = "Capped::is_empty")]
    pub kept: Capped<String>,
    /// What [`RestoreReport::left_deleted`] will say, so far.
    #[serde(default, skip_serializing_if = "Capped::is_empty")]
    pub left_deleted: Capped<String>,
    /// What [`RestoreReport::replaced_unarchived`] will say, so far.
    #[serde(default, skip_serializing_if = "Capped::is_empty")]
    pub replaced_unarchived: Capped<String>,
}

impl RestoreProgress {
    /// Counts the entry `name` of the backup as gone through.
    pub(super) fn account(&mut self, name: String, outcome: Outcome) {
        self.entities_restored = self.entities_restored.saturating_add(1);
        let names = [&self.kept, &self.left_deleted, &self.replaced_unarchived];
        let bytes: usize = names.into_iter().flatten().map(String::len).sum();
        let names = match outcome {
            Outcome::Restored => return,
            Outcome::Kept => &mut self.kept,
            Outcome::LeftDeleted => &mut self.left_deleted,
            Outcome::ReplacedUnarchived => &mut self.replaced_unarchived,
        };
        if bytes.saturating_add(name.len()) > MAX_NAMES_BYTES {
            names.omit();
        } else {
            names.push(name);
        }
    }
}

/// What [`restore_collection`] or [`super::restore_blobs`] did.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RestoreReport {
    /// The manifest of the backup restored, unchanged.
    pub manifest: BackupManifest,
    /// Archived versions whose time the backup has lost, because its record of
    /// when they were archived is damaged. A destination that has no time of its
    /// own for one of them gets it back undated: no [`crate::ReadSnapshot`] finds
    /// it, and [`crate::gc::sweep`] counts its age from when it first sees it.
    pub undated_versions: u64,
    /// Entries, or blobs, of the backup that were written with another value while it was
    /// being restored, and were left as they are. Only with [`OnExisting::Refuse`].
    pub kept: Capped<String>,
    /// Entries of the backup that were deleted while it was being restored, and stay deleted:
    /// [`Collection::restore`] brings back what they had. Always empty for blobs, whose deletes
    /// leave no trace.
    pub left_deleted: Capped<String>,
    /// Entries, or blobs, whose value was replaced with no copy left of it: those of a
    /// collection [`Collection::without_history`], every blob, and those that couldn't be opened.
    /// Only with [`OnExisting::Overwrite`]. If the process died halfway, it may lack
    /// some of the last ones replaced before that, which the log does have.
    pub replaced_unarchived: Capped<String>,
}

impl RestoreReport {
    pub(super) fn new(manifest: BackupManifest) -> Self {
        RestoreReport {
            manifest,
            undated_versions: 0,
            kept: Capped::default(),
            left_deleted: Capped::default(),
            replaced_unarchived: Capped::default(),
        }
    }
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
        crate::error::fail!(
            Conflict,
            "restore: {key} changed underneath this run -- another restore runner is active"
        );
    }
    let (_progress, etag) = get_cached_record::<RestoreProgress>(backend, key, cipher).await?;
    Ok(etag)
}

/// Removes the cursor of a finished restore: left behind, it would make the next restore of this backup resume from
/// the end, and report success having restored nothing.
///
/// It names the version this run left, `etag`. A plain delete that gets no answer may land over the cursor of the next
/// restore, so the `s3` and `r2` drivers would refuse to begin one for as long as it can. It also spares the cursor of
/// another runner.
async fn forget_progress(backend: &dyn Backend, key: &str, etag: Option<&str>) -> Result<()> {
    let deleted = match etag {
        Some(etag) => delete_unchanged(backend, key, etag).await,
        None => Ok(Cas::Conflict),
    };
    if matches!(deleted, Ok(Cas::Ok)) {
        return Ok(());
    }
    // Gone all the same if only the reply was lost. Run again, a restore reported as failed would be refused over the
    // entries it brought back.
    let now = match before_removing(backend.get_uncached(key)).await {
        Ok((_, None)) => return Ok(()),
        now => now,
    };
    match deleted {
        // Refused for good, as by the `r2` driver where a marker would not be safe either. A plain delete still goes,
        // and the version is checked just before it.
        Err(error) if is_permanent(&error) && now.is_ok_and(|(_, found)| found.as_deref() == etag) => {
            delete_confirmed(backend, key).await
        }
        Err(error) => Err(error.context(format!("deleting {key}"))),
        Ok(_) => crate::error::fail!(
            Conflict,
            "restore: {key} changed underneath this run -- another restore runner is active"
        ),
    }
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

/// Fails if `collection` lists any entry, or has one queued to be created. Of those that no
/// listing shows, `check_backup` looks for the ones in the backup.
async fn refuse_entries(backend: &dyn Backend, collection: &Collection, backup_id: &str) -> Result<()> {
    let directory = format!("{}/", collection.prefix);
    // Before listing: one that is delivered in between is listed.
    let queued = queued_under(backend, &directory, Wanted::Creations).await?;
    let queued = queued.iter().find_map(|key| collection.name_from_key(key, &directory));
    if let Some(name) = queued {
        crate::error::fail!(
            Conflict,
            "restore: {} has entries queued to be created ({name} among them); nothing of backup {backup_id} was \
             written. Deliver them with SpooledBackend::recover_pending, or delete them, or pass OnExisting::Overwrite to \
             have them beside those of the backup",
            collection.prefix
        );
    }
    let (names, _) = collection.list_names_page(backend, None, 1).await?;
    if let Some(name) = names.first() {
        crate::error::fail!(
            Conflict,
            "restore: {} already holds entries ({name} among them); nothing of backup {backup_id} was written, \
             pass OnExisting::Overwrite to restore over them",
            collection.prefix
        );
    }
    Ok(())
}

/// Restores every entity, tombstone, archived version, creation time and expiry
/// deadline (whichever the backup has) from a prior [`backup_collection`] call back into `collection` at
/// `destination`. Its [`RestoreReport`] holds the original manifest, unchanged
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
/// incomplete or damaged is refused with the collection as it was. The one thing that
/// may be damaged is the record of when a version was archived: the version comes
/// back without that time, counted in [`RestoreReport::undated_versions`]. No
/// [`crate::ReadSnapshot`] finds it then, and [`crate::gc::sweep`] counts its age
/// from when it first sees it. A version that `collection` has already keeps the
/// time it has there, unless that one is damaged and the backup's isn't.
///
/// A collection that already holds entries is refused, unless `options` say
/// [`OnExisting::Overwrite`]. Tombstones and archived versions alone don't count: a
/// collection whose every entry was deleted can be restored without it. Nor does a
/// restore of this backup left unfinished, which goes on with the options it began with, whatever
/// `options` say now, unless a version up to 0.8 began it. An entry that is
/// [queued](crate::SpooledBackend::enqueue) to be created, by any process that shares the spool directory of `destination`, does count: it is
/// about to be there.
///
/// Where [`Backend::hides_nested_keys`], the collection may hold entries that aren't listed.
/// So each entry of the backup is also looked for by its key, on any store, which takes one
/// more read for each, and is refused if it is there. One that the backup doesn't have isn't
/// noticed, nor written over.
///
/// **What the application writes meanwhile isn't lost**, neither while this runs nor before an
/// interrupted restore is run again. For each entry of the backup, by what the collection has then:
///
/// - The same value: it isn't written again, and keeps its etag.
/// - Another value: with [`OnExisting::Refuse`] it stays, with its times, and is in
///   [`RestoreReport::kept`]. With [`OnExisting::Overwrite`] it is archived, as [`Collection::put`] does, and then
///   replaced on that very version. Where there is no archive, it is replaced and is in
///   [`RestoreReport::replaced_unarchived`].
/// - None, and a tombstone of a delete made since the restore began: it stays deleted, and is in
///   [`RestoreReport::left_deleted`]. That goes by the clock of who deleted it, against the
///   one of who began the restore. A delete that leaves no tombstone, as [`Backend::delete`] of its key, can't
///   be told: the entry comes back if the restore hadn't noted yet that it was past it, which it does
///   every 200.
///
/// With [`OnExisting::Overwrite`], entries the backup doesn't have are left
/// alone: one created again after the delete the backup recorded stays, and
/// doesn't get that tombstone. A queued write of an entry of the backup doesn't go over
/// what is restored: its delivery sets it aside. One of any other is delivered. Archived versions are added to those already
/// there; if one is under the same etag with another value, the backup's becomes
/// `<etag>.2`, or the next free number. An entry deleted after the backup comes
/// back and the tombstone of that delete goes; the value it deleted is still an
/// archived version. If a newer version of s3db wrote the tombstone of an earlier delete,
/// both stay, as with [`Collection::restore`].
///
/// A restored entry has the deadline it had in the backup, or none if it had
/// none there, whatever it has now. Only with [`OnExisting::Refuse`], one that an interrupted restore had brought
/// back keeps what it was given since. One that has passed meanwhile still counts:
/// the next [`ttl::expire_due`] deletes the entry, unless [`ttl::set_expiry`] or
/// [`ttl::clear_expiry`] comes first. If a sweep is deleting an entry just then, or
/// died doing so, this fails; run it again after a sweep, or do what the error says if no
/// sweep can finish: see [`ttl::set_expiry`]. A damaged deadline is replaced, but this also fails
/// if a newer version of s3db wrote the record it was copied from. A backup without deadlines
/// leaves those of the collection alone.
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
///
/// # Errors
///
/// Before anything is written, when there is no such backup, it is damaged or
/// incomplete, another one is half restored here, or `collection` holds entries and
/// [`OnExisting::Overwrite`] wasn't asked for. Any later error leaves the restore
/// unfinished: call this again.
///
/// [`crate::ErrorKind::Refused`], also before anything is written, if the collection would take
/// the objects of a database of [`crate::db`] for entries, and there is one below its prefix or
/// the backup has a copy of one, which releases up to 0.8.1 made. If one of those left this
/// restore halfway, it can only be given up, with [`abandon_restore`].
///
/// [`crate::ErrorKind::Config`] if a newer version of this crate wrote the backup's
/// manifest, one of its records or the record of a restore left unfinished here:
/// restore with that version. Also if it wrote the time of one of these versions in
/// `collection`, which is only found halfway and is left as it is.
pub async fn restore_collection(
    source: Source<'_>,
    destination: Destination<'_>,
    collection: &Collection,
    backup_id: &str,
    options: RestoreOptions,
) -> Result<RestoreReport> {
    let (backup_backend, backup_cipher) = (source.backend, source.cipher);
    let (dest_backend, dest_cipher) = (destination.backend, destination.cipher);
    let (manifest, prefix) = find_backup(backup_backend, backup_cipher, backup_id, &collection.prefix)
        .await?
        .ok_or_else(|| {
            crate::error::ErrorKind::NotFound.tag(anyhow::anyhow!(
                "no backup {backup_id} found for collection {}",
                collection.prefix
            ))
        })?;
    // A `Collection` over the backup's own nested prefix. `backup_collection`
    // writes `{prefix}/{name}.json`, flat, whatever suffix or key
    // entropy the live collection has, so this must not inherit either: with
    // them, no backup key matched and restore found nothing, without error.
    let backup_view = Collection::new_owned(prefix);
    let mut ctx = RestoreCtx {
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
        // Before the checks, so that a delete made during them counts.
        restoring_since_ms: now_ms(dest_backend).await,
        on_existing: options.on_existing,
        keeps_times: false,
        hashed_times: HashSet::new(),
    };

    // Also before going on with one begun by a release that didn't look.
    refuse_databases(&ctx).await?;

    let progress_key = restore_progress_key(collection);
    // Uncached: resuming from a cursor another process has since advanced, or
    // deleted, would write its page again over what was stored meanwhile.
    let existing = get_record::<RestoreProgress>(dest_backend, &progress_key, dest_cipher).await?;
    let mut progress_etag;
    let mut progress = if let Some((existing, existing_etag)) = existing {
        if existing.backup_id != backup_id {
            crate::error::fail!(
                Conflict,
                "{progress_key}: an unfinished restore of backup {} is already in progress for this \
                 collection -- finish it, or give it up with abandon_restore, before restoring a different backup here",
                existing.backup_id
            );
        }
        if manifest.includes_times {
            // What `check_backup` does for a new one.
            let mut keys = Vec::new();
            for times in [backup_view.created_prefix(), ttl::expiry_at_prefix(&backup_view)] {
                keys.extend(list_all_keys(backup_backend, &hashed_prefix(&times)).await?);
            }
            ctx.hashed_times = keys.into_iter().collect();
        }
        progress_etag = Some(existing_etag);
        ctx.restoring_since_ms = existing.started_at_ms;
        ctx.on_existing = existing.on_existing.unwrap_or(options.on_existing);
        // One of an earlier release may have left the times behind, so its cursor never says so.
        ctx.keeps_times = existing.on_existing == Some(OnExisting::Refuse);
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
        if options.on_existing == OnExisting::Refuse {
            refuse_entries(dest_backend, collection, backup_id).await?;
        }
        check_backup(&mut ctx, &manifest, options.on_existing).await?;
        let fresh = RestoreProgress {
            backup_id: backup_id.to_string(),
            started_at_ms: ctx.restoring_since_ms,
            times_restored: Some(0),
            on_existing: Some(options.on_existing),
            ..RestoreProgress::default()
        };
        progress_etag = checkpoint_restore(dest_backend, dest_cipher, &progress_key, &fresh, None).await?;
        fresh
    };

    if progress.phase == RestorePhase::Entities {
        // The ones at a hashed key go last, and that cursor says they had begun.
        if progress.last_key.is_none() {
            let mut after = progress.last_name.clone();
            loop {
                let (names, next_after) = backup_view
                    .list_names_page(backup_backend, after.as_deref(), RESTORE_PAGE)
                    .await?;
                let last_name = names.last().cloned();
                for name in names {
                    let plain = read_object(&ctx, &backup_view.key(&name)?).await?;
                    let outcome = restore_one_entity(&ctx, &name, &plain).await?;
                    progress.account(name, outcome);
                }
                progress.last_name = last_name.or(progress.last_name);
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
        }
        let long_entries = long_entries_prefix(&backup_view);
        restore_keys(&ctx, &long_entries, &progress_key, &mut progress, &mut progress_etag).await?;
        progress.last_key = None;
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

    forget_progress(dest_backend, &progress_key, progress_etag.as_deref()).await?;
    Ok(RestoreReport {
        undated_versions: progress.undated_versions,
        kept: progress.kept,
        left_deleted: progress.left_deleted,
        replaced_unarchived: progress.replaced_unarchived,
        ..RestoreReport::new(manifest)
    })
}

/// Gives up the unfinished restore of `collection`: forgets its cursor and
/// returns it. This is the way out when its backup is damaged or gone, since until
/// then no other backup can be restored here.
///
/// Nothing is put back: what was restored so far stays, next to the entries it
/// didn't get to, and nothing stored says so afterwards. Restore another backup
/// with [`OnExisting::Overwrite`], which starts from its first entry. A restore still running fails at its next
/// checkpoint.
///
/// On a [`Backend`] from outside this crate without [`Backend::delete_cas`] the record is checked just before a
/// plain delete. If a restore begins or goes on between those two requests, it is
/// given up as well.
///
/// # Errors
///
/// No restore of `collection` is unfinished, its record can't be read, or it
/// changed while this ran; nothing was changed in any of those cases. Also when the
/// delete isn't confirmed: the restore may still be unfinished, call this again.
pub async fn abandon_restore(
    dest_backend: &dyn Backend,
    dest_cipher: &Cipher,
    collection: &Collection,
) -> Result<RestoreProgress> {
    let key = restore_progress_key(collection);
    let (abandoned, etag) = before_removing(get_record::<RestoreProgress>(dest_backend, &key, dest_cipher))
        .await?
        .ok_or_else(|| {
            crate::error::ErrorKind::NotFound.tag(anyhow::anyhow!(
                "abandon_restore: {} has no unfinished restore",
                collection.prefix
            ))
        })?;
    // A checked plain delete, which is what such a backend gets, will do where there is no conditional one, because a
    // newer cursor is all it can take, never an entry. Checkpoints are conditional
    // writes, so the restore it was of fails at its next one, as if abandoned a moment
    // later, or had none left to write and is complete.
    if delete_unchanged(dest_backend, &key, &etag).await? == Cas::Conflict {
        crate::error::fail!(
            Conflict,
            "abandon_restore: {key} changed underneath this call, nothing was abandoned"
        );
    }
    Ok(abandoned)
}

#[cfg(test)]
#[path = "../../tests/unit/backup.rs"]
mod tests;
