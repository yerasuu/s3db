use super::long_entries::{is_long_entry, read_long_entry};
#[cfg(doc)]
use super::restore_collection;
use super::{OnExisting, RestoreProgress};
use crate::backend::{Backend, Cas};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::collection::{
    Archived, Collection, CreatedAt, MAX_UPDATE_ATTEMPTS, StoredTimes, Tombstone, UPDATE_BASE_BACKOFF,
};
use crate::error::ErrorKind;
use crate::history_times::TimeRecord;
use crate::naming::validate_path;
use crate::nesting::may_create;
use crate::payload::{get_record, open_record};
use crate::record_keys::{self, Layout, Read, RecordKey, Whose, hashed_prefix};
use crate::store_clock::now_ms;
use crate::tombstones::{self, Filed, Filings};
use crate::ttl::{self, ExpiryAt};
use anyhow::{Context, Result, anyhow};
use serde::de::DeserializeOwned;
use std::collections::HashSet;

/// Everything one [`restore_collection`] call shares across every entity
/// and tombstone it restores -- bundled so `restore_one_entity`/
/// `restore_one_tombstone` take one context argument instead of six
/// positional ones for what is, per call, always the same fixed set.
pub(super) struct RestoreCtx<'a> {
    pub(super) backup_backend: &'a dyn Backend,
    pub(super) backup_cipher: &'a Cipher,
    pub(super) dest_backend: &'a dyn Backend,
    pub(super) dest_cipher: &'a Cipher,
    pub(super) collection: &'a Collection,
    pub(super) backup_id: &'a str,
    /// The backup's own objects, seen as a collection.
    pub(super) backup_view: &'a Collection,
    pub(super) includes_history: bool,
    pub(super) includes_times: bool,
    /// When the backup was started.
    pub(super) started_at_ms: u64,
    /// When this restore was begun, also if by an earlier run: what is done since is the
    /// application's.
    pub(super) restoring_since_ms: u64,
    pub(super) on_existing: OnExisting,
    /// Whether an entry with the backup's value has its times already, so that those it has now
    /// may be the application's.
    pub(super) keeps_times: bool,
    /// The keys of the creation times and deadlines that the backup has at their hashed
    /// key, from [`hashed_times`]. If it was moved here from the `files` engine, nothing
    /// else tells that a short name's is there, and looking for each would cost a read.
    pub(super) hashed_times: HashSet<String>,
}

/// Those of `keys`, of creation times or deadlines of the backup seen as `view`, that are
/// hashed ones.
pub(super) fn hashed_times(view: &Collection, keys: Vec<String>) -> HashSet<String> {
    let prefixes = [view.created_prefix(), ttl::expiry_at_prefix(view)].map(|prefix| hashed_prefix(&prefix));
    let is_hashed = |key: &String| prefixes.iter().any(|prefix| key.starts_with(prefix));
    keys.into_iter().filter(is_hashed).collect()
}

/// What became of one entry of the backup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Outcome {
    /// It has the value of the backup. What it had before, if anything, is archived.
    Restored,
    /// It has another value, which stays.
    Kept,
    /// It was deleted since the restore began, and stays so.
    LeftDeleted,
    /// It has the value of the backup, and nothing has the one it had before.
    ReplacedUnarchived,
}

/// Restores the entity `name`, whose value in the backup is `plain`, into `ctx.collection`.
///
/// Whatever is there was perhaps written by the application since the restore began, and nothing
/// tells it for sure: so any other value is kept or archived, as `ctx.on_existing` says. One that
/// is the backup's already isn't written again, which would only cost requests and take their etag
/// away from whoever has read it.
///
/// The tombstone of a delete made since the backup goes once the entry is back,
/// in the order [`Collection::restore`] does it and for the same reason. It would
/// call a live entry deleted, and undoing it would be refused. An older one was
/// there when the backup was taken, next to the live entry, and stays. So does the last,
/// settled, if there is an earlier one of a later release: see [`crate::tombstones`]. If the delete
/// was made since the restore began, the entry stays deleted instead.
pub(super) async fn restore_one_entity(ctx: &RestoreCtx<'_>, name: &str, plain: &[u8]) -> Result<Outcome> {
    let dest_key = ctx.collection.key(name)?;
    let (backend, cipher) = (ctx.dest_backend, ctx.dest_cipher);
    refuse_unlisted(ctx, name).await?;
    // Given by this call while there was no entry.
    let mut given_deadline = None;
    // Whether a write over a value that isn't archived got a conflict, which may be with itself.
    let mut unarchived_in_doubt = false;
    for attempt in 0..MAX_UPDATE_ATTEMPTS {
        let (sealed, live_etag) = backend.get_uncached(&dest_key).await?;
        // `None` inside for one that doesn't open: a restore is how that is repaired.
        let live = live_etag
            .as_deref()
            .map(|etag| (etag, cipher.open(&dest_key, &sealed).ok()));
        let is_same = matches!(&live, Some((_, Some(value))) if value == plain);
        if ctx.on_existing == OnExisting::Refuse && live.is_some() && !is_same {
            // Left there, the application's entry would expire by it.
            if let Some(given_ms) = given_deadline {
                ttl::take_back_expiry(backend, cipher, ctx.collection, name, given_ms).await?;
            }
            return Ok(Outcome::Kept);
        }
        // Read before the entry is written: only so are they known not to be of a
        // delete made after that.
        let filings = known_tombstones(ctx, name).await?;
        if is_deleted_since(&filings, ctx.restoring_since_ms, live_etag.as_deref()) {
            return Ok(Outcome::LeftDeleted);
        }
        // Before the creation time is replaced, which the archive needs.
        let is_archived = match &live {
            Some((etag, Some(value))) if !is_same => {
                ctx.collection
                    .archive_read(backend, cipher, (name, &dest_key), etag, value)
                    .await?
            }
            Some((_, None)) => false,
            _ => true,
        };
        // Only a new etag stops a delete, or a sweep, that is under way for this version.
        let mut has_to_write = !is_same || is_being_deleted(&filings, live_etag.as_deref());
        if ctx.includes_times && !(is_same && ctx.keeps_times) {
            let creation = backed_up_creation(ctx, name).await?;
            let expiry = backed_up_expiry(ctx, name).await?;
            // Before the entry is written: a sweep going by the deadline of the one
            // there now would delete what the backup brings back.
            has_to_write |= ttl::restore_expiry(backend, cipher, ctx.collection, name, expiry).await?;
            given_deadline = expiry.filter(|_| live.is_none());
            let came_back_at = match live {
                None => Some(now_ms(backend).await),
                Some(_) => None,
            };
            ctx.collection
                .restore_creation(backend, cipher, name, creation, came_back_at)
                .await?;
        }
        if has_to_write {
            let resealed = cipher.seal(&dest_key, plain, CompressionStrategy::None)?;
            if backend.put_cas(&dest_key, resealed, live_etag.as_deref()).await? == Cas::Conflict {
                // Somebody else's, or this very write if it was sent twice: looking again tells.
                unarchived_in_doubt |= !is_archived;
                tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
                continue;
            }
        }
        let is_later =
            |filed: &Filed| matches!(&filed.record, Ok(tombstone) if tombstone.deleted_at_ms >= ctx.started_at_ms);
        filings
            .undo(backend, cipher, is_later)
            .await
            .with_context(|| format!("removing the tombstones of {name}, whose entry was restored"))?;
        if is_archived && !(unarchived_in_doubt && is_same) {
            return Ok(Outcome::Restored);
        }
        tracing::warn!(target: "s3db::backup", collection = %ctx.collection.prefix, name = %crate::redact::name(name), "a restore replaced the value of an entry, and no copy of it was archived");
        return Ok(Outcome::ReplacedUnarchived);
    }
    crate::error::fail!(
        Conflict,
        "restore: too many CAS conflicts writing {name} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
    )
}

/// Whether somebody has deleted, after `since_ms`, the entry that now holds `live_etag` or isn't
/// there. By the clock of who deleted it: nothing else that is stored tells.
fn is_deleted_since(filings: &Filings, since_ms: u64, live_etag: Option<&str>) -> bool {
    filings.iter().any(|filed| {
        // The order of one that can't be read is a time too.
        let deleted_at_ms = filed
            .record
            .as_ref()
            .map_or(filed.order.at, |tombstone| tombstone.deleted_at_ms);
        deleted_at_ms > since_ms && !filed.is_provisional() && (live_etag.is_none() || is_delete_of(filed, live_etag))
    })
}

/// Whether a delete of the version `live_etag` is still owed.
fn is_being_deleted(filings: &Filings, live_etag: Option<&str>) -> bool {
    live_etag.is_some() && filings.iter().any(|filed| is_delete_of(filed, live_etag))
}

/// One that kept no copy doesn't say which version it is of, so it may be this one.
fn is_delete_of(filed: &Filed, live_etag: Option<&str>) -> bool {
    let restore_etag = filed
        .record
        .as_ref()
        .ok()
        .and_then(|record| record.restore_etag.as_deref());
    filed.is_pending() && (restore_etag.is_none() || restore_etag == live_etag)
}

/// Fails if restoring `name` would create an entry that the destination leaves out of its
/// listings, see [`crate::nesting`].
pub(super) async fn refuse_unlisted(ctx: &RestoreCtx<'_>, name: &str) -> Result<()> {
    if ctx.collection.may_nest(name) {
        // One that is there already is only written over.
        let _ = may_create(ctx.dest_backend, &ctx.collection.key(name)?).await?;
    }
    Ok(())
}

/// Fails if the destination has an entry `name`. That it lists none isn't enough, see
/// [`crate::nesting`]: the restore would write over the one it leaves out, unarchived.
pub(super) async fn refuse_existing(ctx: &RestoreCtx<'_>, name: &str) -> Result<()> {
    let key = ctx.collection.key(name)?;
    let is_free = is_free(ctx, &key)
        .await
        .with_context(|| format!("looking for {key} before restoring it"))?;
    if !is_free {
        crate::error::fail!(
            Conflict,
            "restore: {} already holds {name}, though it wasn't listed; nothing of backup {} was written, pass \
             OnExisting::Overwrite to restore over it",
            ctx.collection.prefix,
            ctx.backup_id
        );
    }
    Ok(())
}

/// The tombstones of `name` in the destination.
///
/// # Errors
///
/// Also if a later release wrote the last one: that does say when the delete was, to a
/// version that can read it. An earlier one is left where it is.
async fn known_tombstones(ctx: &RestoreCtx<'_>, name: &str) -> Result<Filings> {
    let filings = tombstones::load_any(ctx.dest_backend, ctx.dest_cipher, ctx.collection, name).await?;
    if filings.unreadable().is_some_and(|last| last.is_newer) {
        return filings.readable();
    }
    for filed in filings.iter().filter(|filed| !filed.is_newer) {
        // Nothing says when that delete was. Failing would leave the restore
        // unfinished for good, over an object it doesn't need.
        if let Err(error) = &filed.record {
            tracing::warn!(target: "s3db::backup", key = %crate::redact::key(&filed.key), cause = %crate::redact::cause(error.as_ref()), "couldn't read the tombstone of a restored entry, leaving it");
        }
    }
    Ok(filings)
}

// The backup's own objects are read uncached: `delete_backup` frees an id, so
// what is cached under it may belong to a backup that is gone.

/// The content of one of the backup's objects.
pub(super) async fn read_object(ctx: &RestoreCtx<'_>, key: &str) -> Result<Vec<u8>> {
    let (sealed, backup_etag) = ctx.backup_backend.get_uncached(key).await?;
    // Unlike `backup_collection`'s own scroll (where a vanished entity is
    // just a live write racing the backup), a backup is meant to be
    // immutable once taken -- so listed-but-unreadable here means the
    // backup itself is corrupt or was modified since, and silently
    // skipping it would restore an incomplete collection with no signal
    // that anything was wrong.
    if backup_etag.is_none() {
        crate::error::fail!(
            Corrupt,
            "{key}: listed as part of backup {} but vanished before it could be read",
            ctx.backup_id
        );
    }
    ctx.backup_cipher
        .open(key, &sealed)
        .map_err(|e| crate::error::ErrorKind::Corrupt.context(e, format!("couldn't open {key}")))
}

/// Puts one archived version into the collection's history, next to whatever is
/// there already: an etag is only unique within the bucket it comes from, so
/// the destination may have archived another value under it. Returns the version
/// it can be read back by, or `None` if the backup doesn't have it.
async fn restore_version(ctx: &RestoreCtx<'_>, name: &str, version: &str) -> Result<Option<RestoredVersion>> {
    let key = ctx.backup_view.history_key(name, version)?;
    let (sealed, found) = ctx.backup_backend.get_uncached(&key).await?;
    if found.is_none() {
        return Ok(None);
    }
    // A damaged one is none. The next sweep dates the version when it finds it,
    // so it is pruned later than it would have been, never sooner.
    let (times, lost_time) = match ctx
        .backup_view
        .stored_times(ctx.backup_backend, ctx.backup_cipher, name, version)
        .await?
    {
        StoredTimes::Found { times, .. } => (Some(times), false),
        StoredTimes::Missing => (None, false),
        StoredTimes::Damaged { error, .. } => {
            ctx.backup_view.warn_undated(name, &error);
            (None, true)
        }
        StoredTimes::NewerFormat(error) => return Err(error),
    };
    let archived = Archived {
        plain: ctx
            .backup_cipher
            .open(&key, &sealed)
            .map_err(|e| crate::error::ErrorKind::Corrupt.context(e, format!("couldn't open {key}")))?,
        times,
    };
    let stored = ctx
        .collection
        .archive_beside(ctx.dest_backend, ctx.dest_cipher, name, version, 1, &archived)
        .await?;
    Ok(Some(RestoredVersion {
        version: stored,
        lost_time,
    }))
}

struct RestoredVersion {
    /// What it can be read back by in the destination.
    version: String,
    /// The backup has a time for it that can't be read.
    lost_time: bool,
}

/// Fails if the time of an archived version, which the backup has at `key`, stops
/// [`restore_version`]. A damaged one doesn't: the version is worth having without
/// it, and refusing would leave the whole backup unusable over it.
pub(super) async fn check_history_time(ctx: &RestoreCtx<'_>, key: &str) -> Result<()> {
    let record = TimeRecord::of(key.to_string(), ctx.backup_backend.get_uncached(key).await)?;
    match StoredTimes::open(record, ctx.backup_cipher) {
        StoredTimes::Found { .. } | StoredTimes::Damaged { .. } => Ok(()),
        StoredTimes::Missing => Err(vanished(ctx, key)),
        StoredTimes::NewerFormat(error) => Err(error),
    }
}

/// Whether nothing is stored at `key` in the destination.
async fn is_free(ctx: &RestoreCtx<'_>, key: &str) -> Result<bool> {
    Ok(ctx.dest_backend.get_uncached(key).await?.1.is_none())
}

pub(super) fn vanished(ctx: &RestoreCtx<'_>, key: &str) -> anyhow::Error {
    ErrorKind::Corrupt.tag(anyhow!("{key}: vanished from backup {}", ctx.backup_id))
}

/// Brings back the creation time at `key` if `name` has no entry. If it has one,
/// either that came from the backup, and its time with it, or it isn't the
/// backup's to date.
async fn restore_creation_of_absent(ctx: &RestoreCtx<'_>, key: &str, name: &str) -> Result<()> {
    if !is_free(ctx, &ctx.collection.key(name)?).await? {
        return Ok(());
    }
    let mut creation = backed_up_creation(ctx, name).await?.ok_or_else(|| vanished(ctx, key))?;
    creation.keys = ctx.collection.entry_keys(name)?;
    // A `Conflict` is a time the destination has already.
    let _ = ctx
        .collection
        .store_creation(ctx.dest_backend, ctx.dest_cipher, name, &creation)
        .await?;
    Ok(())
}

/// [`restore_creation_of_absent`] for the deadline at `key`. It is kept for when
/// the deleted entry is restored. One that has passed is not: no sweep needs it,
/// and until the next one it would delete whatever is created under that name.
async fn restore_expiry_of_absent(ctx: &RestoreCtx<'_>, key: &str, name: &str) -> Result<()> {
    if !is_free(ctx, &ctx.collection.key(name)?).await?
        || ttl::has_expiry_record(ctx.dest_backend, ctx.dest_cipher, ctx.collection, name).await?
    {
        return Ok(());
    }
    let expires_at_ms = backed_up_expiry(ctx, name).await?.ok_or_else(|| vanished(ctx, key))?;
    if expires_at_ms > now_ms(ctx.dest_backend).await {
        ttl::set_expiry_ms(ctx.dest_backend, ctx.dest_cipher, ctx.collection, name, expires_at_ms).await?;
    }
    Ok(())
}

/// Restores what is at `key`, one of the backup's objects other than an entity at its
/// usual key.
pub(super) async fn restore_one_key(ctx: &RestoreCtx<'_>, key: &str, progress: &mut RestoreProgress) -> Result<()> {
    if key.starts_with(&tombstones_prefix(ctx.backup_view)) && key.ends_with(".json") {
        let (name, tombstone) = read_tombstone(ctx, key).await?;
        restore_one_tombstone(ctx, &name, tombstone).await?;
        progress.tombstones_restored = progress.tombstones_restored.saturating_add(1);
    } else if is_long_entry(ctx.backup_view, key) {
        let (name, plain) = read_long_entry(ctx, key).await?;
        let outcome = restore_one_entity(ctx, &name, &plain).await?;
        progress.account(name, outcome);
    } else if let Some(object) = ctx.backup_view.history_object(key) {
        // A timestamp goes with its version, which decides where it belongs.
        if !object.is_timestamp {
            let restored = restore_version(ctx, object.name, object.version)
                .await?
                .ok_or_else(|| vanished(ctx, key))?;
            // Counted here only: a tombstone restores its version too, and every
            // version is listed here once.
            if restored.lost_time {
                progress.undated_versions = progress.undated_versions.saturating_add(1);
            }
        }
        progress.history_restored = progress.history_restored.saturating_add(1);
    } else if let Some(name) = whose_record(ctx, key, &ctx.backup_view.created_prefix()).await? {
        restore_creation_of_absent(ctx, key, &name).await?;
        count_time(progress);
    } else if let Some(name) = whose_record(ctx, key, &ttl::expiry_at_prefix(ctx.backup_view)).await? {
        restore_expiry_of_absent(ctx, key, &name).await?;
        count_time(progress);
    }
    // Anything else is a foreign key -- left alone, not guessed at.
    Ok(())
}

fn count_time(progress: &mut RestoreProgress) {
    progress.times_restored = Some(progress.times_restored.unwrap_or(0).saturating_add(1));
}

pub(super) fn tombstones_prefix(backup_view: &Collection) -> String {
    format!("{}/.deleted/", backup_view.prefix)
}

pub(super) fn history_prefix(backup_view: &Collection) -> String {
    format!("{}/.history/", backup_view.prefix)
}

/// The tombstone at `key` of the backup and the name it is of. Fails if it isn't the one
/// its key says.
pub(super) async fn read_tombstone(ctx: &RestoreCtx<'_>, key: &str) -> Result<(String, Tombstone)> {
    let tombstone = backed_up::<Tombstone>(ctx, key)
        .await?
        .ok_or_else(|| vanished(ctx, key))?;
    let name = key
        .strip_prefix(&tombstones_prefix(ctx.backup_view))
        .and_then(tombstones::place_in)
        .and_then(|place| tombstones::name_at(place, &tombstone))
        .map(str::to_string);
    match name {
        Some(name) => Ok((name, tombstone)),
        None => crate::error::fail!(Corrupt, "{key} is not a tombstone, or not the one of its key"),
    }
}

/// [`restore_one_entity`]'s tombstone counterpart. It comes after any the destination
/// has of that name, which it takes the place of. The copy in the backup has one key per name,
/// also in those of this release: there is nobody to change it, so nothing to tell
/// apart.
pub(super) async fn restore_one_tombstone(ctx: &RestoreCtx<'_>, name: &str, mut tombstone: Tombstone) -> Result<()> {
    // The name comes from the backup, not from a caller. Skipping this would let a
    // `/`, leading-`.`, or `..` component in it relocate the restored object into a
    // sibling namespace on `dest_backend` instead of refusing it outright.
    validate_path(name, "entity name")?;
    // Created again since the backup, or deleted while it was being taken. The
    // tombstone would call a live entry deleted, and keep naming an older
    // archived version as the way back to it.
    let entry_key = ctx.collection.key(name)?;
    if ctx.dest_backend.get_uncached(&entry_key).await?.1.is_some() {
        return Ok(());
    }
    let (dest_backend, dest_cipher) = (ctx.dest_backend, ctx.dest_cipher);
    let (replaced, last) = tombstones::list(dest_backend, ctx.collection, name).await?;
    // Of a delete made since the restore began, whose value is the one to go back to. Or it
    // is this one, stored by a run that was cut off.
    if last > ctx.restoring_since_ms {
        return Ok(());
    }
    // Its version goes first, since what the tombstone has to name is where that
    // one ends up. If the backup has none, one under that etag here is another
    // value.
    if ctx.includes_history
        && let Some(version) = tombstone.restore_etag.take()
    {
        tombstone.restore_etag = restore_version(ctx, name, &version)
            .await?
            .map(|restored| restored.version);
    }
    tombstones::file_after(dest_backend, dest_cipher, ctx.collection, name, tombstone, last).await?;
    // The one from the backup counts already.
    tombstones::remove_replaced(dest_backend, dest_cipher, &replaced).await;
    Ok(())
}

/// The record at `key` of the backup, `None` if it has none.
async fn backed_up<T: DeserializeOwned>(ctx: &RestoreCtx<'_>, key: &str) -> Result<Option<T>> {
    let found = get_record::<T>(ctx.backup_backend, key, ctx.backup_cipher).await?;
    Ok(found.map(|(record, _)| record))
}

/// The name that the record at `key` of the backup is of, one of those under `prefix`.
/// `None` for a foreign key.
pub(super) async fn whose_record(ctx: &RestoreCtx<'_>, key: &str, prefix: &str) -> Result<Option<String>> {
    match record_keys::recorded(key, prefix) {
        None => Ok(None),
        Some(Whose::Name(name)) => Ok(Some(name.to_string())),
        Some(Whose::Hash(hash)) => record_keys::name_at(ctx.backup_backend, ctx.backup_cipher, key, hash)
            .await?
            .ok_or_else(|| vanished(ctx, key))
            .map(Some),
    }
}

/// What the backup has under `prefix` about `name`.
async fn backed_up_about<T: DeserializeOwned + Default>(
    ctx: &RestoreCtx<'_>,
    prefix: &str,
    name: &str,
) -> Result<Option<T>> {
    validate_path(name, "entity name")?;
    let hashed = RecordKey::new(prefix, name, Layout::Hashed);
    let found = if ctx.hashed_times.contains(&hashed.key) {
        record_keys::read(ctx.backup_backend, hashed, Read::Uncached).await?
    } else {
        record_keys::find(ctx.backup_backend, prefix, name, Read::Uncached).await?
    };
    let (record, etag) = open_record::<T>(&found.at.key, (found.sealed, found.etag), ctx.backup_cipher)?;
    Ok(etag.map(|_| record))
}

pub(super) async fn backed_up_creation(ctx: &RestoreCtx<'_>, name: &str) -> Result<Option<CreatedAt>> {
    backed_up_about(ctx, &ctx.backup_view.created_prefix(), name).await
}

pub(super) async fn backed_up_expiry(ctx: &RestoreCtx<'_>, name: &str) -> Result<Option<u64>> {
    let record = backed_up_about::<ExpiryAt>(ctx, &ttl::expiry_at_prefix(ctx.backup_view), name).await?;
    Ok(record.map(|record| record.expires_at_ms))
}
