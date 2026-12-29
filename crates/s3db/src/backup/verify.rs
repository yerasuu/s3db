use super::long_entries::{list_long_entries, read_long_entry};
use super::objects::{
    RestoreCtx, backed_up_creation, backed_up_expiry, check_history_time, hashed_times, history_prefix, read_object,
    read_tombstone, refuse_existing, refuse_unlisted, tombstones_prefix, vanished, whose_record,
};
use super::{BackupManifest, OnExisting};
use crate::db::{Trace, is_called_format, may_take_for_entries, refuse_databases_in, trace_in_key, trace_in_value};
use crate::payload::list_all_keys;
use crate::record_keys::recorded;
use crate::ttl;
use anyhow::Result;

/// What [`check_count`] calls [`BackupManifest::history_objects`].
pub(super) const HISTORY_OBJECTS: &str = "history objects";

/// What it calls [`expected_times`].
pub(super) const TIMES: &str = "creation times and expiry deadlines";

pub(super) fn check_count(backup_id: &str, what: &str, expected: u64, found: u64) -> Result<()> {
    if found != expected {
        crate::error::fail!(
            Corrupt,
            "restore: backup {backup_id}'s manifest accounts for {expected} {what} but {found} were found"
        );
    }
    Ok(())
}

/// How many entities a restore has to find. A backup taken by 0.6.3 or earlier
/// counted apart the names it found already occupied; those are real objects
/// under its prefix too.
pub(super) fn expected_entities(manifest: &BackupManifest) -> u64 {
    manifest.entity_count.saturating_add(manifest.entity_conflicts) as u64
}

/// [`expected_entities`] for tombstones.
pub(super) fn expected_tombstones(manifest: &BackupManifest) -> u64 {
    manifest.tombstone_count.saturating_add(manifest.tombstone_conflicts) as u64
}

pub(super) fn expected_times(manifest: &BackupManifest) -> u64 {
    manifest.creation_times.saturating_add(manifest.expiry_deadlines) as u64
}

/// Opens everything the backup holds and counts it against its manifest, while
/// the destination is still untouched. Found out halfway, a missing or damaged
/// object would leave the collection half overwritten and closed to every other
/// backup, by a restore that can never finish. The times of archived versions may be
/// damaged, since it finishes without them.
///
/// An entry that the destination can't have is found out here too, and so is one that it
/// has already, unless `on_existing` lets the restore write over it.
///
/// Fills in [`RestoreCtx::hashed_times`], from what it lists anyway.
pub(super) async fn check_backup(
    ctx: &mut RestoreCtx<'_>,
    manifest: &BackupManifest,
    on_existing: OnExisting,
) -> Result<()> {
    let view = ctx.backup_view;
    let names = view.list_names(ctx.backup_backend).await?;
    let long_entries = list_long_entries(ctx.backup_backend, view).await?;
    check_count(
        ctx.backup_id,
        "entities",
        expected_entities(manifest),
        names.len().saturating_add(long_entries.len()) as u64,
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
        created = list_all_keys(ctx.backup_backend, &view.created_prefix()).await?;
        created.retain(|key| recorded(key, &view.created_prefix()).is_some());
        expiring = list_all_keys(ctx.backup_backend, &ttl::expiry_at_prefix(view)).await?;
        expiring.retain(|key| recorded(key, &ttl::expiry_at_prefix(view)).is_some());
        let found = created.len().saturating_add(expiring.len()) as u64;
        check_count(ctx.backup_id, TIMES, expected_times(manifest), found)?;
        ctx.hashed_times = hashed_times(view, created.iter().chain(&expiring).cloned().collect());
    }
    let ctx = &*ctx;
    for name in &names {
        read_object(ctx, &view.key(name)?).await?;
        refuse_unlisted(ctx, name).await?;
        if on_existing == OnExisting::Refuse {
            refuse_existing(ctx, name).await?;
        }
    }
    for key in &long_entries {
        let (name, _) = read_long_entry(ctx, key).await?;
        refuse_unlisted(ctx, &name).await?;
        if on_existing == OnExisting::Refuse {
            refuse_existing(ctx, &name).await?;
        }
        // Whichever came last would win, and one of them isn't what was backed up.
        if names.binary_search(&name).is_ok() {
            crate::error::fail!(Corrupt, "{key}: the backup has another value of the same entry");
        }
    }
    for key in &created {
        let name = whose_record(ctx, key, &view.created_prefix())
            .await?
            .unwrap_or_default();
        backed_up_creation(ctx, &name)
            .await?
            .ok_or_else(|| vanished(ctx, key))?;
    }
    for key in &expiring {
        let name = whose_record(ctx, key, &ttl::expiry_at_prefix(view))
            .await?
            .unwrap_or_default();
        backed_up_expiry(ctx, &name).await?.ok_or_else(|| vanished(ctx, key))?;
    }
    for key in &tombstones {
        read_tombstone(ctx, key).await?;
    }
    for key in &history {
        if view.history_object(key).is_some_and(|object| object.is_timestamp) {
            check_history_time(ctx, key).await?;
        } else {
            read_object(ctx, key).await?;
        }
    }
    Ok(())
}

/// Refuses to restore if the backup holds the objects of a database, which an earlier release
/// copied as entries, or if the destination has a database among the entries of the collection.
/// It only reads, and makes no request if no entry of the collection can have such a key.
///
/// By the keys that the entries would have in the destination: under another suffix, a name such
/// as `log/0000000000000000/0001` is one like any other.
///
/// # Errors
///
/// [`crate::ErrorKind::Refused`] in both cases. Also when the backup can't be read.
pub(super) async fn refuse_databases(ctx: &RestoreCtx<'_>) -> Result<()> {
    if !may_take_for_entries(ctx.collection) {
        return Ok(());
    }
    let among_entries = "this collection takes its objects for entries, and a restore could write over them. This one \
                         wrote nothing";
    refuse_databases_in(ctx.dest_backend, ctx.dest_cipher, ctx.collection, among_entries).await?;

    let holder = format!("backup {}", ctx.backup_id);
    let refused = |found: Trace| {
        found.refusal(
            &holder,
            "it was copied as entries, and sealed again in the destination it would be no database, nor leave one that is \
             there as it was. This restore wrote nothing",
        )
    };
    let names = ctx.backup_view.list_names(ctx.backup_backend).await?;
    for name in &names {
        let key = ctx.collection.key(name)?;
        if let Some(found) = trace_in_key(&key) {
            return Err(refused(found));
        }
        if is_called_format(&key) {
            let plain = read_object(ctx, &ctx.backup_view.key(name)?).await?;
            if let Some(found) = trace_in_value(&key, &plain) {
                return Err(refused(found));
            }
        }
    }
    for long in list_long_entries(ctx.backup_backend, ctx.backup_view).await? {
        let (name, plain) = read_long_entry(ctx, &long).await?;
        let key = ctx.collection.key(&name)?;
        if let Some(found) = trace_in_key(&key).or_else(|| trace_in_value(&key, &plain)) {
            return Err(refused(found));
        }
    }
    Ok(())
}
