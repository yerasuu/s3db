//! Background cleanup for one [`Collection`]: retries [`PurgeState::Pending`]
//! tombstones' underlying deletes, ages out old [`PurgeState::Purged`]
//! tombstone records, and (opt-in) prunes `.history/` entries past a max
//! age -- checking every [`crate::snapshot::SnapshotLease`] first, so an in-flight
//! [`crate::snapshot::ReadSnapshot`] never has a version pulled out from
//! under it. A lease that can't be read holds pruning back too, for
//! [`GcConfig::unreadable_lease_max_age`] at most. Expired leases are deleted, and
//! so is what [`crate::migrate`] recorded of its rewrites once no pending delete can need it. History is pruned for deleted entries too, except the version a
//! tombstone still names for [`Collection::restore`]. An archive of the value an entry holds right now
//! stays as well, since a `delete` starting at any moment would rely on it.
//! A version whose time was lost ages from the first sweep that finds it, and a
//! time whose version is gone is deleted. One that can't be read is never deleted
//! nor replaced, and keeps its version.
//!
//! [`sweep`] takes one `Collection` at a time; a caller with several runs it
//! once per collection (from a scheduled task, cron, whatever it already
//! uses for periodic maintenance -- this crate doesn't run its own
//! background tasks, see [`crate::maintenance`] for how multiple policies
//! like this one are meant to share a single pass instead of each scanning
//! independently).

use crate::backend::{Backend, Cas, is_permanent};
use crate::cipher::Cipher;
use crate::clock::now_ms;
use crate::collection::{Collection, Forgotten, HistoryTimestamp, PurgeState, StoredTimes};
use crate::payload::{delete_confirmed, put_json};
use crate::{migrate, snapshot};
use anyhow::Result;
use std::time::Duration;

/// In a config file each age is its field's name plus `_ms`, in milliseconds.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct GcConfig {
    /// How long a tombstone can sit `Pending` before a sweep retries the
    /// underlying delete.
    #[serde(rename = "tombstone_retry_age_ms", with = "crate::serde_duration")]
    pub tombstone_retry_age: Duration,
    /// How long after the delete a sweep keeps a `Purged` tombstone before
    /// removing the record. This is also how long [`Collection::restore`] works:
    /// it needs the tombstone.
    #[serde(rename = "tombstone_purge_age_ms", with = "crate::serde_duration")]
    pub tombstone_purge_age: Duration,
    /// If `Some`, prunes `.history/` entries older than this -- `None`
    /// (the default) leaves history pruning to whatever else already
    /// manages it (or never, if nothing does). Every value [`Collection::put`]
    /// and [`Collection::update`] replace goes to `.history/`, so without it a
    /// collection grows by one object per write, plus a small record. The values
    /// of deleted entries stay there too: a delete is not erasure.
    ///
    /// A version that has lost the record of when it was archived is as old as the
    /// time since a sweep with this set first found it.
    #[serde(rename = "history_max_age_ms", with = "crate::serde_duration::optional")]
    pub history_max_age: Option<Duration>,
    /// How long a [`crate::ReadSnapshot`] whose lease can't be read (damaged, sealed
    /// under another key, or written by a newer version of this crate) still keeps
    /// the archived versions it may need. 24 hours by default; with zero, never.
    ///
    /// It counts from when the snapshot was opened, and only up to its own duration.
    /// A lease of v0.7.1 or older doesn't tell either of them unless it is read: it
    /// keeps every version, counting from the first sweep that couldn't read it.
    ///
    /// A snapshot still open after this may miss versions, so don't set it below the
    /// longest duration you open them for. A lease that can be read is always kept to
    /// its own duration.
    #[serde(rename = "unreadable_lease_max_age_ms", with = "crate::serde_duration")]
    pub unreadable_lease_max_age: Duration,
}

impl GcConfig {
    /// Sets [`Self::tombstone_retry_age`].
    #[must_use]
    pub fn with_tombstone_retry_age(mut self, tombstone_retry_age: Duration) -> Self {
        self.tombstone_retry_age = tombstone_retry_age;
        self
    }

    /// Sets [`Self::tombstone_purge_age`].
    #[must_use]
    pub fn with_tombstone_purge_age(mut self, tombstone_purge_age: Duration) -> Self {
        self.tombstone_purge_age = tombstone_purge_age;
        self
    }

    /// Sets [`Self::history_max_age`].
    #[must_use]
    pub fn with_history_max_age(mut self, history_max_age: Option<Duration>) -> Self {
        self.history_max_age = history_max_age;
        self
    }

    /// Sets [`Self::unreadable_lease_max_age`].
    #[must_use]
    pub fn with_unreadable_lease_max_age(mut self, unreadable_lease_max_age: Duration) -> Self {
        self.unreadable_lease_max_age = unreadable_lease_max_age;
        self
    }
}

impl Default for GcConfig {
    fn default() -> Self {
        GcConfig {
            tombstone_retry_age: Duration::from_secs(60),
            tombstone_purge_age: Duration::from_secs(30 * 24 * 3600),
            history_max_age: None,
            unreadable_lease_max_age: Duration::from_secs(24 * 3600),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct GcReport {
    pub tombstones_retried: usize,
    pub tombstones_purged_now: usize,
    /// Tombstone records this sweep removed.
    pub tombstones_forgotten: usize,
    /// Tombstone records past [`GcConfig::tombstone_purge_age`] whose removal the
    /// backend refused or didn't confirm. The next sweep tries again; on a backend
    /// without [`Backend::delete_cas`] none is ever removed, because a plain delete
    /// could take the tombstone of a delete made at that moment.
    pub tombstones_forget_failed: usize,
    /// Archived versions this sweep removed.
    pub history_versions_pruned: usize,
    /// Archived versions past [`GcConfig::history_max_age`] whose removal failed or
    /// wasn't confirmed. The next sweep tries again those still there.
    pub history_versions_prune_failed: usize,
    /// Archived versions found without the record of when they were archived. Their
    /// age counts from this sweep on.
    pub history_versions_dated: usize,
    /// Those for which that couldn't be recorded. The next sweep tries again.
    pub history_versions_date_failed: usize,
    /// Records of when a version was archived that can't be read: damaged, sealed
    /// under another key or written by a newer version of this crate. They stay as
    /// they are, and so does the version of each, if there still is one: nothing
    /// tells its age. Every sweep counts them again.
    ///
    /// [`Collection::forget_history_version`] removes such a record and its version,
    /// for good. The full keys are in the log at debug level.
    pub history_times_unreadable: usize,
    /// Snapshot leases that can't be read and are still honoured: this sweep pruned
    /// no archived version that one of them may protect, which for a lease of v0.7.1
    /// or older is any version. See [`GcConfig::unreadable_lease_max_age`].
    pub snapshot_leases_unreadable: usize,
    /// Those past that age, or past their own duration, which protect nothing any
    /// more. They are never deleted, since a newer version of this crate or another
    /// key may read them, so every sweep counts them again. To be rid of one, delete
    /// its object under `.conf/snapshots/`: the full key is in the log at debug level.
    pub snapshot_leases_unreadable_expired: usize,
}

/// Runs one sweep over `collection`. See this module's doc comment for what
/// each pass does; safe to call repeatedly and concurrently with normal
/// traffic -- every step here is the same best-effort, idempotent operation
/// `Collection` itself already exposes, just driven periodically instead of
/// only at the moment of the original `delete`/`put` call.
///
/// # Errors
///
/// A tombstone that can't be read doesn't stop the rest of the sweep: the first
/// such failure is returned once it is over. The history of that entry is kept,
/// since nothing tells which version [`Collection::restore`] needs.
///
/// A tombstone whose delete or removal the backend refuses is not an error, nor is
/// an archived version it doesn't remove or date: they show in the [`GcReport`],
/// and as a warning in the log. So does a record of when a version was archived
/// that can't be read, and a snapshot lease that can't. A time without a version
/// that it doesn't remove only shows in the log.
pub async fn sweep(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    config: &GcConfig,
) -> Result<GcReport> {
    let mut report = GcReport::default();
    let now = now_ms();

    let (tombstones, mut first_failure) = collection.scan_tombstones(backend, cipher).await?;
    for (name, tombstone) in tombstones {
        match tombstone.purge_state {
            PurgeState::Pending => {
                if now.saturating_sub(tombstone.deleted_at_ms) <= config.tombstone_retry_age.as_millis() as u64 {
                    continue;
                }
                report.tombstones_retried += 1;
                if collection.retry_pending_purge(backend, cipher, &name).await? {
                    report.tombstones_purged_now += 1;
                }
            }
            PurgeState::Purged => {
                if now.saturating_sub(tombstone.deleted_at_ms) <= config.tombstone_purge_age.as_millis() as u64 {
                    continue;
                }
                match collection.try_forget_tombstone(backend, cipher, &name).await? {
                    Forgotten::Removed => report.tombstones_forgotten += 1,
                    Forgotten::Kept => {}
                    // Not an error of the sweep: where the backend has no
                    // conditional delete, no sweep would ever succeed again.
                    Forgotten::Unconfirmed(error) => {
                        report.tombstones_forget_failed += 1;
                        tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(&name), cause = %crate::redact::cause(error.as_ref()), "couldn't remove an old tombstone");
                    }
                }
            }
        }
    }

    migrate::rewrites::prune(backend, cipher, collection).await;
    let leases = snapshot::sweep_leases(backend, cipher, config.unreadable_lease_max_age).await;
    if let Ok(leases) = &leases {
        report.snapshot_leases_unreadable = leases.unreadable;
        report.snapshot_leases_unreadable_expired = leases.unreadable_expired;
    }

    if let Some(max_age) = config.history_max_age {
        let leases = leases?;
        let max_age_ms = max_age.as_millis() as u64;
        for name in collection.list_history_names(backend).await? {
            // An overwrite or a delete that didn't land leaves the live value
            // archived under the time of that attempt. The next one finds that
            // archive instead of writing its own, and moves the time up before
            // the value goes. So the live etag is read before any time: a version
            // that isn't live by then never is again, and its time is final. And
            // before any tombstone, since whoever deleted it has already stored
            // theirs.
            let (_, live_etag) = backend.get_uncached(&collection.key(&name)?).await?;
            let history = collection.list_history(backend, &name).await?;
            for version in history.versions {
                if live_etag.as_ref() == Some(&version) {
                    continue;
                }
                // Every read that a version is pruned by is uncached: another
                // process may have archived or deleted the entry since.
                let times = match collection.stored_times(backend, cipher, &name, &version).await? {
                    StoredTimes::Found { times, .. } => times,
                    StoredTimes::Missing => {
                        match date_version(backend, cipher, collection, &name, &version).await {
                            Ok(Cas::Ok) => report.history_versions_dated += 1,
                            Ok(Cas::Conflict) => {} // it has a time by now
                            Err(error) => {
                                report.history_versions_date_failed += 1;
                                tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(&name), cause = %crate::redact::cause(error.as_ref()), "couldn't date an archived version that has no time");
                            }
                        }
                        continue;
                    }
                    StoredTimes::Unreadable(error) => {
                        report.history_times_unreadable += 1;
                        warn_unreadable_time(collection, &name, &error);
                        continue;
                    }
                };
                if now.saturating_sub(times.aged_from_ms()) <= max_age_ms {
                    continue;
                }
                if leases.covers(times.archived_at_ms) {
                    continue; // a live ReadSnapshot might still need this version
                }
                // Read here and not from the list taken above: a `delete`
                // may have landed since. An archive can be older than the
                // delete that relies on it, so its age says nothing.
                let tombstone = match collection.tombstone(backend, cipher, &name).await {
                    Ok(tombstone) => tombstone,
                    Err(error) => {
                        first_failure.get_or_insert(error.context(format!("reading the tombstone of {name}")));
                        continue;
                    }
                };
                if tombstone.and_then(|t| t.restore_etag).as_ref() == Some(&version) {
                    continue;
                }
                match collection.forget_history_version(backend, &name, &version).await {
                    Ok(true) => report.history_versions_pruned += 1,
                    Ok(false) => {} // another sweep got here first
                    Err(error) => {
                        report.history_versions_prune_failed += 1;
                        tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(&name), cause = %crate::redact::cause(error.as_ref()), "couldn't remove an old archived version");
                    }
                }
            }
            for version in history.orphan_times {
                let forgotten = match collection.stored_times(backend, cipher, &name, &version).await {
                    // The age is what keeps a record from the future, by the clock
                    // of another machine: a writer leaves such a one as it is.
                    // That of the live version is the next one to be moved up.
                    Ok(StoredTimes::Found { times, etag })
                        if now_ms().saturating_sub(times.aged_from_ms()) > max_age_ms
                            && live_etag.as_ref() != Some(&version) =>
                    {
                        forget_orphan_time(backend, cipher, collection, &name, &version, (&times, &etag)).await
                    }
                    Ok(StoredTimes::Found { .. } | StoredTimes::Missing) => Ok(()),
                    Ok(StoredTimes::Unreadable(error)) => {
                        report.history_times_unreadable += 1;
                        warn_unreadable_time(collection, &name, &error);
                        Ok(())
                    }
                    Err(error) => Err(error),
                };
                if let Err(error) = forgotten {
                    tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(&name), cause = %crate::redact::cause(error.as_ref()), "couldn't remove the time of an archived version that is gone");
                }
            }
        }
    } else if let Err(error) = leases {
        // Leases are shared by the whole bucket, and nothing here depended on them.
        tracing::warn!(target: "s3db::gc", collection = %collection.prefix, cause = %crate::redact::cause(error.as_ref()), "couldn't go through the snapshot leases");
    }

    first_failure.map_or(Ok(report), Err)
}

/// Starts the age of a `version` that has no time. `Conflict` if it has one by now.
///
/// The version may be one that a writer has just archived and is about to date.
/// That writer goes over this record then, as over that of an earlier attempt.
async fn date_version(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    version: &str,
) -> Result<Cas> {
    let key = collection.history_timestamp_key(name, version)?;
    put_json(backend, &key, &HistoryTimestamp::first_seen(now_ms()), None, cipher).await
}

/// Doesn't say which version: that takes the full key, which `error` quotes and
/// only goes out at debug level.
fn warn_unreadable_time(collection: &Collection, name: &str, error: &anyhow::Error) {
    tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't read the time of an archived version, kept as it is");
}

/// Deletes the time of a `version` that isn't there and wasn't live before `found`,
/// its record and etag, was read.
///
/// The value may be archived again under that same version meanwhile. Whoever
/// does it stores the value first and then writes its own time over this one,
/// so the order here is the opposite: the record is read before looking for the
/// value, and deleted only as it was read.
///
/// Without a conditional delete a plain one does, because here nobody has a new time
/// to write. No two sealed objects are the same, with encryption disabled either, so
/// this version doesn't go live again. Whoever replaced it had stored its archive
/// before that, so the one missing now was removed on purpose. What can still come is
/// the archive out of a backup, and that keeps the time it finds. Only one that a
/// sweep made up gives way to the backup's, which the delete could take: it stays.
async fn forget_orphan_time(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    version: &str,
    found: (&HistoryTimestamp, &str),
) -> Result<()> {
    let (times, etag) = found;
    let key = collection.history_timestamp_key(name, version)?;
    let archive_key = collection.history_key(name, version)?;
    if backend.get_uncached(&archive_key).await?.1.is_some() {
        return Ok(());
    }
    let deleted = match backend.delete_cas(&key, etag).await {
        Err(error) if is_permanent(&error) && times.first_seen_at_ms.is_none() => {
            delete_confirmed(backend, &key).await.map(|()| Cas::Ok)
        }
        deleted => deleted,
    };
    // A restore that brings the version back keeps the time it finds, so this may
    // have been deleted after it counted on it. Also after an error, which may
    // only be a lost reply.
    if !matches!(deleted, Ok(Cas::Conflict)) && backend.get_uncached(&archive_key).await?.1.is_some() {
        let _ = put_json(backend, &key, times, None, cipher).await?;
    }
    deleted.map(|_| ())
}
