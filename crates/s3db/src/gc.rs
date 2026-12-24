//! Background cleanup for one [`Collection`]: retries [`PurgeState::Pending`]
//! tombstones' underlying deletes, ages out old [`PurgeState::Purged`]
//! tombstone records, and (opt-in) prunes `.history/` entries past a max
//! age -- checking [`crate::snapshot::list_leases`] first, so an in-flight
//! [`crate::snapshot::ReadSnapshot`] never has a version pulled out from
//! under it. Expired leases are deleted, and so is what [`crate::migrate`]
//! recorded of its rewrites once no pending delete can need it. History is pruned for deleted entries too, except the version a
//! tombstone still names for [`Collection::restore`]. An archive of the value an entry holds right now
//! stays as well, since a `delete` starting at any moment would rely on it.
//!
//! [`sweep`] takes one `Collection` at a time; a caller with several runs it
//! once per collection (from a scheduled task, cron, whatever it already
//! uses for periodic maintenance -- this crate doesn't run its own
//! background tasks, see [`crate::maintenance`] for how multiple policies
//! like this one are meant to share a single pass instead of each scanning
//! independently).

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::clock::now_ms;
use crate::collection::{Collection, Forgotten, HistoryTimestamp, PurgeState};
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
    #[serde(rename = "history_max_age_ms", with = "crate::serde_duration::optional")]
    pub history_max_age: Option<Duration>,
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
}

impl Default for GcConfig {
    fn default() -> Self {
        GcConfig {
            tombstone_retry_age: Duration::from_secs(60),
            tombstone_purge_age: Duration::from_secs(30 * 24 * 3600),
            history_max_age: None,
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
    /// without [`Backend::delete_cas`] none is ever removed.
    pub tombstones_forget_failed: usize,
    /// Archived versions this sweep removed.
    pub history_versions_pruned: usize,
    /// Archived versions past [`GcConfig::history_max_age`] whose removal failed or
    /// wasn't confirmed. The next sweep tries again those still there.
    pub history_versions_prune_failed: usize,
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
/// an archived version it doesn't remove: they show in the [`GcReport`], and as a
/// warning in the log.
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

    snapshot::prune_expired_leases(backend, cipher).await;
    migrate::rewrites::prune(backend, cipher, collection).await;

    if let Some(max_age) = config.history_max_age {
        let leases = snapshot::list_leases(backend, cipher).await?;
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
            for version in collection.list_versions(backend, &name).await? {
                if live_etag.as_ref() == Some(&version) {
                    continue;
                }
                // Every read that a version is pruned by is uncached: another
                // process may have archived or deleted the entry since.
                let Some(HistoryTimestamp { archived_at_ms, .. }) = collection
                    .version_times_uncached(backend, cipher, &name, &version)
                    .await?
                else {
                    continue; // no companion timestamp -- can't safely judge its age, leave it
                };
                if now.saturating_sub(archived_at_ms) <= max_age_ms {
                    continue;
                }
                let protected = leases.iter().any(|lease| {
                    let window_end = lease.timestamp_ms.saturating_add(lease.max_duration_ms);
                    archived_at_ms >= lease.timestamp_ms && archived_at_ms <= window_end
                });
                if protected {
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
        }
    }

    first_failure.map_or(Ok(report), Err)
}
