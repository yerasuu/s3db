//! Background cleanup for one [`Collection`]: retries [`PurgeState::Pending`]
//! tombstones' underlying deletes, ages out old [`PurgeState::Purged`]
//! tombstone records, and (opt-in) prunes `.history/` entries past a max
//! age -- checking [`crate::snapshot::list_leases`] first, so an in-flight
//! [`crate::snapshot::ReadSnapshot`] never has a version pulled out from
//! under it. Expired leases are deleted. History is pruned for deleted entries too, except the version a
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
use crate::collection::{Collection, HistoryTimestamp, PurgeState};
use crate::snapshot;
use anyhow::Result;
use std::time::Duration;

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct GcConfig {
    /// How long a tombstone can sit `Pending` before a sweep retries the
    /// underlying delete.
    #[serde(with = "crate::serde_duration")]
    pub tombstone_retry_age: Duration,
    /// How long after the delete a sweep keeps a `Purged` tombstone before
    /// removing the record. This is also how long [`Collection::restore`] works:
    /// it needs the tombstone.
    #[serde(with = "crate::serde_duration")]
    pub tombstone_purge_age: Duration,
    /// If `Some`, prunes `.history/` entries older than this -- `None`
    /// (the default) leaves history pruning to whatever else already
    /// manages it (or never, if nothing does). Until something prunes them,
    /// the values of deleted entries stay in `.history/`: a delete is not
    /// erasure.
    #[serde(with = "crate::serde_duration::optional")]
    pub history_max_age: Option<Duration>,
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
pub struct GcReport {
    pub tombstones_retried: usize,
    pub tombstones_purged_now: usize,
    pub tombstones_forgotten: usize,
    pub history_versions_pruned: usize,
}

/// Runs one sweep over `collection`. See this module's doc comment for what
/// each pass does; safe to call repeatedly and concurrently with normal
/// traffic -- every step here is the same best-effort, idempotent operation
/// `Collection` itself already exposes, just driven periodically instead of
/// only at the moment of the original `delete`/`put_versioned` call.
///
/// # Errors
///
/// A tombstone that can't be read doesn't stop the rest of the sweep: the first
/// such failure is returned once it is over. The history of that entry is kept,
/// since nothing tells which version [`Collection::restore`] needs.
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
                collection.forget_tombstone(backend, cipher, &name).await?;
                report.tombstones_forgotten += 1;
            }
        }
    }

    snapshot::prune_expired_leases(backend, cipher).await;

    if let Some(max_age) = config.history_max_age {
        let leases = snapshot::list_leases(backend, cipher).await?;
        let max_age_ms = max_age.as_millis() as u64;
        for name in collection.list_history_names(backend).await? {
            let mut live_etag = None;
            for version in collection.list_versions(backend, &name).await? {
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
                // An overwrite or a delete that didn't land leaves the live
                // value archived, and the next `delete` finds that archive
                // instead of writing its own. It may do so after the tombstone
                // is read below and before the version goes, so the only safe
                // answer is to keep it. Read once and before any tombstone: a
                // value that isn't live by then never is again, and whoever
                // deleted it has already stored the tombstone.
                let live_etag = match &live_etag {
                    Some(etag) => etag,
                    None => live_etag.insert(backend.get_uncached(&collection.key(&name)?).await?.1),
                };
                if live_etag.as_ref() == Some(&version) {
                    continue;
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
                collection.forget_history_version(backend, &name, &version).await?;
                report.history_versions_pruned += 1;
            }
        }
    }

    first_failure.map_or(Ok(report), Err)
}
