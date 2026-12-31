//! Deletes the records of rewrites that no delete can need any more, and keeps
//! account of it.
//!
//! A tombstone that was there in time keeps the records it needs. One that comes
//! later, from a process that was stopped for longer than [`KEEP_MS`], can't, so
//! [`Pruned`] says from when on everything is still there. It is written before
//! anything is deleted, and read after the records.

use super::{KEEP_MS, REENCRYPTED_PREFIX, may_need, migration_records, rewrites_prefix, stored_at_ms};
use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS, PurgeState, Tombstone};
use crate::payload::{get_named_record_or_default, get_record_or_default, list_all_keys, put_json};
use crate::record_format::RecordFormat;
use crate::store_clock::{SweepTime, listed};
use crate::tombstones;
use anyhow::Result;
use serde::{Deserialize, Serialize};

/// How often a sweep goes through the bucket for the deletes that hold back the
/// records of `reencrypt`. It takes listing everything.
const LOOK_AGAIN_MS: u64 = 24 * 3600 * 1000;

/// Next to the records, as `pruned.json`.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Pruned {
    #[serde(default)]
    format: RecordFormat,
    /// Records stored up to then may be gone. `None` if none is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    up_to_ms: Option<u64>,
    /// The last time a sweep looked for what holds the others back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    looked_at_ms: Option<u64>,
}

fn pruned_key(prefix: &str) -> String {
    format!("{prefix}pruned.json")
}

/// Whether a record under `prefix` is gone that a delete may need if it found its
/// version there at `live_at_ms`.
pub(super) async fn was_pruned(backend: &dyn Backend, cipher: &Cipher, prefix: &str, live_at_ms: u64) -> Result<bool> {
    let (pruned, _) = get_named_record_or_default::<Pruned>(backend, &pruned_key(prefix), cipher).await?;
    Ok(pruned.up_to_ms.is_some_and(|up_to| may_need(live_at_ms, up_to)))
}

/// Deletes the records of the migrations of `collection` that no delete can need
/// any more. Best-effort: what stays is for the next sweep.
pub(crate) async fn prune_migrated(backend: &dyn Backend, cipher: &Cipher, collection: &Collection) {
    if let Err(error) = try_prune_migrated(backend, cipher, collection).await {
        tracing::warn!(target: "s3db::migrate", collection = %collection.prefix, cause = %crate::redact::cause(error.as_ref()), "couldn't remove the old records of what migrations rewrote");
    }
}

async fn try_prune_migrated(backend: &dyn Backend, cipher: &Cipher, collection: &Collection) -> Result<()> {
    let prefix = rewrites_prefix(collection);
    let (mut old, time) = listed(backend, migration_records(backend, collection)).await?;
    let now = time.now_ms();
    old.retain(|key| stored_at_ms(&prefix, key).is_some_and(|at| is_old(now, at)));
    if old.is_empty() {
        return Ok(());
    }
    // After the listing: one that isn't there yet finds what is noted below. Any
    // that is still owed keeps them all, since it may be for something they lead to
    // only together.
    for key in list_all_keys(backend, &format!("{}/.deleted/", collection.prefix)).await? {
        let (tombstone, _) = get_record_or_default::<Tombstone>(backend, &key, cipher).await?;
        // One that names no version is never finished by a sweep.
        if tombstone.purge_state == PurgeState::Pending && tombstone.restore_etag.is_some() {
            return Ok(());
        }
    }
    delete_records(backend, cipher, &prefix, &old).await
}

/// Deletes the records of earlier runs of `reencrypt` that no delete can need any
/// more, given what a listing of the bucket from `listed_at_ms` on has: the oldest
/// delete still owed is from `oldest_owed_ms`. Best-effort: what stays is for the
/// next run, or a sweep.
pub(crate) async fn prune_reencrypted(
    backend: &dyn Backend,
    cipher: &Cipher,
    listed_at_ms: u64,
    oldest_owed_ms: Option<u64>,
) {
    let pruned = async {
        let (old, _) = old_reencrypted(backend, listed_at_ms).await?;
        delete_not_owed(backend, cipher, old, oldest_owed_ms).await
    };
    warn_of_reencrypted(pruned.await);
}

/// [`prune_reencrypted`] for a sweep, which has no listing of the bucket. It makes
/// one, but only if there is something to delete, and once a day at most: a delete
/// owed in a collection that is never swept can hold records back for good.
pub(crate) async fn sweep_reencrypted(backend: &dyn Backend, cipher: &Cipher) {
    warn_of_reencrypted(try_sweep_reencrypted(backend, cipher).await);
}

async fn try_sweep_reencrypted(backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
    let (old, time) = old_reencrypted(backend, u64::MAX).await?;
    if old.is_empty() {
        return Ok(());
    }
    let now = time.now_ms();
    let key = pruned_key(REENCRYPTED_PREFIX);
    let (pruned, etag) = get_record_or_default::<Pruned>(backend, &key, cipher).await?;
    // Either way, or a clock that was ahead once would put this off until then.
    if pruned
        .looked_at_ms
        .is_some_and(|looked_at| now.abs_diff(looked_at) < LOOK_AGAIN_MS)
    {
        return Ok(());
    }
    let looked = Pruned {
        format: RecordFormat::CURRENT,
        looked_at_ms: Some(now),
        ..pruned
    };
    if put_json(backend, &key, &looked, etag.as_deref(), cipher).await? == Cas::Conflict {
        return Ok(()); // another sweep is at it
    }
    let owed = oldest_owed_ms(backend, cipher).await?;
    delete_not_owed(backend, cipher, old, owed).await
}

fn warn_of_reencrypted(pruned: Result<()>) {
    if let Err(error) = pruned {
        tracing::warn!(target: "s3db::key_rotation", cause = %crate::redact::cause(error.as_ref()), "couldn't remove the old records of what reencrypt rewrote");
    }
}

/// Since when the oldest delete in the bucket is owed. 0 if there may be others: a
/// tombstone that can't be read doesn't say.
async fn oldest_owed_ms(backend: &dyn Backend, cipher: &Cipher) -> Result<Option<u64>> {
    let mut oldest = None::<u64>;
    for key in list_all_keys(backend, "").await? {
        // Those in a backup are nobody's to settle.
        if key.starts_with(".conf/backups/") || tombstones::parse_key(&key).is_none() {
            continue;
        }
        let Some(filed) = tombstones::read(backend, cipher, &key).await? else {
            continue;
        };
        let Ok(tombstone) = &filed.record else {
            return Ok(Some(0));
        };
        if filed.is_pending() && tombstone.restore_etag.is_some() {
            let live_at_ms = tombstone.live_at_ms();
            oldest = Some(oldest.map_or(live_at_ms, |oldest| oldest.min(live_at_ms)));
        }
    }
    Ok(oldest)
}

/// Those that are old by now, and were at `at_ms` if that is earlier.
async fn old_reencrypted(backend: &dyn Backend, at_ms: u64) -> Result<(Vec<String>, SweepTime)> {
    let (mut old, time) = listed(backend, list_all_keys(backend, REENCRYPTED_PREFIX)).await?;
    let now_ms = at_ms.min(time.now_ms());
    old.retain(|key| stored_at_ms(REENCRYPTED_PREFIX, key).is_some_and(|at| is_old(now_ms, at)));
    Ok((old, time))
}

async fn delete_not_owed(
    backend: &dyn Backend,
    cipher: &Cipher,
    mut old: Vec<String>,
    oldest_owed_ms: Option<u64>,
) -> Result<()> {
    old.retain(|key| {
        stored_at_ms(REENCRYPTED_PREFIX, key).is_some_and(|at| oldest_owed_ms.is_none_or(|owed| !may_need(owed, at)))
    });
    delete_records(backend, cipher, REENCRYPTED_PREFIX, &old).await
}

fn is_old(now_ms: u64, stored_at_ms: u64) -> bool {
    now_ms.saturating_sub(stored_at_ms) > KEEP_MS
}

async fn delete_records(backend: &dyn Backend, cipher: &Cipher, prefix: &str, keys: &[String]) -> Result<()> {
    let Some(newest) = keys.iter().filter_map(|key| stored_at_ms(prefix, key)).max() else {
        return Ok(());
    };
    note_pruned(backend, cipher, prefix, newest).await?;
    let outcome = backend.delete_many(keys).await?;
    if outcome.confirmed < outcome.attempted {
        crate::error::fail!(
            Unconfirmed,
            "the backend confirmed {} of {} deletes",
            outcome.confirmed,
            outcome.attempted
        );
    }
    Ok(())
}

async fn note_pruned(backend: &dyn Backend, cipher: &Cipher, prefix: &str, up_to_ms: u64) -> Result<()> {
    let key = pruned_key(prefix);
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let (pruned, etag) = get_record_or_default::<Pruned>(backend, &key, cipher).await?;
        if pruned.up_to_ms.is_some_and(|noted| noted >= up_to_ms) {
            return Ok(());
        }
        let noted = Pruned {
            format: RecordFormat::CURRENT,
            up_to_ms: Some(up_to_ms),
            ..pruned
        };
        if put_json(backend, &key, &noted, etag.as_deref(), cipher).await? == Cas::Ok {
            return Ok(());
        }
    }
    crate::error::fail!(Conflict, "{key} kept changing, nothing was deleted")
}
