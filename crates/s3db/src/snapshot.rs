//! Best-effort, time-bounded point-in-time reads over a [`Collection`]'s
//! `.history/` archive. **Not** real MVCC: two entities read through the
//! same [`ReadSnapshot`] at "the same" logical instant were each simply the
//! latest archived version at or before that instant for *that one entity*
//! -- there is no cross-entity atomicity here, the same honesty
//! [`crate::backup`]'s `BackupConsistency::FuzzySnapshot` already commits to
//! for a full-bucket backup, just at the single-entity scale a snapshot
//! actually operates at.
//!
//! It sees the past of what [`Collection::put`], [`Collection::update`],
//! [`Collection::put_op`], [`crate::put_with_index`] and [`Collection::delete`]
//! replaced or removed, since they archive it. These keep no history: transactions
//! ([`crate::txn::run`], [`crate::run_update`] with ops from anywhere else,
//! [`crate::AtomicBackend::commit_batch`]), a collection
//! [`Collection::without_history`], [`Collection::delete_without_archive`], an
//! expiry that isn't [`crate::ExpiryConfig::soft`], and `put` and `update`
//! before 0.8.0. A snapshot opened before one of them answers with the newer
//! value, or with none.
//!
//! Nor does a write queued with [`crate::SpooledBackend::enqueue`] record anything when it is delivered. An
//! entry created that way after a snapshot was opened is in it, since nothing says that it wasn't there, and
//! one that was replaced has the newer value.
//!
//! A [`ReadSnapshot`] only works for as long as the versions it needs stay
//! in `.history/` -- nothing here prevents pruning by itself.
//! [`SnapshotLease`] is the durable, hard-capped record that
//! [`crate::gc::sweep`] checks before pruning a history entry: if the entry's timestamp falls inside a live lease's
//! window, skip it this pass. [`ReadSnapshot::open`]'s `max_duration` is a
//! hard cap, not a suggestion -- this is deliberately not a mechanism for
//! "long-lived" snapshots (that's what a real point-in-time backup restore
//! is for); it only exists to stop a GC sweep that happens to run mid-read
//! from yanking a version out from under an in-flight [`ReadSnapshot`]. Past it,
//! [`ReadSnapshot::get`] is an error.

use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::collection::{Collection, HistoryTimestamp};
use crate::error::ErrorKind;
use crate::gc::GcConfig;
use crate::payload::{
    decode, delete_best_effort, delete_confirmed, get_cached_record, get_json_uncached, get_record_or_default,
    list_all_keys, open_json, put_json,
};
use crate::record_format::{RecordFormat, ensure_known};
use crate::store_clock::{listed, now_ms, now_to_compare_ms};
use anyhow::{Context, Result};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::Duration;

const SNAPSHOT_PREFIX: &str = ".conf/snapshots";
/// Not under [`SNAPSHOT_PREFIX`], where every release takes all there is for a lease.
pub(crate) const UNREADABLE_PREFIX: &str = ".conf/snapshots-unreadable/";

/// The time and the duration are for a sweep that can't read the lease itself, see
/// [`window_in_key`].
fn new_snapshot_id(opened_ms: u64, duration_ms: u64) -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("generating snapshot id: {e}"))?;
    let random: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!("{opened_ms:013}-{duration_ms}-{random}"))
}

fn lease_key(snapshot_id: &str) -> String {
    format!("{SNAPSHOT_PREFIX}/{snapshot_id}.json")
}

/// Durable record of one live [`ReadSnapshot`], at
/// `.conf/snapshots/<snapshot_id>.json`. A GC/maintenance sweep checks
/// `now - timestamp_ms < max_duration_ms` before pruning a `.history/`
/// entry whose own timestamp ([`Collection::version_timestamp`]) falls
/// inside `[timestamp_ms, timestamp_ms + max_duration_ms]` -- if so, it
/// skips that entry this pass rather than risk yanking it out from under
/// this snapshot.
///
/// The id is `<timestamp_ms>-<max_duration_ms>-<random>`, so that the key still
/// says what a lease protects when the lease can't be read. Up to v0.7.1 it was
/// only the random part.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub struct SnapshotLease {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub format: RecordFormat,
    pub snapshot_id: String,
    pub timestamp_ms: u64,
    pub max_duration_ms: u64,
}

/// A best-effort, time-bounded point-in-time view -- see this module's own
/// doc comment for exactly what guarantee that is (and isn't).
pub struct ReadSnapshot {
    lease: SnapshotLease,
}

impl ReadSnapshot {
    /// Registers a [`SnapshotLease`] and returns a snapshot fixed at this
    /// moment. `max_duration` is a hard cap enforced by callers pruning
    /// `.history/` (see this module's doc comment), and by [`Self::get`] -- not
    /// configurable beyond whatever this caller passes, and not extendable once
    /// open.
    pub async fn open(backend: &dyn Backend, cipher: &Cipher, max_duration: Duration) -> Result<Self> {
        let timestamp_ms = now_ms(backend).await;
        // Truncated instead, a huge duration could come out as a short one.
        let max_duration_ms = u64::try_from(max_duration.as_millis()).unwrap_or(u64::MAX);
        let lease = SnapshotLease {
            format: RecordFormat::CURRENT,
            snapshot_id: new_snapshot_id(timestamp_ms, max_duration_ms)?,
            timestamp_ms,
            max_duration_ms,
        };
        let key = lease_key(&lease.snapshot_id);
        if put_json(backend, &key, &lease, None, cipher).await? != Cas::Ok {
            // The id is random, so this is normally our own write, sent twice by a
            // retry whose first answer was lost. Only the store can say: a
            // snapshot without its lease protects nothing from a sweep.
            let (stored, _) = get_record_or_default::<SnapshotLease>(backend, &key, cipher).await?;
            if stored != lease {
                return Err(ErrorKind::Conflict.tag(anyhow::anyhow!("the snapshot lease couldn't be written")));
            }
        }
        Ok(ReadSnapshot { lease })
    }

    pub fn snapshot_id(&self) -> &str {
        &self.lease.snapshot_id
    }

    /// Releases the lease: from here on a GC sweep is free to prune whatever
    /// this snapshot was pinning. If it's never called, the lease expires on its
    /// own via `max_duration`.
    ///
    /// # Errors
    ///
    /// When the lease's delete fails or isn't confirmed. The lease may still be
    /// there, holding back a sweep until it expires. There is nothing to retry:
    /// the first [`crate::gc::sweep`] after that deletes it.
    pub async fn close(self, backend: &dyn Backend) -> Result<()> {
        delete_confirmed(backend, &lease_key(self.snapshot_id())).await
    }

    /// A sweep prunes by the same clock and the same [`is_live`].
    async fn ensure_live(&self, backend: &dyn Backend) -> Result<()> {
        if !is_live(&self.lease, now_ms(backend).await) {
            crate::error::fail!(
                Conflict,
                "snapshot {} has expired: it was opened for {} ms, and versions it needs may be gone since",
                self.lease.snapshot_id,
                self.lease.max_duration_ms
            );
        }
        Ok(())
    }

    /// `name`'s value as of this snapshot's moment.
    ///
    /// A `.history/{etag}` entry's [`Collection::version_timestamp`] is
    /// when it was *retired* (overwritten by the next write), not when it
    /// was created -- so the version live at `as_of_ms` is the one with the
    /// **earliest** retirement timestamp that's still *after* `as_of_ms`
    /// (it was overwritten sometime after our snapshot point, so it must
    /// have still been live at that point). If no version was retired
    /// after `as_of_ms`, nothing that archives has changed it since the
    /// snapshot was taken, so the current live value is the answer -- *unless* the version
    /// found, archived or live, belongs to an entry that didn't exist yet at
    /// `as_of_ms`: created after it, or created again after a delete. The
    /// creation time [`Collection::put`] and [`Collection::restore`]
    /// record rules that phantom read out. Where it isn't known (see
    /// [`Collection::created_at`]) the version found is the answer all the same.
    ///
    /// Every read goes past the caches ([`Backend::get_uncached`]): what another
    /// process wrote before the snapshot was opened is part of it, and the time
    /// of a version can be moved, or its archive written over, after this process
    /// read it.
    ///
    /// O(versions of `name`) -- this walks every archived version, since
    /// they aren't necessarily contiguous or bisectable (a version with no
    /// companion timestamp is simply skipped, not treated as an ordering
    /// pivot). So is one whose timestamp is damaged or sealed under another key, with
    /// a warning in the log. If that was the version live at `as_of_ms`, a newer value
    /// comes back instead, or `None` if `name` was deleted since.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Config`] when a newer version of this crate wrote the
    /// timestamp of any version of `name`: skipping it could give the wrong value, and
    /// that newer version reads it.
    ///
    /// [`crate::ErrorKind::Conflict`] once the snapshot's `max_duration` is over,
    /// even if that happens during this call: the version wanted may have been
    /// pruned, and a newer value would come back in its place. Open another
    /// snapshot, for longer.
    pub async fn get<T: Serialize + DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        collection: &Collection,
        name: &str,
    ) -> Result<Option<T>> {
        self.ensure_live(backend).await?;
        let value = self.read(backend, cipher, collection, name).await;
        // Again, and before looking at a failure: a sweep that found the lease
        // expired may have pruned under this very read.
        self.ensure_live(backend).await?;
        value
    }

    async fn read<T: Serialize + DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        collection: &Collection,
        name: &str,
    ) -> Result<Option<T>> {
        let as_of_ms = self.lease.timestamp_ms;
        // Before listing the versions: a value that replaces this one from here
        // on archives it first, so it is in the listing. Not opened yet, since
        // it may have another shape than the version wanted.
        let live_key = collection.key(name)?;
        let live = backend.get_uncached(&live_key).await?;
        let versions = collection.list_versions(backend, name).await?;
        let mut earliest_after: Option<(HistoryTimestamp, String)> = None;
        for version in versions {
            let Some(times) = collection.version_times(backend, cipher, name, &version).await? else {
                continue;
            };
            if times.archived_at_ms <= as_of_ms {
                continue; // retired at or before the snapshot point -- not live at as_of_ms
            }
            if earliest_after
                .as_ref()
                .is_none_or(|(earliest, _)| times.archived_at_ms < earliest.archived_at_ms)
            {
                earliest_after = Some((times, version));
            }
        }

        let created_at_ms = match &earliest_after {
            Some((times, _)) => times.created_at_ms,
            None => collection.last_created_at(backend, cipher, name).await?,
        };
        if created_at_ms.is_some_and(|created_at_ms| created_at_ms > as_of_ms) {
            return Ok(None); // didn't exist yet at as_of_ms
        }
        if let Some((_, version)) = earliest_after {
            let key = collection.history_key(name, &version)?;
            let (value, etag) = get_json_uncached::<T>(backend, &key, cipher).await?;
            return Ok(etag.is_some().then_some(value));
        }

        // No version was retired after `as_of_ms`, and `name` either
        // already existed by then or its creation time isn't known:
        // nothing that archives has changed it since, so the live value is
        // the best answer there is.
        let (value, etag) = open_json::<T>(&live_key, live, cipher)?;
        Ok(etag.is_some().then_some(value))
    }
}

fn is_live(lease: &SnapshotLease, now: u64) -> bool {
    now.saturating_sub(lease.timestamp_ms) <= lease.max_duration_ms
}

/// The opening time and the duration in a lease's key, both in milliseconds.
/// `None` for a key this crate didn't make that way, as every one up to v0.7.1.
pub(crate) fn window_in_key(key: &str) -> Option<(u64, u64)> {
    let id = key
        .strip_prefix(SNAPSHOT_PREFIX)?
        .strip_prefix('/')?
        .strip_suffix(".json")?;
    let mut parts = id.split('-');
    let (opened, duration, random) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || random.len() != 32 || !random.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some((opened.parse().ok()?, duration.parse().ok()?))
}

/// What a sweep stores the first time it finds a lease it can't read whose key
/// doesn't say when it was opened, at `<first seen, ms>-<file name of the lease>`
/// under [`UNREADABLE_PREFIX`].
///
/// The time is taken from the key, never from here: a sweep with another key ring
/// can't open this either, and would start the wait again each time.
#[derive(Serialize)]
struct UnreadableLease {
    format: RecordFormat,
    first_seen_at_ms: u64,
}

struct FirstSeen {
    /// The file name of the lease.
    lease: String,
    at_ms: u64,
    key: String,
}

async fn list_first_seen(backend: &dyn Backend) -> Result<Vec<FirstSeen>> {
    let keys = list_all_keys(backend, UNREADABLE_PREFIX).await?;
    Ok(keys
        .into_iter()
        .filter_map(|key| {
            let (at_ms, lease) = key.strip_prefix(UNREADABLE_PREFIX)?.split_once('-')?;
            Some(FirstSeen {
                lease: lease.to_string(),
                at_ms: at_ms.parse().ok()?,
                key,
            })
        })
        .collect())
}

/// When a sweep first found `lease`, a file name, unreadable.
///
/// The earliest, since two sweeps may each have stored theirs. One in the future
/// came from a clock that was ahead, and would hold for longer.
fn first_seen_at(first_seen: &[FirstSeen], lease: &str, now: u64) -> Option<u64> {
    first_seen
        .iter()
        .filter(|seen| seen.lease == lease && seen.at_ms <= now)
        .map(|seen| seen.at_ms)
        .min()
}

enum StoredLease {
    /// Closed since it was listed.
    Gone,
    Readable(SnapshotLease),
    /// The error is [`ErrorKind::Config`] for one that a newer version wrote.
    Unreadable(anyhow::Error),
}

/// # Errors
///
/// When the backend fails: the lease may well be readable then.
async fn read_lease(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<StoredLease> {
    // Uncached, because a damaged copy in a cache isn't the lease.
    let (sealed, etag) = match backend.get_uncached(key).await {
        Ok(object) => object,
        // The store has it and can't give it, as the `files` engine with a damaged
        // version counter: asking again won't help.
        Err(error) if ErrorKind::of(&error) == ErrorKind::Corrupt => return Ok(StoredLease::Unreadable(error)),
        Err(error) => return Err(error.context(format!("reading the snapshot lease {key}"))),
    };
    if etag.is_none() {
        return Ok(StoredLease::Gone);
    }
    let lease = cipher
        .open(key, &sealed)
        .with_context(|| format!("couldn't open {key}"))
        .and_then(|plain| {
            ensure_known(key, &plain)?;
            decode(key, &plain)
        });
    Ok(lease.map_or_else(StoredLease::Unreadable, StoredLease::Readable))
}

/// What the leases in the bucket keep a sweep from pruning.
#[derive(Default)]
pub(crate) struct Protected {
    /// First and last millisecond of each lease's window.
    windows: Vec<(u64, u64)>,
    /// A lease that says nothing of its window is honoured.
    everything: bool,
    /// Leases that can't be read and are honoured all the same.
    pub(crate) unreadable: usize,
    /// Those that no longer are.
    pub(crate) unreadable_expired: usize,
}

impl Protected {
    /// Whether a live snapshot may need a version archived at that time.
    pub(crate) fn covers(&self, archived_at_ms: u64) -> bool {
        self.everything
            || self
                .windows
                .iter()
                .any(|(first, last)| (*first..=*last).contains(&archived_at_ms))
    }

    /// Whether a live snapshot was opened in `from_ms..to_ms`, or one that says nothing of when.
    pub(crate) fn opened_in(&self, from_ms: u64, to_ms: u64) -> bool {
        self.everything || self.windows.iter().any(|(first, _)| (from_ms..to_ms).contains(first))
    }
}

/// What the leases there are may protect by `now`, for a caller that deletes none: one that can't be read counts whatever its
/// age is.
///
/// # Errors
///
/// When the backend fails.
pub(crate) async fn protected(backend: &dyn Backend, cipher: &Cipher, now: u64) -> Result<Protected> {
    let mut protected = Protected::default();
    for key in list_all_keys(backend, &format!("{SNAPSHOT_PREFIX}/")).await? {
        let window = match read_lease(backend, cipher, &key).await? {
            StoredLease::Gone => continue,
            StoredLease::Readable(lease) if !is_live(&lease, now) => continue,
            StoredLease::Readable(lease) => Some((lease.timestamp_ms, lease.max_duration_ms)),
            StoredLease::Unreadable(_) => window_in_key(&key),
        };
        match window {
            Some((opened, duration)) => protected.windows.push((opened, opened.saturating_add(duration))),
            None => protected.everything = true,
        }
    }
    Ok(protected)
}

/// Goes through every lease for [`crate::gc::sweep`]: says what they protect, and
/// deletes those past their own `max_duration_ms`, which nothing else removes when
/// [`ReadSnapshot::close`] is never called or fails.
///
/// A lease that can't be read (damaged, sealed under another key, of a later
/// format) is never deleted. It protects what its key says, or everything if that
/// says nothing, until it is `unreadable_max_age` old.
///
/// # Errors
///
/// When the backend fails: what a lease protects isn't known then, and the next
/// sweep may well be able to read it. The other expired leases are deleted anyway.
pub(crate) async fn sweep_leases(
    backend: &dyn Backend,
    cipher: &Cipher,
    unreadable_max_age: Duration,
) -> Result<Protected> {
    let max_age_ms = u64::try_from(unreadable_max_age.as_millis()).unwrap_or(u64::MAX);
    let lease_prefix = format!("{SNAPSHOT_PREFIX}/");
    let (keys, time) = listed(backend, list_all_keys(backend, &lease_prefix)).await?;
    let now = time.now_ms();
    let first_seen = list_first_seen(backend).await?;
    let mut protected = Protected::default();
    let mut first_failure = None;
    for key in &keys {
        let error = match read_lease(backend, cipher, key).await {
            Ok(StoredLease::Gone) => continue,
            Ok(StoredLease::Readable(lease)) if is_live(&lease, now) => {
                let last = lease.timestamp_ms.saturating_add(lease.max_duration_ms);
                protected.windows.push((lease.timestamp_ms, last));
                continue;
            }
            Ok(StoredLease::Readable(_)) => {
                delete_best_effort(backend, key).await;
                continue;
            }
            Ok(StoredLease::Unreadable(error)) => error,
            Err(error) => {
                first_failure.get_or_insert(error);
                continue;
            }
        };
        let honoured = if let Some((opened_ms, duration_ms)) = window_in_key(key) {
            let age = now.saturating_sub(opened_ms);
            let honoured = age <= duration_ms && age < max_age_ms;
            if honoured {
                let last = opened_ms.saturating_add(duration_ms);
                protected.windows.push((opened_ms, last));
            }
            honoured
        } else {
            let lease = key.strip_prefix(&lease_prefix).unwrap_or(key);
            let seen_at_ms = first_seen_at(&first_seen, lease, now);
            // Not by the time of the sweep, which is before everything if the store doesn't say its own: each would
            // store another record.
            let written_at_ms = now_ms(backend).await;
            if first_seen_at(&first_seen, lease, now.max(written_at_ms)).is_none() {
                record_first_seen(backend, cipher, lease, written_at_ms).await;
            }
            let honoured = now.saturating_sub(seen_at_ms.unwrap_or(now)) < max_age_ms;
            protected.everything |= honoured;
            honoured
        };
        let (redacted, cause) = (crate::redact::key(key), crate::redact::cause(error.as_ref()));
        if honoured {
            protected.unreadable += 1;
            tracing::warn!(target: "s3db::snapshot", key = %redacted, cause = %cause, "couldn't read a snapshot lease, keeping the archived versions it may need for now");
        } else {
            protected.unreadable_expired += 1;
            tracing::warn!(target: "s3db::snapshot", key = %redacted, cause = %cause, "couldn't read a snapshot lease, too old by now to protect archived versions");
        }
    }
    let leases: HashSet<&str> = keys.iter().filter_map(|key| key.strip_prefix(&lease_prefix)).collect();
    for seen in first_seen {
        if !leases.contains(seen.lease.as_str()) {
            delete_best_effort(backend, &seen.key).await;
        }
    }
    first_failure.map_or(Ok(protected), Err)
}

/// Not an error if it fails: the lease is honoured by this sweep, and the wait
/// starts with the first one that can store this.
async fn record_first_seen(backend: &dyn Backend, cipher: &Cipher, lease: &str, now: u64) {
    let key = format!("{UNREADABLE_PREFIX}{now:013}-{lease}");
    let record = UnreadableLease {
        format: RecordFormat::CURRENT,
        first_seen_at_ms: now,
    };
    // A `Conflict` is another sweep in the same millisecond.
    if let Err(error) = put_json(backend, &key, &record, None, cipher).await {
        tracing::warn!(target: "s3db::snapshot", key = %crate::redact::key(&key), cause = %crate::redact::cause(error.as_ref()), "couldn't record when an unreadable snapshot lease was first seen");
    }
}

/// Deletes the snapshot leases that can't be read and that no sweep honours any
/// more, whatever keys it has, and returns how many. [`crate::gc::sweep`] never
/// deletes those: it counts them, with a warning for each, in
/// [`crate::GcReport::snapshot_leases_unreadable_expired`].
///
/// A lease that can be read is never deleted, nor one that its snapshot may still
/// need. Of those that can't, it deletes:
///
/// - one whose key says when its snapshot was opened and for how long, once that is
///   over;
/// - one of v0.7.1 or older, whose key doesn't say, once it is
///   [`GcConfig::unreadable_lease_max_age`] since a sweep first found it. Pass the
///   configuration you sweep with. **Have every key of the bucket in `cipher`**: a
///   lease that only lacks its key looks the same as a damaged one.
///
/// So what that count includes may stay: a lease opened for longer than
/// `unreadable_lease_max_age`, until its own duration is over, and one of v0.7.1 or
/// older that a newer version of this crate has written again.
///
/// # Errors
///
/// When the backend fails, or doesn't confirm a delete. The other leases are gone
/// through anyway, and calling this again goes on with what is left.
pub async fn forget_unreadable_leases(backend: &dyn Backend, cipher: &Cipher, config: &GcConfig) -> Result<usize> {
    let max_age_ms = u64::try_from(config.unreadable_lease_max_age.as_millis()).unwrap_or(u64::MAX);
    let lease_prefix = format!("{SNAPSHOT_PREFIX}/");
    let first_seen = list_first_seen(backend).await?;
    let (leases, time) = listed(backend, list_all_keys(backend, &lease_prefix)).await?;
    let now = time.now_ms();
    let mut forgotten = 0;
    let mut first_failure = None;
    for key in leases {
        let window = window_in_key(&key);
        let is_over = match window {
            // Not the configured age: a sweep that can read it goes by the duration.
            Some((opened_ms, duration_ms)) => now.saturating_sub(opened_ms) > duration_ms,
            None => first_seen_at(&first_seen, key.strip_prefix(&lease_prefix).unwrap_or(&key), now)
                .is_some_and(|seen_at_ms| now.saturating_sub(seen_at_ms) >= max_age_ms),
        };
        if !is_over {
            continue;
        }
        let outcome = match read_lease(backend, cipher, &key).await {
            Ok(StoredLease::Gone | StoredLease::Readable(_)) => continue,
            Ok(StoredLease::Unreadable(error)) if window.is_none() && ErrorKind::of(&error) == ErrorKind::Config => {
                continue;
            }
            // A lease is written once, so it is still the one that was read.
            Ok(StoredLease::Unreadable(_)) => delete_confirmed(backend, &key).await,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(()) => forgotten += 1,
            Err(error) => {
                first_failure.get_or_insert(error);
            }
        }
    }
    first_failure.map_or(Ok(forgotten), Err)
}

/// Every currently-registered lease -- one past its own `max_duration_ms` is
/// excluded (its `ReadSnapshot` was only ever entitled to protection for that
/// long, whether or not `close` was ever called).
///
/// # Errors
///
/// Also when any of them can't be read, since the list would lack a snapshot that
/// may be open. [`crate::gc::sweep`] copes with such a lease, see
/// [`crate::GcConfig::unreadable_lease_max_age`].
pub async fn list_leases(backend: &dyn Backend, cipher: &Cipher) -> Result<Vec<SnapshotLease>> {
    let now = now_to_compare_ms(backend).await;
    let mut leases = Vec::new();
    for key in list_all_keys(backend, &format!("{SNAPSHOT_PREFIX}/")).await? {
        // One closed since it was listed reads as the default, which isn't live.
        let (lease, _) = get_cached_record::<SnapshotLease>(backend, &key, cipher).await?;
        if is_live(&lease, now) {
            leases.push(lease);
        }
    }
    Ok(leases)
}
