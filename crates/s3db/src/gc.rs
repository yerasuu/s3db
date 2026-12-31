//! Background cleanup for one [`Collection`]: retries [`PurgeState::Pending`](crate::PurgeState::Pending)
//! tombstones' underlying deletes, ages out old [`PurgeState::Purged`](crate::PurgeState::Purged)
//! tombstone records, and (opt-in) prunes `.history/` entries past a max
//! age -- checking every [`crate::snapshot::SnapshotLease`] first, so an in-flight
//! [`crate::snapshot::ReadSnapshot`] never has a version pulled out from
//! under it. A lease that can't be read holds pruning back too, for
//! [`GcConfig::unreadable_lease_max_age`] at most. Expired leases are deleted, and
//! so is what [`crate::migrate`] and [`crate::key_rotation::reencrypt`] recorded of their
//! rewrites, once it is a day old and no pending delete can need it. History is pruned for deleted entries too, except the version a
//! tombstone still names for [`Collection::restore`]. An archive of the value an entry holds right now
//! stays as well, since a `delete` starting at any moment would rely on it.
//! A version whose time was lost ages from the first sweep that finds it, and a
//! time whose version is gone is deleted. One that can't be read is never deleted
//! nor replaced, and keeps its version.
//!
//! What stays of a deleted entry after all that is the record of when it was first
//! created, under `<prefix>/.created/`: see [`Collection::created_at`].
//!
//! [`sweep`] takes one `Collection` at a time; a caller with several runs it
//! once per collection (from a scheduled task, cron, whatever it already
//! uses for periodic maintenance -- this crate doesn't run its own
//! background tasks, see [`crate::maintenance`] for how multiple policies
//! like this one are meant to share a single pass instead of each scanning
//! independently).

use crate::backend::{Backend, Cas};
use crate::capped::Capped;
use crate::cipher::Cipher;
use crate::collection::{Collection, HistoryTimestamp, Retried, StoredTimes, Unsettled};
use crate::error::{ErrorKind, UnreadableObject, is_corrupt, unreadable_record};
use crate::history_times::{ForgottenTimes, TimeRecord};
use crate::migrate::rewrites::prune;
use crate::snapshot;
use crate::store_clock::{listed, now_ms};
use crate::tombstones::{self, Filed, Filings};
use anyhow::Result;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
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

/// What one [`sweep`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "what the sweep couldn't read or finish is only reported here"]
pub struct GcReport {
    /// Deletes left unconfirmed that this sweep tried again. One that another sweep
    /// finished at the same time doesn't count here, nor in
    /// [`Self::tombstones_purged_now`].
    pub tombstones_retried: usize,
    /// Those of them it finished. Of several sweeps at once, one counts each.
    pub tombstones_purged_now: usize,
    /// Those retried that no retry will finish, because nothing tells whether the
    /// entry now there is the deleted one, encrypted again or migrated since, or
    /// somebody else's value. It was left as it is, with a warning in the log.
    /// [`crate::key_rotation::reencrypt`] says when that happens. It also does if the
    /// entry has lost its version number, its `.s3dbrev` in the `files` engine. With
    /// either local engine it stays so if that got another number, from
    /// `s3db-local-migrate` or by hand, and holds what was deleted. The same value
    /// written again by somebody looks no different, unless the history says so.
    ///
    /// If the entry is to go, delete it again. If it is to stay, [`Collection::restore`]
    /// settles the delete when the value is still the deleted one. Otherwise read the
    /// value, delete the entry and store it again.
    pub tombstones_in_doubt: usize,
    /// Names whose tombstone this sweep removed for being past
    /// [`GcConfig::tombstone_purge_age`]. One that somebody else removed at the same
    /// time doesn't count. Nor, on a store without [`Backend::delete_cas`] (R2, MinIO),
    /// one that an earlier call had begun to remove and failed or died before it was gone.
    pub tombstones_forgotten: usize,
    /// Tombstone records this sweep removed because a later delete of the same name had
    /// taken their place and left them behind. That name still has the one of the last.
    pub tombstones_replaced: usize,
    /// Tombstone records of either kind whose removal the backend refused or didn't
    /// confirm. The next sweep tries again.
    pub tombstones_forget_failed: usize,
    /// Archived versions this sweep removed. Of several sweeps at once, one counts each:
    /// the one that also removes the record of when it was archived. On a store without
    /// [`Backend::delete_cas`] (R2, MinIO) that is the first to write in the record that it
    /// does, which takes one more write for each version. If that sweep dies before it
    /// returns, no other counts the version.
    ///
    /// On such a store, if a restored backup brings the version back while the record is
    /// being deleted, it gets the time that the sweep had read. It is left without one if the
    /// sweep dies right then, and what a newer version of this crate wrote in the record at
    /// that moment is lost. The drivers `s3` and `r2` replace a record that the restore could
    /// have written over, one that a sweep made up or that is damaged, by a marker that stays
    /// (see [`crate::delete_object_cas`]).
    ///
    /// A record whose version is gone already counts too, unless a sweep has written that
    /// in it: an interrupted sweep left it, or [`Collection::forget_history_version`]. A
    /// version that a call to that one removes at the same time may count as well.
    ///
    /// If restoring a backup brings a version back while several sweeps remove it, more
    /// than one may count it. And none may, if the store loses the reply to the
    /// conditional delete of the record and the client sends it again by itself.
    pub history_versions_pruned: usize,
    /// Archived versions past [`GcConfig::history_max_age`] whose removal failed or
    /// wasn't confirmed. The next sweep tries again those still there.
    pub history_versions_prune_failed: usize,
    /// Archived versions found without the record of when they were archived. Their
    /// age counts from this sweep on. One that is removed meanwhile isn't here.
    pub history_versions_dated: usize,
    /// Those for which that couldn't be recorded, or not be confirmed. The next sweep
    /// tries again.
    pub history_versions_date_failed: usize,
    /// Records of when a version was archived that can't be read because they are
    /// damaged or sealed under another key. They stay as they are, and so does the
    /// version of each, if there still is one: nothing tells its age. Every sweep
    /// counts them again. One that got so while this sweep was removing it is here too.
    ///
    /// A version may have two, after moving a bucket between stores, and each counts. Only
    /// when the second is of a newer version of this crate, and in
    /// [`Self::history_times_newer_format`], a damaged first one may not show: leave both.
    ///
    /// [`Collection::forget_history_version`] removes such a record and its version,
    /// for good. The full keys are in the log at debug level.
    pub history_times_unreadable: usize,
    /// Those a newer version of this crate wrote, not counted in
    /// [`Self::history_times_unreadable`]. They and their versions stay as well, but
    /// nothing is wrong with them: leave them alone and sweep with that version. One
    /// written while this sweep was removing it is here too, though its version may
    /// be gone.
    pub history_times_newer_format: usize,
    /// Snapshot leases that can't be read and are still honoured: this sweep pruned
    /// no archived version that one of them may protect, which for a lease of v0.7.1
    /// or older is any version. See [`GcConfig::unreadable_lease_max_age`].
    pub snapshot_leases_unreadable: usize,
    /// Those past that age, or past their own duration, which protect nothing any
    /// more. A sweep never deletes them, since a newer version of this crate or another
    /// key may read them, so every one counts them again.
    /// [`crate::snapshot::forget_unreadable_leases`] does, once that can't matter. To
    /// be rid of one that it leaves, delete its object under `.conf/snapshots/`: the
    /// full key is in the log at debug level.
    pub snapshot_leases_unreadable_expired: usize,
    /// Tombstones, entries and some records about them that can't be read, each once and
    /// sorted by key. Every sweep has them again until they are repaired or deleted.
    ///
    /// The sweep pruned nothing of the history of a name if the tombstone of its last
    /// delete is here, which alone says the version that [`Collection::restore`] needs, or
    /// if the store couldn't tell which version of its entry is live.
    ///
    /// An entry shows if it kept a delete that was left unconfirmed from being finished,
    /// also when it is only sealed under a key that the cipher doesn't have. Any other
    /// shows only with [`GcConfig::history_max_age`] set, and if the store can't give it.
    ///
    /// So does a record of this crate's: what a migration or
    /// [`crate::key_rotation::reencrypt`] rewrote, or when an entry was created or a version
    /// archived. Don't delete a damaged one of a rewrite: without it the entry may pass for
    /// somebody else's value, and stay. Delete the entry again instead, if it is to go.
    ///
    /// The tombstone of an earlier delete is here only if it is still there. A sweep
    /// removes it by itself once the last delete is finished, unless a newer version of
    /// this crate wrote it or the store can't give it.
    ///
    /// A tombstone or record that a newer version of this crate wrote is here too, as
    /// [`crate::ErrorKind::Config`]: leave that one alone and sweep with that version.
    /// [`Collection::list_tombstones`] says the name of a tombstone whose error doesn't.
    ///
    /// Any other time of an archived version that can't be read is not here, nor is a
    /// snapshot lease: they are in the counts above.
    pub unreadable: Capped<UnreadableObject>,
}

impl GcReport {
    /// `true` when the sweep could read all it went by and finished all that was due.
    /// Otherwise the rest was done, and one of the counts above or [`Self::unreadable`]
    /// says what was left.
    pub fn is_complete(&self) -> bool {
        self.unreadable.is_empty()
            && self.tombstones_purged_now == self.tombstones_retried
            && self.tombstones_forget_failed == 0
            && self.history_versions_prune_failed == 0
            && self.history_versions_date_failed == 0
            && self.history_times_unreadable == 0
            && self.history_times_newer_format == 0
            && self.snapshot_leases_unreadable == 0
            && self.snapshot_leases_unreadable_expired == 0
    }
}

/// What goes to [`GcReport::unreadable`], by key: the sweep comes to one tombstone
/// several times.
#[derive(Default)]
struct Unreadable {
    kept: Capped<UnreadableObject>,
    /// What tells the keys apart, those omitted included, or one of them would count each time
    /// that the sweep comes to it. Far less than the names that the sweep goes by, which are
    /// limited as any listing is.
    seen: HashSet<Fingerprint>,
}

/// The start of the SHA-256 of a key: enough that nobody finds two with the same.
type Fingerprint = [u8; 16];

impl Unreadable {
    /// Adds what `left` gives for `key`, unless that one is there already.
    fn add(&mut self, key: &str, left: impl FnOnce() -> UnreadableObject) {
        let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
        let mut fingerprint = Fingerprint::default();
        fingerprint.copy_from_slice(&digest[..size_of::<Fingerprint>()]);
        if self.seen.insert(fingerprint) {
            self.kept.push(left());
        }
    }

    fn into_sorted(mut self) -> Capped<UnreadableObject> {
        self.kept.sort_by_key(|left| left.key.clone());
        self.kept
    }
}

/// Runs one sweep over `collection`. See this module's doc comment for what
/// each pass does; safe to call repeatedly and concurrently with normal
/// traffic -- every step here is the same best-effort, idempotent operation
/// `Collection` itself already exposes, just driven periodically instead of
/// only at the moment of the original `delete`/`put` call.
///
/// With the `s3` and `r2` drivers ages go by the right time if this machine's clock is more than five minutes off, or by the
/// earlier one if nothing tells which clock is right, see [`crate::clock_skew`]. If
/// their store doesn't say its time, or never twice the same, nothing is deleted for its age, and a warning is logged.
/// With a `local` engine there is no other clock, and a backend from outside this crate has no way to say its time: the
/// machine's is trusted there.
///
/// The first sweep more than a day after a [`crate::key_rotation::reencrypt`] lists the
/// whole bucket and reads every tombstone in it, to delete the records that no pending
/// delete needs. While one does, that happens once a day.
///
/// # Errors
///
/// When the store fails to list or to give something. A tombstone it doesn't give
/// doesn't stop the rest of the sweep, nor does failing to tell whether the time of a
/// version that is gone can go: the first such failure is returned once it is over.
///
/// An object that is stored and can't be read is not an error, and doesn't stop the
/// rest either: a damaged tombstone or entry, or a record that kept a delete from being
/// finished, is in [`GcReport::unreadable`], and any other record of when a version was
/// archived, or a snapshot lease, in a count of its own.
/// Nor is a tombstone whose delete or removal the backend refuses, one in which it doesn't
/// record that the delete is finished, or an archived version it doesn't remove or date.
/// All of them show in the log too, as a warning, and with any the report is not
/// [complete](GcReport::is_complete). A time without a version that it doesn't remove only
/// shows in the log.
pub async fn sweep(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    config: &GcConfig,
) -> Result<GcReport> {
    let mut report = GcReport::default();
    // Before anything goes for its age. The time is taken after it, by a clock that has been looked at.
    let (deleted, time) = listed(backend, tombstones::list_by_name(backend, collection)).await?;
    let now = time.now_ms();

    let mut first_failure = None;
    let mut unreadable = Unreadable::default();
    // One name at a time: a collection may have any number of them, damaged ones included.
    for listed in deleted {
        let mut filings = match listed.load(backend, cipher).await {
            Ok(filings) => filings,
            // Nothing of a name is deleted without all its tombstones.
            Err(error) => {
                collection.warn_unreadable_tombstone(&error);
                first_failure.get_or_insert(error);
                continue;
            }
        };
        let swept = sweep_tombstones(
            backend,
            cipher,
            collection,
            (config, now),
            &filings,
            &mut report,
            &mut unreadable,
        )
        .await;
        // Nothing else tells of one that doesn't decide: it may be damaged too, or owed.
        let failures = filings.take_failures();
        // A restore or a delete is at them, and leaves one that can be read.
        let decided = if filings.is_changing {
            Ok(None)
        } else {
            readable(collection, filings, &mut unreadable)
        };
        for error in swept.err().into_iter().chain(failures).chain(decided.err()) {
            collection.warn_unreadable_tombstone(&error);
            first_failure.get_or_insert(error);
        }
    }

    prune::prune_migrated(backend, cipher, collection).await;
    prune::sweep_reencrypted(backend, cipher).await;
    let leases = snapshot::sweep_leases(backend, cipher, config.unreadable_lease_max_age).await;
    if let Ok(leases) = &leases {
        report.snapshot_leases_unreadable = leases.unreadable;
        report.snapshot_leases_unreadable_expired = leases.unreadable_expired;
    }

    if let Some(max_age) = config.history_max_age {
        let leases = leases?;
        let max_age_ms = max_age.as_millis() as u64;
        for name in collection.list_history_names(backend).await? {
            let entry_key = collection.key(&name)?;
            // An overwrite or a delete that didn't land leaves the live value
            // archived under the time of that attempt. The next one finds that
            // archive instead of writing its own, and moves the time up before
            // the value goes. So the live etag is read before any time: a version
            // that isn't live by then never is again, and its time is final. And
            // before any tombstone, since whoever deleted it has already stored
            // theirs.
            let live_etag = match backend.get_uncached(&entry_key).await {
                Ok((_, live_etag)) => live_etag,
                // Nothing tells which of its versions is the live one.
                Err(error) if is_corrupt(&error) => {
                    tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(&name), cause = %crate::redact::cause(error.as_ref()), "couldn't read an entry, its history is kept");
                    leave_entry(&name, entry_key, error, &mut unreadable);
                    continue;
                }
                Err(error) => return Err(error),
            };
            let history = collection.list_history(backend, &name).await?;
            for version in history.versions {
                if live_etag.as_ref() == Some(&version) {
                    continue;
                }
                // Every read that a version is pruned by is uncached: another
                // process may have archived or deleted the entry since.
                let (times, record) = match collection.stored_times(backend, cipher, &name, &version).await? {
                    StoredTimes::Found { times, record } => (times, record),
                    StoredTimes::Missing => {
                        match date_version(backend, cipher, collection, (&name, &version), &mut report).await {
                            Ok(is_dated) => report.history_versions_dated += usize::from(is_dated),
                            Err(error) => {
                                report.history_versions_date_failed += 1;
                                tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(&name), cause = %crate::redact::cause(error.as_ref()), "couldn't date an archived version that has no time");
                            }
                        }
                        continue;
                    }
                    StoredTimes::Damaged { error, record } => {
                        report.history_times_unreadable += 1;
                        warn_unreadable_time(collection, &name, &error);
                        if history.twice_dated.binary_search(&version).is_ok() {
                            let id = (name.as_str(), version.as_str());
                            note_second_time(backend, cipher, collection, id, record, &mut report).await?;
                        }
                        continue;
                    }
                    StoredTimes::NewerFormat(error) => {
                        report.history_times_newer_format += 1;
                        warn_newer_time(collection, &name, &error);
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
                let filings = tombstones::load_any(backend, cipher, collection, &name).await;
                let filings = match filings.and_then(|filings| readable(collection, filings, &mut unreadable)) {
                    Ok(Some(filings)) => filings,
                    Ok(None) => continue,
                    Err(error) => {
                        first_failure.get_or_insert(error);
                        continue;
                    }
                };
                if filings.name_version(&version) {
                    continue;
                }
                let id = (name.as_str(), version.as_str());
                let record = if history.twice_dated.binary_search(&version).is_ok() {
                    collection.with_second_time(backend, cipher, id, record).await?
                } else {
                    record
                };
                match collection.forget_archive(backend, &name, &version).await {
                    Ok(was_there) => {
                        // Two sweeps may both have seen the version there, and its delete
                        // doesn't say whose it was. The removal of its time does.
                        let forgotten = collection
                            .forget_times(backend, cipher, id, (&times, record), was_there)
                            .await;
                        report.history_versions_pruned += usize::from(forgotten.is_ours);
                        note_time_left(collection, &name, forgotten.left, &mut report);
                    }
                    Err(error) => {
                        report.history_versions_prune_failed += 1;
                        tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(&name), cause = %crate::redact::cause(error.as_ref()), "couldn't remove an old archived version");
                    }
                }
            }
            for version in history.orphan_times {
                let id = (name.as_str(), version.as_str());
                let looked_at = match collection.stored_times(backend, cipher, &name, &version).await {
                    // The age is what keeps a record from the future, by the clock
                    // of another machine: a writer leaves such a one as it is.
                    // That of the live version is the next one to be moved up.
                    Ok(StoredTimes::Found { times, record })
                        if now.saturating_sub(times.aged_from_ms()) > max_age_ms
                            && live_etag.as_ref() != Some(&version) =>
                    {
                        let is_twice_dated = history.twice_dated.binary_search(&version).is_ok();
                        let forgotten =
                            forget_orphan_time(backend, cipher, collection, id, (&times, record), is_twice_dated);
                        match forgotten.await {
                            // Whoever deleted the version died before counting it, or
                            // doesn't count any.
                            Ok(forgotten) => {
                                report.history_versions_pruned += usize::from(forgotten.is_ours);
                                note_time_left(collection, &name, forgotten.left, &mut report);
                                Ok(())
                            }
                            Err(error) => Err(error),
                        }
                    }
                    Ok(StoredTimes::Found { .. } | StoredTimes::Missing) => Ok(()),
                    Ok(StoredTimes::Damaged { error, record }) => {
                        report.history_times_unreadable += 1;
                        warn_unreadable_time(collection, &name, &error);
                        if history.twice_dated.binary_search(&version).is_ok() {
                            note_second_time(backend, cipher, collection, id, record, &mut report).await
                        } else {
                            Ok(())
                        }
                    }
                    Ok(StoredTimes::NewerFormat(error)) => {
                        report.history_times_newer_format += 1;
                        warn_newer_time(collection, &name, &error);
                        Ok(())
                    }
                    Err(error) => Err(error),
                };
                // Unlike one that isn't removed, it may say something that has to be counted.
                if let Err(error) = looked_at {
                    warn_time_left(collection, &name, &error);
                    first_failure.get_or_insert(error);
                }
            }
        }
    } else if let Err(error) = leases {
        // Leases are shared by the whole bucket, and nothing here depended on them.
        tracing::warn!(target: "s3db::gc", collection = %collection.prefix, cause = %crate::redact::cause(error.as_ref()), "couldn't go through the snapshot leases");
    }

    report.unreadable = unreadable.into_sorted();
    first_failure.map_or(Ok(report), Err)
}

/// `filings`, or `None` with the one that decides added to `unreadable` if that is stored
/// and can't be read.
///
/// # Errors
///
/// If the store failed to give that one.
fn readable(collection: &Collection, filings: Filings, unreadable: &mut Unreadable) -> Result<Option<Filings>> {
    let Some(key) = filings.unreadable().map(|filed| filed.key.clone()) else {
        return filings.readable().map(Some);
    };
    if let Err(error) = filings.readable() {
        leave_tombstone(collection, key, &error, unreadable);
    }
    Ok(None)
}

/// Adds the tombstone at `key` to `unreadable`, and says so in the log the first time.
fn leave_tombstone(collection: &Collection, key: String, error: &anyhow::Error, unreadable: &mut Unreadable) {
    unreadable.add(&key, || {
        collection.warn_unreadable_tombstone(error);
        UnreadableObject::new(key.clone(), error)
    });
}

/// Adds `filed` to `unreadable` if it can't be read, for one that stays and isn't the one
/// that decides: [`readable`] has that.
fn leave_earlier(collection: &Collection, filings: &Filings, filed: &Filed, unreadable: &mut Unreadable) {
    let Some(error) = filed.unreadable() else {
        return;
    };
    if filings.unreadable().is_some_and(|deciding| deciding.key == filed.key) {
        return;
    }
    unreadable.add(&filed.key, || {
        collection.warn_unreadable_tombstone(error);
        let mut left = UnreadableObject::new(filed.key.clone(), error);
        // Its key only has the hash of the name.
        if let Some(name) = filings.name() {
            left.error = format!("reading the tombstone of an earlier delete of {name}: {}", left.error);
        }
        left
    });
}

/// Adds the entry `name`, stored at `key`, to `unreadable`.
fn leave_entry(name: &str, key: String, error: anyhow::Error, unreadable: &mut Unreadable) {
    let error = error.context(format!("reading the entry {name}"));
    unreadable.add(&key, || UnreadableObject::new(key.clone(), &error));
}

/// Why the entry at `key` can't be read. `None` if it can, is gone, or the store failed to
/// answer.
async fn entry_damage(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Option<anyhow::Error> {
    match backend.get_uncached(key).await {
        Ok((sealed, Some(_))) => {
            let error = cipher.open(key, &sealed).err()?;
            Some(ErrorKind::Corrupt.context(error, format!("couldn't open {key}")))
        }
        Ok((_, None)) => None,
        Err(error) => is_corrupt(&error).then_some(error),
    }
}

/// The part of [`sweep`] for the tombstones of one name. Adds to `unreadable` what it
/// leaves for not being readable, except the tombstone that decides if it already was so
/// in `filings`.
///
/// # Errors
///
/// The first tombstone that the store failed to give, once the rest is done.
async fn sweep_tombstones(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    (config, now): (&GcConfig, u64),
    filings: &Filings,
    report: &mut GcReport,
    unreadable: &mut Unreadable,
) -> Result<()> {
    let Some(name) = filings.name() else {
        // None of them can be read, or one would say it.
        if !filings.is_changing {
            for filed in filings.iter() {
                leave_earlier(collection, filings, filed, unreadable);
            }
        }
        return Ok(());
    };
    let is_older = |deleted_at_ms: u64, age: Duration| now.saturating_sub(deleted_at_ms) > age.as_millis() as u64;
    let mut is_last_settled = false;
    let mut first_failure = None;
    // The last first, so those that wait for it come after.
    for filed in filings.iter().filter(|filed| filed.is_pending()) {
        if !is_last_settled && filings.has_to_wait(filed) {
            continue;
        }
        let is_due = |deleted_at_ms| is_older(deleted_at_ms, config.tombstone_retry_age);
        if !filed.record.as_ref().is_ok_and(|record| is_due(record.deleted_at_ms)) {
            continue;
        }
        let retried = match collection.retry_purge(backend, cipher, name, filings, filed).await {
            Ok(retried) => retried,
            Err(unsettled) => {
                report.tombstones_retried += 1;
                match unsettled {
                    Unsettled::Unread(error) | Unsettled::Unrecorded(error)
                        if is_corrupt(&error) || unreadable_record(&error).is_some() =>
                    {
                        leave_tombstone(collection, filed.key.clone(), &error, unreadable);
                    }
                    Unsettled::Unread(error) => {
                        first_failure.get_or_insert(error.context(format!("reading a tombstone of {name}")));
                    }
                    Unsettled::Unrecorded(error) => {
                        tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't record that a delete is finished");
                    }
                }
                continue;
            }
        };
        report.tombstones_retried += usize::from(retried != Retried::SettledElsewhere);
        match retried {
            Retried::Settled | Retried::SettledElsewhere => {
                report.tombstones_purged_now += usize::from(retried == Retried::Settled);
                is_last_settled |= filings.current().is_some_and(|(last, _)| last.key == filed.key);
            }
            Retried::InDoubt => report.tombstones_in_doubt += 1,
            // Several deletes may be waiting for one record.
            Retried::Unreadable(Some(record)) => {
                let key = record.key.clone();
                unreadable.add(&key, || record);
            }
            Retried::Unreadable(None) => {
                let entry_key = collection.key(name)?;
                if let Some(error) = entry_damage(backend, cipher, &entry_key).await {
                    leave_entry(name, entry_key, error, unreadable);
                }
            }
            Retried::Owed => {}
        }
    }
    if filings.is_changing {
        return first_failure.map_or(Ok(()), Err); // which one is the last can't be told
    }
    let mut is_alone = true;
    for filed in filings.others() {
        if filings.is_being_checked(filed) {
            continue;
        }
        if !filings.is_superseded(filed) {
            leave_earlier(collection, filings, filed, unreadable);
            is_alone = false;
            continue;
        }
        // Of the same delete as the last one, which is what is counted.
        let is_moved = filings.is_moved(filed);
        let removed = if is_moved {
            filed.remove(backend, cipher).await
        } else {
            filed.forget(backend, cipher).await
        };
        match was_removed(collection, name, removed, report, unreadable) {
            Some(was_removed) => report.tombstones_replaced += usize::from(was_removed && !is_moved),
            None => {
                leave_earlier(collection, filings, filed, unreadable);
                is_alone = false;
            }
        }
    }
    for copy in filings.abandoned() {
        if let Err(error) = copy.remove_abandoned(backend, cipher).await {
            report.tombstones_forget_failed += 1;
            warn_tombstone_left(collection, name, &error);
        }
    }
    // With an older one still there, that would be the one to restore.
    if is_alone
        && let Some((last, tombstone)) = filings.current()
        && !last.is_pending()
        && is_older(tombstone.deleted_at_ms, config.tombstone_purge_age)
    {
        let removed = last.forget(backend, cipher).await;
        if was_removed(collection, name, removed, report, unreadable) == Some(true) {
            report.tombstones_forgotten += 1;
        }
    }
    first_failure.map_or(Ok(()), Err)
}

/// Whether it was this call that removed a tombstone. `None` if it may still be there,
/// which is not an error of the sweep: it is in the `report`, or in `unreadable` if a newer
/// version of this crate has just written it.
fn was_removed(
    collection: &Collection,
    name: &str,
    removed: Result<bool>,
    report: &mut GcReport,
    unreadable: &mut Unreadable,
) -> Option<bool> {
    match removed {
        Ok(was_removed) => Some(was_removed),
        Err(error) => {
            // Its key may be that of the copy of the one that was to go.
            if let Some(UnreadableObject { key, .. }) = unreadable_record(&error) {
                let error = error.context(format!("reading a tombstone of {name}"));
                leave_tombstone(collection, key, &error, unreadable);
            } else {
                report.tombstones_forget_failed += 1;
                warn_tombstone_left(collection, name, &error);
            }
            None
        }
    }
}

fn warn_tombstone_left(collection: &Collection, name: &str, error: &anyhow::Error) {
    tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't remove an old tombstone");
}

/// Removes the time of a version that wasn't listed, unless that one is there after all.
async fn forget_orphan_time(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    (name, version): (&str, &str),
    (times, mut record): (&HistoryTimestamp, TimeRecord),
    is_twice_dated: bool,
) -> Result<ForgottenTimes> {
    // With the time read already, which is the order that `forget_times` counts on.
    if collection.is_archived(backend, name, version).await? {
        return Ok(ForgottenTimes {
            is_ours: false,
            left: Vec::new(),
        });
    }
    if is_twice_dated {
        record = collection
            .with_second_time(backend, cipher, (name, version), record)
            .await?;
    }
    Ok(collection
        .forget_times(backend, cipher, (name, version), (times, record), false)
        .await)
}

/// Starts the age of a `version` that has no time. `false` if it has one by now, or is
/// gone.
///
/// The version may be one that a writer has just archived and is about to date.
/// That writer goes over this record then, as over that of an earlier attempt.
async fn date_version(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    (name, version): (&str, &str),
    report: &mut GcReport,
) -> Result<bool> {
    // Another sweep may have pruned it since it was listed. That one deletes the version
    // and then its time, so with no time found it is gone by now.
    if !collection.is_archived(backend, name, version).await? {
        return Ok(false);
    }
    let first_seen = HistoryTimestamp::first_seen(now_ms(backend).await);
    let stored = collection
        .store_times(backend, cipher, (name, version), &first_seen, None)
        .await?;
    if stored == Cas::Conflict {
        // That one was written since the sweep looked, so nothing else counts it.
        let found = collection.stored_times(backend, cipher, name, version).await?;
        note_time_left(collection, name, found.ensure_readable().err(), report);
        return Ok(false);
    }
    // Whoever removes the version from here on finds this time, and takes it along. One
    // who looked for it before the write didn't, and nobody else would.
    if collection.is_archived(backend, name, version).await? {
        return Ok(true);
    }
    let left = match collection.stored_times(backend, cipher, name, version).await? {
        StoredTimes::Found { times, record } if times == first_seen => {
            // Not counted as pruned here: that is for whoever removed the version.
            let forgotten = collection
                .forget_times(backend, cipher, (name, version), (&times, record), false)
                .await;
            forgotten.left
        }
        stored => stored.ensure_readable().err().into_iter().collect(),
    };
    note_time_left(collection, name, left, report);
    Ok(false)
}

/// Why each time that is `left` of a version is. One that can't be read, or not by this
/// version of the crate, stays for good, so the sweep isn't complete.
fn note_time_left(
    collection: &Collection,
    name: &str,
    left: impl IntoIterator<Item = anyhow::Error>,
    report: &mut GcReport,
) {
    for error in left {
        if unreadable_record(&error).is_none() {
            warn_time_left(collection, name, &error);
        } else if is_corrupt(&error) {
            report.history_times_unreadable += 1;
            warn_unreadable_time(collection, name, &error);
        } else {
            report.history_times_newer_format += 1;
            warn_newer_time(collection, name, &error);
        }
    }
}

/// The other time of a version whose `usual` one is damaged. It can't be read either, or
/// the sweep would have gone by it, and nothing else would tell of it.
async fn note_second_time(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    (name, version): (&str, &str),
    usual: TimeRecord,
    report: &mut GcReport,
) -> Result<()> {
    let id = (name, version);
    let both = collection.with_second_time(backend, cipher, id, usual).await?;
    note_time_left(collection, name, both.unreadable_other, report);
    Ok(())
}

/// Doesn't say which version: that takes the full key, which `error` quotes and
/// only goes out at debug level.
fn warn_unreadable_time(collection: &Collection, name: &str, error: &anyhow::Error) {
    tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't read the time of an archived version, kept as it is");
}

fn warn_time_left(collection: &Collection, name: &str, error: &anyhow::Error) {
    tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't remove the time of an archived version that is gone");
}

/// Apart from [`warn_unreadable_time`], whose remedy would delete a good record.
fn warn_newer_time(collection: &Collection, name: &str, error: &anyhow::Error) {
    tracing::warn!(target: "s3db::gc", collection = %collection.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "a newer version of s3db wrote the time of an archived version, kept as it is: sweep with that version");
}
