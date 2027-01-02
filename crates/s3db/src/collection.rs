//! Typed CRUD over a set of JSON objects that all share one key prefix
//! (`{prefix}/{name}.json`) — the shape every entity kind (users, groups,
//! repo configs, server settings, ...) turned out to need, previously
//! hand-written once per entity.

use crate::backend::{Backend, Cas, before_removing, delete_marking, is_permanent, is_version_gone};
use crate::batch_loader::{BatchLoader, MemoryBudget};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::creation_times::EntryKeys;
use crate::doubt::{or_look_again, put_entry, put_for_sure};
use crate::error::{ErrorKind, UnreadableObject, is_corrupt, of_record, unreadable_record};
use crate::gathered::Gathered;
use crate::history_times::{TimeRecord, dated_version};
use crate::migrate::rewrites::{self, Deleted, Lineage, lineage};
use crate::naming::{ensure_creatable, validate_new_name, validate_path};
use crate::nesting::may_create;
use crate::payload::{
    decode, delete_confirmed, encode, get_cached_record, get_json, get_json_uncached, get_named_record_or_default,
    list_all_keys, object_exists, open_json, open_record, put_json,
};
use crate::queued_at::{Look, before_removing_key, queued_under};
use crate::record_format::{RecordFormat, decode_readable, ensure_known};
use crate::record_keys::{self, Found};
use crate::spool::Wanted;
use crate::store_clock::now_ms;
use crate::tombstones::{self, Filed, Filings};
use crate::txn_update::UpdateOp;
use anyhow::{Context, Result};
use futures::{StreamExt, TryStreamExt};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::Arc;

/// Entries [`Collection::list_deleted_names`] looks for at a time.
const CONCURRENT_LOOKS: usize = 16;

/// Soft-delete marker for one [`Collection`] entry, under `{prefix}/.deleted/`,
/// in an object of its own for each delete. Decoupled on purpose from whether the
/// real object's bytes have actually been scrubbed from the backend yet --
/// [`Backend::delete_cas`] can fail to land, and without this there'd be no
/// durable record that a retry is still owed.
///
/// Deliberately NOT consulted by [`Collection::get`]: checking it on every
/// read would double every `get`'s round-trip cost forever, to serve a retry
/// [`crate::gc::sweep`] already makes. In the narrow window between a
/// [`Collection::delete`] call and its underlying [`Backend::delete_cas`]
/// actually landing, `get` still faithfully reports the real backend state,
/// not the tombstone's intent -- the same "self-healing, not immediately
/// consistent" tolerance every other best-effort index in this codebase
/// already has, not a new one invented here.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Tombstone {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub format: RecordFormat,
    pub deleted_at_ms: u64,
    pub purge_state: PurgeState,
    /// The archived-history etag ([`Collection::get_version`]) that held
    /// this entry's value at the moment it was deleted -- `None` if the
    /// entry didn't exist or was deleted without keeping a copy
    /// ([`Collection::delete_without_archive`]), in which case
    /// [`Collection::restore`] has nothing to bring back.
    pub restore_etag: Option<String>,
    /// The name deleted, which the key only has a hash of. Empty in a tombstone up
    /// to v0.7.1, and in a backup: there the key says it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) name: String,
    /// The order of the last tombstone the delete found, 0 for none: see
    /// [`crate::tombstones`].
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(crate) seen: u64,
    /// When the delete last found that version there, by the clock of its process:
    /// the time is taken before the read. 0 in a tombstone up to v0.7.1.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(crate) read_at_ms: u64,
    /// The call removing this record, which is the only one to say that it did, on
    /// a store without [`Backend::delete_cas`], whose delete doesn't tell. It counts as
    /// any other until it is gone, since that call may have died. Or, on any store, the
    /// run of [`crate::compat`] moving it, starting with `move-`: see [`crate::tombstones`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) removed_by: Option<String>,
    /// A copy that [`crate::compat`] has yet to check against the tombstone it is of.
    /// It counts for nothing: the delete may have been undone meanwhile.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) is_provisional: bool,
    /// What the time said before [`crate::clock_skew::repair`] corrected it: it is never corrected again, whatever clock is
    /// said to have been wrong. It goes with the record, and whoever writes a new time leaves it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) corrected_from_ms: Option<u64>,
}

impl Tombstone {
    /// With no time after `latest_ms`.
    pub(crate) fn no_later_than(&self, latest_ms: u64) -> Self {
        Tombstone {
            deleted_at_ms: self.deleted_at_ms.min(latest_ms),
            read_at_ms: self.read_at_ms.min(latest_ms),
            corrected_from_ms: Some(self.deleted_at_ms),
            ..self.clone()
        }
    }

    /// Of a clock that was behind by `by_ms`, with no time after `latest_ms`.
    pub(crate) fn moved_later(&self, by_ms: u64, latest_ms: u64) -> Self {
        let later = |at_ms: u64| at_ms.saturating_add(by_ms).min(latest_ms);
        // The records of rewrites that an owed delete needs are looked for from this long before that time. Those by the
        // same clock are as far behind as it was, and would be missed if it was behind by more.
        let live_at_ms = match by_ms <= rewrites::KEEP_MS {
            true => later(self.live_at_ms()),
            false => self.live_at_ms(),
        };
        Tombstone {
            deleted_at_ms: later(self.deleted_at_ms),
            read_at_ms: live_at_ms,
            corrected_from_ms: Some(self.deleted_at_ms),
            ..self.clone()
        }
    }

    /// A time at which the version it names was still there. That may be long before
    /// the tombstone was stored, if the process was stopped in between.
    pub(crate) fn live_at_ms(&self) -> u64 {
        if self.read_at_ms == 0 {
            self.deleted_at_ms
        } else {
            self.deleted_at_ms.min(self.read_at_ms)
        }
    }
}

fn is_zero(number: &u64) -> bool {
    *number == 0
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum PurgeState {
    /// Tombstone written; [`Backend::delete_cas`] on the real object hasn't
    /// confirmed yet (either not attempted, or attempted and failed).
    #[default]
    Pending,
    /// The underlying delete confirmed (or the object was already gone).
    Purged,
}

/// Companion record for one `.history/{name}/{etag}.json` archive -- see
/// [`Collection::archive_history_timestamp`]/[`Collection::version_timestamp`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct HistoryTimestamp {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub(crate) format: RecordFormat,
    pub(crate) archived_at_ms: u64,
    /// When the entry this is a version of was created, later than any delete
    /// before it. A version that replaced another one began when that one was
    /// archived; this is what tells when the first one did. `None` if unknown:
    /// releases up to 0.6.3 don't record it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) created_at_ms: Option<u64>,
    /// When a sweep found the version without any record, which is what its age
    /// then counts from. Kept apart from `archived_at_ms`, `0` in such a record:
    /// it was archived earlier than this, and a snapshot opened in between would
    /// take it for the version it wants.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) first_seen_at_ms: Option<u64>,
    /// The sweep removing this record, its version gone by then, on a store without
    /// [`Backend::delete_cas`]: it is the one to count that version. See
    /// [`crate::history_times`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) removed_by: Option<String>,
    /// What the time said before [`crate::clock_skew::repair`] corrected it: it is never corrected again, whatever clock is
    /// said to have been wrong. It goes with the record, and whoever writes a new time leaves it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) corrected_from_ms: Option<u64>,
}

impl HistoryTimestamp {
    /// What stands in for the times of a value about to be written over. It is
    /// earlier than any snapshot, so none picks the version by it.
    const UNKNOWN: HistoryTimestamp = HistoryTimestamp {
        format: RecordFormat::CURRENT,
        archived_at_ms: 0,
        created_at_ms: None,
        first_seen_at_ms: None,
        removed_by: None,
        corrected_from_ms: None,
    };

    /// For a version whose own times are lost, found at `at_ms`.
    pub(crate) const fn first_seen(at_ms: u64) -> Self {
        HistoryTimestamp {
            first_seen_at_ms: Some(at_ms),
            ..Self::UNKNOWN
        }
    }

    /// With no time after `latest_ms`.
    pub(crate) fn no_later_than(&self, latest_ms: u64) -> Self {
        HistoryTimestamp {
            archived_at_ms: self.archived_at_ms.min(latest_ms),
            created_at_ms: self.created_at_ms.map(|created| created.min(latest_ms)),
            first_seen_at_ms: self.first_seen_at_ms.map(|seen| seen.min(latest_ms)),
            corrected_from_ms: Some(self.aged_from_ms()),
            ..self.clone()
        }
    }

    /// With `at_ms` in place of [`Self::aged_from_ms`]. When the entry was created is copied from another record, and
    /// nothing says which clock that was by.
    pub(crate) fn aged_from(&self, at_ms: u64) -> Self {
        let mut moved = self.clone();
        match &mut moved.first_seen_at_ms {
            Some(seen) => *seen = at_ms,
            None => moved.archived_at_ms = at_ms,
        }
        moved.corrected_from_ms = Some(self.aged_from_ms());
        moved
    }

    /// When the age of the version starts to count for a sweep.
    pub(crate) fn aged_from_ms(&self) -> u64 {
        self.first_seen_at_ms.unwrap_or(self.archived_at_ms)
    }
}

/// What is stored as the times of one version, for a caller that may neither take
/// a record it can't read for a missing one nor stop at it.
pub(crate) enum StoredTimes {
    Missing,
    Found {
        times: HistoryTimestamp,
        record: TimeRecord,
    },
    /// Damaged or sealed under another key, which can't be told apart, or one that
    /// the store can't give. The `record` of the latter has no etag to replace it by.
    Damaged {
        error: anyhow::Error,
        record: TimeRecord,
    },
    /// Written by a later version of this crate, which can read it.
    NewerFormat(anyhow::Error),
}

impl StoredTimes {
    pub(crate) fn open(mut record: TimeRecord, cipher: &Cipher) -> Self {
        if let Some(error) = record.damage.take() {
            return StoredTimes::Damaged { error, record };
        }
        let TimeRecord { key, sealed, etag, .. } = &record;
        if etag.is_none() {
            return StoredTimes::Missing;
        }
        // Asked first: the decoding error of a later format would only say that the
        // record is invalid.
        if let Ok(plain) = cipher.open(key, sealed)
            && let Err(error) = ensure_known(key, &plain)
        {
            return StoredTimes::NewerFormat(of_record(error, key));
        }
        match open_json::<HistoryTimestamp>(key, (sealed.clone(), etag.clone()), cipher) {
            Ok((times, _)) => {
                record.gives_way = times.first_seen_at_ms.is_some();
                StoredTimes::Found { times, record }
            }
            Err(error) => StoredTimes::Damaged {
                error: ErrorKind::Corrupt.tag(error),
                record,
            },
        }
    }

    /// Fails if there is a time that can't be read, for a caller that leaves it there: the
    /// error has it as its [`crate::error::unreadable_record`].
    pub(crate) fn ensure_readable(self) -> Result<()> {
        match self {
            StoredTimes::Missing | StoredTimes::Found { .. } => Ok(()),
            StoredTimes::Damaged { error, record } => Err(of_record(error, &record.key)),
            StoredTimes::NewerFormat(error) => Err(error),
        }
    }
}

/// One archived value, on its way to an archive.
pub(crate) struct Archived {
    pub(crate) plain: Vec<u8>,
    /// `None` if when it was archived isn't known.
    pub(crate) times: Option<HistoryTimestamp>,
}

/// What is archived of one name.
pub(crate) struct HistoryListing {
    /// Sorted.
    pub(crate) versions: Vec<String>,
    /// Versions of which only the timestamp was listed. One archived during the
    /// listing may be among them.
    pub(crate) orphan_times: Vec<String>,
    /// Those with a time under both of its keys, sorted, their version listed or not.
    pub(crate) twice_dated: Vec<String>,
}

/// What an object under `.history/` belongs to.
pub(crate) struct HistoryObject<'a> {
    pub(crate) name: &'a str,
    pub(crate) version: &'a str,
    /// It is the version's timestamp, not its value.
    pub(crate) is_timestamp: bool,
}

/// Companion record under `{prefix}/.created/` -- see [`crate::record_keys`] and
/// [`Collection::put`]/[`Collection::created_at`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct CreatedAt {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    format: RecordFormat,
    /// The first time ever. Releases up to 0.6.3 know no other.
    created_at_ms: u64,
    /// The last time, once the entry has been deleted and created again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_created_at_ms: Option<u64>,
    /// Where the entry is. A release that doesn't know them leaves them out of a record it writes again.
    #[serde(default, skip_serializing_if = "EntryKeys::is_unsaid")]
    pub(crate) keys: EntryKeys,
    /// What [`Self::last`] said before [`crate::clock_skew::repair`] corrected it: it is never corrected again, whatever clock is
    /// said to have been wrong. It goes with the record, and whoever writes a new time leaves it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) corrected_from_ms: Option<u64>,
}

impl CreatedAt {
    /// With no time after `latest_ms`.
    pub(crate) fn no_later_than(self, latest_ms: u64) -> CreatedAt {
        CreatedAt {
            corrected_from_ms: Some(self.last()),
            format: RecordFormat::CURRENT,
            created_at_ms: self.created_at_ms.min(latest_ms),
            last_created_at_ms: self.last_created_at_ms.map(|last| last.min(latest_ms)),
            keys: self.keys,
        }
    }

    /// With `at_ms` in place of [`Self::last`]. An earlier time is of another write, and nothing says by which clock.
    pub(crate) fn last_at(self, at_ms: u64) -> CreatedAt {
        let (created_at_ms, last_created_at_ms) = match self.last_created_at_ms {
            Some(_) => (self.created_at_ms, Some(at_ms)),
            None => (at_ms, None),
        };
        CreatedAt {
            format: RecordFormat::CURRENT,
            created_at_ms,
            last_created_at_ms,
            corrected_from_ms: Some(self.last()),
            keys: self.keys,
        }
    }

    /// [`Self::corrected_from_ms`] for a record made of this one, whose last time is `last_ms`.
    fn mark_for(&self, last_ms: u64) -> Option<u64> {
        self.corrected_from_ms.filter(|_| self.last() == last_ms)
    }

    pub(crate) fn first(&self) -> u64 {
        self.created_at_ms
    }

    pub(crate) fn last(&self) -> u64 {
        self.last_created_at_ms.unwrap_or(self.created_at_ms)
    }

    /// What two records of one entry say together. Whatever happened to either since they
    /// were one is in it, and doing it again changes nothing. `usual_key` as in [`EntryKeys::and`].
    pub(crate) fn merged(&self, other: &CreatedAt, usual_key: &str) -> CreatedAt {
        let created_at_ms = self.created_at_ms.min(other.created_at_ms);
        let last = self.last().max(other.last());
        CreatedAt {
            format: RecordFormat::CURRENT,
            created_at_ms,
            last_created_at_ms: (last > created_at_ms).then_some(last),
            keys: self.keys.and(&other.keys, usual_key),
            corrected_from_ms: self.mark_for(last).or_else(|| other.mark_for(last)),
        }
    }
}

/// Whether a [`Collection`]'s keys spread across a hash-prefixed set of
/// sub-paths instead of sitting flat under one prefix. S3 (and compatibles)
/// partitions internally by key prefix, and gives more aggregate throughput
/// the more distinct partitions requests actually touch -- a flat
/// `{prefix}/{name}.json` layout puts every entry under the same
/// lexicographic range, capping throughput at whatever one partition gives
/// regardless of how many server instances call it in parallel. Same
/// principle [`crate::sharded_index::ShardedIndex`] already applies to
/// secondary indexes, generalized to the collection itself -- where the
/// real data lives, not just a pointer to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum KeyEntropy {
    /// `{prefix}/{name}{suffix}` -- today's behavior, unchanged.
    #[default]
    None,
    /// `{prefix}/{bucket:04x}/{name}{suffix}`, `bucket = hash(name) mod
    /// buckets` -- same hash [`crate::sharded_index::ShardedIndex`] uses,
    /// spreading the same names across `buckets` distinct key ranges
    /// without changing `get`/`put`'s public API (callers still pass
    /// `name`, the bucket is computed internally). Opt-in per collection: a
    /// collection already written flat needs an external rewrite pass to
    /// switch (not provided by this crate today), so this only helps a
    /// collection that adopts it from the start, or one deliberately
    /// migrated.
    ///
    /// Built with [`KeyEntropy::hash_prefix`], so that a later release can add a
    /// field without breaking the callers.
    #[non_exhaustive]
    HashPrefix { buckets: u32 },
}

impl KeyEntropy {
    /// A [`KeyEntropy::HashPrefix`], what [`Collection::with_hash_prefix`] sets.
    pub const fn hash_prefix(buckets: u32) -> Self {
        KeyEntropy::HashPrefix { buckets }
    }
}

/// How many CAS attempts [`Collection::update`] makes before giving up.
/// Sized for contention, not for a broken backend: eight attempts with full
/// jitter is far past the point where a real write pattern still collides
/// (two writers racing lose at most once each), so exhausting it means
/// something is hammering one key rather than that the budget was too
/// small -- an error the caller should see, not a wait it should keep
/// paying.
pub const MAX_UPDATE_ATTEMPTS: u32 = 8;

/// Base delay for [`Collection::update`]'s jittered backoff between CAS
/// attempts. Deliberately shorter than [`crate::ResilienceConfig`]'s
/// transport backoff: a lost CAS race means someone else's write *landed*,
/// so the value to re-read is already there -- there's nothing to wait out
/// except the other writers in the same herd.
pub(crate) const UPDATE_BASE_BACKOFF: std::time::Duration = std::time::Duration::from_millis(10);

/// Waits before another try at a conditional write that lost its race, as long as
/// [`Collection::update`] does before that same try: a random time, under a ceiling
/// that starts at 10 ms, doubles with each `attempt` (the first is 0) and stays at
/// 1.28 s.
///
/// For a loop of the caller's own, where [`Collection::update`] and
/// [`Collection::update_existing`] don't fit because deriving the next value takes
/// more than the stored one. Writers that lost to the same write and go again at once
/// collide again.
///
/// ```
/// use s3db::{Backend, Cas, Cipher, Collection, MAX_UPDATE_ATTEMPTS, cas_backoff};
///
/// const REPOS: Collection = Collection::new("repos");
///
/// async fn measure(repo: &str) -> anyhow::Result<u64> {
///     Ok(repo.len() as u64)
/// }
///
/// /// `false` if others kept writing.
/// async fn record_size(backend: &dyn Backend, cipher: &Cipher, repo: &str) -> anyhow::Result<bool> {
///     for attempt in 0..MAX_UPDATE_ATTEMPTS {
///         let (_, etag) = REPOS.get::<u64>(backend, cipher, repo).await?;
///         let size = measure(repo).await?;
///         match REPOS.put(backend, cipher, repo, &size, etag.as_deref()).await? {
///             Cas::Ok => return Ok(true),
///             Cas::Conflict => cas_backoff(attempt).await,
///         }
///     }
///     Ok(false)
/// }
/// ```
pub async fn cas_backoff(attempt: u32) {
    // Capped here too: a caller's loop may run for longer than the ones of this crate.
    let attempt = attempt.min(MAX_UPDATE_ATTEMPTS - 1);
    tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
}

/// How many different values [`Collection`]'s history can keep under one etag.
/// Two is already an accident; this only bounds the search for a free name.
const MAX_VALUES_PER_ETAG: u32 = 100;

/// What [`Collection::update`]'s mutator decided, after seeing the current
/// value.
///
/// Without a `Keep`, a caller expressing "create it if absent, leave it
/// alone otherwise" (SQL's `ON CONFLICT DO NOTHING`, and every `ensure_*`
/// function ever written) would have to write the value back unchanged --
/// paying a round trip, bumping the etag, and racing other writers over an
/// update that was never wanted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Update {
    /// Persist the mutated value.
    Write,
    /// Leave the stored value as it is; [`Collection::update`] returns it
    /// without writing.
    Keep,
}

/// What a delete does about the copy [`Collection::restore`] needs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Archive {
    /// Nothing is deleted unless the copy is stored.
    Required,
    /// The value is discarded for good.
    Skip,
}

/// How one [`Collection::purge_soft`] attempt ended.
pub(crate) enum SoftPurge {
    /// The generation is gone, with its tombstone left in this state.
    Confirmed(PurgeState),
    /// The tombstone is written and the delete failed. Whether it landed is
    /// unknown, unless the error is a permanent one: then it didn't.
    Unconfirmed(anyhow::Error),
    /// The generation is gone, and it is unknown whether by this delete. Its tombstone is still owed. Whatever is at the
    /// key from now on may have been created after it, so it isn't to be deleted in its place.
    InDoubt(anyhow::Error),
    /// Another writer changed the entry or its tombstone; nothing was deleted.
    Raced,
}

/// How one more attempt at a delete that is owed ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Retried {
    /// The version it is for is gone, and this call recorded it.
    Settled,
    /// It is gone, and another call at the same time recorded it first.
    SettledElsewhere,
    Owed,
    /// Owed, and trying again won't change that: nothing tells whether what is there
    /// now is that version, rewritten.
    InDoubt,
    /// Owed, and something stored that it takes to tell can't be read: this record, or
    /// what is `None`, most likely the entry.
    Unreadable(Option<UnreadableObject>),
}

/// Why a delete stays owed though the version it is for is gone.
pub(crate) enum Unsettled {
    /// The store didn't take the write or the removal of its tombstone. Another attempt
    /// does it.
    Unrecorded(anyhow::Error),
    /// Somebody else wrote its tombstone meanwhile, and it can't be read.
    Unread(anyhow::Error),
}

impl From<Unsettled> for anyhow::Error {
    fn from(unsettled: Unsettled) -> Self {
        match unsettled {
            Unsettled::Unrecorded(error) | Unsettled::Unread(error) => error,
        }
    }
}

/// The body of an object whose etag the store can't give, empty if there is none.
async fn read_without_etag(backend: &dyn Backend, key: &str) -> Result<Vec<u8>> {
    let found = backend.list_page(key, None, 1).await?;
    match found.entries.first() {
        Some((first, size)) if first == key => backend.get_range(key, 0, *size).await,
        _ => Ok(Vec::new()),
    }
}

/// Deletes `name` only if it still is the generation `tombstone`, stored as `filed`,
/// is for, or what `reencrypt` or a migration rewrote that one as.
async fn purge_generation(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    (filed, tombstone): (&Filed, &Tombstone),
) -> Result<Retried> {
    let deleted = Deleted::of(filed, tombstone);
    let key = &collection.key(name)?;
    let mut refusal = None;
    if let Some(deleted) = deleted {
        match or_look_again(delete_marking(backend, key, deleted.etag).await) {
            Ok(Cas::Ok) => return Ok(Retried::Settled),
            Ok(Cas::Conflict) => {}
            // Nothing was deleted, and it doesn't say whether there was anything to
            // delete: a store without conditional deletes answers this always.
            Err(error) if is_permanent(&error) => refusal = Some(error),
            Err(error) => return Err(error),
        }
    }
    // `Conflict` doesn't say whether the key is missing or holds something
    // else. Either settles it, except the same etag still being there.
    let (sealed, current) = backend.get_uncached(key).await?;
    let (current, deleted) = match (current, deleted) {
        (None, _) => return Ok(Retried::Settled),
        (Some(_), None) => return Ok(Retried::Owed),
        (Some(current), Some(deleted)) => (current, deleted),
    };
    if current == deleted.etag {
        return refusal.map_or(Ok(Retried::Owed), Err);
    }
    // Settling it unread would lose the delete if this is the rewritten entry
    // and this process hasn't loaded the new key yet.
    let is_rewrite = cipher.is_reseal_of_version(key, &sealed, deleted.etag).map_err(|e| {
        let message = format!("{key} can't be opened to tell whether it is the entry that was deleted");
        ErrorKind::Corrupt.context(e, message)
    })?;
    if !is_rewrite {
        // The records are read after the entry, and stored before it is rewritten:
        // a rewrite seen above is there.
        match lineage(backend, cipher, collection, name, (&sealed, &current), deleted).await? {
            Lineage::Rewritten => {}
            Lineage::Another => return Ok(Retried::Settled),
            Lineage::Unknown => return Ok(Retried::InDoubt),
        }
    }
    // On a conflict it is somebody else's by now, or gone: the next retry looks.
    Ok(match or_look_again(delete_marking(backend, key, &current).await)? {
        Cas::Ok => Retried::Settled,
        Cas::Conflict => Retried::Owed,
    })
}

/// Entries of one type under one prefix, each at its own key.
///
/// # Limits
///
/// What this crate keeps about an entry goes under longer keys than the entry's own, so
/// a name can fit and its history not. S3 takes keys of 1024 bytes, prefix included, and
/// the `files` engine paths of 4095, that of the bucket's directory included, with 255
/// between two `/`.
///
/// On the `files` engine no key can be a directory of another: with an entry at `a.json`,
/// one named `a.json/b` is refused. With a suffix such as `/.conf/config.json` there is
/// room for both, their creation times and deadlines included. Those of the second go to a
/// key with the hash of its name, where the `redb` engine finds them after a migration, but
/// S3 and R2 don't if the bucket is copied there.
///
/// MinIO takes both and stops listing the second, so everything that goes by listings
/// misses it. There, a name with a part before a `/` that ends in `.json`, or in the
/// suffix of the collection, can't be created, whether the other entry exists or not. The
/// same goes for a prefix with such a part, other than its first. The first one costs five
/// requests, to find out whether the store does that ([`Backend::hides_nested_keys`]); no
/// other name costs anything. An entry `par` can still be created where an earlier version
/// stored a `par.json/kid`, which it hides: [`Collection::find_hidden`] looks for those.
///
/// The clocks of the machines that write to a bucket have to agree to within the time
/// between the writes they date. [`Self::version_timestamp`],
/// [`crate::snapshot::ReadSnapshot`], [`crate::ttl`] and the ages of
/// [`crate::GcConfig`] go by them, and so does which delete counts as the last if two
/// ran at once and both were cut off. With the `s3` and `r2` drivers, a machine that is more
/// than five minutes off goes by the clock of the store.
#[derive(Debug, Clone)]
pub struct Collection {
    /// `Cow` rather than a plain `&'static str`: most collections (users,
    /// groups, ...) have a fixed prefix known at compile time, but a few are
    /// scoped per-call to some runtime value (e.g. "every permission grant
    /// under this one repo uid") — same CRUD/list shape either way, so both get
    /// to share it instead of the runtime-scoped ones reimplementing it by hand.
    pub prefix: Cow<'static, str>,
    /// Appended after `name` to form the full key — `.json` for a flat
    /// `{prefix}/{name}.json` layout, or something like
    /// `/.conf/config.json` for an entity whose object lives one level
    /// deeper than its own name (e.g. a repo's config, nested under the
    /// repo's own storage prefix rather than sitting flat next to it).
    pub suffix: &'static str,
    pub entropy: KeyEntropy,
    keeps_history: bool,
}

impl Collection {
    pub const fn new(prefix: &'static str) -> Self {
        Collection {
            prefix: Cow::Borrowed(prefix),
            suffix: ".json",
            entropy: KeyEntropy::None,
            keeps_history: true,
        }
    }

    pub const fn new_with_suffix(prefix: &'static str, suffix: &'static str) -> Self {
        Collection {
            prefix: Cow::Borrowed(prefix),
            suffix,
            entropy: KeyEntropy::None,
            keeps_history: true,
        }
    }

    pub fn new_owned(prefix: String) -> Self {
        Collection {
            prefix: Cow::Owned(prefix),
            suffix: ".json",
            entropy: KeyEntropy::None,
            keeps_history: true,
        }
    }

    /// Opt-in [`KeyEntropy::HashPrefix`] -- chainable at the same `const`
    /// definition site as [`Self::new`]: `Collection::new("...").with_hash_prefix(256)`.
    pub const fn with_hash_prefix(mut self, buckets: u32) -> Self {
        self.entropy = KeyEntropy::hash_prefix(buckets);
        self
    }

    /// Makes [`Self::put`], [`Self::update`] and [`crate::put_with_index`] write
    /// over values without archiving them and without recording when entries are
    /// created, which saves the requests [`Self::put`] lists. Chainable like
    /// [`Self::with_hash_prefix`]. For values rewritten all the time, such as
    /// counters, where every write would leave a version behind.
    ///
    /// A [`crate::snapshot::ReadSnapshot`] can then return a value newer than its
    /// moment. [`Self::delete`] still archives what it deletes, since
    /// [`Self::restore`] needs it, and versions already archived stay.
    ///
    /// It is a property of this handle, not of what is stored: every process
    /// writing to the collection has to use it.
    pub const fn without_history(mut self) -> Self {
        self.keeps_history = false;
        self
    }

    pub(crate) const fn keeps_history(&self) -> bool {
        self.keeps_history
    }

    /// This collection's object key for `name`.
    ///
    /// Fallible because `name` is caller-controlled and gets interpolated
    /// straight into the key: see `crate::naming::validate_segment` for
    /// what a name carrying a `/` (or a leading `.`) would otherwise do to
    /// the namespace it lands in.
    pub fn key(&self, name: &str) -> Result<String> {
        let mut buf = String::new();
        self.write_key(&mut buf, name)?;
        Ok(buf)
    }

    /// Same key [`Self::key`] builds, written directly into a caller-owned
    /// `buf` instead of allocating a fresh `String` -- `buf` is cleared
    /// first, so reusing the same `buf` across many calls (a hot loop doing
    /// several `get`/`put` calls against this one `Collection`) reuses its
    /// existing heap allocation instead of allocating anew each time.
    /// [`crate::Entity::write_key`] is the same for an entity type.
    ///
    /// `buf` is left cleared, not half-written, if `name` is rejected.
    pub fn write_key(&self, buf: &mut String, name: &str) -> Result<()> {
        buf.clear();
        validate_path(name, "entity name")?;
        buf.push_str(&self.prefix);
        buf.push('/');
        match self.entropy {
            KeyEntropy::None => {}
            KeyEntropy::HashPrefix { buckets } => {
                use std::fmt::Write;
                let bucket = crate::shard::shard_of_count(name, buckets);
                write!(buf, "{bucket:04x}/").expect("writing to a String never fails");
            }
        }
        buf.push_str(name);
        buf.push_str(self.suffix);
        Ok(())
    }

    /// Whether the key of `name` may be below that of another entry, see [`crate::nesting`].
    pub(crate) fn may_nest(&self, name: &str) -> bool {
        crate::nesting::may_nest(&self.prefix, name, self.suffix)
    }

    /// Namespace for `name`'s archived versions — parallel to (not nested
    /// inside) `name`'s own [`Self::key`], so it's independent of whatever
    /// `suffix` this collection uses for its main entries.
    ///
    /// Validates `name` in its own right rather than trusting that
    /// [`Self::key`] already did: this namespace is reached by several
    /// paths (`delete`, `restore`, the GC sweep) that don't all build the
    /// main key first.
    pub(crate) fn history_prefix(&self, name: &str) -> Result<String> {
        validate_path(name, "entity name")?;
        Ok(format!("{}/.history/{name}", self.prefix))
    }

    /// Reads `name`. `None` (not `T::default()`) is the "doesn't exist"
    /// signal — callers don't have to remember `get_json`'s etag-based
    /// convention themselves.
    pub async fn get<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<(Option<T>, Option<String>)> {
        let (value, etag) = get_json::<T>(backend, &self.key(name)?, cipher).await?;
        Ok((etag.is_some().then_some(value), etag))
    }

    /// Same read as [`Self::get`] but in `get_json`'s own raw convention:
    /// `T::default()` (not `None`) when `name` doesn't exist yet. For
    /// entities that were already written against that convention (a
    /// missing repo config *is* "defaults", not "absent") where switching
    /// to `Option` would ripple into every caller for no behavior change.
    pub async fn get_or_default<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<(T, Option<String>)> {
        get_json(backend, &self.key(name)?, cipher).await
    }

    /// Compare-and-swap write. `expected_etag = None` means "must not exist
    /// yet".
    ///
    /// The value it replaces is archived first, under the etag it had, and
    /// [`Self::get_version`] reads it back by that etag. That is what
    /// [`crate::snapshot::ReadSnapshot`] sees the past by. An overwrite so costs
    /// two more reads (the live value and its creation time) and two more writes
    /// (the archive and its time) than one [`Self::without_history`], and a
    /// creation one more write. Archived values stay until something prunes them:
    /// see [`crate::GcConfig::history_max_age`], off by default.
    ///
    /// # Errors
    ///
    /// Besides a failed write, when it would create an entry whose name is
    /// longer than 512 bytes. One already stored under such a name can still be
    /// read, overwritten, deleted and restored.
    ///
    /// [`ErrorKind::Refused`] when it would create one that the store may leave out of its
    /// listings, see the limits of [`Collection`]. One already stored can still be read,
    /// overwritten and deleted, but not restored.
    ///
    /// Also when the value to be replaced can't be archived, one that can't be
    /// decrypted among them: nothing was overwritten then.
    ///
    /// [`ErrorKind::Unconfirmed`] when an attempt got no answer, the next one found another
    /// value there, and it can't be told whether this one was stored in between. The history
    /// tells where the etags are the MD5 of the body, as on S3 and R2: `Ok` if this value
    /// was stored and replaced or deleted since, and `Conflict` if not. That takes one to
    /// three reads, only then. It can't tell [`Self::without_history`], with S3 encrypting by
    /// SSE-KMS or SSE-C, or if the entry is gone and no copy of this value was kept. A
    /// [`crate::run_update`] that overwrites this value as it lands keeps a copy that tells
    /// too, everywhere. One that had read it, and replaces it as the version it expects, archives
    /// it if its op is from [`Self::put_op`]. An [`UpdateOp::update`] doesn't, and is refused for that
    /// reason, but for the entries that [`crate::txn_update`] lists: **there it leaves no trace**, and
    /// this can end as a `Conflict`.
    ///
    /// A creation without an answer looks there too before it is sent again: if it had landed and somebody
    /// deleted the entry since, it is `Ok` and the entry stays deleted, and if the history can't be read it is
    /// [`ErrorKind::Unconfirmed`]. Where the history can't tell, as above or after
    /// [`Self::delete_without_archive`], **it is sent again and the entry is back**.
    pub async fn put<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        value: &T,
        expected_etag: Option<&str>,
    ) -> Result<Cas> {
        let key = self.key(name)?;
        if expected_etag.is_none() {
            ensure_creatable(backend, &key, name, "entity name").await?;
            if self.may_nest(name) && may_create(backend, &key).await? == Cas::Conflict {
                return Ok(Cas::Conflict);
            }
        }
        // Before the archive: a value that can't be stored replaces nothing.
        let sealed = cipher.seal(&key, &encode(&key, value)?, CompressionStrategy::None)?;
        if let Some(etag) = expected_etag
            && self.archive_replaced(backend, cipher, (name, &key), etag).await? == Cas::Conflict
        {
            return Ok(Cas::Conflict);
        }
        let written_at_ms = now_ms(backend).await;
        let cas = put_entry(backend, cipher, (self, name, &key), sealed, expected_etag).await?;
        if expected_etag.is_none() && cas == Cas::Ok {
            self.record_creation(backend, cipher, (name, &key), written_at_ms).await;
        }
        Ok(cas)
    }

    /// [`Self::put`] as one of the writes of a [`crate::run_update`] batch.
    ///
    /// Unlike an [`UpdateOp::update`] of the same key, which is refused, it keeps history as `put` does. The value it
    /// replaces is archived before the transaction commits, and a creation has its time recorded, at
    /// the same cost, unless the collection is [`Self::without_history`]. A `put` that got no answer
    /// so finds that its value was stored, also if this has replaced it since.
    ///
    /// As `put`, it writes no index and moves no deadline (see [`crate::ttl`]). The writes of an
    /// index go in the same batch, with [`crate::SecondaryIndex::put_op`] and
    /// [`crate::MultiIndex::put_op`].
    ///
    /// ```
    /// use s3db::{Backend, Cipher, Collection, run_update};
    ///
    /// const ACCOUNTS: Collection = Collection::new("accounts");
    ///
    /// /// `false`, with nothing written, if either has changed meanwhile.
    /// async fn transfer(backend: &dyn Backend, cipher: &Cipher, from: &str, to: &str) -> anyhow::Result<bool> {
    ///     let (payer, payer_etag) = ACCOUNTS.get_or_default::<i64>(backend, cipher, from).await?;
    ///     let (payee, payee_etag) = ACCOUNTS.get_or_default::<i64>(backend, cipher, to).await?;
    ///     let ops = vec![
    ///         ACCOUNTS.put_op(from, &(payer - 1), payer_etag.as_deref())?,
    ///         ACCOUNTS.put_op(to, &(payee + 1), payee_etag.as_deref())?,
    ///     ];
    ///     Ok(run_update(backend, cipher, ops).await?.is_committed())
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// When `name` isn't valid, when `value` can't be serialized, and when it would create an entry
    /// whose name is longer than 512 bytes. [`crate::run_update`] fails, with nothing written, if the
    /// value to be replaced can't be archived.
    pub fn put_op<T: Serialize>(&self, name: &str, value: &T, expected_etag: Option<&str>) -> Result<UpdateOp> {
        let key = self.key(name)?;
        if expected_etag.is_none() {
            // Without the read of `put`: one already stored under such a name is a conflict,
            // so there is nothing that this op could write.
            validate_new_name(name, "entity name")?;
        }
        UpdateOp::of_collection(self, name, key, value, expected_etag)
    }

    /// Archives the value `name`, at `key`, holds under `etag`, which the caller is about to
    /// write over. `Conflict` if it doesn't hold that version: there is nothing
    /// to write over then. Does nothing [`Self::without_history`].
    ///
    /// The write has to wait for this: [`crate::snapshot::ReadSnapshot::get`]
    /// falls back to the live value when no version was archived after its moment,
    /// so the new one must not be live before the old one is archived.
    pub(crate) async fn archive_replaced(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, key): (&str, &str),
        etag: &str,
    ) -> Result<Cas> {
        if !self.keeps_history {
            return Ok(Cas::Ok);
        }
        // Uncached: an older cached version would pass for a conflict.
        let (sealed, live_etag) = backend.get_uncached(key).await?;
        if live_etag.as_deref() != Some(etag) {
            return Ok(Cas::Conflict);
        }
        // As bytes, not through the caller's type: that is the new value's, and
        // the old one may not have its shape.
        let plaintext = cipher.open(key, &sealed).map_err(|e| {
            let message = format!(
                "{name} can't be decrypted, so no copy of it can be archived and it was not overwritten; \
                 a collection without_history overwrites it"
            );
            ErrorKind::Corrupt.context(e, message)
        })?;
        self.archive_version(backend, cipher, (name, key), etag, &plaintext)
            .await
            .with_context(|| format!("archiving {name} before overwriting it; it was not overwritten"))?;
        Ok(Cas::Ok)
    }

    /// [`Self::archive_replaced`] for a caller that has just read that version, `plain`, and
    /// whose write is conditional on it. `false` if [`Self::without_history`] nothing is archived.
    ///
    /// If what is archived under `etag` already can't be opened, as after a delete that never landed by
    /// somebody with another key, `plain` goes next to it: refusing, as a `put` does, would leave a
    /// restore that nobody could finish.
    pub(crate) async fn archive_read(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, key): (&str, &str),
        etag: &str,
        plain: &[u8],
    ) -> Result<bool> {
        if !self.keeps_history {
            return Ok(false);
        }
        let archived = match self.archive_version(backend, cipher, (name, key), etag, plain).await {
            Err(error) if is_corrupt(&error) => {
                tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't archive a version under its etag, archiving it next to that");
                let archived_at_ms = now_ms(backend).await;
                let created_at_ms = self.creation_of_live(backend, cipher, name).await?;
                let times = HistoryTimestamp {
                    format: RecordFormat::CURRENT,
                    archived_at_ms,
                    created_at_ms: created_at_ms.filter(|at| *at <= archived_at_ms),
                    first_seen_at_ms: None,
                    removed_by: None,
                    corrected_from_ms: None,
                };
                let live = Archived {
                    plain: plain.to_vec(),
                    times: Some(times),
                };
                self.archive_beside(backend, cipher, name, etag, 2, &live)
                    .await
                    .map(drop)
            }
            archived => archived,
        };
        archived.with_context(|| format!("archiving {name} before overwriting it; it was not overwritten"))?;
        Ok(true)
    }

    /// Records that `name`, whose key is `key`, was created at `at_ms`, now that it is
    /// stored. Does nothing [`Self::without_history`].
    ///
    /// Without it an entry created after a snapshot, and with no archived version
    /// to rule that out, would pass for one that already existed. `at_ms` is
    /// taken before the entry is written, so no version of it is older than that.
    /// Best-effort, since the entry is stored by now.
    pub(crate) async fn record_creation(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, key): (&str, &str),
        at_ms: u64,
    ) {
        if !self.keeps_history {
            return;
        }
        let recorded = async {
            let record = CreatedAt {
                format: RecordFormat::CURRENT,
                created_at_ms: at_ms,
                last_created_at_ms: None,
                keys: EntryKeys::only(key, &self.usual_key(name)),
                corrected_from_ms: None,
            };
            self.store_creation(backend, cipher, name, &record).await
        };
        if !matches!(recorded.await, Ok(Cas::Ok)) {
            self.record_created_at(backend, cipher, (name, key), at_ms).await;
        }
    }

    /// Records that `name`, which has a creation time already, was created again
    /// at `at_ms`, taken before the entry was written. Best-effort, as
    /// [`Self::record_creation`]: without this record `ReadSnapshot::get` takes
    /// the entry for the one before it.
    async fn record_created_at(&self, backend: &dyn Backend, cipher: &Cipher, (name, key): (&str, &str), at_ms: u64) {
        let usual_key = self.usual_key(name);
        let recorded = async {
            for attempt in 0..MAX_UPDATE_ATTEMPTS {
                let Found { at, sealed, etag } = self.find_creation(backend, name).await?;
                let (record, etag) = open_record::<CreatedAt>(&at.key, (sealed, etag), cipher)?;
                let is_later = at_ms > record.last();
                // Another collection with this prefix may have created its own entry of this name, elsewhere.
                if etag.is_none() || (!is_later && record.keys.has(key, &usual_key)) {
                    return Ok(());
                }
                let record = CreatedAt {
                    last_created_at_ms: if is_later {
                        Some(at_ms)
                    } else {
                        record.last_created_at_ms
                    },
                    keys: record.keys.and(&EntryKeys::only(key, &usual_key), &usual_key),
                    corrected_from_ms: record.corrected_from_ms.filter(|_| !is_later),
                    ..record
                };
                if or_look_again(at.put(backend, cipher, &record, etag.as_deref()).await)? == Cas::Ok {
                    return Ok(());
                }
                tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
            }
            crate::error::fail!(
                Conflict,
                "too many CAS conflicts on the creation time of {name} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
            )
        };
        if let Err(e) = recorded.await {
            tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(e.as_ref()), "couldn't record when an entry was created again");
        }
    }

    /// When the entry now at `name` was created, for the record of a version
    /// about to be archived. One that doesn't open, or that the store can't give, is
    /// as good as none: it must not keep the entry from being replaced.
    pub(crate) async fn creation_of_live(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<Option<u64>> {
        match self.readable_creation(backend, cipher, name).await {
            Ok((record, _)) => Ok(record.map(|record| record.last())),
            Err(error) if is_corrupt(&error) => {
                tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't read when an entry was created, taking it as unknown");
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// The creation times of `name`, `None` if they don't open, and where they are.
    async fn readable_creation<'a>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &'a str,
    ) -> Result<(Option<CreatedAt>, Found<'a>)> {
        let found = self.find_creation(backend, name).await?;
        let record = match cipher.open(&found.at.key, &found.sealed) {
            Ok(plain) => decode_readable(&found.at.key, &plain).map_err(|error| of_record(error, &found.at.key))?,
            Err(_) => None,
        };
        Ok((record, found))
    }

    /// Gives `name` the creation time `backed_up` has for it, before its entry is
    /// written over from that backup. `came_back_at` is now if there is no entry to
    /// write over: as in [`Self::restore`], a snapshot opened while it was gone
    /// must not see it.
    ///
    /// Before and not after, because a restore cut off in between finds the entry
    /// there next time and can't tell that it came back. Without a time in either
    /// place it stays unknown.
    pub(crate) async fn restore_creation(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        backed_up: Option<CreatedAt>,
        came_back_at: Option<u64>,
    ) -> Result<()> {
        let usual_key = self.usual_key(name);
        // Not those in the backup: that may be of a collection with another prefix or layout.
        let own_keys = self.entry_keys(name)?;
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            let (stored, found) = self.readable_creation(backend, cipher, name).await?;
            let Some(first) = backed_up.as_ref().or(stored.as_ref()) else {
                return Ok(());
            };
            // The bucket's own, not the backup's: when an entry was last created
            // is asked about snapshots of this bucket.
            let last = stored
                .as_ref()
                .unwrap_or(first)
                .last()
                .max(first.created_at_ms)
                .max(came_back_at.unwrap_or(0));
            let record = CreatedAt {
                format: RecordFormat::CURRENT,
                created_at_ms: first.created_at_ms,
                last_created_at_ms: (last > first.created_at_ms).then_some(last),
                corrected_from_ms: stored.as_ref().unwrap_or(first).mark_for(last),
                keys: match &stored {
                    Some(stored) => stored.keys.and(&own_keys, &usual_key),
                    None => own_keys.clone(),
                },
            };
            if stored.as_ref() == Some(&record) {
                return Ok(());
            }
            let written = match &found.etag {
                Some(etag) => found.at.put(backend, cipher, &record, Some(etag)).await,
                None => self.store_creation(backend, cipher, name, &record).await,
            };
            if or_look_again(written)? == Cas::Ok {
                return Ok(());
            }
            tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
        }
        crate::error::fail!(
            Conflict,
            "too many CAS conflicts on the creation time of {name} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
        )
    }

    /// What is recorded about the creation of `name`.
    pub(crate) async fn creation(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<Option<CreatedAt>> {
        let Found { at, sealed, etag } = self.find_creation_cached(backend, name).await?;
        let (record, etag) = open_record::<CreatedAt>(&at.key, (sealed, etag), cipher)?;
        Ok(etag.map(|_| record))
    }

    /// When `name` was last created, whether for the first time or after a
    /// delete. `None` as in [`Self::created_at`]. Uncached, or a snapshot would
    /// show an entry another process has created since it was opened.
    pub(crate) async fn last_created_at(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<Option<u64>> {
        let Found { at, sealed, etag } = self.find_creation(backend, name).await?;
        let (record, etag) = open_record::<CreatedAt>(&at.key, (sealed, etag), cipher)?;
        Ok(etag.map(|_| record.last()))
    }

    /// When `name` was first created, if known -- `None` if it was never recorded
    /// (created [`Self::without_history`], by a transaction other than with [`Self::put_op`], or with `put` or
    /// `update` before 0.8.0, or its record couldn't be written). Deleting the entry and creating it again doesn't
    /// change it.
    ///
    /// For that, its record under `<prefix>/.created/` outlives the entry:
    /// [`crate::gc::sweep`] doesn't remove it either, so every name ever created
    /// leaves one small object, and this still answers for a deleted entry.
    pub async fn created_at(&self, backend: &dyn Backend, cipher: &Cipher, name: &str) -> Result<Option<u64>> {
        let record = self.creation(backend, cipher, name).await?;
        Ok(record.map(|record| record.created_at_ms))
    }

    /// One archived version's key under `name`'s history namespace.
    ///
    /// `etag` is the one interpolated value here that comes from neither a
    /// caller nor this crate: it is whatever the backend answered with (an
    /// S3 `ETag` header, the local driver's counter), so it gets the same
    /// segment check every other name gets before landing in a key. A
    /// provider answering with a weak validator (`W/"abc"`) or anything
    /// else carrying a `/` would otherwise relocate the archive out of this
    /// collection's history namespace instead of failing.
    pub(crate) fn history_key(&self, name: &str, etag: &str) -> Result<String> {
        crate::naming::validate_segment(etag, "etag")?;
        Ok(format!("{}/{etag}.json", self.history_prefix(name)?))
    }

    /// Records when the `etag` version of `name` was archived, alongside
    /// the archive itself -- a companion object, not a field on the
    /// archive's own payload, so this stays entirely orthogonal to what `T`
    /// is (both [`Self::archive_replaced`] and
    /// [`Self::archive_for_delete`] can write one the same way).
    ///
    /// Written before the version is replaced or deleted, and an error keeps
    /// that from happening: [`crate::snapshot::ReadSnapshot`] would answer with
    /// the wrong version for want of this time. One no retry fixes is only
    /// logged: it would keep the entry from ever being replaced.
    ///
    /// `created_at_ms` is from [`Self::creation_of_live`].
    async fn archive_history_timestamp(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, key): (&str, &str),
        etag: &str,
        created_at_ms: Option<u64>,
    ) -> Result<()> {
        let archived_at_ms = now_ms(backend).await;
        let record = HistoryTimestamp {
            format: RecordFormat::CURRENT,
            archived_at_ms,
            // Later, it is that of another entry, created since this version
            // was read.
            created_at_ms: created_at_ms.filter(|at| *at <= archived_at_ms),
            first_seen_at_ms: None,
            removed_by: None,
            corrected_from_ms: None,
        };
        let written = match self.store_times(backend, cipher, (name, etag), &record, None).await {
            Ok(Cas::Ok) => Ok(()),
            Ok(Cas::Conflict) => self.redate_archive(backend, cipher, (name, key), etag).await,
            // There is one, damaged: it must not keep the entry from being replaced.
            Err(e) if is_corrupt(&e) => self.redate_archive(backend, cipher, (name, key), etag).await,
            Err(e) => Err(e),
        };
        self.dated(name, written)?;
        Ok(())
    }

    /// `None` instead of an error no retry fixes: see
    /// [`Self::archive_history_timestamp`].
    fn dated<R>(&self, name: &str, done: Result<R>) -> Result<Option<R>> {
        match done {
            Err(e) if is_permanent(&e) => {
                tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(e.as_ref()), "couldn't record when a version was archived");
                Ok(None)
            }
            done => done
                .map(Some)
                .with_context(|| format!("recording when this version of {name} was archived")),
        }
    }

    /// Archives `plain`, the value `name` holds at `key` under `etag`, with the current
    /// time as its [`Self::version_timestamp`].
    ///
    /// Nothing from here on works out the key: a transaction finished by its record has it,
    /// and only knows the prefix of the collection, see [`UpdateOp`].
    ///
    /// The value goes first: under a reused etag, the time would otherwise date
    /// the older value still archived there as if it were the live one.
    async fn archive_version(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, key): (&str, &str),
        etag: &str,
        plain: &[u8],
    ) -> Result<()> {
        let (stored, created_at_ms) = tokio::join!(
            self.store_version(backend, cipher, name, etag, plain),
            self.creation_of_live(backend, cipher, name),
        );
        if !stored? {
            self.displace_version(backend, cipher, name, etag, plain).await?;
        }
        self.archive_history_timestamp(backend, cipher, (name, key), etag, created_at_ms?)
            .await
    }

    /// The time recorded of a `version` of `name` and its record. One that doesn't
    /// open places nothing in time, so it is as good as none.
    async fn recorded_times(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        version: &str,
    ) -> Result<(Option<HistoryTimestamp>, Option<TimeRecord>)> {
        match self.stored_times(backend, cipher, name, version).await? {
            StoredTimes::Found { times, record } => Ok((Some(times), Some(record))),
            StoredTimes::Missing => Ok((None, None)),
            StoredTimes::Damaged { record, .. } => Ok((None, Some(record))),
            StoredTimes::NewerFormat(error) => Err(error),
        }
    }

    /// Moves the time recorded for the `etag` version up to now if it still is
    /// the live one: what recorded it was an attempt to replace it that didn't
    /// land, and since then the version has gone on living. Or it is what
    /// [`Self::displace_version`] left there.
    ///
    /// The order is what keeps the time from ending up later than the moment the
    /// version really went. It is taken before the version is seen alive, and
    /// written over the record read before that, which whoever did replace it
    /// has been through too. The creation time is read before as well, or it
    /// could be that of an entry created since.
    async fn redate_archive(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, key): (&str, &str),
        etag: &str,
    ) -> Result<()> {
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            let (stored, replaced) = self.recorded_times(backend, cipher, name, etag).await?;
            let created_at_ms = self.creation_of_live(backend, cipher, name).await?;
            let record = HistoryTimestamp {
                format: RecordFormat::CURRENT,
                archived_at_ms: now_ms(backend).await,
                // The oldest: an etag that depends only on the content comes back
                // whenever the same sealed bytes do, as those of equal values did
                // before 0.2.1 with encryption off.
                created_at_ms: stored
                    .as_ref()
                    .and_then(|stored| stored.created_at_ms)
                    .into_iter()
                    .chain(created_at_ms)
                    .min(),
                first_seen_at_ms: None,
                removed_by: None,
                corrected_from_ms: None,
            };
            if backend.get_uncached(key).await?.1.as_deref() != Some(etag)
                || stored.is_some_and(|stored| stored.archived_at_ms >= record.archived_at_ms)
            {
                return Ok(());
            }
            let stored = self
                .store_times(backend, cipher, (name, etag), &record, replaced.as_ref())
                .await?;
            if stored == Cas::Ok {
                return Ok(());
            }
            tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
        }
        crate::error::fail!(
            Conflict,
            "too many CAS conflicts on the time of version {etag} of {name} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
        )
    }

    /// Creates the `version` archive of `name`. `false` if it already exists
    /// with something other than `plain` in it; finding the same value there is
    /// what a repeated or concurrent call sees.
    ///
    /// Also with that value under a damaged version counter of the `files` engine: it is
    /// all there, and readable once that is repaired, so it keeps nobody from replacing
    /// the entry. It isn't stored again, since that takes deleting it first, when it may
    /// be the only copy left if another call has just deleted the entry.
    async fn store_version(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        version: &str,
        plain: &[u8],
    ) -> Result<bool> {
        let key = self.history_key(name, version)?;
        let sealed = cipher.seal(&key, plain, CompressionStrategy::None)?;
        let found = match or_look_again(backend.put_cas(&key, sealed, None).await) {
            Ok(Cas::Ok) => return Ok(true),
            Ok(Cas::Conflict) => backend.get_uncached(&key).await.map(|(existing, _)| existing),
            Err(error) => Err(error),
        };
        let (existing, damage) = match found {
            Ok(existing) => (existing, None),
            Err(error) if is_corrupt(&error) => (read_without_etag(backend, &key).await?, Some(error)),
            Err(error) => return Err(error),
        };
        let is_same = cipher.open(&key, &existing).is_ok_and(|existing| existing == plain);
        if let Some(error) = damage.filter(|_| is_same) {
            tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "a version is archived already, but can't be read until its version counter is repaired");
        }
        Ok(is_same)
    }

    /// Makes `etag`'s archive hold `plain`, moving what it holds now to
    /// `{etag}.2` or the first free number after it.
    ///
    /// Up to 0.6.3 the `local` engines numbered every entry from 1, so one
    /// created again after a delete was stored under an etag its predecessor is
    /// already archived by. The etag has to go to the live value:
    /// [`Self::restore`], [`Self::retry_pending_purge`] and
    /// [`Self::get_version`]'s callers all know it by that.
    ///
    /// The older value is copied, with its timestamp, before it is written over,
    /// so a run that dies halfway is finished by the next. The timestamp goes
    /// first, replaced with [`HistoryTimestamp::UNKNOWN`]: next to the live value
    /// the next run would take it for that one's, creation time included.
    async fn displace_version(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        etag: &str,
        plain: &[u8],
    ) -> Result<()> {
        let key = self.history_key(name, etag)?;
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            // Before the value: a concurrent call replaces that one first, so with
            // the older value still there this can't be the time of the live one.
            let recorded = self.recorded_times(backend, cipher, name, etag).await;
            let (times, times_record) = self.dated(name, recorded)?.unzip();
            let (times, times_record) = (times.flatten(), times_record.flatten());
            let (sealed, archive_etag) = backend.get_uncached(&key).await?;
            if archive_etag.is_some() {
                let older = cipher.open(&key, &sealed).map_err(|e| {
                    let message = format!(
                        "{key} already holds an archived version that can't be opened; it was not written over"
                    );
                    ErrorKind::Corrupt.context(e, message)
                })?;
                if older == plain {
                    return Ok(()); // a concurrent call got here first
                }
                let older = Archived { plain: older, times };
                self.archive_beside(backend, cipher, name, etag, 2, &older).await?;
                if older.times.is_some_and(|times| times != HistoryTimestamp::UNKNOWN) {
                    let unknown = &HistoryTimestamp::UNKNOWN;
                    let cleared = self
                        .store_times(backend, cipher, (name, etag), unknown, times_record.as_ref())
                        .await;
                    if self.dated(name, cleared)? == Some(Cas::Conflict) {
                        continue; // a concurrent call changed it, and maybe the value
                    }
                }
            }
            let resealed = cipher.seal(&key, plain, CompressionStrategy::None)?;
            if or_look_again(backend.put_cas(&key, resealed, archive_etag.as_deref()).await)? == Cas::Ok {
                return Ok(());
            }
            tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
        }
        crate::error::fail!(
            Conflict,
            "too many CAS conflicts on {key} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
        )
    }

    /// Archives a value under the first of `{etag}`, `{etag}.2`, `{etag}.3`, ...
    /// (from number `first` on) that is free or already holds that very value,
    /// and returns which one. Nothing is ever written over, and repeating the
    /// call ends at the same version.
    pub(crate) async fn archive_beside(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        etag: &str,
        first: u32,
        archived: &Archived,
    ) -> Result<String> {
        for number in first..=MAX_VALUES_PER_ETAG {
            let version = if number == 1 {
                etag.to_string()
            } else {
                format!("{etag}.{number}")
            };
            if !self
                .store_version(backend, cipher, name, &version, &archived.plain)
                .await?
            {
                continue;
            }
            if let Some(record) = &archived.times {
                self.keep_times(backend, cipher, name, &version, record).await?;
            }
            return Ok(version);
        }
        crate::error::fail!(
            Conflict,
            "{name}: its history already holds {MAX_VALUES_PER_ETAG} different values under etag {etag}"
        )
    }

    /// Stores `record` as the times of `version` unless it has some already: they
    /// are the same ones, kept by an earlier attempt. What a sweep wrote there
    /// after finding the version still without them gives way. So does a damaged
    /// record, which would keep every sweep from ever pruning the version.
    async fn keep_times(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        version: &str,
        record: &HistoryTimestamp,
    ) -> Result<()> {
        // Whoever was removing the one it is a copy of isn't removing this one.
        let record = &HistoryTimestamp {
            removed_by: None,
            ..record.clone()
        };
        let mut replaced = None;
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            let kept = self
                .store_times(backend, cipher, (name, version), record, replaced.as_ref())
                .await;
            match kept {
                Ok(Cas::Ok) => return Ok(()),
                Ok(Cas::Conflict) => {}
                // One that the store has and can't give, read as such below.
                Err(error) if is_corrupt(&error) => {}
                Err(error) => return Err(error),
            }
            replaced = match self.stored_times(backend, cipher, name, version).await? {
                StoredTimes::Found { times, .. } if times.first_seen_at_ms.is_none() || times == *record => {
                    return Ok(());
                }
                StoredTimes::Found { record: found, .. } => Some(found),
                StoredTimes::Missing => None,
                StoredTimes::Damaged { error, record: found } => {
                    self.warn_undated(name, &error);
                    Some(found)
                }
                StoredTimes::NewerFormat(error) => return Err(error),
            };
            tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
        }
        crate::error::fail!(
            Conflict,
            "too many CAS conflicts on the time of version {version} of {name} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
        )
    }

    /// When the `etag` version of `name` was archived, if that's known --
    /// `None` if no companion timestamp was ever written or the version itself
    /// doesn't exist, also once [`crate::gc::sweep`] has noted when it found the
    /// version like that. For a version that is still live, the last attempt to
    /// replace or delete it. [`crate::snapshot::ReadSnapshot`] uses this to find the
    /// version that was live as of a given moment.
    ///
    /// Also `None`, with a warning in the log, if the timestamp can't be read: damaged,
    /// sealed under another key or written by a newer version of this crate.
    /// [`crate::gc::sweep`] tells how many there are.
    pub async fn version_timestamp(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        etag: &str,
    ) -> Result<Option<u64>> {
        let found = StoredTimes::open(self.find_times_cached(backend, name, etag).await?, cipher);
        Ok(match self.readable_times(backend, cipher, (name, etag), found).await? {
            StoredTimes::Found { times, .. } => times.first_seen_at_ms.is_none().then_some(times.archived_at_ms),
            StoredTimes::Missing => None,
            StoredTimes::Damaged { error, .. } | StoredTimes::NewerFormat(error) => {
                self.warn_undated(name, &error);
                None
            }
        })
    }

    /// The times of the `etag` version of `name`, for deciding by them which version
    /// to show or to bring back. Uncached: a failed attempt to replace a version leaves
    /// an earlier time than the real one, which another process moves once it does
    /// replace it.
    ///
    /// A damaged record is as good as none, as in [`Self::recorded_times`].
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Config`] for a record of a later format. It does place the version
    /// in time, so going on without it could give the wrong one, and a version of this
    /// crate that reads it is all it takes.
    pub(crate) async fn version_times(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        etag: &str,
    ) -> Result<Option<HistoryTimestamp>> {
        match self.stored_times(backend, cipher, name, etag).await? {
            StoredTimes::Found { times, .. } => Ok(Some(times)),
            StoredTimes::Missing => Ok(None),
            StoredTimes::Damaged { error, .. } => {
                self.warn_undated(name, &error);
                Ok(None)
            }
            StoredTimes::NewerFormat(error) => Err(error),
        }
    }

    pub(crate) fn warn_undated(&self, name: &str, error: &anyhow::Error) {
        tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't read when a version was archived, taking it as unknown");
    }

    /// The times of the `etag` version of `name` as they are in the bucket now. An
    /// error is one of the backend: a record it did return is never one.
    pub(crate) async fn stored_times(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        etag: &str,
    ) -> Result<StoredTimes> {
        let found = StoredTimes::open(self.find_times(backend, name, etag).await?, cipher);
        self.readable_times(backend, cipher, (name, etag), found).await
    }

    /// Soft-delete: archives whatever value currently lives at `name` (so
    /// [`Self::restore`] has something to bring back), writes a `Pending`
    /// tombstone recording that archive's etag, then deletes exactly that
    /// generation of the real object -- marking the tombstone `Purged` only
    /// once that underlying delete actually confirms. An update that lands in
    /// between is archived and deleted in turn, never discarded unarchived.
    ///
    /// Deleting a name that is already gone keeps the `restore_etag` its
    /// tombstone has, so a repeated call stays restorable.
    ///
    /// The tombstones of earlier deletes of the name go, except those that a newer version
    /// of s3db wrote. This one is the last all the same.
    ///
    /// What was [queued](crate::SpooledBackend::enqueue) before for the entry is dropped, by whichever process that shares
    /// the spool directory, and no copy of it is kept: an entry that was only queued can't be restored.
    ///
    /// `Ok` means the entry is gone. [`PurgeState::Pending`] means that its
    /// tombstone, this call's or an earlier one's, couldn't be marked `Purged`:
    /// a second call, [`Self::retry_pending_purge`] or [`crate::gc::sweep`]
    /// finishes it.
    ///
    /// # Errors
    ///
    /// When the entry can't be read, can't be decrypted or can't be archived,
    /// or when the tombstone can't be written: nothing was deleted then. Also
    /// when other writers keep winning the race, or when the backend refuses
    /// the delete in a way no retry fixes -- one whose
    /// [`Backend::delete_cas`] always refuses among them. Such a refusal leaves the entry as it was and its tombstone `Pending`, so
    /// [`crate::key_rotation::reencrypt`] skips the entry until the delete is
    /// settled: by [`Self::restore`], by writing a new value, or by
    /// [`crate::gc::sweep`] once the backend can delete.
    ///
    /// Also when the delete isn't confirmed. The entry may or may not still be
    /// there, and its tombstone stays `Pending`: the delete is owed, and a
    /// second call, [`Self::retry_pending_purge`] or [`crate::gc::sweep`]
    /// settles it.
    ///
    /// The same if there is another value by the time that this finds out, with [`ErrorKind::Unconfirmed`]: the delete
    /// may have been carried out, and the entry created again since. That value is kept. A second call would
    /// delete it, [`crate::gc::sweep`] doesn't.
    ///
    /// [`ErrorKind::Unconfirmed`] too if the entry isn't there, and what is queued for it couldn't be dropped because the
    /// disk of the spool fails or its counter is damaged: it could still be created.
    ///
    /// An entry that doesn't decrypt is refused because it may only be sealed
    /// under another key. [`Self::delete_without_archive`] removes it anyway.
    pub async fn delete(&self, backend: &dyn Backend, cipher: &Cipher, name: &str) -> Result<PurgeState> {
        self.delete_with(backend, cipher, name, Archive::Required).await
    }

    /// Deletes `name` **for good**: no copy is kept, so [`Self::restore`] can't
    /// bring it back. This is what removes an entry [`Self::delete`] refuses
    /// because it can't be decrypted -- damaged, or sealed under a key that is
    /// lost. Its tombstone records the delete, with nothing to restore.
    ///
    /// That is about the value it deletes. The ones [`Self::put`] and
    /// [`Self::update`] had replaced before stay archived: remove them with
    /// [`Self::list_versions`] and [`Self::forget_history_version`].
    ///
    /// # Errors
    ///
    /// As [`Self::delete`], and also when the backend doesn't confirm the
    /// delete: the entry may still be there, and since no sweep can finish this
    /// one, call it again.
    pub async fn delete_without_archive(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<PurgeState> {
        self.delete_with(backend, cipher, name, Archive::Skip).await
    }

    async fn delete_with(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        archive: Archive,
    ) -> Result<PurgeState> {
        let key = self.key(name)?;
        let mut in_doubt = None;
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            // A real, hard error here (not `Ok((_, None))`, which is `get`'s own
            // documented "doesn't exist" sentinel) must not be treated the same
            // as "nothing to archive": a network blip would settle a tombstone
            // for an entry that is still there.
            // Uncached, or an entry another process has created since it was
            // last looked for would be reported as deleted and stay there.
            let (read, queued) = before_removing_key(Look::ForAny, backend.get_uncached(&key)).await;
            let (sealed, etag) = read.with_context(|| {
                format!("reading {name} before deleting it -- refusing to delete without a confirmed read")
            })?;
            let Some(etag) = etag else {
                let state = self.settle_absent(backend, cipher, name).await?;
                // Last, or a delete that fails would lose it.
                if queued.drop_all(backend).await? == Cas::Ok {
                    return Ok(state);
                }
                tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
                continue;
            };
            if let Some(error) = in_doubt {
                return Err(anyhow::Error::context(
                    error,
                    format!("deleting {name}, which there is another value of: it was kept"),
                ));
            }
            let attempt_outcome = match archive {
                Archive::Required => self.purge_soft(backend, cipher, name, &sealed, &etag).await?,
                Archive::Skip => self.purge_recorded(backend, cipher, name, &etag, None).await?,
            };
            match attempt_outcome {
                SoftPurge::Confirmed(state) => return Ok(state),
                SoftPurge::Unconfirmed(e) => return Err(e.context(format!("deleting {name}"))),
                // Done if it is still gone, whoever deleted it.
                SoftPurge::InDoubt(e) => in_doubt = Some(e),
                SoftPurge::Raced => {
                    tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
                }
            }
        }
        crate::error::fail!(
            Conflict,
            "delete: too many CAS conflicts on {key} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
        )
    }

    /// One attempt at soft-deleting the generation of `name` that `sealed` and
    /// `etag` were just read from: archive, `Pending` tombstone, conditional
    /// delete, `Purged` tombstone.
    pub(crate) async fn purge_soft(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        sealed: &[u8],
        etag: &str,
    ) -> Result<SoftPurge> {
        self.archive_for_delete(backend, cipher, name, sealed, etag).await?;
        self.purge_recorded(backend, cipher, name, etag, Some(etag.to_string()))
            .await
    }

    /// The part of [`Self::purge_soft`] after the archive: a tombstone naming
    /// `restore_etag`, then the delete.
    async fn purge_recorded(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        etag: &str,
        restore_etag: Option<String>,
    ) -> Result<SoftPurge> {
        let key = self.key(name)?;
        // Only their keys: a tombstone that doesn't open is no reason to keep the
        // entry, and may well be sealed under the same lost key.
        let (earlier, last) = tombstones::list(backend, self, name).await?;
        // Asked again now that they are listed. Were this generation already
        // gone, one of them could be a later delete's, and this one's would come
        // after it naming an older value.
        backend.evict(&key);
        let read_at_ms = now_ms(backend).await;
        if backend.get(&key).await?.1.as_deref() != Some(etag) {
            return Ok(SoftPurge::Raced);
        }
        let pending = Tombstone {
            format: RecordFormat::CURRENT,
            deleted_at_ms: now_ms(backend).await,
            purge_state: PurgeState::Pending,
            restore_etag,
            read_at_ms,
            ..Tombstone::default()
        };
        let (tombstone_key, pending) = tombstones::file_after(backend, cipher, self, name, pending, last).await?;
        // And again now that the tombstone is stored. `reencrypt` looks for
        // tombstones after its last write, so it sees this one unless the entry
        // was rewritten before this read. Then the delete below can't land, and
        // were its answer lost, only the nonce of the rewritten entry would
        // connect it with the tombstone, which a sweep of v0.7.1 or older
        // ignores. A failed read decides nothing: the delete does.
        //
        // It is also what makes this tombstone count. One stored after its entry
        // was replaced may be later than that of a delete of the newer value.
        let looked = backend.get_uncached(&key).await;
        if let Ok((_, live)) = &looked
            && live.as_deref() != Some(etag)
        {
            return Ok(SoftPurge::Raced);
        }

        let deleted = delete_marking(backend, &key, etag).await;
        // The entry was there after its tombstone was stored, so this delete is
        // later than all of those listed. Whether or not it landed, `restore` is
        // to undo this one, and with no other left there is one object per name.
        if !earlier.is_empty() && (looked.is_ok() || matches!(deleted, Ok(Cas::Ok))) {
            tombstones::remove_replaced(backend, cipher, &earlier).await;
        }
        match deleted {
            Ok(Cas::Ok) => {}
            Ok(Cas::Conflict) => return Ok(SoftPurge::Raced),
            Err(e) if is_version_gone(&e) => return Ok(SoftPurge::InDoubt(e)),
            Err(e) => return Ok(SoftPurge::Unconfirmed(e)),
        }
        // The entry is gone, so failing to settle its tombstone is not an error.
        let settled = self
            .settle_tombstone(backend, cipher, name, &tombstone_key, pending)
            .await;
        Ok(SoftPurge::Confirmed(settled.unwrap_or(PurgeState::Pending)))
    }

    /// Marks the tombstone `pending` that this call wrote at `tombstone_key` as
    /// `Purged`, and returns the state of the last one there is afterwards.
    async fn settle_tombstone(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        tombstone_key: &str,
        pending: Tombstone,
    ) -> Result<PurgeState> {
        // `put_json` doesn't return the etag it wrote, so it has to be read
        // back -- and by then a restore may have removed the tombstone, or
        // `reencrypt` made it be for another version.
        let (stored, etag) = get_cached_record::<Tombstone>(backend, tombstone_key, cipher).await?;
        if etag.is_none() || stored != pending {
            return self.owed_purge(backend, cipher, name).await;
        }
        let purged = Tombstone {
            purge_state: PurgeState::Purged,
            ..pending
        };
        match or_look_again(put_json(backend, tombstone_key, &purged, etag.as_deref(), cipher).await)? {
            Cas::Ok => Ok(PurgeState::Purged),
            Cas::Conflict => self.owed_purge(backend, cipher, name).await,
        }
    }

    /// The state of `name`'s last tombstone. Without one no delete is owed: a
    /// restore or a sweep removed it.
    async fn owed_purge(&self, backend: &dyn Backend, cipher: &Cipher, name: &str) -> Result<PurgeState> {
        let filings = tombstones::load(backend, cipher, self, name).await?;
        Ok(filings
            .current()
            .map_or(PurgeState::Purged, |(_, tombstone)| tombstone.purge_state))
    }

    /// Settles the tombstone of a [`Self::purge_soft`] of `etag` that deleted
    /// nothing and is not to be finished later. It stays as the one of a deleted
    /// entry created again does, until [`crate::gc::sweep`] ages it out: another
    /// call may be deleting the same version, and what it stored looks the same.
    pub(crate) async fn withdraw_owed_delete(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        etag: &str,
    ) -> Result<()> {
        let filings = tombstones::load(backend, cipher, self, name).await?;
        for filed in filings.iter().filter(|filed| filed.is_pending()) {
            let Ok(tombstone) = &filed.record else { continue };
            if tombstone.restore_etag.as_deref() != Some(etag) {
                continue;
            }
            let settled = Tombstone {
                purge_state: PurgeState::Purged,
                ..tombstone.clone()
            };
            // On a conflict it is settled or gone, or for another version by now,
            // and that one is owed.
            let _ = put_json(backend, &filed.key, &settled, filed.etag(), cipher).await?;
        }
        Ok(())
    }

    /// The half of [`Self::delete`] for a name with nothing stored: an
    /// existing tombstone keeps its `restore_etag`, since the archive it names
    /// is the only way back to the value an earlier call deleted.
    async fn settle_absent(&self, backend: &dyn Backend, cipher: &Cipher, name: &str) -> Result<PurgeState> {
        let filings = tombstones::load(backend, cipher, self, name).await?;
        let Some((_, tombstone)) = filings.current() else {
            let purged = Tombstone {
                deleted_at_ms: now_ms(backend).await,
                purge_state: PurgeState::Purged,
                ..Tombstone::default()
            };
            // If somebody has created and deleted the entry since, theirs counts:
            // this one names no version and has not seen it.
            tombstones::file_after(backend, cipher, self, name, purged, 0).await?;
            return Ok(PurgeState::Purged);
        };
        if tombstone.purge_state == PurgeState::Purged || self.retry_pending_purge(backend, cipher, name).await? {
            return Ok(PurgeState::Purged);
        }
        self.owed_purge(backend, cipher, name).await
    }

    /// Re-encrypts `name`'s current sealed bytes under its own
    /// `.history/{etag}.json` key (new AAD, since AAD binds to the exact S3
    /// key) -- the exact archive [`Self::restore`] later reads back by way of
    /// the tombstone's `restore_etag`. An error is the caller's cue to delete
    /// nothing: the live entry is the only copy there is.
    async fn archive_for_delete(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        sealed: &[u8],
        etag: &str,
    ) -> Result<()> {
        let key = self.key(name)?;
        let plaintext = cipher.open(&key, sealed).map_err(|e| {
            let message = format!(
                "{name} can't be decrypted, so no copy of it can be kept and it was not deleted; \
                 delete_without_archive removes it for good"
            );
            ErrorKind::Corrupt.context(e, message)
        })?;
        self.archive_version(backend, cipher, (name, &key), etag, &plaintext)
            .await
            .with_context(|| format!("archiving {name} before deleting it; it was not deleted"))
    }

    /// Undoes the last [`Self::delete`]: re-writes `name` from the archived version
    /// its tombstone points at, then removes the tombstone. In that order
    /// deliberately -- the tombstone hides nothing, it is only the way back to
    /// that version, so losing it first could lose the entry with it. That takes no
    /// conditional delete.
    ///
    /// If a newer version of s3db wrote the tombstone of an earlier delete, that one stays,
    /// and so does the last, as [`PurgeState::Purged`]: without it, the other would pass for
    /// the last, which this version can't read. [`Self::list_tombstones`] still has the name
    /// then, as it has that of an entry deleted and created again.
    ///
    /// The entry comes back byte for byte: `T` only has to be able to read it,
    /// and fields it doesn't have are kept.
    ///
    /// # Errors
    ///
    /// When `name` holds a value other than the deleted one: it was created
    /// again since, and writing over it would lose that value. Nothing changes
    /// then. Delete or move the new one first, or read the old one with
    /// [`Self::get_version`]. Also when there is nothing to restore, or the
    /// archived version can't be read as a `T`. One that nests 256 arrays or maps
    /// or more can't, until [`crate::migrate::migrate_history`] flattens it.
    ///
    /// Also when the backend doesn't confirm that the tombstone is gone, or a newer version
    /// of s3db writes the last one meanwhile. The entry is back by then; calling this again
    /// removes what is left, which in the second case takes that version.
    pub async fn restore<T: Serialize + DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<()> {
        let filings = tombstones::load(backend, cipher, self, name).await?;
        let replaced = filings
            .current()
            .and_then(|(last, tombstone)| Deleted::of(last, tombstone))
            .ok_or_else(|| {
                ErrorKind::NotFound.tag(anyhow::anyhow!("nothing to restore: no archived version for this name"))
            })?;
        let history_key = self.history_key(name, replaced.etag)?;
        let (sealed, archived) = backend.get_uncached(&history_key).await?;
        archived.ok_or_else(|| ErrorKind::NotFound.tag(anyhow::anyhow!("archived version vanished mid-restore")))?;
        let deleted = cipher
            .open(&history_key, &sealed)
            .map_err(|e| ErrorKind::Corrupt.context(e, format!("couldn't open {history_key}")))?;
        decode::<T>(&history_key, &deleted)?;
        self.write_restored(backend, cipher, name, &deleted, replaced).await?;
        // Only the tombstones read above: the entry may have been deleted again
        // since, and that delete can only be undone through its own.
        filings.undo(backend, cipher, |_| true).await.with_context(|| {
            format!("{name} was restored, but its tombstone is still there; restoring it again removes that")
        })
    }

    /// Writes `deleted` back to `name` unless someone else's value is there.
    /// `replaced` is the version the delete was for.
    async fn write_restored(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        deleted: &[u8],
        replaced: Deleted<'_>,
    ) -> Result<()> {
        let deleted_etag = replaced.etag;
        let key = self.key(name)?;
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            let (sealed, live_etag) = backend.get_uncached(&key).await?;
            // The deleted version itself means that the delete never landed
            // (see [`PurgeState::Pending`]). It is written again even so: a
            // purge of it may still be under way, and only a new etag stops it.
            // So is the same value under another etag. An earlier call may have
            // left it, but so may `reencrypt`, which makes the tombstone name it.
            // And so is what a migration made of it, or several of either, which
            // the next sweep would delete.
            if let Some(live) = live_etag.as_deref().filter(|live| *live != deleted_etag)
                && !cipher.open(&key, &sealed).is_ok_and(|value| value == deleted)
                && !cipher
                    .is_reseal_of_version(&key, &sealed, deleted_etag)
                    .unwrap_or(false)
            {
                match lineage(backend, cipher, self, name, (&sealed, live), replaced).await? {
                    Lineage::Rewritten => {}
                    Lineage::Another => crate::error::fail!(
                        Conflict,
                        "restore: {name} holds a different value, written after the delete; it was left as it is"
                    ),
                    Lineage::Unknown => crate::error::fail!(
                        Conflict,
                        "restore: {name} holds a different value, and nothing tells any more whether it was written \
                         after the delete; it was left as it is"
                    ),
                }
            }
            // A conflict is one stored since the read above, to be judged like any other.
            if live_etag.is_none() && self.may_nest(name) && may_create(backend, &key).await? == Cas::Conflict {
                continue;
            }
            let resealed = cipher.seal(&key, deleted, CompressionStrategy::None)?;
            let written_at_ms = now_ms(backend).await;
            if backend.put_cas(&key, resealed, live_etag.as_deref()).await? == Cas::Ok {
                if live_etag.is_none() {
                    self.record_created_at(backend, cipher, (name, &key), written_at_ms)
                        .await;
                }
                return Ok(());
            }
            tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
        }
        crate::error::fail!(
            Conflict,
            "restore: too many CAS conflicts writing {name} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
        )
    }

    /// The tombstone of every name deleted, sorted by name: that of its last delete,
    /// if there are several. A separate scan
    /// from [`Self::list_names`] on purpose: tombstones live under
    /// `.deleted/`, a namespace `list_names` explicitly excludes. Costs one listing
    /// and a read for each.
    ///
    /// # Errors
    ///
    /// When the listing fails or any tombstone can't be read: the first such
    /// failure, after every one of them was tried and logged. The error says the name
    /// it is of, which takes a listing of the creation times, and one of the whole
    /// history if it isn't there. An entry deleted with [`Self::delete_without_archive`]
    /// may have left neither: then it only says the key.
    ///
    /// [`ErrorKind::Refused`], never a part of the list, if it takes more than
    /// [`Backend::max_list_bytes`], as do the tombstones of one name, damaged ones
    /// included. A [`crate::gc::sweep`] goes over any number of names all the same.
    pub async fn list_tombstones(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<Vec<(String, Tombstone)>> {
        let mut out = Vec::new();
        let mut first_failure = None;
        let mut gathered = Gathered::new(backend, "the tombstones of a collection");
        let mut names = [None, None];
        for listed in tombstones::list_by_name(backend, self).await? {
            let found = async {
                let mut filings = listed.load(backend, cipher).await?;
                self.name_unreadable(backend, cipher, &mut filings, &mut names).await;
                // A later one may have been stored after the listing.
                if filings.is_changing
                    && let Some(name) = filings.name().map(str::to_string)
                {
                    filings = tombstones::load_any(backend, cipher, self, &name).await?;
                }
                filings.readable()
            };
            match found.await {
                Ok(filings) => {
                    // With a failure there is no list to give.
                    if first_failure.is_none()
                        && let (Some(name), Some((_, tombstone))) = (filings.name(), filings.current())
                    {
                        let etag = tombstone.restore_etag.as_ref().map_or(0, String::len);
                        gathered.take_bytes((size_of::<(String, Tombstone)>() + name.len() + etag) as u64)?;
                        out.push((name.to_string(), tombstone.clone()));
                    }
                }
                Err(error) => {
                    self.warn_unreadable_tombstone(&error);
                    first_failure.get_or_insert(error);
                    out.clear();
                }
            }
        }
        out.sort_by(|(a, _), (b, _)| a.cmp(b));
        first_failure.map_or(Ok(out), Err)
    }

    /// Says whose the tombstones in `filings` are if none can be read, and so none tells: by
    /// the names that were created here or have an archived version. That is nearly
    /// every one ever deleted, the rest being known only by the key of its tombstone.
    /// `names` keeps both lists for the next call, and the history is only listed for those
    /// the creation times don't have.
    async fn name_unreadable(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        filings: &mut Filings,
        names: &mut [Option<tombstones::Names>; 2],
    ) {
        for (by_creation, names) in [true, false].into_iter().zip(names) {
            if filings.name().is_some() {
                return;
            }
            if names.is_none() {
                let found = if by_creation {
                    record_keys::names(backend, cipher, &self.created_prefix())
                        .await
                        .map(|names| names.known)
                } else {
                    self.list_history_names(backend).await
                };
                // It only makes an error say more, so failing here is none.
                *names = Some(tombstones::by_hash(found.unwrap_or_default()));
            }
            if let Some(names) = names {
                filings.find_name(names);
            }
        }
    }

    /// The error says whose it is, and only goes out at debug level.
    pub(crate) fn warn_unreadable_tombstone(&self, error: &anyhow::Error) {
        tracing::warn!(target: "s3db::collection", collection = %self.prefix, cause = %crate::redact::cause(error.as_ref()), "couldn't read a tombstone, skipping it");
    }

    /// Retries the underlying delete for a [`PurgeState::Pending`]
    /// tombstone -- the same second half [`Self::delete`] itself runs, for
    /// a maintenance sweep to call later instead of the caller who
    /// originally deleted `name` being the only one who ever gets to try
    /// again. Returns `true` if `name`'s tombstone is `Purged` by the time
    /// this returns (already was, or just became so).
    ///
    /// Only ever deletes the generation the tombstone recorded, by its
    /// `restore_etag`, or what [`crate::key_rotation::reencrypt`] or
    /// [`crate::migrate::migrate_entries`] rewrote it as: `Pending` also covers a
    /// delete that landed but wasn't confirmed, and `name` may have been created
    /// again since. A tombstone
    /// with no `restore_etag` can't tell the two apart, so it stays `Pending`
    /// for as long as something lives at `name`; calling [`Self::delete`]
    /// again is what removes that. It also stays `Pending`, with a warning in
    /// the log, while what lives there can't be opened with `cipher`, and if
    /// nothing tells whether that is the deleted entry: see
    /// [`crate::GcReport::tombstones_in_doubt`].
    pub async fn retry_pending_purge(&self, backend: &dyn Backend, cipher: &Cipher, name: &str) -> Result<bool> {
        let filings = tombstones::load(backend, cipher, self, name).await?;
        let mut is_settled = false;
        // The last first, so those that wait for it come after.
        for filed in filings.iter() {
            if !is_settled && filings.has_to_wait(filed) {
                continue;
            }
            let settled = !filed.is_pending()
                || matches!(
                    self.retry_purge(backend, cipher, name, &filings, filed).await?,
                    Retried::Settled | Retried::SettledElsewhere
                );
            if filings.current().is_some_and(|(current, _)| current.key == filed.key) {
                is_settled = settled;
            }
        }
        Ok(is_settled)
    }

    /// [`Self::retry_pending_purge`] for `filed` alone, a `Pending` one of
    /// `filings`.
    pub(crate) async fn retry_purge(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        filings: &Filings,
        filed: &Filed,
    ) -> Result<Retried, Unsettled> {
        let Ok(tombstone) = &filed.record else {
            return Ok(Retried::Owed);
        };
        // A failure here is one more attempt that didn't confirm, not a
        // reason to stop the sweep before the other tombstones.
        let purged = async {
            if let Some(etag) = &tombstone.restore_etag {
                // Archived by the attempt that failed, and live until now.
                let key = self.key(name)?;
                self.dated(name, self.redate_archive(backend, cipher, (name, &key), etag).await)?;
            }
            purge_generation(backend, cipher, self, name, (filed, tombstone)).await
        };
        let retried = match purged.await {
            Ok(retried) => retried,
            Err(e) => {
                tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(e.as_ref()), "couldn't retry a pending purge");
                match unreadable_record(&e) {
                    Some(record) => Retried::Unreadable(Some(record)),
                    None if is_corrupt(&e) => Retried::Unreadable(None),
                    None => Retried::Owed,
                }
            }
        };
        if retried == Retried::InDoubt {
            tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(name), "nothing tells whether an entry is the one of an unconfirmed delete, or was written since: it stays, and so does the delete until the entry is deleted again");
        }
        let gone = retried == Retried::Settled;
        if gone && filings.is_doubtful(filed) {
            // Settled, it would count as the last delete, and it isn't.
            if !filed.remove(backend, cipher).await.map_err(Unsettled::Unrecorded)? {
                return Ok(Retried::SettledElsewhere);
            }
        } else if gone {
            let purged = Tombstone {
                purge_state: PurgeState::Purged,
                ..tombstone.clone()
            };
            let recorded = put_json(backend, &filed.key, &purged, filed.etag(), cipher).await;
            if recorded.map_err(Unsettled::Unrecorded)? == Cas::Conflict {
                // Another sweep may have settled it, but a restore may also have
                // undone the delete, or a later one removed it.
                let (current, etag) = get_named_record_or_default::<Tombstone>(backend, &filed.key, cipher)
                    .await
                    .map_err(Unsettled::Unread)?;
                let is_settled = etag.is_some() && current.purge_state == PurgeState::Purged;
                return Ok(if is_settled {
                    Retried::SettledElsewhere
                } else {
                    Retried::Owed
                });
            }
        }
        Ok(retried)
    }

    /// Makes the tombstone `filed` of `name` be for `etag`:
    /// what maintenance has just rewritten the version it names as. The delete
    /// is still owed that way. `archived` is the value `restore` is to bring back.
    ///
    /// `false`, with the tombstone left as it was, if `etag`'s archive holds
    /// something else.
    pub(crate) async fn repoint_delete(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        filed: &Filed,
        etag: String,
        archived: Vec<u8>,
    ) -> Result<bool> {
        let Ok(tombstone) = &filed.record else {
            return Ok(false);
        };
        // Before the tombstone, because `restore` looks for the archive under
        // the etag that one names.
        let archived = Archived {
            plain: archived,
            times: match &tombstone.restore_etag {
                Some(replaced) => self.version_times(backend, cipher, name, replaced).await?,
                None => None,
            },
        };
        if self.archive_beside(backend, cipher, name, &etag, 1, &archived).await? != etag {
            return Ok(false);
        }
        let owed = Tombstone {
            purge_state: PurgeState::Pending,
            restore_etag: Some(etag),
            ..tombstone.clone()
        };
        if filed.is_pending() {
            // A conflict is a restore, a sweep or a new delete, and all of them know
            // better than this.
            let _ = put_json(backend, &filed.key, &owed, filed.etag(), cipher).await?;
            return Ok(true);
        }
        // A sweep may be about to delete this one, for being settled. Without a
        // conditional delete it wouldn't notice that it no longer is.
        tombstones::file_beside(backend, cipher, self, name, owed, filed.order).await?;
        filed.remove(backend, cipher).await?;
        Ok(true)
    }

    /// Removes a [`PurgeState::Purged`] tombstone record entirely -- call
    /// once it's old enough nobody needs the audit trail anymore. A no-op
    /// on a `Pending` tombstone: removing the record while the underlying
    /// delete still isn't confirmed would destroy the one durable sign that
    /// a retry is still owed.
    ///
    /// `true` if this call removed the record. `false` if there was nothing to remove,
    /// which is no tombstone or a `Pending` one, or if somebody else removed it
    /// meanwhile. Also if it is gone and [`crate::RetryBackend`] can't tell which of the
    /// two it was, as the answer of the store was lost.
    ///
    /// Also `false`, with the record still there, if a newer version of s3db wrote the
    /// tombstone of an earlier delete. This version can't tell what that one says, so it
    /// leaves it, and with the last one gone it would pass for the last:
    /// [`Self::list_tombstones`] and backups of the whole collection would fail, and that
    /// version would restore an older value. Call this, or sweep, with that version.
    ///
    /// Of several calls for one record only one gets `true`, also while
    /// [`crate::compat::Step::MoveTombstones`] is moving it.
    ///
    /// On a store without [`Backend::delete_cas`] (R2, MinIO) that takes one more write,
    /// and it is also `false` if an earlier call had begun to remove the record and
    /// failed or died before it was gone. This one has removed it then.
    ///
    /// # Errors
    ///
    /// When the tombstone can't be read, or its delete isn't confirmed: the
    /// record may still be there.
    pub async fn forget_tombstone(&self, backend: &dyn Backend, cipher: &Cipher, name: &str) -> Result<bool> {
        let filings = tombstones::load(backend, cipher, self, name).await?;
        // An older one that is owed would be taken for the last.
        let Some((last, _)) = filings.current().filter(|_| !filings.iter().any(Filed::is_pending)) else {
            return Ok(false);
        };
        if filings.has_newer_earlier() {
            return Ok(false);
        }
        // Each delete has its own, so none of these can be of one made since.
        let was_removed = async {
            // A provisional copy goes with the one it is of, or with the next sweep.
            for filed in filings.others().filter(|filed| !filed.is_provisional()) {
                if filed.remove_earlier(backend, cipher).await? {
                    return Ok(false);
                }
            }
            let was_removed = last.forget(backend, cipher).await?;
            for filed in filings.others() {
                filed.remove_copy(backend, cipher).await?;
            }
            anyhow::Ok(was_removed)
        };
        was_removed
            .await
            .with_context(|| format!("removing the tombstone of {name}"))
    }

    /// Removes one archived version of `name` for good, and the record of when
    /// it was archived. Never touches `name`'s live object.
    ///
    /// `true` if the version was there and is gone. `false` if there was none;
    /// a time record left without its version is removed all the same. Two calls
    /// for one version at the same time may both answer `true`.
    ///
    /// If restoring a backup brings that version back meanwhile, it keeps its time.
    /// For that, on an endpoint without conditional deletes (R2, MinIO) the time record is
    /// replaced by a marker, which reads and listings take for nothing and which stays: see
    /// [`crate::delete_object_cas`]. A [`Backend`] whose [`Backend::delete_cas`] refuses keeps
    /// the record.
    ///
    /// Failing to remove the time record is no error: it holds nothing of the
    /// value, and calling this again removes it, as does [`crate::gc::sweep`] with
    /// [`crate::GcConfig::history_max_age`] if it can be read. The same goes for one that
    /// somebody else writes meanwhile without the version, as a newer version of this crate
    /// may: it is left there. Each record left shows as a warning in the log, under the
    /// target `s3db::collection`.
    ///
    /// # Errors
    ///
    /// When the backend can't be asked for the version, or doesn't confirm its
    /// delete: it may still be there. Its time is kept then, so that
    /// [`crate::gc::sweep`] can still tell its age and tries again.
    pub async fn forget_history_version(&self, backend: &dyn Backend, name: &str, version: &str) -> Result<bool> {
        let was_there = self.forget_archive(backend, name, version).await?;
        for error in self.forget_any_times(backend, name, version).await? {
            tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't remove the time of an archived version that is gone");
        }
        Ok(was_there)
    }

    /// The part of [`Self::forget_history_version`] for the version itself. Its time
    /// is left without it.
    pub(crate) async fn forget_archive(&self, backend: &dyn Backend, name: &str, version: &str) -> Result<bool> {
        let key = self.history_key(name, version)?;
        // A delete is confirmed for an absent key too. Listed instead of read, so
        // as not to download a value only to delete it.
        let was_there = object_exists(backend, &key)
            .await
            .with_context(|| format!("looking for {key} before deleting it"))?;
        delete_confirmed(backend, &key).await?;
        Ok(was_there)
    }

    /// Read-modify-write of one entry under CAS, retrying the read when it
    /// loses the race.
    ///
    /// This is the loop three separate places in this crate had already
    /// hand-rolled (`Self::restore`, the tombstone write inside
    /// `Self::delete`, `sharded_index`'s epoch bump) and that every caller
    /// implementing an upsert or a counter has to hand-roll too: read the
    /// current value with its etag, derive the next one, `put` conditioned
    /// on that etag, and on [`Cas::Conflict`] start over from a fresh read
    /// -- because a conflict means someone else's write landed, so the
    /// value `mutate` was handed is stale and its result must be discarded,
    /// not retried as-is.
    ///
    /// A missing entry is `T::default()`, and the first attempt writes with
    /// `expected_etag: None` ("must not exist yet"). So this is an upsert:
    /// `mutate` sees either the stored value or the default, and can tell
    /// them apart by whatever field of `T` distinguishes them. For a change that
    /// makes no sense without the entry there is [`Self::update_existing`].
    ///
    /// **`mutate` must be a pure function of the value it's handed.** It is
    /// called once per attempt, always against a freshly read value, and
    /// its earlier results are thrown away -- a mutator that instead
    /// accumulates into a captured variable (pushing to a `Vec` it owns,
    /// incrementing a local counter) will double-count on every retry.
    /// Deriving the new value from its `&mut T` argument alone is always
    /// safe; anything else is the caller's own hazard.
    ///
    /// **[`ErrorKind::Unconfirmed`] means that the change may have been made.** If a write
    /// gets no answer and another writer has replaced the value by the time of the
    /// retry, `mutate` only runs again once the history shows that the write wasn't
    /// stored, and this returns `Ok` if it was. Where neither can be told, see
    /// [`Self::put`], calling this again could make a counter go up by two. If that
    /// matters, keep in the value something that tells a change already made (an
    /// operation id, say) and answer [`Update::Keep`].
    ///
    /// Returns the value as it stood then: the one written, or the stored
    /// one *as read* if `mutate` answered [`Update::Keep`] -- so a mutator
    /// that modified its buffer and then decided against writing it cannot
    /// hand back a value that was never stored. That guarantee is what the
    /// `T: Clone` bound pays for: `mutate` works on a copy.
    ///
    /// The value replaced is archived, at the cost and with the errors of
    /// [`Self::put`], and a new entry's name has the same limit. Answering
    /// [`Update::Keep`] costs nothing but the read.
    pub async fn update<T, F>(&self, backend: &dyn Backend, cipher: &Cipher, name: &str, mutate: F) -> Result<T>
    where
        T: Clone + Serialize + DeserializeOwned + Default,
        F: FnMut(&mut T) -> Result<Update>,
    {
        update_at_key(backend, cipher, &self.key(name)?, Some((self, name)), mutate).await
    }

    /// [`Self::update`] for an entry that has to exist already: `None`, with nothing
    /// written, if it doesn't, and `mutate` isn't called.
    ///
    /// [`Self::update`] takes a missing entry for the default and stores it, so a change
    /// that races the delete of its entry brings back one that only has what was changed.
    /// This one never creates: an entry deleted between its read and its write stays
    /// deleted.
    ///
    /// ```
    /// use s3db::{Backend, Cipher, Collection, Update};
    ///
    /// const MIRRORS: Collection = Collection::new("mirrors");
    ///
    /// #[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
    /// struct Mirror {
    ///     url: String,
    ///     last_error: Option<String>,
    /// }
    ///
    /// /// `false` if there is no such mirror.
    /// async fn clear_error(backend: &dyn Backend, cipher: &Cipher, id: &str) -> anyhow::Result<bool> {
    ///     let updated = MIRRORS
    ///         .update_existing(backend, cipher, id, |mirror: &mut Mirror| {
    ///             Ok(match mirror.last_error.take() {
    ///                 Some(_) => Update::Write,
    ///                 None => Update::Keep,
    ///             })
    ///         })
    ///         .await?;
    ///     Ok(updated.is_some())
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// As [`Self::update`], [`ErrorKind::Unconfirmed`] too. What `mutate` returns comes back as it is.
    pub async fn update_existing<T, F>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        mut mutate: F,
    ) -> Result<Option<T>>
    where
        T: Clone + Serialize + DeserializeOwned + Default,
        F: FnMut(&mut T) -> Result<Update>,
    {
        let key = self.key(name)?;
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            let (mut stored, mut etag) = get_json::<T>(backend, &key, cipher).await?;
            if etag.is_none() {
                // A cache may still remember as absent an entry created since.
                (stored, etag) = get_json_uncached::<T>(backend, &key, cipher).await?;
            }
            let Some(etag) = etag else { return Ok(None) };
            let mut next = stored.clone();
            if mutate(&mut next)? == Update::Keep {
                return Ok(Some(stored));
            }
            match self.put(backend, cipher, name, &next, Some(&etag)).await? {
                Cas::Ok => return Ok(Some(next)),
                Cas::Conflict => cas_backoff(attempt).await,
            }
        }
        crate::error::fail!(
            Conflict,
            "update_existing: too many CAS conflicts on {key} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
        )
    }

    /// Every name currently stored, in ascending name order.
    pub async fn list_names(&self, backend: &dyn Backend) -> Result<Vec<String>> {
        let scan_prefix = format!("{}/", self.prefix);
        // `name_from_key` drops this collection's own bookkeeping
        // (`.history/`, `.deleted/`, `.created/`, `.schema.json`), which is
        // never an entry.
        let mut names: Vec<String> = list_all_keys(backend, &scan_prefix)
            .await?
            .into_iter()
            .filter_map(|key| self.name_from_key(&key, &scan_prefix))
            .collect();
        names.sort();
        Ok(names)
    }

    /// One page of [`Self::list_names`], in the order of the keys rather than of
    /// the names, since a page can only be sorted as the backend lists it. The
    /// two differ when a name starts with another (`a-b` comes before `a`,
    /// because `a-b.json` sorts before `a.json`), and all over a collection with
    /// a hash prefix. Going from page to page still gives every name once.
    ///
    /// Same cursor contract as [`Backend::list_page`] (`after` is a *name*
    /// here, not a key, since that's what a caller of this method holds),
    /// for the case `list_names` can't serve: a collection large enough that
    /// materializing every name at once is the problem — a migration pass, an
    /// export, a sweep over millions of entries.
    ///
    /// Because this collection's reserved bookkeeping namespaces get filtered
    /// *after* the page comes back, a page can contain fewer than `limit`
    /// names while more still remain; trust the returned cursor, never the
    /// page's length, to decide whether to continue.
    ///
    /// # Errors
    ///
    /// When `limit` is 0, besides a failed listing: no cursor could say that
    /// names remain, since `None` already means there are none.
    pub async fn list_names_page(
        &self,
        backend: &dyn Backend,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, Option<String>)> {
        if limit == 0 {
            crate::error::fail!(InvalidInput, "list_names_page: limit must be at least 1");
        }
        let scan_prefix = format!("{}/", self.prefix);
        // The cursor a caller hands back is a name; the backend wants a key.
        let mut after_key = match after {
            Some(name) => Some(self.key(name)?),
            None => None,
        };

        // A single backend page can be ENTIRELY bookkeeping (`.history/`,
        // `.deleted/`, ...) — a collection with as many tombstones as (or
        // more than) one page's worth of entries makes this the common
        // case, not an edge one, since every name in the raw keyspace sorts
        // before any of them (`.` < alphanumeric). That page still has a
        // real `next_after` from the backend's point of view; translating
        // *that* key through `name_from_key` (as an earlier version of this
        // function did) hits the exact same "starts with `.`" filter and
        // collapses it to `None`, which reports "no more entries" while
        // real ones sit just past this page — silently truncating the
        // collection from every caller's point of view. Looping past
        // bookkeeping-only pages instead of stopping at the first one keeps
        // the cursor honest: it always names a real entry, never a raw key
        // that doesn't have one.
        // How many entries EACH backend round-trip inside the loop asks for
        // — deliberately NOT `limit`. A collection whose bookkeeping-shaped
        // run is genuinely large (`Blob`'s `.parts/` holds one entry per
        // *chunk* of every blob, not one per blob, so it can outnumber real
        // names by orders of magnitude) would need `run_length / limit`
        // round-trips to skip past it if each one only asked for `limit`
        // keys — thousands of them for a `limit` in the tens. Asking for a
        // full page every time bounds that to `run_length / SCAN_BATCH`
        // regardless of what the caller wants back; `SCAN_BATCH` is S3's own
        // real `max-keys` ceiling ([`crate::s3::S3Backend::list_page`]
        // clamps to it already), so this never asks for more than a single
        // provider round-trip can return anyway.
        const SCAN_BATCH: usize = 1000;
        let mut names: Vec<String> = Vec::new();
        let mut backend_exhausted = false;
        loop {
            let page = backend
                .list_page(&scan_prefix, after_key.as_deref(), limit.max(SCAN_BATCH))
                .await?;
            for (key, _size) in &page.entries {
                if let Some(name) = self.name_from_key(key, &scan_prefix) {
                    names.push(name);
                }
            }
            match page.next_after {
                Some(next_key) => after_key = Some(next_key),
                None => backend_exhausted = true,
            }
            if names.len() >= limit || backend_exhausted {
                break;
            }
        }

        // A page can contribute up to `limit` names on top of what earlier
        // loop iterations already had, so the total can overshoot `limit`
        // by the time the loop above breaks — trim back to it and hand
        // back the name AT that boundary as the resume point, not whatever
        // extra names came along with it.
        let next_after = if names.len() > limit {
            let cursor = names[limit - 1].clone();
            names.truncate(limit);
            Some(cursor)
        } else if backend_exhausted {
            None
        } else {
            names.last().cloned()
        };
        Ok((names, next_after))
    }

    /// The entity name a full object key belongs to, or `None` if the key is
    /// this collection's own bookkeeping rather than an entry. Shared by
    /// [`Self::list_names`] and [`Self::list_names_page`] so the two can't
    /// disagree about what counts as an entry.
    pub(crate) fn name_from_key(&self, key: &str, scan_prefix: &str) -> Option<String> {
        let rest = key.strip_prefix(scan_prefix)?;
        // Anything under this prefix whose first component starts with `.` is
        // this crate's own bookkeeping, never an entry: `validate_path`
        // forbids a name from starting one, so the rule is exact rather than
        // heuristic. It used to be a list of the three known namespaces
        // (`.history/`, `.deleted/`, `.created/`), which silently admitted
        // the next one added -- `migrate`'s `.schema.json` -- as an entry
        // named ".schema", whose key then failed to build at all.
        if rest.starts_with('.') {
            return None;
        }
        match self.entropy {
            KeyEntropy::None => rest.strip_suffix(self.suffix).map(str::to_string),
            KeyEntropy::HashPrefix { .. } => {
                let (_bucket, name_and_suffix) = rest.split_once('/')?;
                name_and_suffix.strip_suffix(self.suffix).map(str::to_string)
            }
        }
    }

    /// Reads a [`Self::history_key`], or its timestamp's, back. `None` for a key
    /// this crate didn't write.
    pub(crate) fn history_object<'a>(&self, key: &'a str) -> Option<HistoryObject<'a>> {
        let rest = key.strip_prefix(self.prefix.as_ref())?.strip_prefix("/.history/")?;
        let (name, file) = rest.rsplit_once('/')?;
        validate_path(name, "entity name").ok()?;
        let (version, is_timestamp) = match dated_version(file) {
            Some(version) => (version, true),
            None => (file.strip_suffix(".json")?, false),
        };
        Some(HistoryObject {
            name,
            version,
            is_timestamp,
        })
    }

    /// Every name with archived versions, deleted ones included -- unlike
    /// [`Self::list_names`], which only knows what is live.
    pub(crate) async fn list_history_names(&self, backend: &dyn Backend) -> Result<BTreeSet<String>> {
        let scan_prefix = format!("{}/.history/", self.prefix);
        Ok(list_all_keys(backend, &scan_prefix)
            .await?
            .iter()
            .filter_map(|key| key.strip_prefix(&scan_prefix)?.rsplit_once('/'))
            // A key this crate didn't write must not fail the whole sweep.
            .filter(|(name, _)| validate_path(name, "entity name").is_ok())
            .map(|(name, _)| name.to_string())
            .collect())
    }

    /// Every name with archived versions and no entry, sorted: what is left of entries
    /// that were deleted or expired, for as long as their versions are kept. It goes by
    /// the names of the objects and decrypts none.
    ///
    /// [`Self::list_tombstones`] gives the deletes themselves, which also has those with
    /// nothing archived.
    ///
    /// An entry that is there is never among them, nor if listings leave it out, as they may
    /// where [`Backend::hides_nested_keys`]. For that, [`crate::object_exists`] is asked of
    /// each name it is about to give: two requests more for each, on any store, 16 names at a
    /// time. The entries that are listed cost nothing more.
    ///
    /// # Errors
    ///
    /// When the store can't be listed, or doesn't tell whether one of those entries is there.
    pub async fn list_deleted_names(&self, backend: &dyn Backend) -> Result<Vec<String>> {
        let archived = list_all_keys(backend, &self.all_history_prefix()).await?;
        let unlisted = self
            .unlisted_names(backend, &archived, |object| !object.is_timestamp)
            .await?;
        // Whatever the key: an object at the prefix itself hides even names without a `/`, and
        // so does the marker of a deleted one, which no listing shows.
        // Gathered first: borrowed lazily, the futures leave this one's not `Send`.
        let looks: Vec<_> = unlisted
            .into_iter()
            .map(|name| async move {
                let is_there = object_exists(backend, &self.key(&name)?).await?;
                anyhow::Ok((!is_there).then_some(name))
            })
            .collect();
        futures::stream::iter(looks)
            .buffered(CONCURRENT_LOOKS)
            .try_filter_map(|name| async move { Ok(name) })
            .try_collect()
            .await
    }

    fn all_history_prefix(&self) -> String {
        format!("{}/.history/", self.prefix)
    }

    /// The names that have an object among `archived`, the keys under `.history/`, that `counts` and whose entry isn't
    /// listed. It may be there all the same, so look for it before taking it for deleted.
    async fn unlisted_names(
        &self,
        backend: &dyn Backend,
        archived: &[String],
        counts: impl Fn(&HistoryObject) -> bool,
    ) -> Result<BTreeSet<String>> {
        let mut names: BTreeSet<String> = archived
            .iter()
            .filter_map(|key| self.history_object(key))
            .filter(counts)
            .map(|object| object.name.to_string())
            .collect();
        // Listed last, or an entry created and overwritten in between would pass for a
        // deleted one.
        if !names.is_empty() {
            for live in self.list_names(backend).await? {
                names.remove(&live);
            }
        }
        Ok(names)
    }

    /// Removes for good the archived versions of every entry that isn't there any more,
    /// and the records of when they were archived. Returns how many versions it removed.
    ///
    /// [`Self::delete`] archives what it deletes, also [`Self::without_history`], so a
    /// secret outlives the delete of its entry: call this after deleting one. It looks at
    /// all the names, not only the last one deleted, so what a failed call left behind goes
    /// with the next.
    ///
    /// None of those entries can be restored afterwards, and an open
    /// [`crate::snapshot::ReadSnapshot`] no longer sees them. The versions of an entry that
    /// is there stay, those of an earlier life of its name included:
    /// [`Self::forget_history_version`] removes them one by one. Safe beside other writers:
    /// if a name is created again meanwhile, nothing archived since is removed.
    ///
    /// Nor is an entry deleted if a creation of it is [queued](crate::SpooledBackend::enqueue), by any process that shares
    /// the spool directory: **its versions stay**, with a warning in the log. It may be one that had landed and got no
    /// answer, and only its archived value keeps it from being created again. [`Self::delete`] drops what is queued, and
    /// [`crate::SpooledBackend::recover_pending`] delivers it; call this again after either.
    ///
    /// On an endpoint without conditional deletes (R2, MinIO), each version removed leaves
    /// the small marker that [`Self::forget_history_version`] tells of.
    ///
    /// ```
    /// use s3db::{Backend, Cipher, Collection};
    ///
    /// const TOKENS: Collection = Collection::new("tokens").without_history();
    ///
    /// /// Leaves no copy of the token.
    /// async fn revoke(backend: &dyn Backend, cipher: &Cipher, id: &str) -> anyhow::Result<()> {
    ///     TOKENS.delete(backend, cipher, id).await?;
    ///     TOKENS.forget_deleted_history(backend).await?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// When the store can't be listed, or doesn't confirm a delete: that version may still
    /// be there, and so are the ones it hadn't got to. Call it again. [`crate::ErrorKind::Conflict`] while a copy of
    /// this collection that was cut off may still land, as with [`crate::delete_prefix`].
    pub async fn forget_deleted_history(&self, backend: &dyn Backend) -> Result<usize> {
        let mut forgotten = 0;
        // A time without its version too: no entry of that name is left to need it.
        // A copy that lands after this would outlive it, and nothing else shows that it is on its way.
        let archived = before_removing(list_all_keys(backend, &self.all_history_prefix())).await?;
        let names = self.unlisted_names(backend, &archived, |_| true).await?;
        if names.is_empty() {
            return Ok(0);
        }
        // Before looking for each entry: one that is delivered in between is there by then.
        let queued = queued_under(backend, &format!("{}/", self.prefix), Wanted::Creations).await?;
        for name in names {
            if queued.contains(&self.key(&name)?) {
                tracing::warn!(target: "s3db::collection", collection = %self.prefix, name = %crate::redact::name(&name), "a queued write is to create an entry again, so its archived versions stay");
                continue;
            }
            let history = self.list_history(backend, &name).await?;
            // In this order. Without an entry now, all the versions just listed are of a
            // deleted one, whereas one created since the names were listed may have had
            // some of them archived.
            if object_exists(backend, &self.key(&name)?).await? {
                continue;
            }
            for version in history.versions.iter().chain(&history.orphan_times) {
                forgotten += usize::from(self.forget_history_version(backend, &name, version).await?);
            }
        }
        Ok(forgotten)
    }

    /// Every archived etag for `name`, sorted. One ending in `.2`, `.3` and so
    /// on is an older value that had the same etag as a later one. There is deliberately no
    /// "rollback" method — restoring an old version is just [`Self::get_version`]
    /// followed by [`Self::put`], composed by the caller.
    pub async fn list_versions(&self, backend: &dyn Backend, name: &str) -> Result<Vec<String>> {
        Ok(self.list_history(backend, name).await?.versions)
    }

    /// [`Self::list_versions`], with the times that have no version.
    pub(crate) async fn list_history(&self, backend: &dyn Backend, name: &str) -> Result<HistoryListing> {
        let scan_prefix = format!("{}/", self.history_prefix(name)?);
        let mut versions = Vec::new();
        let mut orphan_times = Vec::new();
        for key in list_all_keys(backend, &scan_prefix).await? {
            // A `/` is the history of a name nested under this one: `history_key`
            // lets no etag carry one.
            let Some(file) = key.strip_prefix(&scan_prefix).filter(|file| !file.contains('/')) else {
                continue;
            };
            if let Some(version) = dated_version(file) {
                orphan_times.push(version.to_string());
            } else if let Some(version) = file.strip_suffix(".json") {
                versions.push(version.to_string());
            }
        }
        versions.sort();
        orphan_times.sort();
        let pairs = orphan_times.windows(2).filter(|pair| pair[0] == pair[1]);
        let twice_dated = pairs.map(|pair| pair[0].clone()).collect();
        orphan_times.dedup();
        orphan_times.retain(|version| versions.binary_search(version).is_err());
        Ok(HistoryListing {
            versions,
            orphan_times,
            twice_dated,
        })
    }

    /// Reads one archived version of `name`. `None` if that particular
    /// historical entry doesn't exist (same "missing" convention as
    /// [`Self::get`], not `get_json`'s raw `T::default()`).
    pub async fn get_version<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        etag: &str,
    ) -> Result<Option<T>> {
        let (value, found_etag) = get_json::<T>(backend, &self.history_key(name, etag)?, cipher).await?;
        Ok(found_etag.is_some().then_some(value))
    }

    /// What [`Self::get`] answers for each of `names`, in their order: the value and its
    /// etag, `None` for a name with nothing stored. As many are read at once as `budget`
    /// allows.
    ///
    /// One entry that can't be read is an error in its own place and doesn't hide the
    /// others, which [`Self::list_all`] fails for. To show what there is of a listing,
    /// leave out the ones [`crate::error::is_undecodable`] says it of, and count them;
    /// before deciding a write on it, fail on any error.
    ///
    /// All the values are in memory at the end: for more than fits, call this with some of
    /// the names at a time, as [`Self::list_names_page`] gives them.
    ///
    /// ```
    /// use anyhow::Context;
    /// use s3db::{Backend, Cipher, Collection, MemoryBudget};
    ///
    /// const NOTES: Collection = Collection::new("notes");
    ///
    /// /// Every note with its name, by name.
    /// async fn notes(backend: &dyn Backend, cipher: &Cipher) -> anyhow::Result<Vec<(String, String)>> {
    ///     let names = NOTES.list_names(backend).await?;
    ///     let read = NOTES.get_many(backend, cipher, &names, MemoryBudget::default()).await;
    ///     let mut notes = Vec::new();
    ///     for (name, read) in names.into_iter().zip(read) {
    ///         let (note, _etag) = read.with_context(|| format!("reading the note {name}"))?;
    ///         // `None`: deleted since it was listed.
    ///         notes.extend(note.map(|note| (name, note)));
    ///     }
    ///     Ok(notes)
    /// }
    /// ```
    pub async fn get_many<T: DeserializeOwned + Default + Send>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        names: &[String],
        budget: MemoryBudget,
    ) -> Vec<Result<(Option<T>, Option<String>)>> {
        // Gathered first: borrowed lazily, the futures leave this one's not `Send`.
        let reads: Vec<_> = names
            .iter()
            .map(|name| self.get_listed(backend, cipher, name))
            .collect();
        futures::stream::iter(reads)
            .buffered(budget.max_concurrency())
            .collect()
            .await
    }

    /// [`Self::get`] for a name that was probably listed: only the store can say that it
    /// is gone, since a cache may still remember as absent an entry created since.
    async fn get_listed<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
    ) -> Result<(Option<T>, Option<String>)> {
        let found = self.get(backend, cipher, name).await?;
        if found.1.is_some() {
            return Ok(found);
        }
        let (value, etag) = get_json_uncached::<T>(backend, &self.key(name)?, cipher).await?;
        Ok((etag.is_some().then_some(value), etag))
    }

    /// Every stored value, fetched concurrently; unordered — sort by whatever
    /// field matters to the caller. An entry deleted between the list and its
    /// get is left out.
    ///
    /// # Errors
    ///
    /// When any other entry can't be read, opened or parsed: without it the
    /// answer would look complete, down to an empty collection under the wrong
    /// key. To get at the rest, load [`Self::list_names`] with [`Self::get_many`],
    /// which gives a result per name.
    ///
    /// [`ErrorKind::Refused`] when the values take more memory than
    /// [`Backend::max_list_bytes`], each what it was decoded from and the size of a `T`. For a
    /// collection as large as that, load the names of each [`Self::list_names_page`] with
    /// [`Self::get_many`].
    ///
    /// Concurrency is bounded by [`MemoryBudget::default`]. Use
    /// [`Self::list_all_with_budget`] to size it for the memory the calling
    /// process can actually spare.
    pub async fn list_all<T>(&self, backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>) -> Result<Vec<T>>
    where
        T: DeserializeOwned + Default + Send + 'static,
    {
        self.list_all_with_budget(backend, cipher, MemoryBudget::default())
            .await
    }

    /// [`Self::list_all`] with an explicit fan-out budget.
    ///
    /// This used to spawn one unbounded task per name, which on a
    /// collection of a few thousand entries meant a few thousand
    /// simultaneous in-flight `get`s — every one of them buffering a
    /// response body up to [`crate::payload::MAX_OBJECT_BYTES`], and every
    /// one of them competing for the same connection pool. [`BatchLoader`]
    /// already had exactly the right bounded-fan-out shape for this
    /// (`max_buffer_bytes / MAX_OBJECT_BYTES` permits, which is precisely
    /// how many max-sized objects can be buffered at once within the
    /// budget), so this delegates to it rather than growing a second
    /// copy of that logic.
    pub async fn list_all_with_budget<T>(
        &self,
        backend: &Arc<dyn Backend>,
        cipher: &Arc<Cipher>,
        budget: MemoryBudget,
    ) -> Result<Vec<T>>
    where
        T: DeserializeOwned + Default + Send + 'static,
    {
        self.find_all_with_budget(backend, cipher, budget, |_| true).await
    }

    /// [`Self::list_all`] plus an in-memory filter. **O(n) in the
    /// collection's total size, every call** — there is no native
    /// server-side query in S3, so this is a full fetch-everything-then-
    /// filter, only appropriate for admin/debug tooling or genuinely small
    /// collections. A field that needs fast lookup by value belongs behind
    /// a [`crate::SecondaryIndex`] instead, maintained on write, not
    /// scanned on read. Fails like [`Self::list_all`], whatever the predicate
    /// would have said of the entry, except that only what it says yes to is
    /// kept in memory and counts towards the limit.
    pub async fn find_all<T>(
        &self,
        backend: &Arc<dyn Backend>,
        cipher: &Arc<Cipher>,
        predicate: impl Fn(&T) -> bool,
    ) -> Result<Vec<T>>
    where
        T: DeserializeOwned + Default + Send + 'static,
    {
        self.find_all_with_budget(backend, cipher, MemoryBudget::default(), predicate)
            .await
    }

    /// [`Self::find_all`] with an explicit fan-out budget, see
    /// [`Self::list_all_with_budget`].
    pub async fn find_all_with_budget<T>(
        &self,
        backend: &Arc<dyn Backend>,
        cipher: &Arc<Cipher>,
        budget: MemoryBudget,
        predicate: impl Fn(&T) -> bool,
    ) -> Result<Vec<T>>
    where
        T: DeserializeOwned + Default + Send + 'static,
    {
        let names = self.list_names(backend.as_ref()).await?;
        let mut keys = Vec::with_capacity(names.len());
        for name in names {
            keys.push(self.key(&name)?);
        }
        let loaded = BatchLoader::new(budget)
            .load_listed::<T>(backend, cipher, keys, predicate)
            .await?;
        Ok(loaded.into_iter().map(|(_, value)| value).collect())
    }
}

/// A single JSON object at one fixed key — no name dimension, unlike
/// [`Collection`]. For server-wide config where there's exactly one of the
/// thing, not a set of them. It keeps no history: what a write replaces is gone.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Singleton {
    pub key: &'static str,
}

impl Singleton {
    pub const fn new(key: &'static str) -> Self {
        Singleton { key }
    }

    /// `get_json`'s own convention: `T::default()`, not an `Option`, when
    /// nothing has been written yet — for a singleton, "doesn't exist" and
    /// "still at its defaults" are the same thing.
    pub async fn get<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
    ) -> Result<(T, Option<String>)> {
        get_json(backend, self.key, cipher).await
    }

    /// Compare-and-swap write. `expected_etag = None` means "must not exist yet".
    ///
    /// # Errors
    ///
    /// Besides a failed write, [`ErrorKind::Unconfirmed`] when an attempt got no answer and the
    /// next one found another value there: with no history, nothing tells whether this one was
    /// stored in between, unless a [`crate::run_update`] overwrote it and kept a copy.
    pub async fn put<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        value: &T,
        expected_etag: Option<&str>,
    ) -> Result<Cas> {
        let sealed = cipher.seal(self.key, &encode(self.key, value)?, CompressionStrategy::None)?;
        put_for_sure(backend, self.key, sealed, expected_etag).await
    }

    /// [`Collection::update`] against this singleton's one fixed key --
    /// same CAS-retry contract, including the requirement that `mutate` be
    /// a pure function of the value it's handed. With [`ErrorKind::Unconfirmed`] the
    /// change may have been made, see [`Self::put`].
    pub async fn update<T, F>(&self, backend: &dyn Backend, cipher: &Cipher, mutate: F) -> Result<T>
    where
        T: Clone + Serialize + DeserializeOwned + Default,
        F: FnMut(&mut T) -> Result<Update>,
    {
        update_at_key(backend, cipher, self.key, None, mutate).await
    }
}

/// The CAS read-modify-write loop behind [`Collection::update`] and
/// [`Singleton::update`] -- the two differ only in how they arrive at a
/// key and in whether they keep history, so the retry contract lives here once
/// instead of in both. `entry` is the collection and the name `key` is for, if
/// it is one's.
async fn update_at_key<T, F>(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    entry: Option<(&Collection, &str)>,
    mut mutate: F,
) -> Result<T>
where
    T: Clone + Serialize + DeserializeOwned + Default,
    F: FnMut(&mut T) -> Result<Update>,
{
    for attempt in 0..MAX_UPDATE_ATTEMPTS {
        let (stored, etag) = get_json::<T>(backend, key, cipher).await?;
        // `mutate` gets a copy, so answering `Keep` can return the value as
        // it actually stands in the backend rather than whatever the
        // mutator happened to leave in the buffer before deciding not to
        // write it. One clone per attempt, of a type already bounded by
        // `MAX_OBJECT_BYTES`, buys a `Keep` that can't lie.
        let mut next = stored.clone();
        if mutate(&mut next)? == Update::Keep {
            return Ok(stored);
        }
        let written = match entry {
            Some((collection, name)) => collection.put(backend, cipher, name, &next, etag.as_deref()).await?,
            None => {
                let sealed = cipher.seal(key, &encode(key, &next)?, CompressionStrategy::None)?;
                put_for_sure(backend, key, sealed, etag.as_deref()).await?
            }
        };
        match written {
            Cas::Ok => return Ok(next),
            // Someone else wrote between our read and our put, so the value
            // `mutate` just produced was derived from stale input and gets
            // discarded. Back off with jitter before re-reading: under a
            // herd of writers on one key (a counter), retrying in lockstep
            // just reproduces the same collision.
            Cas::Conflict => cas_backoff(attempt).await,
        }
    }
    crate::error::fail!(
        Conflict,
        "update: too many CAS conflicts on {key} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
    )
}

#[cfg(test)]
#[path = "../tests/unit/collection.rs"]
mod tests;
