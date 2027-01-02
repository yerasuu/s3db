//! Time-to-live for [`Collection`] entries.
//!
//! Object storage providers all offer lifecycle rules, but those are console
//! configuration on a bucket, invisible to the code that decided the data
//! should expire and unavailable at all on a plain local directory. This is
//! the same idea inside the crate, working identically on every driver.
//!
//! **Expiry is a deletion, not a hiding.** [`Collection::get`] is not going to
//! consult a second object on every read to find out whether this one has
//! expired — the same call that [`crate::collection::Tombstone`] already
//! documents for soft deletes, for the same reason: doubling every read's cost
//! forever to serve a sweep that runs on a timer anyway. So the guarantee is
//! "gone shortly after it expires", and a caller that needs the instant to be
//! exact reads [`expiry_of`] itself and decides.
//!
//! **The deadline lives in the key.** A due marker is
//! `<prefix>/.expiry/<expires-at as an ordinal>/.by-hash/<SHA-256 of the name>-<id>.json`,
//! so [`Backend::list_page`]'s ascending key order *is* time order:
//! [`expire_due`] pages until the first deadline in the future and stops,
//! having read no object at all to find out which entries were due. Storing
//! the deadline inside the marker instead would mean fetching every pending
//! marker on every sweep just to discard most of them.
//!
//! A second, reverse marker at `<prefix>/.expiry-at/<name>.json` records one
//! entry's current deadline, so [`expiry_of`] and [`clear_expiry`] are
//! single-key operations rather than a scan, and so a re-scheduled expiry can
//! find and drop the deadline it replaces.
//!
//! **No two due markers share a key**, not even those of one deadline set twice:
//! each has a random id, and the reverse marker says which one is its own. So a
//! marker that the reverse one has stopped naming is never needed again, and a
//! plain delete of it, whenever it lands, takes nothing else with it. One that the
//! reverse marker doesn't name may still be about to be named, by a
//! [`set_expiry`] that has written it and not yet the other. Whoever finds one
//! rewrites the reverse marker before deleting it, which makes that call start
//! again: see `ReverseMarker::fenced`.
//!
//! Up to v0.7.1, and in builds of v0.8.0 from before its release, a due marker was
//! at `<deadline>/<name>.json`, or at the `<deadline>/.by-hash/<SHA-256>.json` of a
//! name with no room for that. A reverse marker without an id is met by any of
//! those of its deadline. Nothing writes them any more.
//!
//! **A deadline belongs to the name, not to one value stored under it.**
//! Neither deleting an entry nor creating it again moves or clears its
//! deadline, so a name about to be reused needs [`clear_expiry`] or a new
//! [`set_expiry`] first.
//!
//! The exception is a name whose expiry a sweep started and didn't finish. The
//! sweep notes which version of the entry it is deleting, and one written after
//! that is not deleted by the sweeps that follow: they only drop the old
//! deadline, so it needs one of its own to expire. [`set_expiry`] sets it right
//! away; it fails only while the version being deleted is still there. Two
//! versions are told apart by etag, and every write seals different bytes, so the
//! same value written again is a new version, encrypted or not.
//!
//! **Deadlines are stored in whole milliseconds.** One in between is rounded up,
//! so an entry never expires before the time it was given.

mod move_deadline;

pub(crate) use move_deadline::move_deadline;
use move_deadline::{give_up_original, replace_damaged_copy, what_counts};

use crate::backend::{Backend, Cas, delete_marking, is_permanent, is_version_gone, noticing_late};
use crate::capped::Capped;
use crate::cipher::Cipher;
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS, PurgeState, SoftPurge, UPDATE_BASE_BACKOFF};
use crate::error::{ErrorKind, is_corrupt};
use crate::migrate::digest;
use crate::naming::validate_path;
use crate::ordinal;
use crate::payload::{
    delete_best_effort, delete_confirmed, get_record_or_default, list_all_keys, open_record, put_json,
};
use crate::queued_at::{Look, before_removing_key, noticing_queued};
use crate::record_format::{RecordFormat, open_readable};
use crate::record_keys::{self, Found, Layout, Read, RecordKey, Whose, needs_hashed};
use crate::store_clock::{self, SweepTime, listed};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Due markers examined per page.
const EXPIRY_PAGE: usize = 500;

/// Reserved `expires_at_ms` no real deadline is ever set to (see
/// [`set_expiry`]/[`set_ttl`], both derived from a real clock reading).
/// [`expire_due`] CAS-writes the reverse marker to this value, under the
/// etag it just read, before deleting anything -- seeing `Cas::Ok` back is
/// the only way it can know nothing else (a concurrent [`set_expiry`] or
/// [`clear_expiry`]) touched that marker since. The deadline and the entry are
/// two objects, and [`Backend::delete_cas`] is conditional on one, so
/// deleting the entry can't by itself depend on its deadline not having
/// moved: this claim is what keeps a sweep from destroying a renewal that
/// raced it -- but only because [`set_expiry`]'s own
/// retry loop refuses to write straight over this value: without that,
/// a rename racing just after the claim lands would win its retry, and
/// `expire_due` would still delete the entry and then wipe out the
/// "successful" rename along with it.
///
/// A claim outlives the sweep that wrote it when that sweep dies or can't tell
/// whether its delete landed. It is only ever written once the entry is due, so
/// whichever sweep finds it finishes the job. It records the entry and the deadline
/// it replaced, see [`Claim`].
const CLAIMED_FOR_PURGE_MS: u64 = u64::MAX;

/// What [`clear_expiry`] and a sweep write over a record they can't delete conditionally,
/// which says that there is none. No due marker is filed under it, so no sweep
/// claims the entry while it is there. To v0.7.1 and older it is a deadline that
/// never comes.
///
/// It stays until [`set_expiry`] writes over it. A plain delete can land at any
/// time after it was sent, more so if it is retried, and would take a deadline set
/// since: nothing [`set_expiry`] could check before its `Ok` rules that out.
const CLEARED_MS: u64 = u64::MAX - 1;

/// How "never expires" is stored. Up to v0.7.1 it was [`u64::MAX`], which is also what
/// v0.6.3 stores for a claim: what told them apart was a due marker of that deadline,
/// which no sweep ever reached. This has none. To older releases it is a deadline that
/// never comes.
const NEVER_MS: u64 = u64::MAX - 2;

/// One entry's current deadline as it is stored, at
/// `<prefix>/.expiry-at/<name>.json`, or where [`crate::record_keys`] says if that
/// key is refused. [`expiry_of`] reads it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ExpiryAt {
    pub(crate) expires_at_ms: u64,
}

/// What is really stored where [`ExpiryAt`] says: the same, plus the claim of
/// the sweep deleting the entry, if there is one.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ReverseMarker {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    format: RecordFormat,
    expires_at_ms: u64,
    /// Missing in a claim written by v0.6.3 or older. Nothing tells what that
    /// one covers, so it is finished on whatever the name holds, as it was then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    claim: Option<Claim>,
    /// The id of the due marker that leads here, which exists for as long as this
    /// names it. It is written before, and deleted once this doesn't. `None` for
    /// [`NEVER_MS`], [`CLEARED_MS`], and one that an older release wrote.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    due_id: Option<u64>,
    /// A sweep has deleted a due marker that this didn't name, or was about to. The [`set_expiry`]
    /// that wrote it may still be running, and must not get to name it: its write
    /// here is conditional on what it read before writing the marker, and that was
    /// before the sweep rewrote this.
    ///
    /// It may have read that there was nothing here, so from then on this is never
    /// deleted, only cleared, and every write keeps the flag.
    ///
    /// [`clear_expiry`] sets it too, over a write of a [`set_expiry`] that nobody waits for any more.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    fenced: bool,
    /// Only while [`move_deadline()`] is at it, or if it died there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    twin: Option<Twin>,
    /// When [`set_ttl`] counted from. Together with when the store says that this was stored, it tells whether the clock
    /// was ahead, see [`crate::clock_skew::repair`]. `None` for a deadline that was given as a date, or by a release up to
    /// 0.8.1: nothing tells that of those.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    set_at_ms: Option<u64>,
    /// The deadline before [`correct_deadline`] moved it, which is done once, whatever clock is said to have been wrong.
    /// Another deadline leaves it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    corrected_from_ms: Option<u64>,
}

/// What a record says of the one at the other key of its name, see [`move_deadline()`].
///
/// One at the usual key with a twin is written over with [`CLEARED_MS`] and never deleted,
/// on any store: the one at the hashed key would count again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum Twin {
    /// At the usual key: as copied from the one at the hashed key, which had this etag. Or what
    /// [`give_up_original`] notes.
    CopyOf(String),
    /// At the usual key: written after it was copied, so the other one doesn't count.
    Superseded,
    /// At the hashed key: what it said is at the usual one.
    Moved,
}

impl ReverseMarker {
    /// The [`Self::twin`] of another deadline, a claim or the end of this one, written over it.
    fn next_twin(&self) -> Option<Twin> {
        match self.twin {
            Some(Twin::CopyOf(_) | Twin::Superseded) => Some(Twin::Superseded),
            Some(Twin::Moved) | None => None,
        }
    }

    /// "Never expires" as v0.7.1 stores it, or a claim of v0.6.3: see [`is_claimed`].
    fn is_old_never_or_claim(&self) -> bool {
        self.claim.is_none() && self.due_id.is_none() && self.expires_at_ms == CLAIMED_FOR_PURGE_MS
    }

    /// Whether `due` is what brings a sweep to the entry this belongs to. `claimed`
    /// says that a sweep has claimed it and may never finish.
    ///
    /// Without an id any marker of the deadline does, and for a claim any of the
    /// name: those of older releases don't say what they replaced.
    fn is_led_to_by(&self, due: &DueMarker, claimed: bool) -> bool {
        self.due_id.is_none_or(|id| due.id == Some(id)) && (claimed || self.expires_at_ms == due.deadline)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Claim {
    /// The version of the entry being deleted, `None` if there was none.
    entry_etag: Option<String>,
    /// How many later sweeps have taken this claim over. Each one changes it
    /// before deleting, which tells the sweep it took it from to stop.
    takeovers: u64,
    /// The deadline the claim replaced, for [`expiry_of`] and for giving it back.
    /// Missing in a claim written by v0.7.1 or older.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deadline_ms: Option<u64>,
    /// If there was no entry, the SHA-256 of each value that was queued for it. They are due as well, and tell whoever goes
    /// on with this claim which ones were there by then, also once they have been delivered. What was queued or stored
    /// since is of a name used again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    queued: Vec<String>,
}

impl Claim {
    /// Whether `sealed`, which is there now, was queued when this was made.
    fn covers_delivered(&self, sealed: &[u8]) -> bool {
        self.entry_etag.is_none() && !self.queued.is_empty() && self.queued.contains(&digest(sealed))
    }
}

/// How [`expire_due`] removes an expired entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct ExpiryConfig {
    /// `true`, the default, expires an entry as [`Collection::delete`] deletes
    /// it: it leaves a tombstone and an archived version, and
    /// [`Collection::restore`] brings it back while the tombstone lasts
    /// ([`crate::GcConfig::tombstone_purge_age`]).
    ///
    /// The archived version takes the space the entry did until
    /// [`crate::GcConfig::history_max_age`] prunes it, which is never unless that
    /// is set. `false` deletes the value for good instead: for entries that expire
    /// to free space, or that must not outlive their deadline.
    ///
    /// Either way the values the entry had before its last one stay archived,
    /// until [`crate::GcConfig::history_max_age`] or unless the collection is
    /// [`Collection::without_history`].
    pub soft: bool,
}

impl ExpiryConfig {
    /// Sets [`Self::soft`].
    #[must_use]
    pub fn with_soft(mut self, soft: bool) -> Self {
        self.soft = soft;
        self
    }
}

impl Default for ExpiryConfig {
    fn default() -> Self {
        ExpiryConfig { soft: true }
    }
}

/// What one [`expire_due`] sweep did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "entries that couldn't be expired are only reported in `failures`"]
pub struct ExpiryReport {
    /// Entries removed, also when it was a sweep that didn't finish that deleted one
    /// and this one that cleared its markers. Of several sweeps at once, one counts
    /// each. None does if somebody gave the name another deadline, or cancelled the one
    /// it had, right after the entry was deleted and before the sweep was done with it.
    pub expired: u64,
    /// Due markers dropped without removing anything: the entry had been
    /// re-scheduled to a later deadline, was already gone when a sweep first came to
    /// it, or was written after an unfinished sweep began deleting the one before it.
    ///
    /// Of several sweeps at once, only the one that drops a marker counts it, which may
    /// be that of an entry another has just expired. On a store without
    /// [`Backend::delete_cas`] (R2, MinIO) more than one may count the same.
    pub stale_markers: u64,
    /// Due entries a soft expiry left in place because they can't be decrypted,
    /// so no copy could be kept. Every sweep counts them again and expires them
    /// once they can be read; [`Collection::delete_without_archive`] removes one
    /// for good.
    pub unarchivable: u64,
    /// Due entries that couldn't be expired, in the order they were tried. The
    /// next sweep tries them again.
    pub failures: Capped<ExpiryFailure>,
}

impl ExpiryReport {
    /// `true` when no entry that was due is left for another sweep.
    pub fn is_complete(&self) -> bool {
        self.failures.is_empty() && self.unarchivable == 0
    }
}

/// A due entry [`expire_due`] couldn't expire.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ExpiryFailure {
    /// The name of the entry. If its due marker and its deadline are damaged and neither
    /// tells, the key of the marker.
    pub name: String,
    /// The error with its causes, as text.
    pub error: String,
}

fn due_prefix(collection: &Collection) -> String {
    format!("{}/.expiry/", collection.prefix)
}

/// Where the due markers of one deadline are.
fn deadline_prefix(collection: &Collection, expires_at_ms: u64) -> String {
    format!("{}{}/", due_prefix(collection), ordinal::encode_u64(expires_at_ms))
}

/// Its length doesn't depend on that of `name`, and no other name's can be in its way,
/// so every store takes it.
fn due_key(collection: &Collection, name: &str, expires_at_ms: u64, id: u64) -> String {
    let prefix = deadline_prefix(collection, expires_at_ms);
    record_keys::unique_key(&prefix, &digest(name.as_bytes()), id)
}

/// Where every entry's deadline is.
pub(crate) fn expiry_at_prefix(collection: &Collection) -> String {
    format!("{}/.expiry-at/", collection.prefix)
}

/// What is stored as the deadline of `name`, and where.
async fn find_deadline<'a>(
    backend: &dyn Backend,
    collection: &Collection,
    name: &'a str,
    how: Read,
) -> Result<Found<'a>> {
    validate_path(name, "entity name")?;
    record_keys::find(backend, &expiry_at_prefix(collection), name, how).await
}

/// [`find_deadline`] for a call that changes it, which can't go by a copy: a sweep that found
/// the original before it was copied claims that one, gives its claim back or deletes the entry,
/// and what is written over the copy doesn't stop it. Finishing the move does.
///
/// # Errors
///
/// Among others, if the original can't be read and a sweep may be deleting the entry because of
/// it: see [`give_up_original`].
async fn find_to_change<'a>(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &'a str,
) -> Result<Found<'a>> {
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let found = find_deadline(backend, collection, name, Read::Uncached).await?;
        let stored = (found.sealed.clone(), found.etag.clone());
        let (marker, _) = open_record::<ReverseMarker>(&found.at.key, stored, cipher)?;
        if !matches!(marker.twin, Some(Twin::CopyOf(_))) {
            return Ok(found);
        }
        match move_deadline(backend, cipher, collection, name).await {
            Err(error) if is_unreadable(&error) => {
                give_up_original(backend, cipher, collection, name, error).await?;
            }
            moved => moved?,
        }
    }
    crate::error::fail!(Conflict, "{name}: its expiry kept being moved, try again")
}

/// Whether `error` is that of a record which is damaged, or of a newer version.
fn is_unreadable(error: &anyhow::Error) -> bool {
    matches!(ErrorKind::of(error), ErrorKind::Corrupt | ErrorKind::Config)
}

/// Schedules `name` for removal at or after `expires_at`.
///
/// `expires_at` is read as a time of this machine's clock, as one counted from [`SystemTime::now`] is. Where that clock is
/// found to be more than five minutes off (see [`set_ttl`]) it is moved by as much, so an hour from now is an hour. A date
/// from elsewhere, as one that a user has typed, is moved too: put the clock right, or it is off by what the clock is.
/// [`expiry_of`] gives it back by this machine's clock again.
///
/// Re-scheduling is supported: the deadline this replaces no longer counts, and its
/// due marker is dropped. Nothing here changes the entry itself, so scheduling an
/// expiry for a name that doesn't exist yet is allowed — [`expire_due`] will simply
/// find nothing to remove.
///
/// # Errors
///
/// Among others, while a sweep is deleting the entry `name` holds, and for an
/// `expires_at` before 1970, which only a clock that isn't set gives.
///
/// [`ErrorKind::Corrupt`], or [`ErrorKind::Config`] for one of a newer version, if a record of
/// the deadline can't be read. If that is the original of a copy that
/// [`crate::compat::Step::MoveTimes`] left halfway, a sweep may be deleting the entry and nothing
/// tells, so trying again doesn't help:
///
/// - If it is damaged, write the entry again after the error, with the same value if need be, or
///   delete it. No sweep can delete what is written since. This works then, and replaces that
///   record. It works at once if there is no entry.
/// - If it is of a newer version, only that version can change the deadline.
pub async fn set_expiry(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    expires_at: SystemTime,
) -> Result<()> {
    let since_epoch = expires_at.duration_since(UNIX_EPOCH).map_err(|e| {
        crate::error::ErrorKind::InvalidInput.context(e, format!("{name}: its expiry can't be before 1970"))
    })?;
    let expires_at_ms = match whole_ms(since_epoch) {
        // No time of any clock.
        never @ NEVER_MS.. => never,
        _ => {
            let expires_at = store_clock::from_machine(backend, expires_at).await;
            whole_ms(expires_at.duration_since(UNIX_EPOCH).unwrap_or_default())
        }
    };
    set_expiry_ms(backend, cipher, collection, name, expires_at_ms).await
}

/// A deadline to store.
#[derive(Debug, Clone, Copy)]
struct NewDeadline {
    expires_at_ms: u64,
    /// See [`ReverseMarker::set_at_ms`].
    set_at_ms: Option<u64>,
    /// See [`ReverseMarker::corrected_from_ms`].
    corrected_from_ms: Option<u64>,
}

/// `duration` in milliseconds, rounded up.
fn whole_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}

/// [`set_expiry`] for a deadline as it is stored.
pub(crate) async fn set_expiry_ms(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    expires_at_ms: u64,
) -> Result<()> {
    let deadline = NewDeadline {
        expires_at_ms,
        set_at_ms: None,
        corrected_from_ms: None,
    };
    set_deadline(backend, cipher, collection, name, deadline).await
}

async fn set_deadline(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    deadline: NewDeadline,
) -> Result<()> {
    // `CLEARED_MS` means something else, and nobody can tell it from this.
    let expires_at_ms = deadline.expires_at_ms.min(NEVER_MS);
    let deadline = NewDeadline {
        expires_at_ms,
        ..deadline
    };
    let mut is_hashed = false;
    let mut attempts = 0;
    // The markers of the attempts before the one that succeeds. Not deleted until then: a
    // `Cas::Conflict` can be the answer to a write that did land.
    let mut unused = Vec::new();
    // CAS-with-reread, not a single blind attempt: a `Cas::Conflict` means a
    // concurrent `set_expiry`/`clear_expiry` (or `expire_due`'s own claim,
    // see `CLAIMED_FOR_PURGE_MS`) changed this name's reverse marker since
    // it was read. Silently returning `Ok(())` on that (as this used to)
    // would leave the caller believing its deadline is now live when the
    // real one is whoever else's won.
    while attempts < 3 {
        // Looked up every time, not only read again: one that was cleared may have been
        // set at its other key since, and writing here too would leave a second one
        // that comes back when the first is cleared.
        let mut found = find_to_change(backend, cipher, collection, name).await?;
        if is_hashed && found.etag.is_none() {
            found.at = RecordKey::new(&expiry_at_prefix(collection), name, Layout::Hashed);
        }
        let is_new = found.etag.is_none() && found.at.layout == Layout::Usual;
        match set_found(backend, cipher, collection, deadline, found, &mut unused).await {
            Ok(Cas::Ok) => {
                for key in &unused {
                    delete_best_effort(backend, key).await;
                }
                return Ok(());
            }
            Ok(Cas::Conflict) => attempts += 1,
            // Not every store refuses to read a key that it refuses to write.
            Err(error) if is_new && needs_hashed(name, &error) => is_hashed = true,
            Err(error) => return Err(error),
        }
    }
    crate::error::fail!(
        Conflict,
        "{name}: lost the race to set its expiry to {expires_at_ms}ms too many times, try again"
    )
}

/// One attempt of [`set_deadline`], over what [`find_to_change`] found. Adds the due marker it
/// writes to `unused` unless it is the one that counts from now on.
async fn set_found(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    deadline: NewDeadline,
    found: Found<'_>,
    unused: &mut Vec<String>,
) -> Result<Cas> {
    let NewDeadline {
        expires_at_ms,
        set_at_ms,
        corrected_from_ms,
    } = deadline;
    let Found {
        at: reverse,
        sealed,
        etag,
    } = found;
    let name = reverse.name;
    let entry_key = collection.key(name)?;
    let (previous, reverse_etag) = open_record::<ReverseMarker>(&reverse.key, (sealed, etag), cipher)?;
    // `expire_due` has already committed to deleting this entry and is
    // partway through doing so -- writing over the sentinel (whether
    // that's this call's very first attempt, or a retry after losing a
    // CAS to it) would make this call report `Ok(())` for a reschedule
    // that the sweep's still-in-flight deletes are about to undo anyway,
    // exactly the false success this marker exists to prevent (see
    // `CLAIMED_FOR_PURGE_MS`'s own doc). The caller finds out now,
    // honestly, instead of later discovering the entry is gone despite
    // this "success".
    // Unless what it is deleting is gone already: every delete of that
    // sweep is bound to the old entry, and it stops when its claim is.
    if is_claimed(backend, cipher, collection, name, &previous).await?
        && !is_over(backend, &entry_key, previous.claim.as_ref()).await?
    {
        crate::error::fail!(
            Conflict,
            "{name}: an expiry sweep is currently purging this entry; retry once it's gone"
        );
    }
    // Due marker before the reverse one: if this process dies in between, the
    // worst case is a marker that the sweep recognizes as stale, never an entry
    // whose expiry was forgotten. And after reading the reverse one, which is what
    // `ReverseMarker::fenced` relies on.
    let due_id = if expires_at_ms == NEVER_MS {
        None
    } else {
        Some(create_due(backend, cipher, collection, name, expires_at_ms, unused).await?)
    };
    let marker = ReverseMarker {
        format: RecordFormat::CURRENT,
        expires_at_ms,
        claim: None,
        due_id,
        fenced: previous.fenced,
        twin: previous.next_twin(),
        set_at_ms,
        corrected_from_ms,
    };
    let stored = reverse.put(backend, cipher, &marker, reverse_etag.as_deref()).await?;
    if stored == Cas::Ok {
        if due_id.is_some() {
            unused.pop();
        }
        drop_replaced_due(backend, collection, name, &previous).await;
    }
    Ok(stored)
}

/// What a due marker holds, sealed: its key only has the hash.
#[derive(Serialize)]
struct DueRecord<'a> {
    name: &'a str,
}

/// Creates a due marker of `name` and returns its id. Its key is then the last of `unused`.
async fn create_due(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    expires_at_ms: u64,
    unused: &mut Vec<String>,
) -> Result<u64> {
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let mut id = [0u8; 8];
        getrandom::fill(&mut id).map_err(|e| anyhow::anyhow!("generating an expiry marker: {e}"))?;
        let id = u64::from_le_bytes(id);
        let key = due_key(collection, name, expires_at_ms, id);
        let created = put_json(backend, &key, &DueRecord { name }, None, cipher).await?;
        // Also after a conflict, which can be the answer to a write that did land.
        unused.push(key);
        if created == Cas::Ok {
            return Ok(id);
        }
    }
    crate::error::fail!(Conflict, "{name}: couldn't create its expiry marker, try again")
}

/// Drops the due marker of a deadline that `previous` was the record of, once that has been
/// replaced. Best-effort: a stale marker left behind is dropped by the first sweep after its
/// deadline.
async fn drop_replaced_due(backend: &dyn Backend, collection: &Collection, name: &str, previous: &ReverseMarker) {
    let deadline = match &previous.claim {
        // One of an older release doesn't say which due marker is its own. The next sweep
        // finds that one stale.
        Some(claim) => claim.deadline_ms,
        None => Some(previous.expires_at_ms),
    };
    match (deadline, previous.due_id) {
        (Some(deadline), Some(id)) => {
            delete_best_effort(backend, &due_key(collection, name, deadline, id)).await;
        }
        // Zero is what an absent record reads as.
        (Some(deadline), None) if previous.claim.is_none() && ![0, NEVER_MS, CLEARED_MS].contains(&deadline) => {
            let old = record_keys::find(backend, &deadline_prefix(collection, deadline), name, Read::Uncached).await;
            if let Ok(Found { at, etag: Some(_), .. }) = old {
                delete_best_effort(backend, &at.key).await;
            }
        }
        _ => {}
    }
}

/// Whether a sweep has claimed the entry `marker` belongs to.
///
/// "Never expires" as v0.7.1 stores it is the same value as a claim of v0.6.3, but only the
/// former has a due marker of its own.
async fn is_claimed(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    marker: &ReverseMarker,
) -> Result<bool> {
    if !marker.is_old_never_or_claim() {
        return Ok(marker.claim.is_some());
    }
    let never = deadline_prefix(collection, CLAIMED_FOR_PURGE_MS);
    if record_keys::find(backend, &never, name, Read::Uncached)
        .await?
        .etag
        .is_some()
    {
        return Ok(false);
    }
    // That marker goes once the deadline is replaced, or stored as `NEVER_MS` by a sweep:
    // without it, this is a claim only if the deadline is still the one it was.
    let Found { at, sealed, etag } = find_deadline(backend, collection, name, Read::Uncached).await?;
    let (current, _) = open_record::<ReverseMarker>(&at.key, (sealed, etag), cipher)?;
    Ok(current.is_old_never_or_claim())
}

/// Whether the entry a claim covers is no longer stored, so that all the claim
/// still has to do is go away.
async fn is_over(backend: &dyn Backend, entry_key: &str, claim: Option<&Claim>) -> Result<bool> {
    let Some(claim) = claim else { return Ok(false) };
    let (_, etag) = backend.get_uncached(entry_key).await?;
    Ok(etag.is_none() || etag != claim.entry_etag)
}

/// [`set_expiry`] for a deadline `ttl` from now. With [`Duration::MAX`], one that never comes.
///
/// With the `s3` and `r2` drivers "now" is the right time if this machine's clock is more than five minutes off, or the later
/// one if nothing tells which clock is right, see [`crate::clock_skew`].
pub async fn set_ttl(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    ttl: Duration,
) -> Result<()> {
    // Added as durations: a `SystemTime` that far ahead can't be computed on every
    // platform.
    let since_epoch = store_clock::now(backend)
        .await
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let deadline = NewDeadline {
        expires_at_ms: whole_ms(since_epoch.saturating_add(ttl)),
        set_at_ms: Some(whole_ms(since_epoch)),
        corrected_from_ms: None,
    };
    set_deadline(backend, cipher, collection, name, deadline).await
}

/// What [`crate::clock_skew::repair`] has to know of a stored deadline.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DeadlineRecord {
    /// It is over, never comes, or a sweep or [`move_deadline()`] is at it.
    Settled,
    At {
        expires_at_ms: u64,
        /// See [`ReverseMarker::set_at_ms`].
        set_at_ms: Option<u64>,
        is_corrected: bool,
    },
}

/// # Errors
///
/// If it is damaged or of a newer version.
pub(crate) fn open_deadline(key: &str, sealed: &[u8], cipher: &Cipher) -> Result<DeadlineRecord> {
    let (marker, _) = open_record::<ReverseMarker>(key, (sealed.to_vec(), None), cipher)?;
    let is_settled = marker.expires_at_ms >= NEVER_MS || marker.claim.is_some() || marker.twin.is_some();
    Ok(match is_settled {
        true => DeadlineRecord::Settled,
        false => DeadlineRecord::At {
            expires_at_ms: marker.expires_at_ms,
            set_at_ms: marker.set_at_ms,
            is_corrected: marker.corrected_from_ms.is_some(),
        },
    })
}

/// Replaces the deadline of `name` that `etag` is of, which is `replaced_ms`, by one that counts from `set_at_ms`, if that is
/// known. [`Cas::Conflict`] if it isn't that one by now.
pub(crate) async fn correct_deadline(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    (name, etag): (&str, &str),
    (replaced_ms, expires_at_ms, set_at_ms): (u64, u64, Option<u64>),
) -> Result<Cas> {
    let found = find_deadline(backend, collection, name, Read::Uncached).await?;
    if found.etag.as_deref() != Some(etag) {
        return Ok(Cas::Conflict);
    }
    let deadline = NewDeadline {
        expires_at_ms,
        set_at_ms,
        corrected_from_ms: Some(replaced_ms),
    };
    // Whichever isn't named by the deadline is dropped by the sweep that comes to it.
    set_found(backend, cipher, collection, deadline, found, &mut Vec::new()).await
}

/// What a stored [`ReverseMarker`] says about the entry `name` holds.
enum Deadline {
    None,
    At(u64),
    /// A sweep of v0.7.1 or older is deleting the entry. Its claim doesn't record
    /// the deadline it replaced, only that it had passed.
    Passed,
}

impl Deadline {
    async fn of(
        backend: &dyn Backend,
        cipher: &Cipher,
        collection: &Collection,
        name: &str,
        marker: &ReverseMarker,
    ) -> Result<Self> {
        if !is_claimed(backend, cipher, collection, name, marker).await? {
            return Ok(match marker.expires_at_ms {
                CLEARED_MS => Deadline::None,
                NEVER_MS => Deadline::At(u64::MAX),
                expires_at_ms => Deadline::At(expires_at_ms),
            });
        }
        // A claim on an earlier entry of that name is no deadline of this one.
        let entry_etag = backend.get_uncached(&collection.key(name)?).await?.1;
        let covered = marker.claim.as_ref().is_none_or(|claim| claim.entry_etag == entry_etag);
        if entry_etag.is_none() || !covered {
            return Ok(Deadline::None);
        }
        let replaced = marker.claim.as_ref().and_then(|claim| claim.deadline_ms);
        Ok(replaced.map_or(Deadline::Passed, Deadline::At))
    }
}

/// `name`'s current deadline, or `None` if it has none. One `get`, and one more while a
/// sweep is deleting the entry, or a few if that sweep is one of v0.6.3 or older, or if
/// v0.7.1 was told that the entry never expires, or if [`crate::compat::Step::MoveTimes`] is
/// at it or died there.
///
/// While a sweep is deleting the entry this is still the deadline that has passed,
/// or [`UNIX_EPOCH`] if the sweep is one of v0.7.1 or older, which didn't store it.
/// Once the entry is gone, or for one written since under the same name, it is
/// `None`, which also stands for a deadline later than this platform's
/// [`SystemTime`] can say.
///
/// It is by this machine's clock, to be compared with [`SystemTime::now`] or given to [`set_expiry`]: where that clock is
/// found to be wrong, the deadline is moved by as much as [`set_expiry`] does, the other way.
///
/// Cheap enough to call on every read, so a cache in `backend` may answer it: a
/// change made by another process can go unnoticed for the cache's TTL.
pub async fn expiry_of(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
) -> Result<Option<SystemTime>> {
    // As what is stored there, not as `ExpiryAt`, which takes any record with a
    // deadline in it, one of a later format included.
    let Found { at, sealed, etag } = find_deadline(backend, collection, name, Read::Cached).await?;
    let (marker, etag) = open_record::<ReverseMarker>(&at.key, (sealed, etag), cipher)?;
    if etag.is_none() {
        return Ok(None);
    }
    let marker = what_counts(backend, cipher, collection, name, marker).await?;
    Ok(match Deadline::of(backend, cipher, collection, name, &marker).await? {
        Deadline::None => None,
        Deadline::At(expires_at_ms) => match UNIX_EPOCH.checked_add(Duration::from_millis(expires_at_ms)) {
            Some(expires_at) if expires_at_ms < NEVER_MS => Some(store_clock::to_machine(backend, expires_at).await),
            never => never,
        },
        Deadline::Passed => Some(UNIX_EPOCH),
    })
}

/// The deadline a backup keeps for `name`: that of [`expiry_of`], except that one
/// known only to have passed is the time of the backup.
pub(crate) async fn expiry_to_back_up(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
) -> Result<Option<ExpiryAt>> {
    let Found { at, sealed, etag } = find_deadline(backend, collection, name, Read::Uncached).await?;
    let (marker, etag) = open_record::<ReverseMarker>(&at.key, (sealed, etag), cipher)?;
    if etag.is_none() {
        return Ok(None);
    }
    let marker = what_counts(backend, cipher, collection, name, marker).await?;
    Ok(match Deadline::of(backend, cipher, collection, name, &marker).await? {
        Deadline::None => None,
        Deadline::At(expires_at_ms) => Some(ExpiryAt { expires_at_ms }),
        Deadline::Passed => Some(ExpiryAt {
            expires_at_ms: store_clock::now_ms(backend).await,
        }),
    })
}

/// Gives `name` the deadline it has in a backup, or none, whatever it has now.
///
/// `true` if it was over a record that can't be read. No sweep claims the entry any more then, but
/// one may still delete the version there is now, so the caller has to write the entry after this.
///
/// # Errors
///
/// Those of [`set_expiry_ms`], and if a record of the deadline is of a newer version.
pub(crate) async fn restore_expiry(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    backed_up: Option<u64>,
) -> Result<bool> {
    let mut was_unreadable = false;
    let Found { at, sealed, etag } = find_deadline(backend, collection, name, Read::Uncached).await?;
    // Failing over one that can't be read would leave the restore unfinished for
    // good, and it is being replaced anyway. A `Conflict` is another one's, read
    // again below. One of a later format is not damage, and stays. It is written
    // over, not deleted, because that is conditional on every store.
    if let Some(etag) = etag
        && let Err(error) = open_readable::<ReverseMarker>(&at.key, &sealed, cipher)?
    {
        tracing::warn!(target: "s3db::ttl", collection = %collection.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "replacing a deadline that can't be read with the backup's");
        was_unreadable = true;
        match at.layout {
            Layout::Usual => replace_damaged_copy(backend, cipher, collection, name, &etag).await?,
            Layout::Hashed => {
                let _ = put_cleared(backend, cipher, &at, &etag, (false, None)).await?;
            }
        }
    }
    match backed_up {
        Some(expires_at_ms) => set_expiry_ms(backend, cipher, collection, name, expires_at_ms).await?,
        None => clear_expiry(backend, cipher, collection, name).await?,
    }
    Ok(was_unreadable)
}

/// Takes back the deadline that [`restore_expiry`] gave `name`, for an entry that turned out not
/// to be the backup's. One that somebody else has set since stays.
pub(crate) async fn take_back_expiry(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    given_ms: u64,
) -> Result<()> {
    // As `set_expiry_ms` stores it.
    clear_deadline(backend, cipher, collection, name, Some(given_ms.min(NEVER_MS))).await
}

/// Cancels `name`'s expiry, if it has one. Idempotent. After an `Ok`, no sweep
/// deletes the entry unless it is given a deadline again.
///
/// On a backend without [`Backend::delete_cas`] (R2, MinIO) the record of the
/// deadline is replaced by one that says there is none, and that small object stays
/// until the name is given a deadline again. Deleting it could take the deadline of
/// a [`set_expiry`] running at the same time. On any backend it is the same for a name
/// whose [`set_expiry`] or [`clear_expiry`] was once cut halfway, and whose marker a sweep
/// had to clean up, or for which this was called while the store could still apply what one of them had sent. This
/// doesn't wait for that, nor is it refused over it: with that object there, it does nothing when it lands.
///
/// # Errors
///
/// `name` may still expire; call this again. It also fails once a sweep has
/// begun deleting the entry, which is then past saving, except if it isn't known whether one has:
/// see [`set_expiry`]. [`ErrorKind::Unconfirmed`] too if it can't tell whether it cancelled the deadline that it found, and
/// there is one again: that one stays, as it may have been set after.
pub async fn clear_expiry(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str) -> Result<()> {
    clear_deadline(backend, cipher, collection, name, None).await
}

/// [`clear_expiry`], of any deadline or only of the one at `only_ms`.
async fn clear_deadline(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    only_ms: Option<u64>,
) -> Result<()> {
    let entry_key = collection.key(name)?;
    let mut in_doubt = None;
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let (found, has_late) = noticing_late(find_to_change(backend, cipher, collection, name)).await;
        let Found {
            at: reverse,
            sealed,
            etag,
        } = found?;
        let (current, etag) = open_record::<ReverseMarker>(&reverse.key, (sealed, etag), cipher)?;
        if only_ms.is_some_and(|only_ms| etag.is_none() || current.expires_at_ms != only_ms) {
            return Ok(());
        }
        let Some(etag) = etag else {
            // The deadline may still land, and the entry expire while somebody waits to cancel it. It is a creation, so
            // it does nothing once there is something.
            if !has_late || create_cleared(backend, cipher, collection, name).await? == Cas::Ok {
                return Ok(());
            }
            continue;
        };
        if current.expires_at_ms == CLEARED_MS {
            // Only where that is conditional, see `CLEARED_MS`, and nothing is to be kept from landing.
            if !current.fenced && current.twin.is_none() && !has_late {
                let _ = backend.delete_cas(&reverse.key, &etag).await;
            }
            return Ok(());
        }
        // It may have been set after this cancelled the one before, by somebody who counts on it.
        if let Some(error) = in_doubt {
            return Err(anyhow::Error::context(
                error,
                format!("{name}: cancelling its expiry, which there is another of: it was kept"),
            ));
        }
        // The sweep would go on and delete the entry after an `Ok` from here,
        // unless what it is deleting is gone already.
        if is_claimed(backend, cipher, collection, name, &current).await?
            && !is_over(backend, &entry_key, current.claim.as_ref()).await?
        {
            crate::error::fail!(
                Conflict,
                "{name}: an expiry sweep is currently purging this entry, too late to cancel it"
            );
        }
        // Conditional, so that a sweep claiming the entry since that read is
        // noticed. Only this marker decides: without it, a due marker left
        // behind is stale and the sweep drops it.
        let kept = (current.fenced || has_late, current.next_twin());
        match remove_reverse(backend, cipher, &reverse, &etag, kept).await {
            Ok(Cas::Ok) => {
                drop_replaced_due(backend, collection, name, &current).await;
                return Ok(());
            }
            Ok(Cas::Conflict) => {}
            Err(error) if is_version_gone(&error) => in_doubt = Some(error),
            Err(error) => return Err(error),
        }
    }
    crate::error::fail!(
        Conflict,
        "{name}: its expiry kept changing while it was being cancelled, try again"
    )
}

/// Ends the deadline whose record is the one `etag` names. Of several that try, one gets
/// [`Cas::Ok`]. `fenced` and `twin` are for what is written in its place, if either keeps it
/// from being deleted.
async fn remove_reverse(
    backend: &dyn Backend,
    cipher: &Cipher,
    reverse: &RecordKey<'_>,
    etag: &str,
    (fenced, twin): (bool, Option<Twin>),
) -> Result<Cas> {
    if !fenced && twin.is_none() {
        match backend.delete_cas(&reverse.key, etag).await {
            Err(e) if is_permanent(&e) => {}
            outcome => return outcome,
        }
    }
    put_cleared(backend, cipher, reverse, etag, (fenced, twin)).await
}

/// Writes that there is no deadline over the record `etag` names.
///
/// Checking the marker and then deleting it would not do: a sweep claiming the
/// entry in between loses its claim but not the delete it is about to send, and
/// the entry would go after its expiry was cancelled. The write is conditional
/// on every store, so it is what cancels.
async fn put_cleared(
    backend: &dyn Backend,
    cipher: &Cipher,
    reverse: &RecordKey<'_>,
    etag: &str,
    (fenced, twin): (bool, Option<Twin>),
) -> Result<Cas> {
    let cleared = ReverseMarker {
        format: RecordFormat::CURRENT,
        expires_at_ms: CLEARED_MS,
        fenced,
        twin,
        ..Default::default()
    };
    reverse.put(backend, cipher, &cleared, Some(etag)).await
}

/// Writes that `name` has no deadline where there is no record of one, so that none lands there later.
async fn create_cleared(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str) -> Result<Cas> {
    let cleared = ReverseMarker {
        format: RecordFormat::CURRENT,
        expires_at_ms: CLEARED_MS,
        fenced: true,
        ..Default::default()
    };
    let prefix = expiry_at_prefix(collection);
    let usual = RecordKey::new(&prefix, name, Layout::Usual);
    match usual.put(backend, cipher, &cleared, None).await {
        // The store refused the deadline there too, so it went to the other key.
        Err(error) if needs_hashed(name, &error) => {
            let hashed = RecordKey::new(&prefix, name, Layout::Hashed);
            hashed.put(backend, cipher, &cleared, None).await
        }
        created => created,
    }
}

/// Whether something is stored as `name`'s deadline that a restore has to leave
/// alone. A record that can't be read is, and a copy whose original can't be.
pub(crate) async fn has_expiry_record(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
) -> Result<bool> {
    let Found { at, sealed, etag } = find_deadline(backend, collection, name, Read::Uncached).await?;
    if etag.is_none() {
        return Ok(false);
    }
    let Ok(Ok(marker)) = open_readable::<ReverseMarker>(&at.key, &sealed, cipher) else {
        return Ok(true);
    };
    match what_counts(backend, cipher, collection, name, marker).await {
        Ok(marker) => Ok(marker.expires_at_ms != CLEARED_MS),
        // Damaged, or of a newer version. Failing would leave the restore unfinished for good.
        Err(error) if is_unreadable(&error) => Ok(true),
        Err(error) => Err(error),
    }
}

/// Removes every entry whose deadline has passed at `now`, usually
/// [`SystemTime::now`], and clears their markers. How is up to
/// [`ExpiryConfig::soft`]: by default they can be restored for a while.
///
/// Stops at the first deadline still in the future: due markers are keyed by
/// deadline, so ascending key order is chronological and everything past that
/// point is by definition not due.
///
/// A due marker whose entry has since been re-scheduled to a later deadline —
/// or removed by other means — is dropped without touching the entry, and
/// counted in [`ExpiryReport::stale_markers`]. That check is what makes
/// re-scheduling safe: the reverse marker, not the due marker, is the
/// authority on when an entry expires.
///
/// A sweep, a [`set_expiry`] or a [`clear_expiry`] cut off at any point leaves nothing that
/// the next sweep doesn't finish, on every backend.
///
/// "Never expires" as v0.7.1 stored it is stored anew the first time a sweep sees it, and
/// the due marker it had is dropped.
///
/// On a backend whose [`Backend::delete_cas`] always refuses, no entry can be
/// deleted: they are in [`ExpiryReport::failures`].
///
/// There, and on R2 and MinIO, the record of the deadline of an expired name is
/// replaced as [`clear_expiry`] does it: a small object stays for each until the name is given
/// a deadline again.
///
/// If this machine's clock is more than five minutes ahead of the time that [`crate::gc::sweep`] goes by, `now` is taken
/// back by as much, whatever it is: it usually comes from that clock. It is never moved forward, so with a clock that is
/// behind entries expire later. If the store doesn't say its time, nothing expires.
///
/// An entry with a deadline that is only [queued](crate::SpooledBackend::enqueue) expires as well: the write is dropped,
/// and a soft expiry has no copy of it to keep.
///
/// An entry that couldn't be expired doesn't stop the ones after it, and is **not
/// an error of this call**: it is in [`ExpiryReport::failures`]. Its markers stay
/// in place, so the next sweep picks it up where this one left it. An entry that
/// can't be decrypted is counted in [`ExpiryReport::unarchivable`] instead.
///
/// # Errors
///
/// When the due markers can't be listed. The entries that were listed before that
/// have been expired; the next sweep goes on with the rest.
pub async fn expire_due(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    now: SystemTime,
    config: &ExpiryConfig,
) -> Result<ExpiryReport> {
    expire_due_at(backend, cipher, collection, |time| time.given_ms(now), config).await
}

/// [`expire_due`] at this moment.
pub(crate) async fn expire_due_now(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    config: &ExpiryConfig,
) -> Result<ExpiryReport> {
    expire_due_at(backend, cipher, collection, SweepTime::now_ms, config).await
}

async fn expire_due_at(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    now_ms: impl Fn(SweepTime) -> u64 + Send,
    config: &ExpiryConfig,
) -> Result<ExpiryReport> {
    let prefix = due_prefix(collection);
    let mut sweep = Sweep {
        backend,
        cipher,
        collection,
        config,
        by_hash: None,
        report: ExpiryReport::default(),
    };
    let mut after: Option<String> = None;
    let last_page = 'pages: loop {
        let (page, time) = listed(backend, backend.list_page(&prefix, after.as_deref(), EXPIRY_PAGE)).await?;
        let now_ms = now_ms(time);
        for (key, _size) in &page.entries {
            let Some(due) = DueKey::parse(key, &prefix) else {
                // A key under `.expiry/` this module didn't write. Left alone
                // rather than guessed at: deleting an object whose layout
                // isn't understood is not a cleanup, it's data loss.
                continue;
            };
            if due.deadline > now_ms || due.deadline == u64::MAX {
                break 'pages page;
            }
            sweep.visit(key, due).await;
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => break page,
        }
    };

    // Those of "never" come last and are never due, so nothing else would drop them.
    let never = deadline_prefix(collection, u64::MAX);
    let mut page = if last_page.next_after.is_some() {
        backend.list_page(&never, None, EXPIRY_PAGE).await?
    } else {
        last_page
    };
    loop {
        for (key, _size) in page.entries.iter().filter(|(key, _)| key.starts_with(&never)) {
            if let Some(due) = DueKey::parse(key, &prefix) {
                sweep.visit(key, due).await;
            }
        }
        let Some(next) = page.next_after else { break };
        page = backend.list_page(&never, Some(&next), EXPIRY_PAGE).await?;
    }
    Ok(sweep.report)
}

/// One run of [`expire_due`].
struct Sweep<'a> {
    backend: &'a dyn Backend,
    cipher: &'a Cipher,
    collection: &'a Collection,
    config: &'a ExpiryConfig,
    /// Every name with a deadline at its usual key, by its hash. Only listed for a due
    /// marker that is damaged.
    by_hash: Option<HashMap<String, String>>,
    report: ExpiryReport,
}

impl Sweep<'_> {
    /// Does what the due marker at `key` asks for, and counts it.
    async fn visit(&mut self, key: &str, due: DueKey<'_>) {
        let known_name = match due.whose {
            Whose::Name(name) => Some(name.to_string()),
            Whose::Hash(_) => None,
        };
        let due = match self.read_due(key, due).await {
            Ok(Some(due)) => due,
            // Another sweep has dropped it since it was listed.
            Ok(None) => return,
            Err(e) => {
                tracing::warn!(target: "s3db::ttl", collection = %self.collection.prefix, cause = %crate::redact::cause(e.as_ref()), "couldn't tell whose an expiry marker is, the next sweep retries it");
                self.report.failures.push(ExpiryFailure {
                    name: known_name.unwrap_or_else(|| key.to_string()),
                    error: format!("{e:#}"),
                });
                return;
            }
        };
        let (backend, cipher, collection) = (self.backend, self.cipher, self.collection);
        let outcome = if due.deadline == u64::MAX {
            settle_never(backend, cipher, collection, &due).await
        } else {
            expire_one(backend, cipher, collection, &due, self.config).await
        };
        match outcome {
            Ok(Outcome::Expired) => self.report.expired += 1,
            Ok(Outcome::Stale) => self.report.stale_markers += 1,
            Ok(Outcome::Kept) => {}
            Ok(Outcome::Unarchivable) => {
                self.report.unarchivable += 1;
                tracing::warn!(target: "s3db::ttl", collection = %collection.prefix, name = %crate::redact::name(&due.name), "a due entry can't be decrypted, so it can't be archived and was not expired");
            }
            Err(e) => {
                tracing::warn!(target: "s3db::ttl", collection = %collection.prefix, name = %crate::redact::name(&due.name), cause = %crate::redact::cause(e.as_ref()), "couldn't expire an entry, the next sweep retries it");
                let error = format!("{e:#}");
                self.report.failures.push(ExpiryFailure { name: due.name, error });
            }
        }
    }

    /// `None` if it is gone.
    ///
    /// Only for the name is what a due marker holds read, so a damaged one doesn't keep its
    /// entry from expiring: the deadline tells it as well, by a key with the same hash or
    /// with the name itself.
    async fn read_due(&mut self, key: &str, due: DueKey<'_>) -> Result<Option<DueMarker>> {
        let (sealed, etag) = self.backend.get_uncached(key).await?;
        let Some(etag) = etag else { return Ok(None) };
        let name = match due.whose {
            Whose::Name(name) => name.to_string(),
            Whose::Hash(hash) => match record_keys::name_of(key, &sealed, hash, self.cipher) {
                Ok(name) => name,
                Err(damage) if is_corrupt(&damage) => match self.name_with_hash(hash).await? {
                    Some(name) => name,
                    None => return Err(damage),
                },
                Err(error) => return Err(error),
            },
        };
        validate_path(&name, "entity name")?;
        Ok(Some(DueMarker {
            key: key.to_string(),
            etag,
            deadline: due.deadline,
            id: due.id,
            name,
        }))
    }

    /// Whose deadline has a key with that hash.
    async fn name_with_hash(&mut self, hash: &str) -> Result<Option<String>> {
        let prefix = expiry_at_prefix(self.collection);
        let hashed = record_keys::hashed_key(&prefix, hash);
        if let Ok(Some(name)) = record_keys::name_at(self.backend, self.cipher, &hashed, hash).await {
            return Ok(Some(name));
        }
        if self.by_hash.is_none() {
            let keys = list_all_keys(self.backend, &prefix).await?;
            let names = keys.iter().filter_map(|key| match record_keys::recorded(key, &prefix) {
                Some(Whose::Name(name)) => Some((digest(name.as_bytes()), name.to_string())),
                _ => None,
            });
            self.by_hash = Some(names.collect());
        }
        Ok(self.by_hash.as_ref().and_then(|names| names.get(hash).cloned()))
    }
}

/// What the key of a due marker tells.
struct DueKey<'a> {
    deadline: u64,
    /// `None` for one that an older release wrote.
    id: Option<u64>,
    whose: Whose<'a>,
}

impl<'a> DueKey<'a> {
    /// `None` if this module didn't write that key.
    fn parse(key: &'a str, prefix: &str) -> Option<Self> {
        let rest = key.strip_prefix(prefix)?;
        let (bucket, file) = rest.split_once('/')?;
        let deadline = ordinal::decode_u64(bucket)?;
        let (whose, id) = match record_keys::unique(file) {
            Some((hash, id)) => (Whose::Hash(hash), Some(id)),
            None => (record_keys::whose(file)?, None),
        };
        Some(DueKey { deadline, id, whose })
    }
}

/// A due marker that a sweep has found.
struct DueMarker {
    key: String,
    etag: String,
    deadline: u64,
    /// See [`DueKey::id`].
    id: Option<u64>,
    name: String,
}

impl DueMarker {
    /// Drops this marker, which the reverse one doesn't name and never will.
    ///
    /// `Stale` only if it was this call that dropped it, so that of several sweeps one
    /// counts it. A plain delete doesn't tell, and two may say so.
    async fn drop_stale(&self, backend: &dyn Backend) -> Outcome {
        match backend.delete_cas(&self.key, &self.etag).await {
            Ok(Cas::Ok) => return Outcome::Stale,
            Err(e) if is_permanent(&e) => {}
            // Were it still there, the next sweep would find it.
            Ok(Cas::Conflict) | Err(_) => return Outcome::Kept,
        }
        match backend.get_uncached(&self.key).await {
            Ok((_, Some(_))) if delete_confirmed(backend, &self.key).await.is_ok() => Outcome::Stale,
            _ => Outcome::Kept,
        }
    }

    /// [`Self::drop_stale`] when the reverse marker, found as `found` and `current`, doesn't
    /// name this one and it isn't known whether it ever did.
    async fn drop_unnamed(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        collection: &Collection,
        (reverse, etag): (&RecordKey<'_>, Option<&str>),
        current: ReverseMarker,
    ) -> Result<Outcome> {
        // Only older releases write these, and none may be running.
        if self.id.is_none() {
            return Ok(self.drop_stale(backend).await);
        }
        // Without a reverse marker, another sweep or a `clear_expiry` may have just removed
        // it, and be about to drop this one. The fence would leave a record for nothing.
        if etag.is_none() && backend.get_uncached(&self.key).await?.1.is_none() {
            return Ok(Outcome::Kept);
        }
        let fence = ReverseMarker {
            format: RecordFormat::CURRENT,
            expires_at_ms: if etag.is_some() {
                current.expires_at_ms
            } else {
                CLEARED_MS
            },
            fenced: true,
            ..current
        };
        let fenced = match reverse.put(backend, cipher, &fence, etag).await {
            Err(error) if etag.is_none() && needs_hashed(&self.name, &error) => {
                let hashed = RecordKey::new(&expiry_at_prefix(collection), &self.name, Layout::Hashed);
                hashed.put(backend, cipher, &fence, None).await?
            }
            fenced => fenced?,
        };
        // It may have been named just now: the next sweep looks again.
        if fenced == Cas::Conflict {
            return Ok(Outcome::Kept);
        }
        Ok(self.drop_stale(backend).await)
    }
}

/// What a sweep did about one due marker.
enum Outcome {
    Expired,
    Stale,
    /// Nothing for this sweep to count: another one or a renewal got in between, the
    /// marker couldn't be dropped, or it went without a deadline ending. If it is still
    /// there, the next sweep decides.
    Kept,
    /// Left in place with its deadline and unclaimed.
    Unarchivable,
}

/// For a due marker of `u64::MAX`, which only older releases write. Theirs is what told "never
/// expires" from a claim, so that has to be stored as [`NEVER_MS`] before the marker goes.
async fn settle_never(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    due: &DueMarker,
) -> Result<Outcome> {
    let Found { at, sealed, etag } = find_deadline(backend, collection, &due.name, Read::Uncached).await?;
    let (current, etag) = open_record::<ReverseMarker>(&at.key, (sealed, etag), cipher)?;
    if etag.is_some() && current.is_old_never_or_claim() {
        let never = ReverseMarker {
            format: RecordFormat::CURRENT,
            expires_at_ms: NEVER_MS,
            ..current
        };
        if at.put(backend, cipher, &never, etag.as_deref()).await? == Cas::Ok {
            delete_best_effort(backend, &due.key).await;
        }
        return Ok(Outcome::Kept);
    }
    due.drop_unnamed(backend, cipher, collection, (&at, etag.as_deref()), current)
        .await
}

async fn expire_one(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    due: &DueMarker,
    config: &ExpiryConfig,
) -> Result<Outcome> {
    let name = due.name.as_str();
    let entry_key = collection.key(name)?;
    let Found {
        at: mut reverse,
        sealed,
        etag,
    } = find_deadline(backend, collection, name, Read::Uncached).await?;
    let (mut current, mut etag) = open_record::<ReverseMarker>(&reverse.key, (sealed, etag), cipher)?;
    if matches!(current.twin, Some(Twin::CopyOf(_))) {
        // What it was copied from may have been cancelled or changed since. Only looking
        // would not do: a call that found that one before the copy was there can still
        // cancel it, and the claim below is on the copy.
        move_deadline(backend, cipher, collection, name).await?;
        let found = find_deadline(backend, collection, name, Read::Uncached).await?;
        reverse = found.at;
        (current, etag) = open_record::<ReverseMarker>(&reverse.key, (found.sealed, found.etag), cipher)?;
    }
    let Some(etag) = etag else {
        // Cleared, or never existed.
        return due
            .drop_unnamed(backend, cipher, collection, (&reverse, None), current)
            .await;
    };
    let claimed = is_claimed(backend, cipher, collection, name, &current).await?;
    if !current.is_led_to_by(due, claimed) {
        // Re-scheduled: this due marker is stale, and nothing else here has
        // been touched, so there's nothing to race.
        return due
            .drop_unnamed(backend, cipher, collection, (&reverse, Some(&etag)), current)
            .await;
    }

    let (read, queued) = noticing_queued(Look::AtDigests, backend.get_uncached(&entry_key)).await;
    let (sealed, entry_etag) = read?;
    let mut purge = Purge {
        backend,
        cipher,
        collection,
        due,
        reverse,
        entry_key: &entry_key,
        resumed: claimed,
        claim: Claim {
            entry_etag,
            takeovers: 0,
            deadline_ms: (!claimed).then_some(due.deadline),
            queued: queued.digests(),
        },
        due_id: current.due_id,
        // A marker with an id that leads to a record without one: whoever wrote it may
        // still be about to name it, and it goes when this is done.
        fenced: current.fenced || (current.due_id.is_none() && due.id.is_some()),
        twin: current.next_twin(),
        corrected_from_ms: current.corrected_from_ms,
    };
    if let Some(earlier) = current.claim {
        let is_delivered = earlier.covers_delivered(&sealed);
        if purge.claim.entry_etag.is_some() && purge.claim.entry_etag != earlier.entry_etag && !is_delivered {
            return purge.release(&etag).await;
        }
        purge.claim = Claim {
            takeovers: earlier.takeovers.saturating_add(1),
            ..earlier
        };
    }
    // Claim the reverse marker before deleting anything: no conditional delete
    // of the entry could notice its deadline moving, since that lives in
    // another object. `Cas::Ok` means nothing else touched it in between --
    // only then is it safe to actually delete the entry.
    if purge.write_claim(&etag).await? == Cas::Ok {
        return purge.run(config).await;
    }
    // This due marker is what brings a later sweep back to the entry, so it only
    // goes once the deadline really moved: another sweep's claim may never be
    // finished by the sweep that wrote it. Whoever moved it drops the marker, or the
    // next sweep does.
    Ok(Outcome::Kept)
}

/// The deletion of one entry whose reverse marker holds this sweep's claim.
struct Purge<'a> {
    backend: &'a dyn Backend,
    cipher: &'a Cipher,
    collection: &'a Collection,
    /// The marker that led here.
    due: &'a DueMarker,
    reverse: RecordKey<'a>,
    entry_key: &'a str,
    /// The entry that the claim covers may have been deleted: by the earlier sweep that
    /// started it, or by a delete of this one that is in doubt.
    resumed: bool,
    claim: Claim,
    /// See [`ReverseMarker::due_id`].
    due_id: Option<u64>,
    /// See [`ReverseMarker::fenced`].
    fenced: bool,
    /// For what this sweep writes at `reverse`.
    twin: Option<Twin>,
    /// See [`ReverseMarker::corrected_from_ms`]. The deadline may be given back.
    corrected_from_ms: Option<u64>,
}

impl Purge<'_> {
    async fn write_claim(&self, marker_etag: &str) -> Result<Cas> {
        let marker = ReverseMarker {
            format: RecordFormat::CURRENT,
            expires_at_ms: CLAIMED_FOR_PURGE_MS,
            claim: Some(self.claim.clone()),
            due_id: self.due_id,
            fenced: self.fenced,
            twin: self.twin.clone(),
            set_at_ms: None,
            corrected_from_ms: self.corrected_from_ms,
        };
        self.reverse
            .put(self.backend, self.cipher, &marker, Some(marker_etag))
            .await
    }

    /// Deletes the entry, then its markers.
    ///
    /// Another sweep can take the claim over at any point, since nothing tells
    /// one whose sweep died from one still being worked on. That is why every
    /// delete is bound to an etag: the slower sweep must not touch an entry
    /// created after the faster one was done.
    async fn run(mut self, config: &ExpiryConfig) -> Result<Outcome> {
        let (backend, cipher) = (self.backend, self.cipher);
        // Why the entry can't be deleted, once that is known.
        let mut refused = None;
        let mut attempt = 0;
        loop {
            let (read, queued) = before_removing_key(Look::AtDigests, backend.get_uncached(self.entry_key)).await;
            let (sealed, entry_etag) = read?;
            // Read after the entry: a claim still standing now proves that no
            // other sweep had deleted the entry before that read.
            let (marker, marker_etag) =
                get_record_or_default::<ReverseMarker>(backend, &self.reverse.key, cipher).await?;
            let Some(claim_etag) = marker_etag.filter(|_| marker.claim.as_ref() == Some(&self.claim)) else {
                return refused.map_or(Ok(Outcome::Kept), Err);
            };
            if entry_etag.is_some() {
                let rewritten = entry_etag != self.claim.entry_etag;
                if rewritten && self.resumed && !self.claim.covers_delivered(&sealed) {
                    return self.release(&claim_etag).await;
                }
                if refused.is_none() && attempt == MAX_UPDATE_ATTEMPTS {
                    refused = Some(anyhow::anyhow!(
                        "{}: too many CAS conflicts (gave up after {MAX_UPDATE_ATTEMPTS} attempts)",
                        self.entry_key
                    ));
                }
                if let Some(refusal) = refused {
                    self.give_back_or_warn(&claim_etag).await;
                    return Err(refusal);
                }
                if rewritten {
                    // Nobody has deleted anything under this claim, so this is the
                    // entry that was due, rewritten since. The claim has to name it
                    // before it goes, for whoever finishes the job if this doesn't.
                    self.claim.entry_etag = entry_etag;
                    if self.write_claim(&claim_etag).await? == Cas::Conflict {
                        return Ok(Outcome::Kept);
                    }
                    attempt += 1;
                    continue;
                }
            }
            // As one that is stored and was written since the claim of an earlier sweep, one that is queued then may be
            // of a name used again: it stays.
            let covered = queued.with_digests(&self.claim.queued);
            let is_queued = entry_etag.is_none() && !queued.is_empty() && (!self.resumed || !covered.is_empty());
            if is_queued {
                let dropped = if self.resumed {
                    queued.drop_these(backend, covered).await
                } else {
                    queued.drop_all(backend).await
                };
                match dropped {
                    Ok(Cas::Ok) => {}
                    // Delivered meanwhile: it is deleted like any other.
                    Ok(Cas::Conflict) => {
                        tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
                        continue;
                    }
                    // Without this the next sweep would be one that goes on with this claim.
                    Err(e) => {
                        self.give_back_or_warn(&claim_etag).await;
                        return Err(e);
                    }
                }
            }
            let outcome = match entry_etag {
                None if is_queued => SoftPurge::Confirmed(PurgeState::Purged),
                // Nor was there one when this claim was made, so no sweep removed it.
                None if self.claim.entry_etag.is_none() => return self.drop_markers(&claim_etag).await,
                None => SoftPurge::Confirmed(PurgeState::Purged),
                Some(_) if config.soft && cipher.open(self.entry_key, &sealed).is_err() => {
                    return Ok(match self.unclaim(&claim_etag).await? {
                        Cas::Ok => Outcome::Unarchivable,
                        Cas::Conflict => Outcome::Kept,
                    });
                }
                Some(etag) if config.soft => {
                    self.collection
                        .purge_soft(backend, cipher, &self.due.name, &sealed, &etag)
                        .await?
                }
                Some(etag) => match delete_marking(backend, self.entry_key, &etag).await {
                    Ok(Cas::Ok) => SoftPurge::Confirmed(PurgeState::Purged),
                    Ok(Cas::Conflict) => SoftPurge::Raced,
                    Err(e) if is_version_gone(&e) => SoftPurge::InDoubt(e),
                    Err(e) => SoftPurge::Unconfirmed(e),
                },
            };
            match outcome {
                SoftPurge::Confirmed(_) => {
                    // Another sweep may have taken the claim over meanwhile and found the
                    // entry gone. Only one of the two can end it, on every store, so that
                    // is the one that counts the entry.
                    if self.end_claim(&claim_etag).await? == Cas::Conflict {
                        return Ok(Outcome::Kept);
                    }
                    delete_best_effort(backend, &self.due.key).await;
                    return Ok(Outcome::Expired);
                }
                SoftPurge::Unconfirmed(e) if is_permanent(&e) => refused = Some(e),
                // The delete may still land, and a deadline set meanwhile would
                // not stop it: the claim stays until a sweep knows.
                SoftPurge::Unconfirmed(e) => return Err(e),
                // From here on it is as for a sweep that goes on with this claim: the entry it covers may have been
                // deleted, and what there is now be of a name used again.
                SoftPurge::InDoubt(_) => self.resumed = true,
                SoftPurge::Raced => {
                    tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
                    attempt += 1;
                }
            }
        }
    }

    async fn give_back_or_warn(&self, claim_etag: &str) {
        if let Err(e) = self.give_back(claim_etag).await {
            tracing::warn!(target: "s3db::ttl", collection = %self.collection.prefix, name = %crate::redact::name(&self.due.name), cause = %crate::redact::cause(e.as_ref()), "couldn't release an entry that was not expired, the next sweep retries it");
        }
    }

    /// [`Self::unclaim`] for an entry this sweep couldn't delete. The tombstone
    /// of a soft delete goes first: while it is owed, [`crate::gc::sweep`] could
    /// delete the entry after its deadline was moved.
    async fn give_back(&self, claim_etag: &str) -> Result<Cas> {
        if let Some(etag) = &self.claim.entry_etag {
            self.collection
                .withdraw_owed_delete(self.backend, self.cipher, &self.due.name, etag)
                .await?;
        }
        self.unclaim(claim_etag).await
    }

    /// Gives the entry its deadline back without the claim. Nothing was deleted
    /// under it, and left there it makes [`set_expiry`] and [`clear_expiry`]
    /// refuse an entry that no sweep is going to remove.
    async fn unclaim(&self, claim_etag: &str) -> Result<Cas> {
        // The due marker that led here may be a stale one of another deadline.
        let deadline = self.claim.deadline_ms.unwrap_or(self.due.deadline);
        let (backend, cipher) = (self.backend, self.cipher);
        // A claim over a deadline of an older release names none.
        let mut created = Vec::new();
        let due_id = match self.due_id {
            Some(id) => id,
            None => create_due(backend, cipher, self.collection, &self.due.name, deadline, &mut created).await?,
        };
        let marker = ReverseMarker {
            format: RecordFormat::CURRENT,
            expires_at_ms: deadline,
            claim: None,
            due_id: Some(due_id),
            fenced: self.fenced,
            twin: self.twin.clone(),
            set_at_ms: None,
            corrected_from_ms: self.corrected_from_ms,
        };
        // `create_due` comes after the read that gave `claim_etag`, as in `set_expiry`.
        let cas = self.reverse.put(backend, cipher, &marker, Some(claim_etag)).await?;
        if cas == Cas::Ok && self.due_id.is_none() {
            delete_best_effort(backend, &self.due.key).await;
        }
        Ok(cas)
    }

    /// Ends an earlier sweep's claim without touching the entry, which isn't
    /// the one it covers. Most likely that one was deleted and the name used
    /// again; an entry merely rewritten since looks the same, and keeping it
    /// without a deadline is the mistake that can be undone.
    async fn release(&self, claim_etag: &str) -> Result<Outcome> {
        self.drop_markers(claim_etag).await
    }

    /// `Kept` if the reverse marker is no longer the one `claim_etag` names. The due
    /// marker goes last, and only with the claim: it is the only way a sweep finds a
    /// claim that is still there.
    async fn drop_markers(&self, claim_etag: &str) -> Result<Outcome> {
        if self.end_claim(claim_etag).await? == Cas::Conflict {
            return Ok(Outcome::Kept);
        }
        // Only one sweep gets here, so it is the one to count it.
        Ok(match delete_confirmed(self.backend, &self.due.key).await {
            Ok(()) => Outcome::Stale,
            Err(_) => Outcome::Kept,
        })
    }

    /// Removes the reverse marker that `claim_etag` names. Of several sweeps with the
    /// same claim, or one taken over from another, only one gets [`Cas::Ok`].
    ///
    /// Without conditional deletes the claim is ended as [`clear_expiry`] cancels a
    /// deadline. Left there, every later sweep would take it over and fail again.
    async fn end_claim(&self, claim_etag: &str) -> Result<Cas> {
        let kept = (self.fenced, self.twin.clone());
        remove_reverse(self.backend, self.cipher, &self.reverse, claim_etag, kept).await
    }
}
