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
//! `<prefix>/.expiry/<expires-at as an ordinal>/<name>.json`, so
//! [`Backend::list_page`]'s ascending key order *is* time order:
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

use crate::backend::{Backend, Cas, delete_entry, is_permanent};
use crate::cipher::Cipher;
use crate::clock;
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS, PurgeState, SoftPurge, UPDATE_BASE_BACKOFF};
use crate::error::is_corrupt;
use crate::naming::validate_path;
use crate::ordinal;
use crate::payload::{delete_confirmed, get_record_or_default, open_record};
use crate::record_format::{RecordFormat, decode_readable};
use crate::record_keys::{self, Found, Layout, Read, RecordKey, Whose, needs_hashed};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Due markers examined per page. They carry no body, so a page is pure key
/// listing.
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
    pub failures: Vec<ExpiryFailure>,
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

/// The due marker is in the same [`Layout`] as the deadline, since what refuses the usual
/// key of one for its length refuses the other's, which ends the same way. Only on the
/// `files` engine may it be at its hashed key with the deadline at its usual one: another
/// name can be in the way of the marker alone.
fn due_key<'a>(collection: &Collection, name: &'a str, layout: Layout, expires_at_ms: u64) -> Result<RecordKey<'a>> {
    validate_path(name, "entity name")?;
    let prefix = format!("{}{}/", due_prefix(collection), ordinal::encode_u64(expires_at_ms));
    Ok(RecordKey::new(&prefix, name, layout))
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

/// Schedules `name` for removal at or after `expires_at`.
///
/// Re-scheduling is supported: the deadline this replaces no longer counts. Its
/// due marker is dropped too, except on a backend without [`Backend::delete_cas`]
/// (R2, MinIO), where it stays until [`expire_due`] comes to it. Nothing here
/// changes the entry itself, so scheduling an expiry for a name that doesn't
/// exist yet is allowed — [`expire_due`] will simply find nothing to remove.
///
/// # Errors
///
/// Among others, while a sweep is deleting the entry `name` holds, and for an
/// `expires_at` before 1970, which only a clock that isn't set gives.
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
    set_expiry_ms(backend, cipher, collection, name, whole_ms(since_epoch)).await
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
    let mut is_hashed = false;
    let mut attempts = 0;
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
        let mut found = find_deadline(backend, collection, name, Read::Uncached).await?;
        if is_hashed && found.etag.is_none() {
            found.at = RecordKey::new(&expiry_at_prefix(collection), name, Layout::Hashed);
        }
        let is_new = found.etag.is_none() && found.at.layout == Layout::Usual;
        match set_found(backend, cipher, collection, expires_at_ms, found).await {
            Ok(Cas::Ok) => return Ok(()),
            Ok(Cas::Conflict) => attempts += 1,
            // Not every store refuses to read a key that it refuses to write.
            Err(error) if is_new && needs_hashed(name, &error) => {
                is_hashed = true;
                // Written before it was known that the deadline can't be there too. A sweep
                // would only find it stale.
                let due = due_key(collection, name, Layout::Usual, expires_at_ms)?;
                if let Ok(due) = DueMarkerSeen::read(backend, due).await {
                    due.drop(backend).await;
                }
            }
            Err(error) => return Err(error),
        }
    }
    crate::error::fail!(
        Conflict,
        "{name}: lost the race to set its expiry to {expires_at_ms}ms too many times, try again"
    )
}

/// One attempt of [`set_expiry_ms`], over what was found stored.
async fn set_found(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    expires_at_ms: u64,
    found: Found<'_>,
) -> Result<Cas> {
    let Found {
        at: reverse,
        sealed,
        etag,
    } = found;
    let (name, layout) = (reverse.name, reverse.layout);
    let entry_key = collection.key(name)?;
    let (previous_value, reverse_etag) = open_record::<ReverseMarker>(&reverse.key, (sealed, etag), cipher)?;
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
    if is_claimed(backend, collection, name, &previous_value).await?
        && !is_over(backend, &entry_key, previous_value.claim.as_ref()).await?
    {
        crate::error::fail!(
            Conflict,
            "{name}: an expiry sweep is currently purging this entry; retry once it's gone"
        );
    }
    // Due marker before the reverse one: if this process dies in between, the
    // worst case is a superseded marker that the sweep recognizes as stale,
    // never an entry whose expiry was forgotten. A `Cas::Conflict` just means
    // that an earlier attempt at the same deadline already created it. Not
    // before the check above, which tells a claim of v0.6.3 from a deadline of
    // `u64::MAX` by the marker this would create.
    let mut new_due = due_key(collection, name, layout, expires_at_ms)?;
    match put_due(backend, cipher, &new_due, None).await {
        Err(error) if layout == Layout::Usual && needs_hashed(name, &error) => {
            new_due = due_key(collection, name, Layout::Hashed, expires_at_ms)?;
            let _ = put_due(backend, cipher, &new_due, None).await?;
        }
        created => {
            let _ = created?;
        }
    }
    // A claim doesn't say which due marker is its own; the next sweep finds
    // that one stale.
    let old_due =
        if reverse_etag.is_some() && previous_value.claim.is_none() && previous_value.expires_at_ms != expires_at_ms {
            let old_due = due_key(collection, name, layout, previous_value.expires_at_ms)?;
            Some(DueMarkerSeen::find(backend, collection, old_due, previous_value.expires_at_ms).await?)
        } else {
            None
        };
    let marker = ReverseMarker {
        format: RecordFormat::CURRENT,
        expires_at_ms,
        claim: None,
    };
    let stored = reverse.put(backend, cipher, &marker, reverse_etag.as_deref()).await?;
    if stored == Cas::Ok {
        renew_due(backend, cipher, &new_due).await?;
        if let Some(old_due) = old_due {
            old_due.drop(backend).await;
        }
    }
    Ok(stored)
}

/// What a due marker holds, besides the name if its key doesn't tell. It means nothing: it
/// only has to differ from any other's, so that writing it again is a new version on every
/// store.
#[derive(Serialize)]
struct DueRecord {
    unique: u64,
}

async fn put_due(
    backend: &dyn Backend,
    cipher: &Cipher,
    due: &RecordKey<'_>,
    expected_etag: Option<&str>,
) -> Result<Cas> {
    let mut unique = [0u8; 8];
    getrandom::fill(&mut unique).map_err(|e| anyhow::anyhow!("generating an expiry marker: {e}"))?;
    let record = DueRecord {
        unique: u64::from_le_bytes(unique),
    };
    due.put(backend, cipher, &record, expected_etag).await
}

/// Writes the due marker of a deadline that has just been set, whether it is
/// there or not. Somebody may have found it stale before the deadline was set
/// and be about to delete it; as a new version it survives that.
async fn renew_due(backend: &dyn Backend, cipher: &Cipher, due: &RecordKey<'_>) -> Result<()> {
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let etag = backend.get_uncached(&due.key).await?.1;
        if put_due(backend, cipher, due, etag.as_deref()).await? == Cas::Ok {
            return Ok(());
        }
    }
    crate::error::fail!(
        Conflict,
        "{}: kept changing while its deadline was being set, try again",
        due.key
    )
}

/// A due marker as it was before whatever decided that it can go. The same
/// deadline may be set again after that, and its marker has to stay.
struct DueMarkerSeen<'a> {
    at: RecordKey<'a>,
    etag: Option<String>,
}

impl<'a> DueMarkerSeen<'a> {
    async fn read(backend: &dyn Backend, at: RecordKey<'a>) -> Result<Self> {
        let etag = backend.get_uncached(&at.key).await?.1;
        Ok(DueMarkerSeen { at, etag })
    }

    /// The marker of `deadline`, at `at` or else at its hashed key, see [`due_key`].
    async fn find(backend: &dyn Backend, collection: &Collection, at: RecordKey<'a>, deadline: u64) -> Result<Self> {
        let hashed = due_key(collection, at.name, Layout::Hashed, deadline)?;
        match record_keys::read(backend, at, Read::Uncached).await {
            Ok(Found { at, etag, .. }) => Ok(DueMarkerSeen { at, etag }),
            Err(error) if needs_hashed(hashed.name, &error) => Self::read(backend, hashed).await,
            Err(error) => Err(error),
        }
    }

    /// Best-effort: a stale marker left behind is dropped by the first sweep after
    /// its deadline. On a backend without [`Backend::delete_cas`] that is always
    /// so. A plain delete here could hit the marker of the same deadline set again,
    /// and a process dying right then would leave an entry that never expires.
    async fn drop(&self, backend: &dyn Backend) {
        if let Some(etag) = &self.etag {
            let _ = backend.delete_cas(&self.at.key, etag).await;
        }
    }

    /// [`Self::drop`] for a sweep that found the marker, filed under `deadline`,
    /// stale. Without conditional deletes it goes with a plain one, or every later
    /// sweep would find it again.
    ///
    /// What makes that safe is the look at the deadline afterwards. Whoever sets
    /// this one again stores it before renewing the marker, so either the renewal
    /// comes after the delete, or the deadline is seen here and the marker put back.
    ///
    /// `Stale` only if it was this call that dropped it, so that of several sweeps one
    /// counts it. A plain delete doesn't tell, and two may say so.
    async fn drop_stale(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        reverse_key: &str,
        deadline: u64,
    ) -> Result<DueMarker> {
        let Some(etag) = &self.etag else {
            return Ok(DueMarker::Kept);
        };
        match backend.delete_cas(&self.at.key, etag).await {
            Ok(Cas::Ok) => return Ok(DueMarker::Stale),
            Err(e) if is_permanent(&e) => {}
            // Were it still there, the next sweep would find it.
            Ok(Cas::Conflict) | Err(_) => return Ok(DueMarker::Kept),
        }
        match backend.get_uncached(&self.at.key).await {
            Ok((_, current)) if current.as_ref() == Some(etag) => {}
            _ => return Ok(DueMarker::Kept),
        }
        let dropped = delete_confirmed(backend, &self.at.key).await;
        let in_force = match get_record_or_default::<ReverseMarker>(backend, reverse_key, cipher).await {
            Ok((current, etag)) => etag.is_some() && needs_due_marker(&current, deadline),
            // A marker too many is only stale; one too few is an entry that never expires.
            Err(_) => true,
        };
        if !in_force {
            return Ok(if dropped.is_ok() {
                DueMarker::Stale
            } else {
                DueMarker::Kept
            });
        }
        renew_due(backend, cipher, &self.at)
            .await
            .context("its deadline was set again and couldn't be scheduled, set it once more")?;
        Ok(DueMarker::Kept)
    }
}

/// Whether the due marker filed under `deadline` is what brings a sweep to the
/// entry `current` belongs to: its deadline is that one, or a sweep has claimed it
/// and may never finish.
fn needs_due_marker(current: &ReverseMarker, deadline: u64) -> bool {
    [CLAIMED_FOR_PURGE_MS, deadline].contains(&current.expires_at_ms)
}

/// Whether a sweep has claimed the entry `marker` belongs to.
///
/// "Never expires" asked for as `u64::MAX` stores the same value as a claim of
/// v0.6.3, but only a real deadline has a due marker of its own.
async fn is_claimed(
    backend: &dyn Backend,
    collection: &Collection,
    name: &str,
    marker: &ReverseMarker,
) -> Result<bool> {
    if marker.claim.is_some() || marker.expires_at_ms != CLAIMED_FOR_PURGE_MS {
        return Ok(marker.claim.is_some());
    }
    let never = format!(
        "{}{}/",
        due_prefix(collection),
        ordinal::encode_u64(CLAIMED_FOR_PURGE_MS)
    );
    let due = record_keys::find(backend, &never, name, Read::Uncached).await?;
    Ok(due.etag.is_none())
}

/// Whether the entry a claim covers is no longer stored, so that all the claim
/// still has to do is go away.
async fn is_over(backend: &dyn Backend, entry_key: &str, claim: Option<&Claim>) -> Result<bool> {
    let Some(claim) = claim else { return Ok(false) };
    let (_, etag) = backend.get_uncached(entry_key).await?;
    Ok(etag.is_none() || etag != claim.entry_etag)
}

/// Convenience over [`set_expiry`]: a deadline `ttl` from now. With
/// [`Duration::MAX`], one that never comes.
pub async fn set_ttl(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    ttl: Duration,
) -> Result<()> {
    // Added as durations: a `SystemTime` that far ahead can't be computed on every
    // platform.
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let expires_at_ms = whole_ms(since_epoch.saturating_add(ttl));
    set_expiry_ms(backend, cipher, collection, name, expires_at_ms).await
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
    async fn of(backend: &dyn Backend, collection: &Collection, name: &str, marker: &ReverseMarker) -> Result<Self> {
        if !is_claimed(backend, collection, name, marker).await? {
            return Ok(match marker.expires_at_ms {
                CLEARED_MS => Deadline::None,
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

/// `name`'s current deadline, or `None` if it has none. One `get`, and up to two
/// more while a sweep is deleting the entry or if it was told never to expire.
///
/// While a sweep is deleting the entry this is still the deadline that has passed,
/// or [`UNIX_EPOCH`] if the sweep is one of v0.7.1 or older, which didn't store it.
/// Once the entry is gone, or for one written since under the same name, it is
/// `None`, which also stands for a deadline later than this platform's
/// [`SystemTime`] can say.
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
    Ok(match Deadline::of(backend, collection, name, &marker).await? {
        Deadline::None => None,
        Deadline::At(expires_at_ms) => UNIX_EPOCH.checked_add(Duration::from_millis(expires_at_ms)),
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
    Ok(match Deadline::of(backend, collection, name, &marker).await? {
        Deadline::None => None,
        Deadline::At(expires_at_ms) => Some(ExpiryAt { expires_at_ms }),
        Deadline::Passed => Some(ExpiryAt {
            expires_at_ms: clock::now_ms(),
        }),
    })
}

/// Gives `name` the deadline it has in a backup, or none, whatever it has now.
pub(crate) async fn restore_expiry(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    backed_up: Option<u64>,
) -> Result<()> {
    let Found { at, sealed, etag } = find_deadline(backend, collection, name, Read::Uncached).await?;
    // Failing over one that can't be read would leave the restore unfinished for
    // good, and it is being replaced anyway. A `Conflict` is another one's, read
    // again below. One of a later format is not damage, and stays. It is written
    // over, not deleted, because that is conditional on every store.
    if let Some(etag) = etag {
        let readable = match cipher.open(&at.key, &sealed) {
            Ok(plain) => decode_readable::<ReverseMarker>(&at.key, &plain)?.is_some(),
            Err(_) => false,
        };
        if !readable {
            tracing::warn!(target: "s3db::ttl", collection = %collection.prefix, name = %crate::redact::name(name), "replacing a deadline that can't be read with the backup's");
            let _ = put_cleared(backend, cipher, &at, &etag).await?;
        }
    }
    match backed_up {
        Some(expires_at_ms) => set_expiry_ms(backend, cipher, collection, name, expires_at_ms).await,
        None => clear_expiry(backend, cipher, collection, name).await,
    }
}

/// Cancels `name`'s expiry, if it has one. Idempotent. After an `Ok`, no sweep
/// deletes the entry unless it is given a deadline again.
///
/// On a backend without [`Backend::delete_cas`] (R2, MinIO) the record of the
/// deadline is replaced by one that says there is none, and that small object stays
/// until the name is given a deadline again. Deleting it could take the deadline of
/// a [`set_expiry`] running at the same time.
///
/// # Errors
///
/// `name` may still expire; call this again. It also fails once a sweep has
/// begun deleting the entry, which is then past saving.
pub async fn clear_expiry(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str) -> Result<()> {
    let entry_key = collection.key(name)?;
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let Found {
            at: reverse,
            sealed,
            etag,
        } = find_deadline(backend, collection, name, Read::Uncached).await?;
        let (current, etag) = open_record::<ReverseMarker>(&reverse.key, (sealed, etag), cipher)?;
        let Some(etag) = etag else { return Ok(()) };
        if current.expires_at_ms == CLEARED_MS {
            // Only where that is conditional, see `CLEARED_MS`.
            let _ = backend.delete_cas(&reverse.key, &etag).await;
            return Ok(());
        }
        // The sweep would go on and delete the entry after an `Ok` from here,
        // unless what it is deleting is gone already.
        if is_claimed(backend, collection, name, &current).await?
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
        let due = due_key(collection, name, reverse.layout, current.expires_at_ms)?;
        let due = DueMarkerSeen::find(backend, collection, due, current.expires_at_ms).await?;
        let cancelled = match backend.delete_cas(&reverse.key, &etag).await {
            Err(e) if is_permanent(&e) => put_cleared(backend, cipher, &reverse, &etag).await?,
            outcome => outcome?,
        };
        if cancelled == Cas::Ok {
            if current.claim.is_none() {
                due.drop(backend).await;
            }
            return Ok(());
        }
    }
    crate::error::fail!(
        Conflict,
        "{name}: its expiry kept changing while it was being cancelled, try again"
    )
}

/// Writes that there is no deadline over the record `etag` names.
///
/// Checking the marker and then deleting it would not do: a sweep claiming the
/// entry in between loses its claim but not the delete it is about to send, and
/// the entry would go after its expiry was cancelled. The write is conditional
/// on every store, so it is what cancels.
async fn put_cleared(backend: &dyn Backend, cipher: &Cipher, reverse: &RecordKey<'_>, etag: &str) -> Result<Cas> {
    let cleared = ReverseMarker {
        format: RecordFormat::CURRENT,
        expires_at_ms: CLEARED_MS,
        claim: None,
    };
    reverse.put(backend, cipher, &cleared, Some(etag)).await
}

/// Whether something is stored as `name`'s deadline that a restore has to leave
/// alone. A record that can't be read is.
pub(crate) async fn has_expiry_record(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
) -> Result<bool> {
    let Found { at, sealed, etag } = find_deadline(backend, collection, name, Read::Uncached).await?;
    let cleared = || {
        let plain = cipher.open(&at.key, &sealed).ok()?;
        let marker = decode_readable::<ReverseMarker>(&at.key, &plain).ok()??;
        Some(marker.expires_at_ms == CLEARED_MS)
    };
    Ok(etag.is_some() && cleared() != Some(true))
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
/// On a backend without [`Backend::delete_cas`] such a marker goes with a plain
/// delete, and is put back if its deadline turns out to have been set again
/// meanwhile. Only a sweep cut off between those requests, just as somebody sets
/// that same deadline, already past, can leave an entry that has a deadline and
/// doesn't expire; setting it again schedules it.
///
/// There too, the entries themselves can only be deleted if
/// [`crate::S3Params::allow_unconditional_delete`] is set; without it they are in
/// [`ExpiryReport::failures`].
///
/// There too, the record of the deadline of an expired name is replaced as
/// [`clear_expiry`] does it: a small object stays for each until the name is given
/// a deadline again.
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
    let prefix = due_prefix(collection);
    let now_ms = clock::to_ms(now);
    let mut report = ExpiryReport::default();
    let mut after: Option<String> = None;
    'pages: loop {
        let page = backend.list_page(&prefix, after.as_deref(), EXPIRY_PAGE).await?;
        for (key, _size) in &page.entries {
            let Some((deadline, whose)) = parse_due_key(key, &prefix) else {
                // A key under `.expiry/` this module didn't write. Left alone
                // rather than guessed at: deleting an object whose layout
                // isn't understood is not a cleanup, it's data loss.
                continue;
            };
            if deadline > now_ms {
                break 'pages;
            }
            let name = match name_of_due(backend, cipher, collection, key, whose).await {
                Ok(Some(name)) => name,
                // Another sweep has dropped it since it was listed.
                Ok(None) => continue,
                Err(e) => {
                    tracing::warn!(target: "s3db::ttl", collection = %collection.prefix, cause = %crate::redact::cause(e.as_ref()), "couldn't tell whose an expiry marker is, the next sweep retries it");
                    let error = format!("{e:#}");
                    report.failures.push(ExpiryFailure {
                        name: key.clone(),
                        error,
                    });
                    continue;
                }
            };
            match expire_one(backend, cipher, collection, deadline, (&name, whose), config).await {
                Ok(DueMarker::Expired) => report.expired += 1,
                Ok(DueMarker::Stale) => report.stale_markers += 1,
                Ok(DueMarker::Kept) => {}
                Ok(DueMarker::Unarchivable) => {
                    report.unarchivable += 1;
                    tracing::warn!(target: "s3db::ttl", collection = %collection.prefix, name = %crate::redact::name(&name), "a due entry can't be decrypted, so it can't be archived and was not expired");
                }
                Err(e) => {
                    tracing::warn!(target: "s3db::ttl", collection = %collection.prefix, name = %crate::redact::name(&name), cause = %crate::redact::cause(e.as_ref()), "couldn't expire an entry, the next sweep retries it");
                    let error = format!("{e:#}");
                    report.failures.push(ExpiryFailure { name, error });
                }
            }
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    Ok(report)
}

/// What [`expire_one`] did about one due marker.
enum DueMarker {
    Expired,
    Stale,
    /// Nothing for this sweep to count: another one or a renewal got in between, or the
    /// marker couldn't be dropped. If it is still there, the next sweep decides.
    Kept,
    /// Left in place with its deadline and unclaimed.
    Unarchivable,
}

async fn expire_one(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    deadline: u64,
    (name, whose): (&str, Whose<'_>),
    config: &ExpiryConfig,
) -> Result<DueMarker> {
    let entry_key = collection.key(name)?;
    let due_layout = match whose {
        Whose::Name(_) => Layout::Usual,
        Whose::Hash(_) => Layout::Hashed,
    };
    let due_marker = DueMarkerSeen::read(backend, due_key(collection, name, due_layout, deadline)?).await?;
    let Found {
        at: reverse,
        sealed,
        etag,
    } = find_deadline(backend, collection, name, Read::Uncached).await?;
    let (current, etag) = open_record::<ReverseMarker>(&reverse.key, (sealed, etag), cipher)?;
    let Some(etag) = etag else {
        // Cleared, or never existed.
        return due_marker.drop_stale(backend, cipher, &reverse.key, deadline).await;
    };
    let claimed = is_claimed(backend, collection, name, &current).await?;
    if !claimed && current.expires_at_ms != deadline {
        // Re-scheduled: this due marker is stale, and nothing else here has
        // been touched, so there's nothing to race.
        return due_marker.drop_stale(backend, cipher, &reverse.key, deadline).await;
    }

    let (_, entry_etag) = backend.get_uncached(&entry_key).await?;
    let mut purge = Purge {
        backend,
        cipher,
        collection,
        name,
        due_marker,
        deadline,
        reverse,
        entry_key: &entry_key,
        resumed: claimed,
        claim: Claim {
            entry_etag,
            takeovers: 0,
            deadline_ms: (!claimed).then_some(deadline),
        },
    };
    if let Some(earlier) = current.claim {
        if purge.claim.entry_etag.is_some() && purge.claim.entry_etag != earlier.entry_etag {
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
    let (current, etag) = get_record_or_default::<ReverseMarker>(backend, &purge.reverse.key, cipher).await?;
    // This due marker is what brings a later sweep back to the entry, so it only
    // goes once the deadline really moved: another sweep's claim may never be
    // finished by the sweep that wrote it.
    if etag.is_some() && needs_due_marker(&current, deadline) {
        return Ok(DueMarker::Kept);
    }
    purge
        .due_marker
        .drop_stale(backend, cipher, &purge.reverse.key, deadline)
        .await
}

/// The deletion of one entry whose reverse marker holds this sweep's claim.
struct Purge<'a> {
    backend: &'a dyn Backend,
    cipher: &'a Cipher,
    collection: &'a Collection,
    name: &'a str,
    due_marker: DueMarkerSeen<'a>,
    /// The one `due_marker` is filed under.
    deadline: u64,
    reverse: RecordKey<'a>,
    entry_key: &'a str,
    /// The claim was started by an earlier sweep, which may have deleted the
    /// entry it covers.
    resumed: bool,
    claim: Claim,
}

impl Purge<'_> {
    async fn write_claim(&self, marker_etag: &str) -> Result<Cas> {
        let marker = ReverseMarker {
            format: RecordFormat::CURRENT,
            expires_at_ms: CLAIMED_FOR_PURGE_MS,
            claim: Some(self.claim.clone()),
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
    async fn run(mut self, config: &ExpiryConfig) -> Result<DueMarker> {
        let (backend, cipher) = (self.backend, self.cipher);
        // Why the entry can't be deleted, once that is known.
        let mut refused = None;
        let mut attempt = 0;
        loop {
            let (sealed, entry_etag) = backend.get_uncached(self.entry_key).await?;
            // Read after the entry: a claim still standing now proves that no
            // other sweep had deleted the entry before that read.
            let (marker, marker_etag) =
                get_record_or_default::<ReverseMarker>(backend, &self.reverse.key, cipher).await?;
            let Some(claim_etag) = marker_etag.filter(|_| marker.claim.as_ref() == Some(&self.claim)) else {
                return refused.map_or(Ok(DueMarker::Kept), Err);
            };
            if entry_etag.is_some() {
                let rewritten = entry_etag != self.claim.entry_etag;
                if rewritten && self.resumed {
                    return self.release(&claim_etag).await;
                }
                if refused.is_none() && attempt == MAX_UPDATE_ATTEMPTS {
                    refused = Some(anyhow::anyhow!(
                        "{}: too many CAS conflicts (gave up after {MAX_UPDATE_ATTEMPTS} attempts)",
                        self.entry_key
                    ));
                }
                if let Some(refusal) = refused {
                    if let Err(e) = self.give_back(&claim_etag).await {
                        tracing::warn!(target: "s3db::ttl", collection = %self.collection.prefix, name = %crate::redact::name(self.name), cause = %crate::redact::cause(e.as_ref()), "couldn't release an entry that was not expired, the next sweep retries it");
                    }
                    return Err(refusal);
                }
                if rewritten {
                    // Nobody has deleted anything under this claim, so this is the
                    // entry that was due, rewritten since. The claim has to name it
                    // before it goes, for whoever finishes the job if this doesn't.
                    self.claim.entry_etag = entry_etag;
                    if self.write_claim(&claim_etag).await? == Cas::Conflict {
                        return Ok(DueMarker::Kept);
                    }
                    attempt += 1;
                    continue;
                }
            }
            let outcome = match entry_etag {
                // Nor was there one when this claim was made, so no sweep removed it.
                None if self.claim.entry_etag.is_none() => return self.drop_markers(&claim_etag).await,
                None => SoftPurge::Confirmed(PurgeState::Purged),
                Some(_) if config.soft && cipher.open(self.entry_key, &sealed).is_err() => {
                    return Ok(match self.unclaim(&claim_etag).await? {
                        Cas::Ok => DueMarker::Unarchivable,
                        Cas::Conflict => DueMarker::Kept,
                    });
                }
                Some(etag) if config.soft => {
                    self.collection
                        .purge_soft(backend, cipher, self.name, &sealed, &etag)
                        .await?
                }
                Some(etag) => match delete_entry(backend, self.entry_key, &etag).await {
                    Ok(Cas::Ok) => SoftPurge::Confirmed(PurgeState::Purged),
                    Ok(Cas::Conflict) => SoftPurge::Raced,
                    Err(e) => SoftPurge::Unconfirmed(e),
                },
            };
            match outcome {
                SoftPurge::Confirmed(_) => {
                    // Another sweep may have taken the claim over meanwhile and found the
                    // entry gone. Only one of the two can end it, on every store, so that
                    // is the one that counts the entry.
                    if self.end_claim(&claim_etag).await? == Cas::Conflict {
                        return Ok(DueMarker::Kept);
                    }
                    self.drop_due_marker().await?;
                    return Ok(DueMarker::Expired);
                }
                SoftPurge::Unconfirmed(e) if is_permanent(&e) => refused = Some(e),
                // The delete may still land, and a deadline set meanwhile would
                // not stop it: the claim stays until a sweep knows.
                SoftPurge::Unconfirmed(e) => return Err(e),
                SoftPurge::Raced => {
                    tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
                    attempt += 1;
                }
            }
        }
    }

    /// [`Self::unclaim`] for an entry this sweep couldn't delete. The tombstone
    /// of a soft delete goes first: while it is owed, [`crate::gc::sweep`] could
    /// delete the entry after its deadline was moved.
    async fn give_back(&self, claim_etag: &str) -> Result<Cas> {
        if let Some(etag) = &self.claim.entry_etag {
            self.collection
                .withdraw_owed_delete(self.backend, self.cipher, self.name, etag)
                .await?;
        }
        self.unclaim(claim_etag).await
    }

    /// Gives the entry its deadline back without the claim. Nothing was deleted
    /// under it, and left there it makes [`set_expiry`] and [`clear_expiry`]
    /// refuse an entry that no sweep is going to remove.
    async fn unclaim(&self, claim_etag: &str) -> Result<Cas> {
        // The due marker that led here may be a stale one of another deadline.
        let deadline = self.claim.deadline_ms.unwrap_or(self.deadline);
        let due_at = |layout| due_key(self.collection, self.name, layout, deadline);
        let layout = self.reverse.layout;
        let marker = ReverseMarker {
            format: RecordFormat::CURRENT,
            expires_at_ms: deadline,
            claim: None,
        };
        let cas = self
            .reverse
            .put(self.backend, self.cipher, &marker, Some(claim_etag))
            .await?;
        if cas == Cas::Ok {
            // As in `set_expiry`: a sweep that read another deadline before the
            // claim may be about to drop this marker as stale.
            match renew_due(self.backend, self.cipher, &due_at(layout)?).await {
                Err(error) if layout == Layout::Usual && needs_hashed(self.name, &error) => {
                    renew_due(self.backend, self.cipher, &due_at(Layout::Hashed)?).await?;
                }
                renewed => renewed?,
            }
        }
        Ok(cas)
    }

    /// Ends an earlier sweep's claim without touching the entry, which isn't
    /// the one it covers. Most likely that one was deleted and the name used
    /// again; an entry merely rewritten since looks the same, and keeping it
    /// without a deadline is the mistake that can be undone.
    async fn release(&self, claim_etag: &str) -> Result<DueMarker> {
        self.drop_markers(claim_etag).await
    }

    /// `Kept` if the reverse marker is no longer the one `claim_etag` names, or the
    /// deadline has been set again since. The due marker goes last, and only with
    /// the claim: it is the only way a sweep finds a claim that is still there.
    async fn drop_markers(&self, claim_etag: &str) -> Result<DueMarker> {
        if self.end_claim(claim_etag).await? == Cas::Conflict {
            return Ok(DueMarker::Kept);
        }
        self.drop_due_marker().await
    }

    /// Removes the reverse marker that `claim_etag` names. Of several sweeps with the
    /// same claim, or one taken over from another, only one gets [`Cas::Ok`].
    ///
    /// Without conditional deletes the claim is ended as [`clear_expiry`] cancels a
    /// deadline. Left there, every later sweep would take it over and fail again.
    async fn end_claim(&self, claim_etag: &str) -> Result<Cas> {
        match self.backend.delete_cas(&self.reverse.key, claim_etag).await {
            Err(e) if is_permanent(&e) => put_cleared(self.backend, self.cipher, &self.reverse, claim_etag).await,
            outcome => outcome,
        }
    }

    /// Only after [`Self::end_claim`].
    async fn drop_due_marker(&self) -> Result<DueMarker> {
        self.due_marker
            .drop_stale(self.backend, self.cipher, &self.reverse.key, self.deadline)
            .await
    }
}

/// The deadline in a due marker's key and what it tells of the entry, or `None` if the
/// key isn't one this module wrote.
fn parse_due_key<'a>(key: &'a str, prefix: &str) -> Option<(u64, Whose<'a>)> {
    let rest = key.strip_prefix(prefix)?;
    let (bucket, name_and_suffix) = rest.split_once('/')?;
    let deadline = ordinal::decode_u64(bucket)?;
    Some((deadline, record_keys::whose(name_and_suffix)?))
}

/// The name of the entry that the due marker at `key` is of. `None` if the marker is gone.
///
/// Nothing else reads what a due marker holds, so a damaged one doesn't keep its entry from
/// expiring: the deadline, whose key has the same hash, tells the name as well.
async fn name_of_due(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    key: &str,
    whose: Whose<'_>,
) -> Result<Option<String>> {
    let hash = match whose {
        Whose::Name(name) => return Ok(Some(name.to_string())),
        Whose::Hash(hash) => hash,
    };
    match record_keys::name_at(backend, cipher, key, hash).await {
        Err(damage) if is_corrupt(&damage) => {
            let deadline_key = record_keys::hashed_key(&expiry_at_prefix(collection), hash);
            match record_keys::name_at(backend, cipher, &deadline_key, hash).await {
                Ok(Some(name)) => Ok(Some(name)),
                Ok(None) | Err(_) => Err(damage),
            }
        }
        named => named,
    }
}
