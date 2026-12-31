//! [`reencrypt`]: what makes a retired key one that nothing needs any more.

use super::leftovers::is_leftover;
use super::rewrites::Rewrites;
use super::{ENCRYPTION_CONFIG_KEY, KeyRing, queue, set_aside, stored, stream_start};
use crate::backend::{Backend, Cas};
use crate::capped::Capped;
use crate::cipher::Cipher;
use crate::collection::{MAX_UPDATE_ATTEMPTS, PurgeState, Tombstone, UPDATE_BASE_BACKOFF};
use crate::db::refuse_databases;
use crate::local::is_unnumbered;
use crate::lsm::LeaseRecord;
use crate::migrate::rewrites::prune::prune_reencrypted;
use crate::migrate::rewrites::{OwedDelete, REWRITES_PER_OBJECT, RecordedAt, all_made_of, store_reencrypted};
use crate::migrate::{PendingRewrite, digest};
use crate::nesting::warn_if_hidden;
use crate::payload::{MAX_OBJECT_BYTES, StoredObject, damaged_body, read_object};
use crate::record_format::{decode_readable, ensure_known};
use crate::record_keys::{self, Whose};
use crate::spool::Counts;
use crate::store_clock::{now_ms, now_to_compare_ms};
use crate::tombstones;
use crate::txn::{ABORTED_PREFIX, AbortedAttempt, aborted_key, sealed_hash};
use anyhow::Result;
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

/// Where [`crate::txn`] and [`crate::txn_update`] keep their records and locks.
/// Not what the latter sets aside, nor its copies of what it replaced: nothing
/// recognises those by their exact bytes, so they are rewritten like any other object.
const TXN_PREFIXES: [&str; 2] = [".conf/txn/", ".conf/txn-update/"];
/// What this crate keeps under `.conf/`. A collection may be there too, so the rest
/// of it doesn't count.
const NOT_ENTRIES_PREFIXES: [&str; 7] = [
    ".conf/txn-aborted/",
    ".conf/txn-update-aborted/",
    ".conf/txn-update-replaced/",
    ".conf/backups/",
    ".conf/snapshots/",
    ".conf/snapshots-unreadable/",
    ".conf/reencrypted/",
];
/// What it keeps next to the entries of a collection, a blob or an index. No name
/// has a component starting with a dot.
const NOT_ENTRIES_DIRS: [&str; 9] = [
    ".history",
    ".deleted",
    ".created",
    ".rewrites",
    ".expiry",
    ".expiry-at",
    ".parts",
    ".h1",
    ".schema.json",
];
/// The longest a sealed entry can be, with room for its header and tag.
const MAX_ENTRY_BYTES: usize = MAX_OBJECT_BYTES + 1024;
/// Where [`crate::backup`] keeps its copies.
const BACKUPS_PREFIX: &str = ".conf/backups/";
/// What an expiry sweep stores as the deadline of an entry while it deletes it.
const EXPIRY_CLAIMED_MS: u64 = u64::MAX;
const WRITER_LEASE_NAME: &str = "/WRITER-LEASE.json";

/// Why [`reencrypt`] left an object under a retired key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SkipReason {
    /// The record or a lock of an unfinished transaction, or an object it
    /// writes. Rolling it back depends on those exact bytes. Run
    /// [`crate::txn::recover_stale`] and [`crate::recover_stale_updates`].
    InTransaction,
    /// A deleted entry whose delete never landed, and which is still found by
    /// its etag. Run [`crate::gc::sweep`] on its collection. Also an entry of the
    /// `files` engine without its `.s3dbrev`, if a delete of that name is owed: see
    /// [`crate::GcReport::tombstones_in_doubt`].
    PendingDelete,
    /// An LSM writer lease in use. Its holder writes it again when it renews
    /// it, under the active key if it has the current [`KeyRing`].
    HeldLease,
    /// Larger than the `max_object_bytes` given, and not known to be under the
    /// active key already.
    TooLarge,
    /// Other writers kept changing it.
    Contended,
    /// An entry that an expiry sweep was deleting when it stopped, or one of the
    /// records next to it. Rewritten, the entry would be taken for a new one and
    /// never expire. Run [`crate::ttl::expire_due`] on its collection.
    ExpiryClaimed,
}

/// What one [`reencrypt`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReencryptReport {
    /// Objects looked at, those already under the active key included. Each counts
    /// once, also if the bucket was gone over twice. Not `.conf/encryption.json` nor what a
    /// check of how the store behaves left behind, which aren't encrypted.
    pub checked: u64,
    /// Objects written again under the active key.
    pub rewritten: u64,
    /// Objects left for another run, with what has to happen first.
    pub skipped: Capped<(String, SkipReason)>,
    /// Objects no key in the ring opens: damaged, never sealed by this crate,
    /// or sealed with an AAD other than their own key. Also those that the store has
    /// and can't give, whatever key they need, as the `files` engine if the `.s3dbrev`
    /// of the object is damaged. Left as they are.
    pub unreadable: Capped<String>,
    /// Files with a write that the spool set aside (see [`crate::spool`]), sealed
    /// again under the active key. Not in the other counts, which are of objects.
    pub set_aside_rewritten: u64,
    /// Such files left for another run: [`SkipReason::TooLarge`] ones, also if they have more than
    /// a write of the queue can take ([`crate::SpooledBackend::with_max_queued_bytes`]), and
    /// [`SkipReason::Contended`] ones, changed or removed while they were read.
    pub set_aside_skipped: Capped<(PathBuf, SkipReason)>,
    /// Such files that no key in the ring opens, or that aren't in the form the
    /// spool gives them. Left as they are.
    pub set_aside_unreadable: Capped<PathBuf>,
    /// Writes that were queued in the spool when this began, whatever key sealed them,
    /// or by its end in a file that couldn't be looked into before. They are left there,
    /// and may land under a retired key later: deliver them with
    /// [`crate::SpooledBackend::recover_pending`] and run this again. A spool file that
    /// can't be read counts as one.
    pub queued: usize,
    /// The spool files that hold them.
    pub queued_files: Capped<PathBuf>,
    /// Spool files that couldn't be looked into, so they may hold more of those writes:
    /// another backend has them open, or they changed less than a minute ago. Stop
    /// whoever uses them, wait that minute and run this again.
    pub unseen_files: Capped<PathBuf>,
}

impl ReencryptReport {
    /// `true` when every object that the store lists is under the active key, and so is
    /// every write that this backend's spool set aside, with none left in its queue. `false`
    /// too if a spool file couldn't be looked into.
    pub fn is_complete(&self) -> bool {
        self.skipped.is_empty()
            && self.unreadable.is_empty()
            && self.set_aside_skipped.is_empty()
            && self.set_aside_unreadable.is_empty()
            && self.queued == 0
            && self.unseen_files.is_empty()
    }
}

/// Writes every object in the bucket that a retired key sealed again under the
/// active one, after which [`super::forget_key`] can let go of the retired one.
///
/// Contents, keys and AADs stay the same: entries, history, indexes, blobs,
/// backups, streams and LSM SSTables alike, also objects over the decompression
/// limit, which are never decompressed. Etags change, as with any write.
///
/// **Safe next to live traffic** from processes that already have the current
/// ring: each write is conditional on the version that was read, so it never
/// replaces a newer one. To them it is one more writer, and an operation that
/// was in the middle of a read-modify-write may see a conflict.
///
/// **It refuses a bucket that holds a database of [`crate::db`]**, at any root, before
/// changing any object, with [`ErrorKind::Refused`](crate::ErrorKind::Refused): sealing the
/// records of its log again in place would break it. So too with what is left of one, and
/// with an object named `FORMAT` that no key in the ring opens, which may be of one. Keys
/// can't be rotated in such a bucket yet.
///
/// An object that the store leaves out of its listings isn't seen, nor in the report. On
/// a store that does that ([`Backend::hides_nested_keys`]) a warning is logged.
///
/// **Resumable by running it again.** No progress is recorded: an object already
/// under the active key is only read. An error means that the run stopped
/// there, and what it had rewritten stays rewritten. What it failed to write
/// is never written later by itself.
///
/// A delete that isn't confirmed while this runs is still owed afterwards, also
/// if its entry was rewritten and even if this is killed: the next
/// [`crate::gc::sweep`] finishes it. The sweeping process has to have the current
/// ring, or the delete stays pending. An entry that migrations rewrote while its
/// delete was pending is left for after that sweep.
///
/// Three cases can't be told from an equal value that somebody wrote since, because
/// what would tell is missing. In them nothing is deleted, and sweeps leave the delete
/// pending and count it in [`crate::GcReport::tombstones_in_doubt`]:
///
/// - A run of v0.7.1 or older rewrote the entry before it was killed. It recorded
///   nothing about it.
/// - The process that was deleting stopped for more than a day before it could record
///   the delete, died right after that, and in between the entry was rewritten more
///   than once and the records of that were deleted.
/// - A run stopped for more than a day between recording a rewrite and making it, and died
///   right after that, before it could record it again. The entry was rewritten once more
///   later, and the first record was deleted in the meantime. Only an entry that was itself
///   rewritten can be in this doubt, and only if it holds the same as the one deleted or
///   was migrated. That is also so if somebody wrote that same value over it, and nothing
///   stored tells the two apart.
///
/// A fourth one leaves no trace: a sweep by v0.7.1 or older after a run was killed
/// records such a delete as done, and the entry stays, to be deleted again.
///
/// **How a rewritten entry is recognised.** Its nonce isn't random: it is
/// HMAC-SHA256, under a key derived from the active one, of the etag it had, its
/// key in the bucket, the header and the contents (see
/// [`Cipher::reseal_version`]). A pending delete names that etag, so the sweep
/// computes the nonce again and compares. The same value stored by anybody else
/// has a random nonce and stays. The layout is the usual one.
///
/// That only leads to the version before. For a delete that recorded itself so late
/// that the entry had been rewritten more than once, by this or by migrations, each
/// rewrite of what may be an entry is also put on record, 50 at a time, in an object
/// under `.conf/reencrypted/`. The first run or [`crate::gc::sweep`] more than a day
/// later deletes those that no pending delete can need, and notes until when in
/// `.conf/reencrypted/pruned.json`.
///
/// What this reveals: whoever holds the active key, and so can read the entry
/// anyway, can also tell that it was rewritten by this and confirm a guess at the
/// etag it had. To anyone else the nonce is as good as random. Two runs that
/// rewrite the same version produce the same bytes. Streams and SSTables, which
/// no delete is ever pending for, get random nonces.
///
/// An object over `max_object_bytes` is skipped, since each is held in memory
/// about three times over while it is rewritten. Up to 50 of the size of an entry
/// are held at once.
///
/// **The writes that a spool set aside** are sealed again too, each in its file,
/// after the bucket: those of the spool under `backend`, so pass the one that
/// [`crate::build_resilient_backend`] returned. A bare driver hides them, and so does
/// a decorator of your own that doesn't forward [`Backend::as_spool`]. Those on other
/// machines, or in another directory, take a run from there. `max_object_bytes`
/// applies to the size of the file, a third more than its value.
///
/// **What else isn't in the bucket isn't covered**: the rows in the local log of an
/// [`crate::lsm::Table`], and writes waiting in a spool. Those of the spool under
/// `backend` are only counted, once the writes in progress through it have ended. If
/// a spool file that couldn't be looked into is let go of while this runs, what it held
/// may have just landed, and the bucket is gone over once more; one still in use at the
/// end is in [`ReencryptReport::unseen_files`], and the report isn't complete.
/// Flush every table and let the spools drain before forgetting a key.
pub async fn reencrypt(backend: &dyn Backend, ring: &KeyRing, max_object_bytes: u64) -> Result<ReencryptReport> {
    let cipher = ring.cipher()?;
    let target = Target::ActiveKey(ring.active_only());
    let all: Counts = Arc::new(|_key, _body| true);
    go_over_and_queue(backend, target, &cipher, max_object_bytes, &all).await
}

/// [`reencrypt`] for the objects in a format this release reads but no longer
/// writes (see [`crate::cipher::SealedFormat::is_current`]), whichever key
/// sealed them: each is written again in the current one, under the key
/// `cipher` seals with. Everything said there about live traffic, resuming,
/// pending deletes, the writes that a spool set aside and what is skipped holds
/// here too. Of the queued writes only those in an older format count, and the spool
/// files that can't be read or looked into, which may hold some.
///
/// Refuses a bucket with a database of [`crate::db`] too, and for the same reason.
///
/// Objects in a current format are only read, and those that `cipher` can't
/// open aren't reported unless they are in an older format. One that the store
/// can't give always is, as its format can't be told.
pub(crate) async fn reseal_older_formats(
    backend: &dyn Backend,
    cipher: &Cipher,
    max_object_bytes: u64,
) -> Result<ReencryptReport> {
    let target = Target::CurrentFormat;
    go_over_and_queue(backend, target, cipher, max_object_bytes, &queue::older()).await
}

/// [`go_over`], and what is left queued that `counts` accepts.
async fn go_over_and_queue(
    backend: &dyn Backend,
    target: Target<'_>,
    cipher: &Cipher,
    max_object_bytes: u64,
    counts: &Counts,
) -> Result<ReencryptReport> {
    let may_hide = warn_if_hidden(backend, "this rewrite").await;
    // Before listing: one delivered from then on isn't in the list.
    let mut queued = queue::look_for(backend, counts).await?;
    let mut report = go_over(backend, target, cipher, max_object_bytes, may_hide).await?;
    // As in `usage`, and for the same reason only once.
    if queued.files.is_empty() && !queued.not_seen.is_empty() {
        let later = queue::look_for(backend, counts).await?;
        if later.files.is_empty() && queued.may_have_landed(&later) {
            let earlier = report;
            report = go_over(backend, target, cipher, max_object_bytes, may_hide).await?;
            report.rewritten += earlier.rewritten;
            report.set_aside_rewritten += earlier.set_aside_rewritten;
        }
        queued = later;
    }
    report.queued = queued.writes;
    report.queued_files = queued.files;
    report.unseen_files = queued.not_seen;
    Ok(report)
}

/// Leaves everything in the bucket, and what its spool set aside, as `target` says.
async fn go_over(
    backend: &dyn Backend,
    target: Target<'_>,
    cipher: &Cipher,
    max_object_bytes: u64,
    may_hide: bool,
) -> Result<ReencryptReport> {
    let listed_at_ms = now_ms(backend).await;
    let objects = backend.list_prefix("").await?;
    // Before anything that writes or deletes, `prune_reencrypted` included.
    refuse_databases(backend, cipher, &objects, may_hide).await?;
    let mut rewrites = Rewrites::default();
    let held = Held::find(backend, cipher, &objects, &mut rewrites).await?;
    prune_reencrypted(backend, cipher, listed_at_ms, held.oldest_owed_ms).await;
    let report = reencrypt_all(backend, target, cipher, &held, objects, max_object_bytes, &mut rewrites).await;
    // Those entries can be told by their nonces too, but a sweep of v0.7.1 or
    // older doesn't look at them. After an error as well, because the next run
    // finds them already rewritten.
    let kept = rewrites.keep_deletes_owed(backend, cipher).await;
    let mut report = report?;
    kept?;
    set_aside::reencrypt(backend, target, cipher, max_object_bytes, &mut report).await?;
    Ok(report)
}

/// What a sweep leaves every object as.
#[derive(Clone, Copy)]
pub(super) enum Target<'a> {
    /// Sealed under this key alone.
    ActiveKey(&'a Cipher),
    /// In a format this release writes.
    CurrentFormat,
}

impl Target<'_> {
    /// Judged by the start of a stream, so that a large one isn't downloaded.
    async fn met_by_stream_start(self, key: &str, start: &[u8]) -> bool {
        match self {
            Target::ActiveKey(active) => active.opens_stream_start(key, start).await,
            Target::CurrentFormat => stored::in_current_format(key, start),
        }
    }

    pub(super) async fn met_by(self, key: &str, object: &[u8]) -> bool {
        match self {
            Target::ActiveKey(active) => stored::opens(active, key, object).await,
            Target::CurrentFormat => stored::in_current_format(key, object),
        }
    }
}

async fn reencrypt_all(
    backend: &dyn Backend,
    target: Target<'_>,
    cipher: &Cipher,
    held: &Held,
    objects: Vec<(String, u64)>,
    max_object_bytes: u64,
    rewrites: &mut Rewrites,
) -> Result<ReencryptReport> {
    let run = Run {
        backend,
        target,
        cipher,
        held,
    };
    let mut report = ReencryptReport::default();
    let mut batch = Vec::with_capacity(REWRITES_PER_OBJECT);
    for (key, size) in objects {
        if key == ENCRYPTION_CONFIG_KEY {
            continue; // unencrypted by design
        }
        // A cached copy could be older than what another process wrote.
        backend.evict(&key);
        if size > Cipher::STREAM_START_LEN as u64
            && let Some(start) = stream_start(backend, &key).await
            && target.met_by_stream_start(&key, &start).await
        {
            report.count(key, Outcome::Current);
            continue;
        }
        if size > max_object_bytes {
            report.count(key, Outcome::Skipped(SkipReason::TooLarge));
            continue;
        }
        match run.look_at(&key).await? {
            None => {} // vanished since it was listed, or was never sealed
            Some(Look::Settled(outcome)) => report.count(key, outcome),
            Some(Look::Outdated(rewrite)) if rewrite.may_be_of_entry() => {
                batch.push(rewrite);
                if batch.len() == REWRITES_PER_OBJECT {
                    run.write_recorded(std::mem::take(&mut batch), &mut report, rewrites)
                        .await?;
                }
            }
            Some(Look::Outdated(rewrite)) => run.write(rewrite, None, &mut report, rewrites).await?,
        }
    }
    run.write_recorded(batch, &mut report, rewrites).await?;
    Ok(report)
}

impl ReencryptReport {
    fn count(&mut self, key: String, outcome: Outcome) {
        self.checked += 1;
        match outcome {
            Outcome::Current => {}
            Outcome::Rewritten => self.rewritten += 1,
            Outcome::Unreadable => self.unreadable.push(key),
            Outcome::Skipped(reason) => self.skipped.push((key, reason)),
        }
    }
}

enum Outcome {
    Current,
    Rewritten,
    Unreadable,
    Skipped(SkipReason),
}

enum Look {
    Settled(Outcome),
    Outdated(Rewrite),
}

/// One object sealed again and not yet written.
struct Rewrite {
    key: String,
    etag: String,
    old_sealed: String,
    resealed: Vec<u8>,
}

impl Rewrite {
    /// Whether a delete may ever look for this. The entry of a collection can't be
    /// told by its key alone, but the larger objects and the ones this crate keeps
    /// next to the entries can, and they are most of the bucket.
    fn may_be_of_entry(&self) -> bool {
        self.resealed.len() <= MAX_ENTRY_BYTES
            && !NOT_ENTRIES_PREFIXES.iter().any(|prefix| self.key.starts_with(prefix))
            && !self.key.split('/').any(|segment| NOT_ENTRIES_DIRS.contains(&segment))
    }

    fn record(&self) -> PendingRewrite {
        PendingRewrite {
            name: self.key.clone(),
            old_etag: self.etag.clone(),
            old_sealed: self.old_sealed.clone(),
            new_sealed: vec![digest(&self.resealed)],
            ..PendingRewrite::default()
        }
    }
}

struct Run<'a> {
    backend: &'a dyn Backend,
    target: Target<'a>,
    cipher: &'a Cipher,
    held: &'a Held,
}

impl Run<'_> {
    /// `None` if nothing is there, or nothing that a key is for.
    async fn look_at(&self, key: &str) -> Result<Option<Look>> {
        let (sealed, etag) = match read_object(self.backend, key).await? {
            StoredObject::Gone => return Ok(None),
            StoredObject::Found { sealed, etag } => (sealed, etag),
            StoredObject::Damaged => return Ok(Some(Look::Settled(Outcome::Unreadable))),
        };
        if is_leftover(key, &sealed) {
            return Ok(None);
        }
        if self.target.met_by(key, &sealed).await {
            return Ok(Some(Look::Settled(Outcome::Current)));
        }
        if !stored::opens(self.cipher, key, &sealed).await {
            return Ok(Some(Look::Settled(Outcome::Unreadable)));
        }
        let now = now_to_compare_ms(self.backend).await;
        if let Some(reason) = self.held.reason(self.cipher, key, (&sealed, &etag), now) {
            return Ok(Some(Look::Settled(Outcome::Skipped(reason))));
        }
        Ok(Some(Look::Outdated(Rewrite {
            key: key.to_string(),
            old_sealed: digest(&sealed),
            resealed: stored::reseal(self.cipher, key, &sealed, Some(&etag)).await?,
            etag,
        })))
    }

    /// The record goes first: a run killed in between must not leave a rewrite
    /// without one, since the next run finds nothing to do there.
    async fn write_recorded(
        &self,
        batch: Vec<Rewrite>,
        report: &mut ReencryptReport,
        rewrites: &mut Rewrites,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let records: Vec<_> = batch.iter().map(Rewrite::record).collect();
        let mut recorded_at = store_reencrypted(self.backend, self.cipher, records.clone()).await?;
        for (at, rewrite) in batch.into_iter().enumerate() {
            if recorded_at.is_too_old() {
                recorded_at = store_reencrypted(self.backend, self.cipher, records[at..].to_vec()).await?;
            }
            let recorded = (recorded_at, records[at].clone());
            self.write(rewrite, Some(recorded), report, rewrites).await?;
        }
        Ok(())
    }

    /// Writes `rewrite`, or what takes its place if the object has changed since.
    /// `recorded` is its record, if it may be of an entry.
    async fn write(
        &self,
        mut rewrite: Rewrite,
        mut recorded: Option<(RecordedAt, PendingRewrite)>,
        report: &mut ReencryptReport,
        rewrites: &mut Rewrites,
    ) -> Result<()> {
        let key = rewrite.key.clone();
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            rewrites.add(&key, rewrite.etag.clone(), &rewrite.resealed);
            let Rewrite { etag, resealed, .. } = rewrite;
            let written = self.backend.put_cas(&key, resealed, Some(&etag)).await;
            // Stopped for long in that call, the record may be gone by now. Also after an
            // error, as the write may have landed.
            if let Some((recorded_at, record)) = recorded.take()
                && recorded_at.is_too_old()
            {
                store_reencrypted(self.backend, self.cipher, vec![record]).await?;
            }
            if written? == Cas::Ok {
                report.count(key, Outcome::Rewritten);
                return Ok(());
            }
            self.backend.evict(&key);
            tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
            rewrite = match self.look_at(&key).await? {
                None => return Ok(()),
                Some(Look::Settled(outcome)) => {
                    report.count(key, outcome);
                    return Ok(());
                }
                Some(Look::Outdated(rewrite)) => rewrite,
            };
            if rewrite.may_be_of_entry() {
                let record = rewrite.record();
                let recorded_at = store_reencrypted(self.backend, self.cipher, vec![record.clone()]).await?;
                recorded = Some((recorded_at, record));
            }
        }
        report.count(key, Outcome::Skipped(SkipReason::Contended));
        Ok(())
    }
}

/// Objects that something unfinished recognises by their exact bytes or etag,
/// both of which a rewrite changes.
#[derive(Default)]
struct Held {
    in_transaction: HashSet<String>,
    /// By key, the hashes of what a transaction already given up may write
    /// there. Unlike the above it isn't waited for, since it may be there for
    /// good: only those exact bytes are left for the sweep, and anything else at
    /// the key is somebody else's.
    aborted: HashMap<String, Vec<String>>,
    pending_deletes: Vec<OwedDelete>,
    /// The collection, with its `/`, and the name of each entry that an expiry
    /// sweep is deleting. That sweep knows the entry by its etag, and takes one
    /// that changed for a new entry, which has no deadline.
    expiry_claims: Vec<(String, String)>,
    /// When the oldest of those was recorded, 0 if there may be others: a tombstone
    /// that can't be read doesn't say.
    oldest_owed_ms: Option<u64>,
    /// Digests of what migrations and earlier runs made of the versions those are
    /// for. The sweep knows them by these, also when one was rewritten repeatedly.
    remade: HashSet<String>,
}

/// The one thing the records of both kinds of transaction have in common that
/// matters here.
/// The one field of a deadline's mark that matters here.
#[derive(Deserialize)]
struct ExpiryMark {
    expires_at_ms: u64,
}

/// The collection of a deadline's mark, and what its key tells of the entry.
fn expiry_mark_of(key: &str) -> Option<(&str, Whose<'_>)> {
    let (collection, file) = key.split_once("/.expiry-at/")?;
    Some((collection, record_keys::whose(file)?))
}

#[derive(Deserialize)]
struct TxnKeys {
    ops: Vec<TxnKey>,
}

#[derive(Deserialize)]
struct TxnKey {
    key: String,
}

impl Held {
    /// Read once, before anything is rewritten. What starts later writes under
    /// the active key from the start, so there is nothing of it to rewrite. A
    /// delete is the exception, since it writes no entry: see [`Rewrites`].
    async fn find(
        backend: &dyn Backend,
        cipher: &Cipher,
        objects: &[(String, u64)],
        rewrites: &mut Rewrites,
    ) -> Result<Self> {
        let mut held = Held::default();
        for (key, size) in objects {
            // A backup's copies of a collection's records are nobody's to settle,
            // and no sweep looks for the entries next to them: holding those back
            // would keep this from ever finishing.
            let in_backup = key.starts_with(BACKUPS_PREFIX);
            let tombstone_of = tombstones::parse_key(key).filter(|_| !in_backup);
            let expiry_mark_of = expiry_mark_of(key).filter(|_| !in_backup);
            let is_txn = TXN_PREFIXES.iter().any(|prefix| key.starts_with(prefix));
            let mut is_aborted = key.starts_with(ABORTED_PREFIX);
            if tombstone_of.is_none() && expiry_mark_of.is_none() && !is_txn && !is_aborted {
                continue;
            }
            let mut stored = read_object(backend, key).await?;
            let mut key = Cow::Borrowed(key.as_str());
            // A sweep may have replaced the record since it was listed.
            if matches!(stored, StoredObject::Gone)
                && let Some(replacement) = aborted_key(&key)
            {
                stored = read_object(backend, &replacement).await?;
                key = Cow::Owned(replacement);
                is_aborted = true;
            }
            let sealed = match stored {
                StoredObject::Gone => continue,
                StoredObject::Found { sealed, .. } => sealed,
                // What it names has to be left alone all the same.
                StoredObject::Damaged => damaged_body(backend, &key, *size).await?.unwrap_or_default(),
            };
            // One that doesn't open is reported later, with everything else
            // that doesn't.
            let Ok(plain) = cipher.open(&key, &sealed) else {
                if tombstone_of.is_some() {
                    held.oldest_owed_ms = Some(0);
                }
                continue;
            };
            if let Some((collection, whose)) = expiry_mark_of {
                let claimed = crate::msgpack::from_slice::<ExpiryMark>(&plain)
                    .is_ok_and(|mark| mark.expires_at_ms == EXPIRY_CLAIMED_MS);
                let name = match whose {
                    Whose::Name(name) => Some(name.to_string()),
                    Whose::Hash(hash) => record_keys::name_in(&plain, hash),
                };
                if let Some(name) = name.filter(|_| claimed) {
                    held.expiry_claims.push((format!("{collection}/"), name));
                }
                continue;
            }
            if let Some((collection, place)) = tombstone_of {
                let tombstone = decode_readable::<Tombstone>(&key, &plain)?;
                let Some((name, tombstone)) =
                    tombstone.and_then(|found| Some((tombstones::name_at(place, &found)?.to_string(), found)))
                else {
                    held.oldest_owed_ms = Some(0);
                    continue;
                };
                if tombstone.purge_state == PurgeState::Pending
                    && let Some(etag) = &tombstone.restore_etag
                {
                    let live_at_ms = tombstone.live_at_ms();
                    let oldest = held.oldest_owed_ms.unwrap_or(live_at_ms);
                    held.oldest_owed_ms = Some(oldest.min(live_at_ms));
                    held.pending_deletes.push(OwedDelete {
                        collection: format!("{collection}/"),
                        name,
                        etag: etag.clone(),
                        live_at_ms,
                    });
                }
                rewrites.add_earlier_tombstone(&key, tombstone);
            } else if is_aborted {
                if let Some(attempt) = decode_readable::<AbortedAttempt>(&key, &plain)? {
                    for write in attempt.writes {
                        held.aborted.entry(write.key).or_default().push(write.sealed_hash);
                    }
                }
            } else {
                // `TxnKeys` is not the record's own type, so it would read the
                // keys of one whose later format gives them another meaning.
                ensure_known(&key, &plain)?;
                if let Ok(record) = crate::msgpack::from_slice::<TxnKeys>(&plain) {
                    held.in_transaction.extend(record.ops.into_iter().map(|op| op.key));
                }
            }
        }
        held.remade = all_made_of(backend, cipher, &held.pending_deletes).await?;
        Ok(held)
    }

    fn reason(&self, cipher: &Cipher, key: &str, (sealed, etag): (&[u8], &str), now: u64) -> Option<SkipReason> {
        if TXN_PREFIXES.iter().any(|prefix| key.starts_with(prefix)) || self.in_transaction.contains(key) {
            return Some(SkipReason::InTransaction);
        }
        if self
            .aborted
            .get(key)
            .is_some_and(|hashes| hashes.contains(&sealed_hash(sealed)))
        {
            return Some(SkipReason::InTransaction);
        }
        // A tombstone doesn't say its entry's key. Its etag settles it, or that of the version it was before an earlier run rewrote it for a key
        // since retired too: once more, and nothing would lead back to that.
        if self.pending_deletes.iter().any(|pending| {
            pending.may_be_for(key)
                // Without its number it may be that version, and once rewritten nothing
                // but the record of this would say so.
                && (pending.etag == etag
                    || is_unnumbered(etag)
                    || cipher.is_reseal_of_version(key, sealed, &pending.etag).unwrap_or(false))
        }) {
            return Some(SkipReason::PendingDelete);
        }
        if !self.remade.is_empty() && self.remade.contains(&digest(sealed)) {
            return Some(SkipReason::PendingDelete);
        }
        let claimed = |(collection, name): &(String, String)| {
            key.strip_prefix(collection.as_str())
                .is_some_and(|rest| rest.contains(name.as_str()))
        };
        if self.expiry_claims.iter().any(claimed) {
            return Some(SkipReason::ExpiryClaimed);
        }
        // A holder of v0.7.x takes a lease that changed for one it lost. One of a
        // later format counts as held: nothing here can tell that it isn't.
        let lease_in_use = key.ends_with(WRITER_LEASE_NAME)
            && cipher.open(key, sealed).is_ok_and(|plain| {
                decode_readable::<LeaseRecord>(key, &plain)
                    .map_or(true, |lease| lease.is_some_and(|lease| !lease.is_expired(now)))
            });
        lease_in_use.then_some(SkipReason::HeldLease)
    }
}
