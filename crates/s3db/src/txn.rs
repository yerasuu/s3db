//! Create-only multi-key transactions: applies a batch of independent
//! CAS-create writes so either every key ends up created, or none do,
//! surviving a process crash mid-transaction.
//!
//! Deliberately narrow: every op's `expected_etag` is implicitly `None` (no
//! updates in this version). That's what makes the CAS-sequential protocol
//! below simple -- because every write is a create, the target object *is*
//! its own lock: whoever's `put_cas` lands first owns that key, permanently,
//! with no window for someone else to later steal it out from under a live
//! holder. There's no staleness/liveness protocol here (unlike, say, a lock
//! that can be released and re-acquired) because none is needed; that
//! complexity only shows up once updates are in scope.
//!
//! Each attempt recognizes its own writes by a hash of the exact sealed bytes,
//! kept in its record. Equal *values* prove nothing: a retry of the same batch
//! writes the same values, and undoing the failed attempt would then delete
//! what the retry committed. A retry that finds a key left by an earlier
//! attempt aborts that attempt's record and rewrites the key with its own
//! bytes, so every key belongs to one attempt at a time. Two identical batches
//! running at once are resolved the same way: at most one of them commits.
//!
//! # Recovery
//!
//! The invariant: **while an attempt that didn't commit may still write, or
//! something it wrote is still there, a stored object names every key of its
//! batch and the hash of what it writes there.** Whatever it leaves behind, at
//! any time, is then found and deleted by the next [`recover_stale`]. The
//! exception is an attempt by v0.6.3 or older, which recorded no hashes: what it
//! wrote stays.
//!
//! It takes an object that outlives the rollback because a create can't be made
//! conditional on the record: one sent by a process that was stalled lands
//! however long ago its transaction was given up, and nothing in the bucket
//! tells a stalled process from a dead one. So a trace is only removed when:
//!
//! - the attempt itself says that it is over. It deletes its record once it has
//!   committed or undone its writes, and marks it `ended` when it fails;
//! - or the attempt is known to have committed, which it does after its last
//!   write.
//!
//! An attempt that did neither died, was cancelled or is stalled. A sweep rolls
//! it back, and a later one replaces its record with an `AbortedAttempt`
//! under `.conf/txn-aborted/`, without the values, which every sweep from then
//! on checks. It is kept apart so that a contended [`run`], which reads all of
//! `.conf/txn/`, doesn't pay for past crashes.
//!
//! What this relies on is that a write whose call has returned, with an error or
//! not, doesn't land later on. For an attempt that failed there is a margin of
//! at least `max_age`, since its record gets a second look before it goes.
//!
//! That protocol is a real transaction only in the sense that it recovers
//! from a crash partway through — durable record, sweep, rollback. On a
//! backend with a native transaction (see [`crate::atomic::AtomicBackend`],
//! today only [`crate::local::RedbBackend`]), none of that machinery is
//! needed at all: `as_atomic` detects the capability and [`run`]/
//! [`run_with_publisher`] commit the whole batch as one real transaction
//! instead, skipping the durable record, the crash-recovery sweep, and the
//! whole `.conf/txn/` bookkeeping trail. `TxnOp` itself stays create-only
//! either way — a caller that specifically wants an atomic *update* batch
//! calls [`crate::atomic::AtomicBackend::commit_batch`] directly.
//!
//! No creation time is recorded for the entries it creates, unlike with
//! [`crate::Collection::put`]: a [`crate::snapshot::ReadSnapshot`] opened before
//! the transaction may show them.
//!
//! # What readers see meanwhile
//!
//! **Without a native transaction, readers see the keys of a batch before it
//! commits.** Each one is there for every read from the moment it is created:
//! [`crate::Collection::get`], listings, index lookups, backups. If the batch then
//! conflicts or fails, its keys are deleted again, so a reader may have acted on a
//! value that never committed. If the process died, they stay until
//! [`recover_stale`] rolls them back.
//!
//! [`crate::run_update`] with only [`crate::UpdateOp::create`] ops writes no key
//! before it commits, so what a reader finds there is never undone. It has limits
//! of its own: a reader can still see some of the keys without the others, and a
//! plain write that creates one of them once it has been checked is overwritten.
//! See [`crate::txn_update`].
//!
//! # Without conditional deletes
//!
//! Undoing a write removes its key only while it holds the bytes that attempt wrote,
//! never what a retry of the same batch, or anybody else, has written there since. On a
//! store that doesn't honour `If-Match` on `DELETE` (R2, MinIO) the `s3` and `r2`
//! drivers replace the object with a marker of 20 bytes instead, `s3db deleted object`
//! and a newline, which they take for no object from then on.
//!
//! On a [`Backend`] from outside this crate whose [`Backend::delete_cas`] always refuses, also as a
//! decorator that forwards it to one of those drivers from another task, nothing could be undone. So
//! [`run`] fails there with [`crate::ErrorKind::Refused`] and writes nothing. It finds out as
//! [`crate::run_update`] does, see [`crate::txn_update`], with `.conf/txn/.delete-check.json`.

use crate::atomic::{AtomicBackend, BatchOp, BatchOutcome, as_atomic};
use crate::backend::{Backend, Cas, delete_marking, is_permanent, is_refused, taking_back};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::conditional_deletes::ensure_conditional_deletes;
use crate::doubt::or_look_again;
use crate::nesting::{key_may_nest, may_create};
use crate::payload::{delete_best_effort, ensure_storable, get_record_or_default, list_all_keys, put_json};
use crate::record_format::RecordFormat;
use crate::store_clock::{now_ms, now_to_compare_ms};
use crate::typed_value::{self, Packed};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Where in-flight transaction records live -- deliberately under `.conf/`,
/// alongside every other piece of server-side bookkeeping, never inside a
/// repo's own storage prefix.
const TXN_PREFIX: &str = ".conf/txn";

/// Where the [`AbortedAttempt`]s live, one per attempt under its transaction id.
pub(crate) const ABORTED_PREFIX: &str = ".conf/txn-aborted/";

/// One create-only write inside a [`run`] batch. `value` is already a
/// `serde_json::Value` (not generic `T`) so a batch can freely mix ops for
/// different concrete types -- `TxnRecord` itself has to serialize the whole
/// `Vec<TxnOp>` as one JSON document, which a generic `T` couldn't do.
///
/// [`TxnOp::create`] also keeps what JSON can't express of the original, so the
/// key ends up holding exactly what [`crate::Collection::put`] would have
/// written. Changing `value` afterwards gives that up: the new JSON is written.
/// The entry of an index has its own constructors,
/// [`SecondaryIndex::claim_op`](crate::SecondaryIndex::claim_op) and
/// [`MultiIndex::add_op`](crate::MultiIndex::add_op): one built here at its key
/// can't be moved by a [`rehash`](crate::index_hash::rehash).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TxnOp {
    pub key: String,
    pub value: serde_json::Value,
    /// What JSON can't carry of the original value, see [`crate::typed_value`].
    /// Private, so that ops are built with a constructor, which fills it in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    packed: Option<Packed>,
    /// Whether the key may be below that of another entry, see [`crate::nesting`]. `None`
    /// if whoever built the op only knew the key. Of no use once the batch is recorded.
    #[serde(skip)]
    may_nest: Option<bool>,
}

impl TxnOp {
    pub fn create<T: Serialize>(key: String, value: &T) -> Result<Self> {
        let (value, packed) = typed_value::split(value)?;
        Ok(TxnOp {
            key,
            value,
            packed,
            may_nest: None,
        })
    }

    /// The entry of the value `indexed` in a hashed index.
    pub(crate) fn create_entry<T: Serialize>(key: String, indexed: &[u8], value: &T) -> Result<Self> {
        let (value, packed) = typed_value::split_entry(&key, indexed, value)?;
        Ok(TxnOp {
            key,
            value,
            packed,
            may_nest: None,
        })
    }

    /// Says of the key what can't be told from it alone, see [`crate::nesting`].
    pub(crate) fn with_may_nest(mut self, may_nest: bool) -> Self {
        self.may_nest = Some(may_nest);
        self
    }

    fn may_nest(&self) -> bool {
        self.may_nest.unwrap_or_else(|| key_may_nest(&self.key))
    }
}

/// One committed write, published through a [`ChangePublisher`] -- see
/// [`run_with_publisher`] for exactly when (never before every op in the
/// same transaction is confirmed committed).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub struct ChangeEvent {
    pub key: String,
    pub value: serde_json::Value,
}

impl ChangeEvent {
    /// For whoever tests a [`ChangePublisher`] of their own: the transactions
    /// build theirs.
    pub fn new(key: String, value: serde_json::Value) -> Self {
        ChangeEvent { key, value }
    }
}

/// Where [`run_with_publisher`] sends each [`ChangeEvent`] -- a search
/// index, a webhook dispatcher, a replica feed. Fire-and-forget from
/// `run_with_publisher`'s own perspective: nothing about a transaction's
/// own success/failure depends on whether a subscriber's `published` calls
/// actually land anywhere, same "the caller who wanted delivery guarantees
/// already got them from the CAS commit itself" reasoning as everything
/// else best-effort in this crate.
#[async_trait::async_trait]
pub trait ChangePublisher: Send + Sync + std::fmt::Debug {
    async fn published(&self, event: ChangeEvent);
}

/// The default for [`run`] -- discards every event, so a caller that
/// doesn't care about change notifications never has to think about this
/// at all.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopChangePublisher;

#[async_trait::async_trait]
impl ChangePublisher for NoopChangePublisher {
    async fn published(&self, _event: ChangeEvent) {}
}

/// `Preparing`: ops may or may not all be applied yet. `Committed`: every op landed;
/// the record is deleted right after reaching this state, so in practice
/// this value is only ever observed transiently, if at all. `Aborting`:
/// [`recover_stale`] has claimed ownership of a stale `Preparing` record and
/// is (or already did) roll it back -- this is what stops the original
/// `run` call, if it's actually still alive and slow rather than dead, from
/// also trying to commit the same record out from under the sweep. A retry
/// taking over an earlier attempt's keys claims its record the same way.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
enum TxnStatus {
    #[default]
    Preparing,
    Committed,
    Aborting,
}

/// Durable record of one in-flight transaction, at `.conf/txn/<txn_id>.json`.
/// `Default` only exists to satisfy [`get_record_or_default`]'s `T: DeserializeOwned +
/// Default` bound for the "doesn't exist yet" case -- every real caller here
/// checks the returned etag for existence, never branches on a
/// `Default`-constructed record's `status`, so `TxnStatus`'s default variant
/// is an implementation detail, not something anyone needs to reason about.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct TxnRecord {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    format: RecordFormat,
    txn_id: String,
    status: TxnStatus,
    started_at_ms: u64,
    ops: Vec<TxnOp>,
    /// [`sealed_hash`] of the bytes each op writes, in `ops` order. Empty in a
    /// record written by 0.6.3 or earlier, whose writes can't be told from
    /// anybody else's.
    #[serde(default)]
    sealed_hashes: Vec<String>,
    /// When a sweep began rolling this back. The record stays for one more
    /// `max_age` after that, see [`recover_stale`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    swept_at_ms: Option<u64>,
    /// Set by the attempt itself when it fails: it won't write anything else, so
    /// nothing has to remember it once it is rolled back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    ended: bool,
}

impl TxnRecord {
    fn has_hashes(&self) -> bool {
        self.sealed_hashes.len() == self.ops.len()
    }

    /// Whether the object at `op.key` hashing to `hash` is this transaction's
    /// own write of that same value.
    fn wrote(&self, op: &TxnOp, hash: &str) -> bool {
        self.has_hashes()
            && self
                .ops
                .iter()
                .zip(&self.sealed_hashes)
                .any(|(own, own_hash)| own.key == op.key && own.value == op.value && own_hash == hash)
    }

    fn writes(&self) -> impl Iterator<Item = OwnWrite> {
        self.ops.iter().zip(&self.sealed_hashes).map(|(op, hash)| OwnWrite {
            key: op.key.clone(),
            sealed_hash: hash.clone(),
        })
    }
}

/// What is kept of an attempt that was rolled back but never seen to end: enough
/// to recognize a write of its that lands later.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct AbortedAttempt {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    format: RecordFormat,
    pub(crate) writes: Vec<OwnWrite>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct OwnWrite {
    pub(crate) key: String,
    /// [`sealed_hash`] of the only bytes the attempt ever writes at `key`.
    pub(crate) sealed_hash: String,
}

/// FNV-1a, 128-bit, lowercase hex. Every sealed object starts with a random
/// nonce, so two writes of one value never share their bytes. This only has to
/// tell those writes apart, not resist someone who can already write to the
/// bucket, so it isn't worth a cryptographic hash dependency.
pub(crate) fn sealed_hash(sealed: &[u8]) -> String {
    const OFFSET_BASIS: u128 = 0x6c62272e07bb014262b821756295c58d;
    const PRIME: u128 = 0x0000000001000000000000000000013b;
    let hash = sealed.iter().fold(OFFSET_BASIS, |hash, byte| {
        (hash ^ u128::from(*byte)).wrapping_mul(PRIME)
    });
    format!("{hash:032x}")
}

fn seal_op(cipher: &Cipher, op: &TxnOp) -> Result<Vec<u8>> {
    // MessagePack, not JSON -- matches `payload::put_json`'s wire format,
    // since a `Collection`/entity elsewhere in the app reads this exact key
    // back through `get_json`/`Collection::get`.
    let plain = typed_value::plaintext(&op.value, op.packed.as_ref())?;
    // The record's own limits aren't enough: a native transaction stores none,
    // and it doesn't hold `packed`, which can be larger than `value`.
    ensure_storable(&op.key, &plain)?;
    cipher.seal(&op.key, &plain, CompressionStrategy::None)
}

fn txn_key(txn_id: &str) -> String {
    format!("{TXN_PREFIX}/{txn_id}.json")
}

/// Where the [`AbortedAttempt`] that replaces the record at `record_key` goes.
pub(crate) fn aborted_key(record_key: &str) -> Option<String> {
    let name = record_key.strip_prefix(TXN_PREFIX)?.strip_prefix('/')?;
    Some(format!("{ABORTED_PREFIX}{name}"))
}

/// Every trace of an attempt that is over and left nothing behind. In this
/// order because a sweep writes the second before it deletes the first: one
/// going on meanwhile leaves at worst a trace that names nothing.
async fn forget_attempt(backend: &dyn Backend, txn_id: &str) {
    let record_key = txn_key(txn_id);
    delete_best_effort(backend, &record_key).await;
    if let Some(aborted_key) = aborted_key(&record_key) {
        delete_best_effort(backend, &aborted_key).await;
    }
}

/// Best-effort: without the mark, the attempt is remembered as one that died.
async fn mark_ended(backend: &dyn Backend, cipher: &Cipher, record_key: &str) {
    let Ok((record, Some(etag))) = get_record_or_default::<TxnRecord>(backend, record_key, cipher).await else {
        return;
    };
    // The status stays as it is, for the sweep to decide on.
    let ended = TxnRecord { ended: true, ..record };
    if let Err(error) = put_json(backend, record_key, &ended, Some(&etag), cipher).await {
        tracing::debug!(
            target: "s3db::txn",
            record_key,
            cause = %crate::redact::cause(error.as_ref()),
            "couldn't mark a failed transaction as ended"
        );
    }
}

/// Whether the object at `op.key` hashing to `hash` was left by an earlier
/// attempt that can no longer commit, making it free to take over. An attempt
/// still `Preparing` is moved to `Aborting` first: it may be slow rather than
/// dead, and must not commit once a key of its batch has changed hands.
///
/// The aborted record stays for [`recover_stale`], because it is the only
/// trace of whatever else that attempt wrote.
async fn abort_earlier_attempt(
    backend: &dyn Backend,
    cipher: &Cipher,
    own: &TxnRecord,
    own_etag: Option<&str>,
    op: &TxnOp,
    hash: &str,
) -> Result<bool> {
    let own_key = txn_key(&own.txn_id);
    for record_key in list_all_keys(backend, &format!("{TXN_PREFIX}/")).await? {
        if record_key == own_key {
            continue;
        }
        // One that can't be read can't be aborted either, whether it wrote this
        // key or not: the key stays somebody else's, unless a later record did.
        let (record, etag) = match get_record_or_default::<TxnRecord>(backend, &record_key, cipher).await {
            Ok(read) => read,
            Err(error) => {
                warn_skipped(&record_key, &error);
                continue;
            }
        };
        let Some(etag) = etag else { continue };
        if !record.wrote(op, hash) {
            continue;
        }
        return match record.status {
            TxnStatus::Aborting => Ok(true),
            // Its data is live, only the record's cleanup is missing.
            TxnStatus::Committed => Ok(false),
            TxnStatus::Preparing => {
                // An attempt that has itself been aborted, usually by this
                // same record's owner, must not take that one down with it.
                if backend.get_uncached(&own_key).await?.1.as_deref() != own_etag {
                    return Ok(false);
                }
                let aborting = TxnRecord {
                    status: TxnStatus::Aborting,
                    ..record
                };
                // A conflict means it just committed or someone else is
                // resolving it; neither leaves its keys to this attempt.
                Ok(put_json(backend, &record_key, &aborting, Some(&etag), cipher).await? == Cas::Ok)
            }
        };
    }
    Ok(false)
}

/// Creates `op.key`, or takes it over from an earlier attempt at the same
/// write. `false` means somebody else owns the key.
async fn create_or_take_over(
    backend: &dyn Backend,
    cipher: &Cipher,
    own: &TxnRecord,
    own_etag: Option<&str>,
    op: &TxnOp,
    sealed: Vec<u8>,
) -> Result<bool> {
    if backend.put_cas(&op.key, sealed.clone(), None).await? == Cas::Ok {
        return Ok(true);
    }
    let (existing, etag) = backend.get_uncached(&op.key).await?;
    let Some(etag) = etag else { return Ok(false) };
    if !abort_earlier_attempt(backend, cipher, own, own_etag, op, &sealed_hash(&existing)).await? {
        return Ok(false);
    }
    // Rewritten even though the value is the same: from here on the aborted
    // attempt's rollback no longer recognizes the key as its own.
    Ok(backend.put_cas(&op.key, sealed, Some(&etag)).await? == Cas::Ok)
}

/// 128 bits from the system RNG, lowercase hex -- same technique
/// `bootstrap::random_salt` already uses for the encryption salt.
fn random_txn_id() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("generating transaction id: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// The [`AtomicBackend`] fast path for [`run_with_publisher`] — one real
/// commit, no durable record, no rollback bookkeeping, because the backend
/// itself already gives all-or-nothing.
async fn run_atomic(
    atomic: &dyn AtomicBackend,
    cipher: &Cipher,
    ops: Vec<TxnOp>,
    publisher: &dyn ChangePublisher,
) -> Result<Cas> {
    let mut batch = Vec::with_capacity(ops.len());
    for op in &ops {
        batch.push(BatchOp::Put {
            key: op.key.clone(),
            body: seal_op(cipher, op)?,
            expected_etag: None, // TxnOp is create-only; see the module doc.
        });
    }
    match atomic.commit_batch(batch).await? {
        BatchOutcome::Applied => {
            for op in ops {
                publisher
                    .published(ChangeEvent {
                        key: op.key,
                        value: op.value,
                    })
                    .await;
            }
            Ok(Cas::Ok)
        }
        BatchOutcome::Conflict => Ok(Cas::Conflict),
    }
}

/// Applies `ops` atomically: every key ends up created, or none do.
///
/// Without a native transaction that is how it ends, not what is seen meanwhile:
/// readers see keys of a batch that may still be undone, see the module doc.
///
/// Each value has the limits of [`crate::put_json`],
/// [`crate::MAX_OBJECT_BYTES`] among them. Without a native transaction the
/// batch as a whole has them too, since it is recorded in one object.
///
/// # Errors
///
/// [`crate::ErrorKind::Refused`], with nothing written, on a [`Backend`] from outside this crate whose
/// [`Backend::delete_cas`] always refuses, unless it has a native transaction. After any other, what it wrote is
/// left for [`recover_stale`] to undo.
pub async fn run(backend: &dyn Backend, cipher: &Cipher, ops: Vec<TxnOp>) -> Result<Cas> {
    run_with_publisher(backend, cipher, ops, &NoopChangePublisher).await
}

/// Same as [`run`], but publishes a [`ChangeEvent`] per op through
/// `publisher` -- **all of them together, once, after the record reaches
/// `Committed`**, never one at a time as each op's own `put_cas` lands. A
/// consumer (a search index, webhook, replica) that saw events as they
/// applied could observe some of a transaction's writes before knowing
/// whether the whole thing actually committed -- if the last op then
/// genuinely conflicted and everything rolled back, that consumer would
/// have already reacted to writes that no longer exist, with no
/// compensating event telling it so. If the transaction aborts,
/// `pending_events` is simply dropped: nothing was published, because
/// nothing was committed.
pub async fn run_with_publisher(
    backend: &dyn Backend,
    cipher: &Cipher,
    mut ops: Vec<TxnOp>,
    publisher: &dyn ChangePublisher,
) -> Result<Cas> {
    // Before the record is stored: no driver can read or delete such a key, so
    // nothing could ever roll that record back.
    if ops.iter().any(|op| op.key.is_empty()) {
        crate::error::fail!(InvalidInput, "txn::run: an op has an empty key");
    }

    for op in &ops {
        if op.may_nest() && may_create(backend, &op.key).await? == Cas::Conflict {
            return Ok(Cas::Conflict);
        }
    }

    // A native transaction makes everything below unnecessary -- see
    // `as_atomic`'s doc for exactly which backends this applies to.
    if let Some(atomic) = as_atomic(backend) {
        return run_atomic(atomic, cipher, ops, publisher).await;
    }

    let refusal = "txn::run needs conditional deletes to undo a batch that fails, so nothing was written";
    ensure_conditional_deletes(backend, TXN_PREFIX, refusal).await?;

    // Sorting first means any two transactions racing over an overlapping
    // key set always hit their first shared key in the same order -- one of
    // them deterministically loses there, so there's never a cycle where
    // each is waiting on a key the other already grabbed. Only needed for
    // the CAS-sequential protocol below; `run_atomic`'s single transaction
    // has no such ordering hazard.
    ops.sort_by(|a, b| a.key.cmp(&b.key));

    // Sealed before the record is written, which has to name these exact bytes.
    let sealed = ops.iter().map(|op| seal_op(cipher, op)).collect::<Result<Vec<_>>>()?;

    // The record is only ever rolled back, by hash, so it doesn't need them and
    // its size limit is better spent on more ops.
    for op in &mut ops {
        op.packed = None;
    }

    let txn_id = random_txn_id()?;
    let record_key = txn_key(&txn_id);
    let record = TxnRecord {
        format: RecordFormat::CURRENT,
        txn_id: txn_id.clone(),
        status: TxnStatus::Preparing,
        started_at_ms: now_ms(backend).await,
        ops,
        sealed_hashes: sealed.iter().map(|body| sealed_hash(body)).collect(),
        swept_at_ms: None,
        ended: false,
    };
    let outcome = match put_json(backend, &record_key, &record, None, cipher).await {
        Ok(Cas::Ok) => apply_recorded(backend, cipher, record, sealed, publisher).await,
        // A random 128-bit id colliding with another in-flight transaction
        // is astronomically unlikely -- not worth a retry-with-new-id loop.
        Ok(Cas::Conflict) => bail!("transaction id collision on {txn_id} (should never happen)"),
        Err(error) => Err(error),
    };
    if outcome.is_err() {
        mark_ended(backend, cipher, &record_key).await;
    }
    outcome
}

/// [`run_with_publisher`] once `record` is stored. On an error the record is
/// still there, for a sweep to undo what this did.
async fn apply_recorded(
    backend: &dyn Backend,
    cipher: &Cipher,
    record: TxnRecord,
    sealed: Vec<Vec<u8>>,
    publisher: &dyn ChangePublisher,
) -> Result<Cas> {
    let record_key = txn_key(&record.txn_id);
    // `put_cas`/`put_json` only ever return `Cas`, never the etag of what
    // they just wrote -- this extra read is what step 4 below needs to
    // CAS the record from `Preparing` to `Committed`.
    let (stored, record_etag) = get_record_or_default::<TxnRecord>(backend, &record_key, cipher).await?;
    // Unless it is no longer the record just written: a sweep (another clock
    // running ahead, or this attempt having stalled) may have claimed it, and
    // even deleted it, in between. Committing over the etag it left would
    // report success for keys that sweep is about to roll back. Nothing is
    // written yet nor will be, so there is nothing to remember either.
    if record_etag.is_none() || stored.status != TxnStatus::Preparing {
        forget_attempt(backend, &record.txn_id).await;
        return Ok(Cas::Conflict);
    }

    let mut pending_events = Vec::with_capacity(record.ops.len());
    for (index, (op, body)) in record.ops.iter().zip(sealed).enumerate() {
        let created = match create_or_take_over(backend, cipher, &record, record_etag.as_deref(), op, body).await {
            Ok(created) => created,
            Err(error) => {
                // The store is answering, so there is no reason to leave the
                // batch half applied until a sweep. The record stays even so:
                // an attempt whose reply was lost may still land.
                if is_permanent(&error)
                    && let Err(undo) = rollback_own(backend, record.writes().take(index + 1)).await
                {
                    tracing::warn!(
                        target: "s3db::txn",
                        record_key,
                        cause = %crate::redact::cause(undo.as_ref()),
                        "couldn't undo a failed transaction, leaving it to recover_stale"
                    );
                }
                return Err(error);
            }
        };
        if !created {
            // Somebody else's data is there -- undo what this attempt created
            // up to here and give up. This op is included in case its write
            // did land and only the reply was lost.
            rollback_own(backend, record.writes().take(index + 1)).await?;
            forget_attempt(backend, &record.txn_id).await;
            return Ok(Cas::Conflict);
        }
        // An op taken over from an earlier attempt counts too: that attempt
        // never committed, so it never published it.
        pending_events.push(ChangeEvent {
            key: op.key.clone(),
            value: op.value.clone(),
        });
    }

    let committed = TxnRecord {
        status: TxnStatus::Committed,
        ..record
    };
    match put_json(backend, &record_key, &committed, record_etag.as_deref(), cipher).await? {
        Cas::Ok => {
            delete_best_effort(backend, &record_key).await;
            for event in pending_events {
                publisher.published(event).await; // fire-and-forget, already committed
            }
            Ok(Cas::Ok)
        }
        // The record's etag moved out from under us since step 2's read:
        // `recover_stale` or a retry of this same batch flipped it to
        // `Aborting`. Rolling back here too is safe, and needed for whatever
        // this attempt created after that: it only deletes bytes this attempt
        // wrote, never a key somebody else has rewritten. `pending_events` is
        // dropped, unpublished -- this transaction never reached Committed.
        Cas::Conflict => {
            rollback_own(backend, committed.writes()).await?;
            forget_attempt(backend, &committed.txn_id).await;
            Ok(Cas::Conflict)
        }
    }
}

/// Deletes whichever of an attempt's `writes` landed and nobody has rewritten
/// since. Idempotent, and safe to run from several places at once: the hash ties
/// each key to this one attempt, and [`delete_marking`] covers a write
/// landing between the read and the delete.
///
/// A failed delete is an error, not something to skip: the caller must keep
/// the record, which is all a later sweep has to finish the job with.
async fn rollback_own(backend: &dyn Backend, writes: impl IntoIterator<Item = OwnWrite>) -> Result<()> {
    for write in writes {
        // Records stored before `run` refused it: nothing was written there.
        if write.key.is_empty() {
            continue;
        }
        let (sealed, etag) = match backend.get_uncached(&write.key).await {
            Ok(read) => read,
            // A key the store can't hold (too long, say), so the write was
            // turned down as well. Failing here would keep the record for good.
            Err(error) if is_refused(&error) => continue,
            Err(error) => return Err(error),
        };
        let Some(etag) = etag else { continue };
        if sealed_hash(&sealed) == write.sealed_hash {
            // `taking_back`: were an earlier attempt's write still on its way, its own record leads a sweep to it.
            let _ = or_look_again(taking_back(delete_marking(backend, &write.key, &etag)).await)?;
        }
    }
    Ok(())
}

/// Lets go of a record without hashes and of nothing else: a key holding the
/// value of its op may just as well be somebody else's, and nothing stored tells.
///
/// The record goes even so. Kept, it would say no more to the next sweep, and
/// [`crate::key_rotation::reencrypt`] would skip its keys for good.
async fn give_up_unhashed(backend: &dyn Backend, record_key: &str, record: &TxnRecord) {
    // Nothing else will name them once the record is gone.
    for op in &record.ops {
        tracing::debug!(target: "s3db::detail", record_key, key = op.key, "a key of the transaction in the next report");
    }
    tracing::warn!(
        target: "s3db::txn",
        record_key,
        ops = record.ops.len(),
        "gave up a transaction left unfinished by v0.6.3 or older, keeping its keys: \
         the batch may be half applied and need cleaning up by hand"
    );
    delete_best_effort(backend, record_key).await;
}

/// Sweeps `.conf/txn/` for transactions that have been `Preparing` for
/// longer than `max_age` and rolls them back -- the recovery path for a
/// process that crashed mid-[`run`] and never got to either commit or abort
/// its own record. Also finishes a stale `Aborting` one, left by a retry that
/// took over its keys or by a sweep that died halfway, and removes the record
/// (never the data) of a `Committed` one. Returns how many this call actually
/// rolled back.
///
/// The record of what it rolled back stays until a call at least `max_age`
/// later, which looks at its keys again without counting the transaction again.
/// So right after a call that returned `Ok(1)` there is still an object under
/// `.conf/txn/`, with a `max_age` of zero too: it takes a second call to remove it.
/// Nothing tells a dead process from a stalled one, and a stalled `run` can
/// still create one key, however late, before it finds out or dies. So unless
/// the `run` returned, an object with the batch's keys and no values then stays
/// under `.conf/txn-aborted/`, and every call checks those keys: whatever such a
/// `run` creates is gone after the next call. Until then the key is taken, and
/// even the same batch conflicts there.
///
/// That is one small object for good, and one more read plus one per key in
/// each call, for every `run` that died or was cancelled halfway. If they ever
/// add up, the ones older than every process that could still be running can be
/// deleted by hand.
///
/// The record of a transaction v0.6.3 or older left unfinished doesn't say which
/// of its keys that one created, so none is deleted, whatever it holds: **the
/// batch may stay half applied, to be cleaned up by hand.** The record goes, with
/// a warning in the log, and counts as rolled back unless an older sweep had
/// already claimed it. The log only has the full keys at debug level, target
/// `s3db::detail`. To have them otherwise, look at the records under
/// `.conf/txn/` before the first call.
///
/// All the processes that sweep a bucket have to be on this version: an older
/// one forgets the transactions it rolls back.
///
/// # Errors
///
/// A record that couldn't be read or rolled back doesn't stop the ones after it:
/// the first failure is returned once the sweep is over, and the next call tries
/// that record again.
pub async fn recover_stale(backend: &dyn Backend, cipher: &Cipher, max_age: Duration) -> Result<usize> {
    let mut recovered = 0;
    let mut first_failure = None;
    // First, so that what this call adds below isn't looked at twice.
    for key in list_all_keys(backend, ABORTED_PREFIX).await? {
        if let Err(error) = recheck_aborted(backend, cipher, &key).await {
            warn_skipped(&key, &error);
            first_failure.get_or_insert(error.context(format!("checking {key}")));
        }
    }
    for key in list_all_keys(backend, &format!("{TXN_PREFIX}/")).await? {
        match recover_record(backend, cipher, &key, max_age).await {
            Ok(rolled_back) => recovered += usize::from(rolled_back),
            Err(error) => {
                warn_skipped(&key, &error);
                first_failure.get_or_insert(error.context(format!("recovering {key}")));
            }
        }
    }
    first_failure.map_or(Ok(recovered), Err)
}

/// Record keys are random ids, never a caller's names, so they can be logged.
pub(crate) fn warn_skipped(record_key: &str, error: &anyhow::Error) {
    tracing::warn!(
        target: "s3db::txn",
        record_key,
        cause = %crate::redact::cause(error.as_ref()),
        "couldn't process a transaction record, skipping it"
    );
}

/// Deletes what an attempt created after it had been given up.
async fn recheck_aborted(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<()> {
    let (attempt, _) = get_record_or_default::<AbortedAttempt>(backend, key, cipher).await?;
    rollback_own(backend, attempt.writes).await
}

/// Leaves an [`AbortedAttempt`] in place of the record at `key`.
async fn retire_record(backend: &dyn Backend, cipher: &Cipher, key: &str, record: &TxnRecord) -> Result<()> {
    if !record.ended
        && let Some(aborted_key) = aborted_key(key)
    {
        let attempt = AbortedAttempt {
            format: RecordFormat::CURRENT,
            writes: record.writes().collect(),
        };
        // A conflict means a sweep that didn't get to delete the record, or is
        // about to, has already stored it.
        let _ = put_json(backend, &aborted_key, &attempt, None, cipher).await?;
    }
    delete_best_effort(backend, key).await;
    Ok(())
}

/// [`recover_stale`] for one record. Returns whether it was rolled back.
async fn recover_record(backend: &dyn Backend, cipher: &Cipher, key: &str, max_age: Duration) -> Result<bool> {
    let cutoff_ms = max_age.as_millis() as u64;
    let now = now_to_compare_ms(backend).await;
    let (record, etag) = get_record_or_default::<TxnRecord>(backend, key, cipher).await?;
    let Some(etag) = etag else { return Ok(false) };
    if now.saturating_sub(record.started_at_ms) <= cutoff_ms {
        return Ok(false);
    }
    match record.status {
        // Every write landed and stays. The record only outlived its own
        // best-effort delete, and left here every later sweep and every
        // contended create would read it again.
        TxnStatus::Committed => {
            delete_best_effort(backend, key).await;
            Ok(false)
        }
        // The sweep that claimed it died, or couldn't delete the record.
        TxnStatus::Aborting if !record.has_hashes() => {
            give_up_unhashed(backend, key, &record).await;
            Ok(false)
        }
        TxnStatus::Aborting if let Some(swept_at_ms) = record.swept_at_ms => {
            if now.saturating_sub(swept_at_ms) > cutoff_ms {
                rollback_own(backend, record.writes()).await?;
                retire_record(backend, cipher, key, &record).await?;
            }
            Ok(false)
        }
        TxnStatus::Aborting | TxnStatus::Preparing => {
            let has_hashes = record.has_hashes();
            let aborting = TxnRecord {
                status: TxnStatus::Aborting,
                swept_at_ms: has_hashes.then_some(now),
                ..record
            };
            // Past this CAS the original `run` call's own step-4 CAS is
            // guaranteed to lose, since the record's etag just changed. A
            // conflict means someone else (the original caller
            // mid-commit, a retry, or another sweep) already moved this
            // record -- leave it alone.
            if put_json(backend, key, &aborting, Some(&etag), cipher).await? == Cas::Conflict {
                return Ok(false);
            }
            if has_hashes {
                rollback_own(backend, aborting.writes()).await?;
            } else {
                give_up_unhashed(backend, key, &aborting).await;
            }
            Ok(true)
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/txn.rs"]
#[allow(deprecated)] // test_backend_and_cipher_with is parameterized over both engines
mod tests;
