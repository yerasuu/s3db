//! Multi-key transactions that can **update**, not only create.
//!
//! [`crate::txn::run`] is create-only, and that restriction is what makes it
//! simple: when every write is a create, the target object *is* its own lock —
//! whoever's `put_cas` lands first owns the key permanently, so there is no
//! window for a second writer and nothing to hold. The moment updates are in
//! scope that disappears. An `expected_etag` observed in one phase can move
//! before the write that depends on it, so something has to stand between the
//! check and the write, and that something has to survive a crash.
//!
//! On [`crate::atomic::AtomicBackend`] (today `redb`) none of this is needed —
//! [`run_update`] delegates to the native transaction. What follows is for
//! S3/R2, where `put_cas` is the only primitive there is.
//!
//! # The protocol
//!
//! 1. Write a `Preparing` record listing every op and its expected etag.
//! 2. Take a lock object per key, create-only. Any key already locked ends the
//!    attempt — nothing has been applied yet, so aborting is free.
//! 3. Re-read every key and check its etag still matches what the caller
//!    expected (and that a create-only op's key still doesn't exist, and is one
//!    the store would take next to the others). This is the check the locks make meaningful: no
//!    other transaction can invalidate it between here and step 5.
//! 4. CAS the record to `Committed`. This is the point of no return: past it
//!    the transaction *has happened* and any interruption is finished by
//!    recovery, not undone.
//! 5. Apply every write, releasing the lock of each key once its write is
//!    confirmed, CAS the record to `Applied`, delete the record.
//!
//! Ordering: ops are sorted by key, so two transactions over overlapping keys
//! meet at their first shared key in the same order and one of them
//! deterministically loses there instead of each holding what the other needs.
//!
//! # What this guarantees, and what it doesn't
//!
//! **Atomic against other transactions.** Two `run_update` calls over
//! overlapping keys cannot interleave: one takes the locks, the other aborts.
//!
//! **Not isolated against plain writes.** A [`crate::Collection::put`] does not
//! consult these locks — making every read and write in the crate check a lock
//! object would double the cost of both, forever, to protect an operation most
//! callers never use. So an unlocked writer *can* touch a key mid-transaction.
//! Since the alternative to resolving that is a half-applied transaction, the
//! transaction wins: step 5 overwrites, and the keys where that happened come
//! back in [`UpdateReport::overwrote_unlocked`], or in
//! [`UpdateRecoveryReport::overwrote_unlocked`] if it was the sweep that wrote them,
//! and in a warning in the log. A caller that never mixes the two never sees it.
//!
//! What the other writer stored, and was told that it was stored, is kept: before
//! overwriting it, the transaction stores a copy at
//! `.conf/txn-update-replaced/<hash of the key>-<hash of the object>.json`.
//! While that can't be confirmed the key isn't written, and the transaction stays
//! [`UpdateState::Unfinished`]. Nothing in this crate deletes a copy
//! afterwards, so whoever mixes the two on the same keys has to look at them and
//! delete them. They are sealed like every other object, and
//! [`crate::key_rotation::reencrypt`] moves them to a new key. In one:
//!
//! - `key` is where the value was, `value` what [`crate::get_json`] gave for it: read
//!   the copy with that same function, as a type of yours with both fields.
//! - `txn_id` and `replaced_at_ms` say which transaction replaced it and when.
//! - `raw` has all of the plaintext in the few cases where `value` isn't enough: the
//!   entry of a hashed index, or something other than a value of this crate, for which
//!   `value` is null. `sealed` has the object as it was stored if the cipher of the
//!   transaction didn't open it. Neither is there otherwise.
//!
//! A copy can be of a value that its own writer replaced right after, since a write
//! that comes between the copy and the transaction's takes another copy.
//!
//! **Not isolated from readers.** No read consults the locks or the record either.
//! Nothing is written before the commit point, so a reader never sees a value of a
//! transaction that didn't commit. But step 5 writes the keys one by one, and until
//! it is over a reader can find the new value of one and the old value of another,
//! or a created key without the rest. That goes for every read:
//! [`crate::Collection::get`], listings, index lookups, a
//! [`crate::snapshot::ReadSnapshot`], a backup. It lasts as long as those writes do,
//! or, if the process died or this returned [`UpdateState::Unfinished`], until
//! [`recover_stale_updates`] finishes them. A backup taken meanwhile keeps the half
//! it saw: the record that would complete it isn't part of a backup. Values that
//! must always be read together belong in one entry. A native transaction has no
//! such state, but there too two reads are two instants, with a whole transaction
//! possibly in between.
//!
//! **History only for the ops that name their entry**, those of
//! [`crate::Collection::put_op`]: a key alone doesn't tell the collection nor the name.
//! For them it archives what it replaces and records when it creates an entry, as
//! [`crate::Collection::put`] does. It archives with the locks taken, before it commits, so if
//! that fails nothing is written, and what comes after the commit takes no longer. What
//! it replaces without having expected it is archived too, besides the copy. A snapshot
//! opened between the archive and the write of its key reads the old value and then the
//! new one, as with a `put`, but here the rest of the batch goes in between.
//!
//! **An [`UpdateOp::update`] on the key of an entry is refused**, with
//! [`crate::ErrorKind::InvalidInput`] and nothing written. The value it replaces would be gone, and
//! a `put` that got no answer couldn't find out that it had been stored: it would end as a
//! [`Cas::Conflict`], for which [`crate::Collection::update`] makes its change again. What tells is
//! the record of when the entry was created, under `<prefix>/.created/`, which says its key. It is
//! looked for under each name and prefix that the key could be made of, so each such op takes some
//! reads more, up to eight of the batch at a time: two for `notes/a.json`, five for `app/notes/a.json`.
//! Not refused, since nothing tells them from other objects, are the entries
//!
//! - of a collection with a hash prefix or another suffix than `.json`, if a release before 0.9
//!   created them, or if the suffix begins with neither `.` nor `/`;
//! - of one of those, if its key has more than some twenty `/`;
//! - without that record: created [`without_history`](crate::Collection::without_history), by
//!   [`crate::txn::run`] or an [`UpdateOp::create`], or before 0.8.0 with `put` or `update`.
//!
//! An [`UpdateOp::create`] on the key of an entry goes ahead and records nothing, as the creation-only
//! [`crate::txn::run`].
//!
//! The `files` engine of [`crate::LocalBackend`] can't hold both `a` and `a/b`, so
//! there overwriting isn't enough. A transaction reserves the place of its keys as
//! it commits: until it ends, creating a key that clashes with one of them fails,
//! for a plain write too.
//!
//! Every check here reads past the caches ([`Backend::get_uncached`]): what
//! another process wrote is precisely what they are looking for.
//!
//! **A key deleted while its transaction is being finished elsewhere can come
//! back.** If this process stalls in step 5 for so long that the sweep finishes
//! the transaction in its place, and a key it *created* is then deleted, the
//! stalled write finds the key absent, as it expects, and creates it again:
//! nothing at the key tells "deleted" from "not written yet". An update isn't
//! affected, since it is conditional on an etag that is gone. Calling the sweep
//! with a `max_age` well above the longest pause a live process can have avoids it.
//!
//! **Liveness needs the sweep.** A crashed transaction leaves locks behind, and
//! nothing steals them: a lock whose owner committed must not be taken by
//! someone who would then race that owner's roll-forward. Instead
//! [`recover_stale_updates`] resolves the owner — rolling a `Preparing` record
//! back, or a `Committed` one forward — and releases the locks as part of that.
//! Run it at startup and periodically, exactly like [`crate::txn::recover_stale`].
//! It also frees a lock that outlived its record: a lock write that reported
//! failure can still land later (a request already on its way), after the record
//! that would have led to it is gone.
//!
//! **It takes conditional deletes**, or a lock could never be released: [`run_update`] checks for them
//! before it writes anything. The drivers of this crate always have them for this. A
//! [`Backend`] from outside of it is asked to delete an object that isn't there,
//! `.conf/txn-update/.delete-check.json`. An answer other than an error is remembered, for as long as
//! it is the same object in memory, for this and for [`crate::txn::run`].
//!
//! **Rolling forward stops where the locks do.** A record can outlive its
//! transaction (its final delete is best-effort), and by then its keys may hold
//! newer data. A key's lock is only released once its write has landed, so a
//! `Committed` record that no longer holds a key's lock has nothing left to
//! write there. That holds key by key: when the sweep can't write one of them, it
//! writes and releases the others, and only that one waits, locked, for the next
//! sweep. What remains is a crash after a write landed but before its lock was
//! released: a plain write to that key before the sweep looks the same as
//! one made mid-transaction, and is overwritten like one, with a copy kept.
//!
//! **A committed value that can never be written is set aside, not dropped.**
//! [`run_update`] refuses a key the store can't hold before committing, but
//! v0.7.0 and older committed some: on S3, one with a character that XML 1.0
//! doesn't allow, which couldn't be listed; on the `files` engine, one it
//! reserves or takes for another, `a` where there are keys below it (`a/b`), and
//! `a/b` in the same batch as `a`. v0.7.1 still committed the last two if both
//! keys were created at the same time. An `a/b` below somebody else's `a` waits
//! instead, locked, since deleting that one makes room for it.
//!
//! The sweep stores the value of such a key in an object of its own,
//! `.conf/txn-update-aborted/<transaction id>-<position in the batch>.json`, and
//! only once that is confirmed does it release the key and finish the
//! transaction. A warning in the log names the object.
//!
//! Nothing in this crate applies or deletes those objects afterwards: they stay
//! until a person has looked at them and deletes them. They are sealed like every
//! other object, so [`crate::key_rotation::reencrypt`] moves them to a new key,
//! and [`crate::key_rotation::forget_key`] refuses while one needs the old key.
//!
//! - `s3db-inspect ls .conf/txn-update-aborted/` lists them, `s3db-inspect get
//!   <object>` prints one and `s3db-inspect rm <object> --yes` deletes it.
//! - Where that tool can't decrypt (a [`crate::key_rotation`] bucket), read one
//!   with [`crate::get_json`] as a `serde_json::Value`, with the bucket's cipher.
//!
//! Look at the key before resolving one. If it already has the value, only the
//! object is left to delete.
//!
//! `op.key` and `op.value` are what the transaction had to write,
//! `op.expected_etag` the version it replaced (`null` for a new key) and
//! `started_at_ms` when it began. For a value that JSON can't hold, `op.packed`
//! has its MessagePack in `bytes`.

use crate::atomic::{BatchOp, BatchOutcome, as_atomic};
use crate::backend::{
    Backend, Cas, before_committing, before_creating, delete_marking, finishing, is_clash, is_permanent, is_refused,
    is_unwritable, taking_back,
};
use crate::capped::Capped;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::collection::Collection;
use crate::conditional_deletes::ensure_conditional_deletes;
use crate::error::ErrorKind;
use crate::index::Segment;
use crate::naming::validate_segment;
use crate::nesting::{key_may_nest, may_create};
use crate::payload::{
    decode_record, delete_best_effort, encode, ensure_storable, get_record_or_default, list_all_keys, put_json,
};
use crate::record_format::RecordFormat;
use crate::store_clock::{now_ms, now_to_compare_ms};
use crate::txn::warn_skipped;
use crate::typed_value::{self, Packed};
use anyhow::{Context, Result, bail};
use history::{Creation, Entry, archive_expected, archive_found, record_creations};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

mod history;
mod raw_keys;
pub(crate) mod replaced;

/// Records and locks live under `.conf/`, alongside every other piece of
/// server-side bookkeeping, never inside a caller's own prefix.
const TXN_PREFIX: &str = ".conf/txn-update";

/// Where the [`AbortedOp`]s live. Not below [`TXN_PREFIX`], where every sweep,
/// an older version's included, would take them for records.
const ABORTED_PREFIX: &str = ".conf/txn-update-aborted";

/// Longest single path segment a lock can be relied on to take.
const MAX_LOCK_NAME: usize = 255;

fn random_txn_id() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("generating transaction id: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// One write inside a [`run_update`] batch. For an entry of a collection, use
/// [`Collection::put_op`], which keeps its history. For the entry of an index,
/// [`SecondaryIndex::put_op`](crate::SecondaryIndex::put_op) or
/// [`MultiIndex::put_op`](crate::MultiIndex::put_op).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UpdateOp {
    /// Changed to that of another entry, the op of a [`Collection::put_op`] keeps no history, and is
    /// refused as an [`UpdateOp::update`] would be.
    pub key: String,
    /// Already a `serde_json::Value` so one batch can mix ops for different
    /// concrete types — the record has to serialize the whole `Vec` as one
    /// document, which a generic `T` couldn't do. Same reasoning, and the same
    /// MessagePack-on-the-wire result, as [`crate::txn::TxnOp`]; what is said
    /// there about changing it applies here too.
    pub value: serde_json::Value,
    /// `None` means "must not exist yet" — identical to
    /// [`crate::Backend::put_cas`], so a create-only op is expressible here
    /// too and a batch can mix creates with updates.
    pub expected_etag: Option<String>,
    /// What JSON can't carry of the original value, see [`crate::typed_value`]. In
    /// the record too, which is all recovery has to write the key from.
    /// Private, so that ops are built with a constructor, which fills it in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    packed: Option<Packed>,
    /// Whether the key may be below that of another entry, see [`crate::nesting`]. `None`
    /// if whoever built the op only knew the key. Of no use once the batch is recorded.
    #[serde(skip)]
    may_nest: Option<bool>,
    /// Only if its history is to be kept. In the record too: the recovery has to keep it as well.
    /// Releases that don't know it finish the transaction without.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    entry: Option<Entry>,
    /// The key that a collection or an index of this crate gave it, `None` if its caller did, or if the
    /// op was serialized since: it is judged by its key then. See [`raw_keys`].
    #[serde(skip)]
    built_for: Option<String>,
}

impl UpdateOp {
    /// An op that creates `key`, failing the transaction if it already exists.
    /// See [`Self::update`] for the key of an entry.
    pub fn create<T: Serialize>(key: String, value: &T) -> Result<Self> {
        let (value, packed) = typed_value::split(value)?;
        Ok(UpdateOp {
            key,
            value,
            expected_etag: None,
            packed,
            may_nest: None,
            entry: None,
            built_for: None,
        })
    }

    /// An op that replaces `key`'s current value, failing the transaction if
    /// the key has moved on from `expected_etag`.
    ///
    /// For keys that aren't of a [`Collection`], such as that of a [`crate::Singleton`]. For an entry use
    /// [`Collection::put_op`]: this would replace its value without a trace, so [`run_update`] refuses it
    /// where it can tell, see the module doc.
    pub fn update<T: Serialize>(key: String, value: &T, expected_etag: &str) -> Result<Self> {
        let (value, packed) = typed_value::split(value)?;
        Ok(UpdateOp {
            key,
            value,
            expected_etag: Some(expected_etag.to_string()),
            packed,
            may_nest: None,
            entry: None,
            built_for: None,
        })
    }

    /// The entry of an index, and of the value `indexed` if that is hashed.
    pub(crate) fn of_entry<T: Serialize>(
        key: String,
        indexed: Option<&[u8]>,
        value: &T,
        expected_etag: Option<&str>,
    ) -> Result<Self> {
        let (value, packed) = match indexed {
            Some(indexed) => typed_value::split_entry(&key, indexed, value)?,
            None => typed_value::split(value)?,
        };
        Ok(UpdateOp {
            built_for: Some(key.clone()),
            key,
            value,
            expected_etag: expected_etag.map(str::to_string),
            packed,
            may_nest: None,
            entry: None,
        })
    }

    /// That of [`Collection::put_op`], with the `key` of `name`.
    pub(crate) fn of_collection<T: Serialize>(
        collection: &Collection,
        name: &str,
        key: String,
        value: &T,
        expected_etag: Option<&str>,
    ) -> Result<Self> {
        let mut op = Self::of_entry(key, None, value, expected_etag)?.with_may_nest(collection.may_nest(name));
        if collection.keeps_history() {
            op.entry = Entry::new(collection, name, &op.key);
        }
        Ok(op)
    }

    /// The entry whose history this is to keep.
    fn entry(&self) -> Option<&Entry> {
        self.entry.as_ref().filter(|entry| entry.is_at(&self.key))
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

/// How far a [`run_update`] got.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpdateState {
    /// Nothing was written at all: a key was locked by another transaction, or
    /// an expected etag no longer matched. Or, on the `files` engine, somebody
    /// else was creating a key that can't be stored next to one of these (`a`
    /// and `a/b`); if it still is there, trying again fails with an error that
    /// says so.
    #[default]
    NotApplied,
    /// Every key holds its new value.
    Applied,
    /// The transaction happened, but not every key could be written yet. Don't
    /// run it again nor compensate for it: [`recover_stale_updates`] finishes
    /// it, setting aside a value that can never be written (see the module
    /// doc). Until then its unwritten keys stay locked.
    Unfinished,
}

/// What [`run_update`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "`state` says whether the update was applied"]
pub struct UpdateReport {
    pub state: UpdateState,
    /// Keys where step 5 found an unlocked writer's value instead of the one
    /// step 3 verified, and overwrote it. Empty in every deployment that
    /// doesn't mix plain writes with transactions over the same keys — see the
    /// module doc. With [`UpdateState::Unfinished`], only those written so far. One
    /// that was deleted meanwhile, and is there again, counts too.
    pub overwrote_unlocked: Vec<String>,
    /// The keys of the copies of the values that were at [`Self::overwrote_unlocked`],
    /// see the module doc. None for a key that had been deleted, and more than one if
    /// its value changed again while this was at it.
    pub kept_copies: Vec<String>,
}

impl UpdateReport {
    /// Whether the transaction happened, finished or not.
    pub fn is_committed(&self) -> bool {
        self.state != UpdateState::NotApplied
    }

    fn of(state: UpdateState) -> Self {
        UpdateReport {
            state,
            ..UpdateReport::default()
        }
    }
}

/// What [`recover_stale_updates`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct UpdateRecoveryReport {
    /// How many transactions this call finished or rolled back.
    pub recovered: usize,
    /// As [`UpdateReport::overwrote_unlocked`], for the keys that this call wrote. Not
    /// those that the interrupted [`run_update`] had overwritten: the log and the
    /// copies are what is left of them.
    pub overwrote_unlocked: Capped<String>,
    /// As [`UpdateReport::kept_copies`].
    pub kept_copies: Capped<String>,
}

/// What there is to tell, or to record, of the writes of a transaction.
#[derive(Default)]
struct Effects {
    /// What it replaced without having expected it.
    keys: Vec<String>,
    copies: Vec<String>,
    created: Vec<Creation>,
}

impl Effects {
    /// Counts the write of `op`, with the copies it took, if it was `unexpected`.
    fn add(&mut self, unexpected: bool, op: &UpdateOp, copies: Vec<String>) {
        if unexpected {
            self.keys.push(op.key.clone());
            self.copies.extend(copies);
        }
    }
}

/// Why a committed write is still to be made.
enum Unwritten {
    /// For the caller to tell whether it ever can be.
    Value(anyhow::Error),
    /// What it would replace couldn't be copied. Whatever the error says is of the
    /// copy, never a reason to give up the write itself.
    Copy(anyhow::Error),
}

impl From<anyhow::Error> for Unwritten {
    fn from(error: anyhow::Error) -> Self {
        Unwritten::Value(error)
    }
}

impl Unwritten {
    fn into_error(self) -> anyhow::Error {
        match self {
            Unwritten::Value(error) => error,
            Unwritten::Copy(error) => error.context("keeping a copy of the value to be replaced"),
        }
    }
}

/// `Preparing`: locks taken, nothing applied — recovery rolls this back.
/// `Committed`: the transaction happened — recovery rolls this *forward*,
/// because undoing a committed transaction is exactly the outcome the commit
/// point exists to rule out. `Applied`: every write landed too, so only the
/// locks and the record are left to clean up and writing again could only
/// revert newer data. `Aborting`: a sweep has claimed a stale
/// `Preparing` record, which stops the original caller from committing it out
/// from under the sweep.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
enum UpdateStatus {
    #[default]
    Preparing,
    Committed,
    Applied,
    Aborting,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct UpdateRecord {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    format: RecordFormat,
    txn_id: String,
    status: UpdateStatus,
    started_at_ms: u64,
    ops: Vec<UpdateOp>,
}

impl UpdateRecord {
    /// In order, as `ops` are since before the record was first stored.
    fn keys(&self) -> Arc<[String]> {
        self.ops.iter().map(|op| op.key.clone()).collect()
    }
}

/// One held key, at `.conf/txn-update/.locks/<base64 key>.json`, or
/// `.locks/sha256.<hex>.json` where that name would be too long.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct LockRecord {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    format: RecordFormat,
    txn_id: String,
    acquired_at_ms: u64,
}

/// A committed write that can't be made, kept for a person to resolve. Always
/// smaller than the record it comes from, so it can't be over the size limit.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct AbortedOp {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    format: RecordFormat,
    txn_id: String,
    started_at_ms: u64,
    op: UpdateOp,
}

fn record_key(txn_id: &str) -> String {
    format!("{TXN_PREFIX}/{txn_id}.json")
}

/// Base64 so an arbitrary data key (slashes and all) becomes one safe path
/// component, and so a lock can never collide with a record.
///
/// # Errors
///
/// `data_key` is empty, so it can't be a key and nothing ever locked it.
pub(crate) fn lock_key(data_key: &str) -> Result<String> {
    let name = base64_lock_name(data_key)?;
    // Many stores and file systems cap one path segment, and base64 of a long
    // key passes it well before the key itself does. Shorter keys keep the name
    // earlier versions gave their locks; base64 has no `.`, so the two forms
    // can't collide.
    if name.len() <= MAX_LOCK_NAME {
        return Ok(format!("{TXN_PREFIX}/.locks/{name}"));
    }
    let hash: String = Sha256::digest(data_key)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(format!("{TXN_PREFIX}/.locks/sha256.{hash}.json"))
}

fn base64_lock_name(data_key: &str) -> Result<String> {
    Ok(format!("{}.json", Segment::Base64.encode(data_key)?))
}

/// The lock on `data_key`. A key whose lock name is hashed is also looked for
/// under the base64 one, which earlier versions stored wherever the backend took
/// it: missing it would call a committed write of theirs finished.
///
/// # Errors
///
/// [`is_refused`] ones mean the backend can't hold that older name, so no lock
/// was ever stored under it.
async fn held_lock(backend: &dyn Backend, cipher: &Cipher, data_key: &str) -> Result<(LockRecord, Option<String>)> {
    let (lock, etag) = get_record_or_default::<LockRecord>(backend, &lock_key(data_key)?, cipher).await?;
    let older = base64_lock_name(data_key)?;
    if etag.is_some() || older.len() <= MAX_LOCK_NAME {
        return Ok((lock, etag));
    }
    get_record_or_default(backend, &format!("{TXN_PREFIX}/.locks/{older}"), cipher).await
}

/// Applies `ops` atomically, updates included.
///
/// Read the module doc before relying on this: the guarantee is atomicity
/// against other transactions, not isolation against plain writes, nor from
/// readers, who can see some of the keys written and others not yet.
///
/// Each value has the limits of [`crate::put_json`],
/// [`crate::MAX_OBJECT_BYTES`] among them. Without a native transaction the
/// batch as a whole has them too, since it is recorded in one object.
///
/// An error means the transaction didn't happen, with one exception: if the
/// write of the commit point fails and the record can't be read back, whether it
/// happened is unknown, and [`recover_stale_updates`] settles it either way.
/// If a value that an op of [`Collection::put_op`] replaces can't be archived, that is an
/// error too, and nothing was written. So is an [`UpdateOp::update`] on the key of an entry,
/// [`crate::ErrorKind::InvalidInput`], see the module doc.
/// On a [`Backend`] from outside this crate whose [`Backend::delete_cas`] always refuses it is
/// [`crate::ErrorKind::Refused`] every time, unless there is a native transaction: the locks could never be released.
/// Once it is known to be committed, a failure is reported as
/// [`UpdateState::Unfinished`], not as an error.
pub async fn run_update(backend: &dyn Backend, cipher: &Cipher, mut ops: Vec<UpdateOp>) -> Result<UpdateReport> {
    if ops.is_empty() {
        return Ok(UpdateReport::of(UpdateState::Applied));
    }
    // Before the record is stored: it would name a key that can't be locked.
    if ops.iter().any(|op| op.key.is_empty()) {
        crate::error::fail!(InvalidInput, "run_update: an op has an empty key");
    }
    // Here and not in `seal_op`, which also finishes batches already committed:
    // refusing one of those would leave it half applied for good.
    for op in &ops {
        ensure_storable(&op.key, &typed_value::plaintext(&op.value, op.packed.as_ref())?)?;
    }
    raw_keys::ensure_none_of_a_collection(backend, cipher, &ops).await?;
    for op in &ops {
        if op.expected_etag.is_none() && op.may_nest() && may_create(backend, &op.key).await? == Cas::Conflict {
            return Ok(UpdateReport::default());
        }
    }
    if let Some(atomic) = as_atomic(backend) {
        let mut batch = Vec::with_capacity(ops.len());
        for op in &ops {
            batch.push(BatchOp::Put {
                key: op.key.clone(),
                body: seal_op(cipher, op)?,
                expected_etag: op.expected_etag.clone(),
            });
        }
        // Outside the native transaction, as `put_with_index` does.
        if archive_expected(backend, cipher, &ops).await? == Cas::Conflict {
            return Ok(UpdateReport::default());
        }
        let written_at_ms = now_ms(backend).await;
        if atomic.commit_batch(batch).await? == BatchOutcome::Conflict {
            return Ok(UpdateReport::default());
        }
        let created = ops.iter().filter(|op| op.expected_etag.is_none());
        let created = created.filter_map(|op| Creation::of(op, written_at_ms)).collect();
        record_creations(backend, cipher, created).await;
        return Ok(UpdateReport::of(UpdateState::Applied));
    }

    // Deterministic order, so two overlapping transactions can't each end up
    // holding a key the other is waiting for.
    ops.sort_by(|a, b| a.key.cmp(&b.key));
    if let Some(duplicate) = first_duplicate_key(&ops) {
        crate::error::fail!(
            InvalidInput,
            "run_update: {duplicate:?} appears twice in one batch, which has no single outcome"
        );
    }

    let refusal = "run_update needs conditional deletes to release the locks of its keys, so nothing was written";
    ensure_conditional_deletes(backend, TXN_PREFIX, refusal).await?;

    let txn_id = random_txn_id()?;
    let record = UpdateRecord {
        format: RecordFormat::CURRENT,
        txn_id: txn_id.clone(),
        status: UpdateStatus::Preparing,
        started_at_ms: now_ms(backend).await,
        ops,
    };
    let key = record_key(&txn_id);
    if put_json(backend, &key, &record, None, cipher).await? == Cas::Conflict {
        bail!("transaction id collision on {txn_id} (should never happen)");
    }
    let (stored, record_etag) = get_record_or_default::<UpdateRecord>(backend, &key, cipher).await?;
    // A sweep (another clock running ahead, or this call having stalled) may
    // have claimed the record, and even deleted it, since it was written.
    // Committing over the etag it left would race its rollback, and a lock
    // taken with no record to recover it from would block its key for good.
    if record_etag.is_none() || stored.status != UpdateStatus::Preparing {
        return Ok(UpdateReport::default());
    }

    // Phase 2: locks.
    for (held, op) in record.ops.iter().enumerate() {
        let lock = LockRecord {
            format: RecordFormat::CURRENT,
            txn_id: txn_id.clone(),
            acquired_at_ms: now_ms(backend).await,
        };
        match put_json(backend, &lock_key(&op.key)?, &lock, None, cipher).await {
            Ok(Cas::Ok) => {}
            // Another transaction holds this key. Nothing is applied yet, so
            // giving up costs only the locks already taken. A stale lock is
            // deliberately not stolen here -- see the module doc.
            Ok(Cas::Conflict) => {
                abandon(backend, cipher, &record, held).await;
                return Ok(UpdateReport::default());
            }
            // The store can't hold the lock's key, so unlike after any other
            // failure there is no lock that could still land and need the record
            // to be found.
            Err(error) if is_refused(&error) => {
                abandon(backend, cipher, &record, held).await;
                return Err(error).with_context(|| {
                    format!(
                        "run_update: {:?} can't be locked, the store rejects its lock's key",
                        op.key
                    )
                });
            }
            // Turned down for another reason, credentials for one. This lock is
            // looked for too, in case an attempt before the rejected one did land;
            // if that can't be told, the record stays.
            Err(error) if is_permanent(&error) => {
                abandon(backend, cipher, &record, held + 1).await;
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    }

    // Phase 3: the etags the caller expected must still hold.
    let keys = record.keys();
    for op in &record.ops {
        if op.expected_etag.is_some() && op.entry().is_some() {
            continue; // `archive_expected` checks it
        }
        let read = read_target(backend, op);
        let read = match op.expected_etag {
            Some(_) => read.await,
            None => before_committing(Arc::clone(&keys), read).await,
        };
        let (_body, current) = match read {
            Ok(read) => read,
            // Past the commit point it would be too late to find out.
            Err(error) if is_permanent(&error) => {
                abandon(backend, cipher, &record, record.ops.len()).await;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        if current.as_deref() != op.expected_etag.as_deref() {
            abandon(backend, cipher, &record, record.ops.len()).await;
            return Ok(UpdateReport::default());
        }
    }

    match archive_expected(backend, cipher, &record.ops).await {
        Ok(Cas::Ok) => {}
        // Whatever the error, every lock is known to be held and nothing is applied.
        failed => {
            abandon(backend, cipher, &record, record.ops.len()).await;
            return failed.map(|_| UpdateReport::default());
        }
    }

    // Phase 4: the commit point.
    let committed = UpdateRecord {
        status: UpdateStatus::Committed,
        ..record.clone()
    };
    let commit = put_json(backend, &key, &committed, record_etag.as_deref(), cipher);
    match before_committing(keys, commit).await {
        Ok(Cas::Ok) => {}
        // Somebody took the place of a key since phase 3, or is about to.
        Err(error) if is_clash(&error) => {
            abandon(backend, cipher, &record, record.ops.len()).await;
            return Ok(UpdateReport::default());
        }
        // The write may have landed all the same, and then the transaction has
        // happened: an error would invite the caller to run it again.
        Err(error) => {
            let landed = get_record_or_default::<UpdateRecord>(backend, &key, cipher)
                .await
                .is_ok_and(|(stored, etag)| etag.is_some() && stored.status == UpdateStatus::Committed);
            if !landed {
                return Err(error);
            }
            warn_unfinished(&txn_id, &error);
            return Ok(UpdateReport::of(UpdateState::Unfinished));
        }
        // The only thing that moves this record's etag is a sweep flipping it
        // to `Aborting`, having decided this transaction was dead. It owns the
        // rollback from here.
        Ok(Cas::Conflict) => {
            if let Err(error) = release(backend, cipher, &txn_id, &record.ops).await {
                warn_unfinished(&txn_id, &error);
            }
            return Ok(UpdateReport::default());
        }
    }

    // Phase 5: apply, letting go of each key as it is written.
    let mut effects = Effects::default();
    let applied = apply(backend, cipher, &committed, &mut effects).await;
    record_creations(backend, cipher, effects.created).await;
    let state = match applied {
        Ok(released) => {
            finish(backend, cipher, &committed, released).await;
            UpdateState::Applied
        }
        Err(error) => {
            warn_unfinished(&txn_id, &error);
            UpdateState::Unfinished
        }
    };
    Ok(UpdateReport {
        state,
        overwrote_unlocked: effects.keys,
        kept_copies: effects.copies,
    })
}

/// Reads the key `op` writes, with a refused error if `op` creates it and the
/// store wouldn't take it.
async fn read_target(backend: &dyn Backend, op: &UpdateOp) -> Result<(Vec<u8>, Option<String>)> {
    let read = backend.get_uncached(&op.key);
    match op.expected_etag {
        Some(_) => read.await,
        None => before_creating(read).await,
    }
}

/// Whether a finished transaction left any of its locks behind.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Locks {
    Released,
    Left,
}

/// Writes every op of a record this call has just committed, and releases the lock of
/// each as soon as its write is confirmed. Held for any longer, a crash would have the sweep
/// write the key again, over whatever a plain write had put there since.
async fn apply(backend: &dyn Backend, cipher: &Cipher, record: &UpdateRecord, effects: &mut Effects) -> Result<Locks> {
    let keys = record.keys();
    let (written, mut to_release) = mpsc::unbounded_channel();
    let write = async move {
        for (index, op) in record.ops.iter().enumerate() {
            let sealed = seal_op(cipher, op)?;
            let written_at_ms = now_ms(backend).await;
            // Phase 3 verified this etag under the lock, so it normally matches.
            if backend.put_cas(&op.key, sealed, op.expected_etag.as_deref()).await? == Cas::Conflict {
                apply_if_locked(backend, cipher, record, index, &keys, effects)
                    .await
                    .map_err(Unwritten::into_error)?;
            } else if op.expected_etag.is_none() {
                effects.created.extend(Creation::of(op, written_at_ms));
            }
            // The receiver outlives this future.
            let _ = written.send(op);
        }
        anyhow::Ok(())
    };
    // At the same time as the writes, and not between them: a reader sees the batch
    // half written for as long as they take.
    let release_written = async {
        let mut locks = Locks::Released;
        while let Some(op) = to_release.recv().await {
            if let Err(error) = release(backend, cipher, &record.txn_id, std::slice::from_ref(op)).await {
                warn_unfinished(&record.txn_id, &error);
                locks = Locks::Left;
            }
        }
        locks
    };
    let (written, locks) = tokio::join!(write, release_written);
    written.map(|()| locks)
}

/// Writes the op at `index` of a committed record that may already be applied, only
/// while its lock still names the transaction. `keys` are those of its batch, in
/// order. Adds to `effects` if it replaced a value other than the one phase 3 verified,
/// of which there is a copy by then, and if it created the key.
///
/// Idempotent, which is what lets recovery run it again.
async fn apply_if_locked(
    backend: &dyn Backend,
    cipher: &Cipher,
    record: &UpdateRecord,
    index: usize,
    keys: &Arc<[String]>,
    effects: &mut Effects,
) -> Result<(), Unwritten> {
    let op = &record.ops[index];
    // Over both attempts: the first may have replaced a value and been told that it lost,
    // after an answer that didn't arrive. It is better to say so for nothing than not to.
    let mut unexpected = false;
    let mut copies = Vec::new();
    for _attempt in 0..2 {
        // Read before checking the lock, never after: another transaction can
        // only write this key once the lock is released, so if the lock is
        // still ours that write comes later than this etag and makes the
        // conditional write below fail instead of being lost.
        //
        // The etag below turns a create into a replacement, which the `files`
        // engine lets through under an alias: that would hit another key.
        let (current_sealed, current_etag) = read_target(backend, op).await?;
        let held = match held_lock(backend, cipher, &op.key).await {
            Ok((lock, etag)) => etag.is_some() && lock.txn_id == record.txn_id,
            Err(error) if is_refused(&error) => false,
            Err(error) => return Err(error.into()),
        };
        if !held {
            // Released, so this write has landed, and what the key holds now
            // is newer.
            return Ok(());
        }
        // Ciphertext equality would never match here: `Cipher::seal` issues a
        // fresh random nonce every call, so two seals of the identical
        // plaintext are never byte-equal. Compare what the bytes actually
        // decrypt to instead.
        let current = match &current_etag {
            Some(etag) => cipher.open(&op.key, &current_sealed).ok().map(|plain| (etag, plain)),
            None => None,
        };
        let already_ours = current
            .as_ref()
            .is_some_and(|(_, plain)| typed_value::is_stored(plain, &op.value, op.packed.as_ref()));
        if already_ours {
            if op.expected_etag.is_none() && !unexpected {
                // Written by a process that died before recording it. All that is known of when is
                // that it was after this.
                effects.created.extend(Creation::of(op, record.started_at_ms));
            }
            effects.add(unexpected, op, copies);
            return Ok(());
        }
        // Any other value came from a writer that doesn't take locks. The
        // transaction is committed and a half-applied result is not an
        // option, so it wins -- and says so. That writer was told that its value was
        // stored, so it has to be somewhere else before it is gone from here.
        if current_etag != op.expected_etag {
            unexpected = true;
            let copy = match &current_etag {
                Some(_) => Some(
                    replaced::keep(backend, cipher, &record.txn_id, &op.key, &current_sealed)
                        .await
                        .map_err(Unwritten::Copy)?,
                ),
                None => None,
            };
            // Before the write: a crash right after it would leave no other word of this.
            tracing::warn!(
                target: "s3db::txn_update",
                txn_id = record.txn_id,
                key = %crate::redact::key(&op.key),
                copy = copy.as_deref(),
                "overwriting what a write that ignores transaction locks left at a key of a committed transaction"
            );
            copies.extend(copy);
        }
        // Right before the write, which a snapshot goes by. One that doesn't open is in the copy.
        if let Some((etag, plain)) = &current {
            archive_found(backend, cipher, op, etag, plain).await?;
        }
        let written_at_ms = now_ms(backend).await;
        let sealed = seal_op(cipher, op)?;
        let write = finishing(
            Arc::clone(keys),
            backend.put_cas(&op.key, sealed, current_etag.as_deref()),
        );
        if write.await? == Cas::Ok {
            if current_etag.is_none() {
                effects.created.extend(Creation::of(op, written_at_ms));
            }
            effects.add(unexpected, op, copies);
            return Ok(());
        }
        // The copy stays, even if that value turns out not to have been overwritten by
        // this: a conflict can also be the answer to a write that landed.
    }
    // Lost the race twice: whoever is writing this key is doing so
    // continuously, and blindly looping would never terminate. Recovery will
    // finish the job.
    let error = anyhow::anyhow!(
        "txn_update: {} is being written continuously by something that ignores transaction locks; \
         this transaction is committed and will be completed by recover_stale_updates",
        op.key
    );
    Err(ErrorKind::Conflict.tag(error).into())
}

/// Stores the op at `index` of a committed record as an [`AbortedOp`], `cause`
/// being why it can never be written. An error means that this isn't confirmed,
/// and the record has to stay: it may hold the only copy of the value.
async fn set_aside(
    backend: &dyn Backend,
    cipher: &Cipher,
    record: &UpdateRecord,
    index: usize,
    cause: &anyhow::Error,
) -> Result<()> {
    let op = &record.ops[index];
    match held_lock(backend, cipher, &op.key).await {
        // Released by an earlier sweep, once it had set the op aside. A person
        // may have resolved it since, and shouldn't find it there again.
        Ok((lock, etag)) if etag.is_none() || lock.txn_id != record.txn_id => return Ok(()),
        Ok(_) => {}
        // The store can't hold the lock's key either, so there never was one.
        Err(error) if is_refused(&error) => {}
        Err(error) => return Err(error),
    }
    let key = format!("{ABORTED_PREFIX}/{}-{index}.json", record.txn_id);
    let aborted = Some(AbortedOp {
        format: RecordFormat::CURRENT,
        txn_id: record.txn_id.clone(),
        started_at_ms: record.started_at_ms,
        op: op.clone(),
    });
    if put_json(backend, &key, &aborted, None, cipher).await? == Cas::Conflict {
        // Left by another sweep, or by one that couldn't release the lock.
        let (stored, _) = get_record_or_default::<Option<AbortedOp>>(backend, &key, cipher).await?;
        if encode(&key, &stored)? != encode(&key, &aborted)? {
            crate::error::fail!(Corrupt, "{key} doesn't hold the write it is named after");
        }
    }
    tracing::warn!(
        target: "s3db::txn_update",
        txn_id = record.txn_id,
        key = %crate::redact::key(&op.key),
        set_aside = key,
        cause = %crate::redact::cause(cause.as_ref()),
        "set aside a committed write that can never be made, to be resolved by hand"
    );
    Ok(())
}

/// Cleans up after a fully applied record, whose locks were released as far as
/// `locks` says: marks it `Applied` and deletes it, unless one is left that only the
/// record leads to. The mark keeps a sweep from writing such a key again.
///
/// Everything is written by now, so a failure isn't the caller's: the sweep
/// finishes the cleanup.
async fn finish(backend: &dyn Backend, cipher: &Cipher, record: &UpdateRecord, locks: Locks) {
    let key = record_key(&record.txn_id);
    if let Err(error) = mark_applied(backend, cipher, &key).await {
        // Without a lock nothing is written either.
        warn_unfinished(&record.txn_id, &error);
    }
    if locks == Locks::Released {
        delete_best_effort(backend, &key).await;
    }
}

async fn mark_applied(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<()> {
    let (current, etag) = get_record_or_default::<UpdateRecord>(backend, key, cipher).await?;
    if etag.is_some() && current.status == UpdateStatus::Committed {
        let applied = UpdateRecord {
            status: UpdateStatus::Applied,
            ..current
        };
        // A conflict means a concurrent sweep or the original caller got here
        // first, with the same mark or by deleting the record.
        let _ = put_json(backend, key, &applied, etag.as_deref(), cipher).await?;
    }
    Ok(())
}

/// Gives up on a transaction that never committed, having taken the locks of
/// its first `held` ops.
async fn abandon(backend: &dyn Backend, cipher: &Cipher, record: &UpdateRecord, held: usize) {
    match release(backend, cipher, &record.txn_id, &record.ops[..held]).await {
        Ok(()) => delete_best_effort(backend, &record_key(&record.txn_id)).await,
        // The record is what lets the sweep find the lock left behind.
        Err(error) => warn_unfinished(&record.txn_id, &error),
    }
}

fn warn_unfinished(txn_id: &str, error: &anyhow::Error) {
    tracing::warn!(
        target: "s3db::txn_update",
        txn_id,
        cause = %crate::redact::cause(error.as_ref()),
        "couldn't clean up after a transaction, leaving it to recover_stale_updates"
    );
}

/// Same wire format as [`crate::payload::put_json`] -- a `Collection` reads
/// these keys back through `get_json`, so both paths must produce
/// byte-identical objects. Not deterministic across calls for the same op
/// (`Cipher::seal` issues a fresh random nonce every time), which is why
/// [`apply_if_locked`]'s "did our own earlier attempt already write this?" check
/// compares decrypted plaintext, never these bytes directly.
fn seal_op(cipher: &Cipher, op: &UpdateOp) -> Result<Vec<u8>> {
    let plain = typed_value::plaintext(&op.value, op.packed.as_ref())?;
    cipher.seal(&op.key, &plain, CompressionStrategy::None)
}

/// Releases the locks of `ops` that still name `txn_id`. Never anybody else's:
/// a lock is what tells recovery that its owner may still have writes to make,
/// so losing it would leave a committed transaction half-applied.
async fn release(backend: &dyn Backend, cipher: &Cipher, txn_id: &str, ops: &[UpdateOp]) -> Result<()> {
    for op in ops {
        // v0.6.3 stored records with an empty key, which it never locked.
        let Ok(key) = lock_key(&op.key) else { continue };
        let (lock, etag) = match get_record_or_default::<LockRecord>(backend, &key, cipher).await {
            Ok(read) => read,
            // A key the store can't hold (too long, say), so the lock was
            // turned down as well. Failing here would keep the record for good.
            Err(error) if is_refused(&error) => continue,
            Err(error) => return Err(error),
        };
        let Some(etag) = etag else { continue };
        if lock.txn_id != txn_id {
            continue;
        }
        delete_lock(backend, &key, &etag).await?;
    }
    Ok(())
}

/// Deletes the lock at `key` as it was when `etag` was read.
async fn delete_lock(backend: &dyn Backend, key: &str, etag: &str) -> Result<()> {
    // `taking_back`: a lock still on its way that lands after this is freed by its record, or by `free_orphan_lock`.
    // Waiting for it, or refusing this over one that a shutdown cut off, would only keep the key locked for longer.
    let _ = taking_back(delete_marking(backend, key, etag)).await?;
    Ok(())
}

/// Deletes the lock at `key` if it is older than `max_age_ms` and its
/// transaction has no record, so nothing else would ever release it.
async fn free_orphan_lock(backend: &dyn Backend, cipher: &Cipher, key: &str, max_age_ms: u64) -> Result<()> {
    // The lock before the record, never after: a record is written before its
    // locks and outlives them, so one missing now was not there for this lock.
    let (lock, etag) = get_record_or_default::<LockRecord>(backend, key, cipher).await?;
    let Some(etag) = etag else { return Ok(()) };
    if now_to_compare_ms(backend).await.saturating_sub(lock.acquired_at_ms) <= max_age_ms {
        return Ok(());
    }
    // An id that can't name a record has none, and must not become a key.
    if validate_segment(&lock.txn_id, "transaction id").is_ok()
        && backend.get_uncached(&record_key(&lock.txn_id)).await?.1.is_some()
    {
        return Ok(());
    }
    delete_lock(backend, key, &etag).await?;
    tracing::info!(target: "s3db::txn_update", txn_id = ?lock.txn_id, "released a lock whose transaction has no record");
    Ok(())
}

fn first_duplicate_key(sorted: &[UpdateOp]) -> Option<&str> {
    sorted
        .windows(2)
        .find(|pair| pair[0].key == pair[1].key)
        .map(|pair| pair[0].key.as_str())
}

/// Resolves transactions stuck for longer than `max_age`, and releases their
/// locks. Returns how many records this call finished, and the keys where it wrote over
/// something that a plain write had left there meanwhile, with the copies it kept.
///
/// A `Preparing` record is rolled back (nothing was applied — the commit point
/// is what phase 5 waits for). A `Committed` one is rolled *forward*: it
/// already happened, and its remaining writes are what everyone else is
/// waiting on -- but only at keys it still holds the lock of, see the module
/// doc. An `Applied` one only has its locks and record removed. Undoing a
/// `Committed` record instead would turn a committed transaction into a
/// partial one, which is the single thing the whole protocol exists to prevent.
///
/// Locks older than `max_age` whose transaction has no record are deleted too.
/// Those aren't counted, and one that can't be read or deleted is logged and
/// left for the next call.
///
/// # Errors
///
/// A record that couldn't be read or finished doesn't stop the ones after it:
/// the first failure is returned once the sweep is over, and the next call tries
/// that record again. What the call overwrote is then only in the log and in its copies,
/// under `.conf/txn-update-replaced/`. Neither does a key that a committed transaction couldn't
/// write stop its other keys: they are written and unlocked, while that one
/// keeps its lock, and its value in the record, until a later call writes it.
/// The same goes for a key whose present value has to be kept first, and can't be.
/// A value that no call could ever write is set aside instead, see the module
/// doc, and is no failure.
///
/// [`crate::ErrorKind::Corrupt`] for a record that says it is of another
/// transaction than its key does. Nothing is done with one, in any call: delete it
/// once you know where it came from.
pub async fn recover_stale_updates(
    backend: &dyn Backend,
    cipher: &Cipher,
    max_age: Duration,
) -> Result<UpdateRecoveryReport> {
    let cutoff_ms = max_age.as_millis() as u64;
    let mut report = UpdateRecoveryReport::default();
    let mut first_failure = None;

    // The lock namespace shares this prefix; those are not records.
    let locks_prefix = format!("{TXN_PREFIX}/.locks/");
    let (locks, records): (Vec<_>, Vec<_>) = list_all_keys(backend, &format!("{TXN_PREFIX}/"))
        .await?
        .into_iter()
        .partition(|key| key.starts_with(&locks_prefix));

    for key in records {
        match recover_record(backend, cipher, &key, cutoff_ms, &mut report).await {
            Ok(finished) => report.recovered += usize::from(finished),
            Err(error) => {
                warn_skipped(&key, &error);
                first_failure.get_or_insert(error.context(format!("recovering {key}")));
            }
        }
    }

    for key in locks {
        // One unreadable lock must not keep every other key blocked.
        if let Err(error) = free_orphan_lock(backend, cipher, &key, cutoff_ms).await {
            tracing::warn!(
                target: "s3db::txn_update",
                key = %crate::redact::key(&key),
                cause = %crate::redact::cause(error.as_ref()),
                "couldn't check a transaction lock, leaving it to the next sweep"
            );
        }
    }
    first_failure.map_or(Ok(report), Err)
}

/// What follows recovery releases locks and deletes a record by this id. In a bucket
/// without encryption anyone who can write to it can store one with the id of another
/// transaction, or a path such as `.locks/<name>`.
fn ensure_own_key(key: &str, record: &UpdateRecord) -> Result<()> {
    if record_key(&record.txn_id) != key {
        crate::error::fail!(Corrupt, "{key} is not the record its key says");
    }
    Ok(())
}

/// Fails for a record that [`recover_stale_updates`] would refuse, so that
/// [`crate::compat::check`] never sends anyone to run it on one.
pub(crate) fn ensure_recoverable(key: &str, plain: &[u8]) -> Result<()> {
    ensure_own_key(key, &decode_record(key, plain)?)
}

/// [`recover_stale_updates`] for one record. Returns whether it was finished, and adds
/// to `report` what it overwrote.
async fn recover_record(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    max_age_ms: u64,
    report: &mut UpdateRecoveryReport,
) -> Result<bool> {
    let (record, etag) = get_record_or_default::<UpdateRecord>(backend, key, cipher).await?;
    let Some(etag) = etag else { return Ok(false) };
    ensure_own_key(key, &record)?;
    if now_to_compare_ms(backend).await.saturating_sub(record.started_at_ms) <= max_age_ms {
        return Ok(false);
    }
    match record.status {
        UpdateStatus::Committed => {
            let mut first_owed = None;
            let mut first_unreleased = None;
            let mut effects = Effects::default();
            let keys = record.keys();
            for (index, op) in record.ops.iter().enumerate() {
                let outcome = match apply_if_locked(backend, cipher, &record, index, &keys, &mut effects).await {
                    // Committed by a version that didn't check, or a key that
                    // was deleted since. No sweep will ever get to write it,
                    // and stopping here would keep the rest from being written.
                    Err(Unwritten::Value(error)) if is_unwritable(&error) => {
                        set_aside(backend, cipher, &record, index, &error).await
                    }
                    applied => applied.map_err(Unwritten::into_error),
                };
                if let Err(error) = outcome {
                    tracing::warn!(
                        target: "s3db::txn_update",
                        txn_id = record.txn_id,
                        key = %crate::redact::key(&op.key),
                        cause = %crate::redact::cause(error.as_ref()),
                        "couldn't finish a committed write, its key stays locked until the next sweep"
                    );
                    first_owed.get_or_insert(error);
                    continue;
                }
                // At once, for the same reason as in `apply`. And if another key is still
                // owed, the next sweep goes through all of them again: without its lock
                // this one is skipped there.
                if let Err(error) = release(backend, cipher, &record.txn_id, std::slice::from_ref(op)).await {
                    warn_unfinished(&record.txn_id, &error);
                    first_unreleased.get_or_insert(error);
                }
            }
            record_creations(backend, cipher, effects.created).await;
            effects
                .keys
                .into_iter()
                .for_each(|key| report.overwrote_unlocked.push(key));
            effects
                .copies
                .into_iter()
                .for_each(|copy| report.kept_copies.push(copy));
            if let Some(error) = first_owed {
                // The record stays `Committed` for the keys still owed.
                return Err(error);
            }
            let locks = match first_unreleased {
                Some(_) => Locks::Left,
                None => Locks::Released,
            };
            finish(backend, cipher, &record, locks).await;
            if let Some(error) = first_unreleased {
                return Err(error);
            }
        }
        UpdateStatus::Preparing => {
            let aborting = UpdateRecord {
                status: UpdateStatus::Aborting,
                ..record
            };
            // Claiming the record first: past this CAS the original
            // caller's own commit is guaranteed to lose, so it can't
            // commit a transaction this sweep is dismantling.
            if put_json(backend, key, &aborting, Some(&etag), cipher).await? == Cas::Conflict {
                return Ok(false);
            }
            release(backend, cipher, &aborting.txn_id, &aborting.ops).await?;
            delete_best_effort(backend, key).await;
        }
        // Already applied, or a previous sweep claimed it and died before
        // finishing: either way only the cleanup is missing.
        UpdateStatus::Applied | UpdateStatus::Aborting => {
            release(backend, cipher, &record.txn_id, &record.ops).await?;
            delete_best_effort(backend, key).await;
        }
    }
    Ok(true)
}

#[cfg(test)]
#[path = "../tests/unit/txn_update.rs"]
#[allow(deprecated)] // exercises both engines deliberately throughout
mod tests;
