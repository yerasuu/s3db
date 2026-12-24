//! [`reencrypt`]: what makes a retired key one that nothing needs any more.

use super::rewrites::{Rewrites, tombstone_of};
use super::{ENCRYPTION_CONFIG_KEY, KeyRing, stored, stream_start};
use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::clock::now_ms;
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS, PurgeState, Tombstone, UPDATE_BASE_BACKOFF};
use crate::lsm::LeaseRecord;
use crate::migrate;
use crate::record_format::{decode_readable, ensure_known};
use crate::txn::{ABORTED_PREFIX, AbortedAttempt, aborted_key, sealed_hash};
use anyhow::Result;
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

/// Where [`crate::txn`] and [`crate::txn_update`] keep their records and locks.
/// Not what the latter sets aside: nothing recognises that by its exact bytes,
/// so it is rewritten like any other object.
const TXN_PREFIXES: [&str; 2] = [".conf/txn/", ".conf/txn-update/"];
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
    /// its etag. Run [`crate::gc::sweep`] on its collection.
    PendingDelete,
    /// An LSM writer lease in use. Its holder writes it again when it renews
    /// it, under the active key if it has the current [`KeyRing`].
    HeldLease,
    /// Larger than the `max_object_bytes` given, and not known to be under the
    /// active key already.
    TooLarge,
    /// Other writers kept changing it.
    Contended,
}

/// What one [`reencrypt`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReencryptReport {
    /// Objects looked at, those already under the active key included.
    pub checked: u64,
    /// Objects written again under the active key.
    pub rewritten: u64,
    /// Objects left for another run, with what has to happen first.
    pub skipped: Vec<(String, SkipReason)>,
    /// Objects no key in the ring opens: damaged, never sealed by this crate,
    /// or sealed with an AAD other than their own key. Left as they are.
    pub unreadable: Vec<String>,
}

impl ReencryptReport {
    /// `true` when every object in the bucket is under the active key.
    pub fn is_complete(&self) -> bool {
        self.skipped.is_empty() && self.unreadable.is_empty()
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
/// **Resumable by running it again.** Nothing is recorded: an object already
/// under the active key is only read. An error means that the run stopped
/// there, and what it had rewritten stays rewritten.
///
/// A delete that isn't confirmed while this runs is still owed afterwards, also
/// if its entry was rewritten and even if this is killed: the next
/// [`crate::gc::sweep`] finishes it. The sweeping process has to have the current
/// ring, or the delete stays pending. An entry that migrations rewrote while its
/// delete was pending is left for after that sweep.
///
/// Three cases aren't covered, and in them the entry may stay, to be deleted
/// again: a delete that dies right after recording itself for a version from
/// before both a migration and this, an entry that a run of v0.7.1 or older
/// rewrote before it was killed, and a sweep by one of those releases after a run
/// was.
///
/// **How a rewritten entry is recognised.** Its nonce isn't random: it is
/// HMAC-SHA256, under a key derived from the active one, of the etag it had, its
/// key in the bucket, the header and the contents (see
/// [`Cipher::reseal_version`]). A pending delete names that etag, so the sweep
/// computes the nonce again and compares. The same value stored by anybody else
/// has a random nonce and stays. The layout is the usual one.
///
/// What this reveals: whoever holds the active key, and so can read the entry
/// anyway, can also tell that it was rewritten by this and confirm a guess at the
/// etag it had. To anyone else the nonce is as good as random. Two runs that
/// rewrite the same version produce the same bytes. Streams and SSTables, which
/// no delete is ever pending for, get random nonces.
///
/// An object over `max_object_bytes` is skipped, since each is held in memory
/// about three times over while it is rewritten.
///
/// **What isn't in the bucket isn't covered**: the rows in the local log of an
/// [`crate::lsm::Table`], and writes waiting in a spool. Flush every table and
/// let the spools drain before forgetting a key.
pub async fn reencrypt(backend: &dyn Backend, ring: &KeyRing, max_object_bytes: u64) -> Result<ReencryptReport> {
    let cipher = ring.cipher()?;
    let objects = backend.list_prefix("").await?;
    let mut rewrites = Rewrites::default();
    let keys = objects.iter().map(|(key, _size)| key.as_str());
    let held = Held::find(backend, &cipher, keys, &mut rewrites).await?;
    let report = reencrypt_all(backend, ring, &cipher, &held, objects, max_object_bytes, &mut rewrites).await;
    // Those entries can be told by their nonces too, but a sweep of v0.7.1 or
    // older doesn't look at them. After an error as well, because the next run
    // finds them already rewritten.
    let kept = rewrites.keep_deletes_owed(backend, &cipher).await;
    let report = report?;
    kept?;
    Ok(report)
}

async fn reencrypt_all(
    backend: &dyn Backend,
    ring: &KeyRing,
    cipher: &Cipher,
    held: &Held,
    objects: Vec<(String, u64)>,
    max_object_bytes: u64,
    rewrites: &mut Rewrites,
) -> Result<ReencryptReport> {
    let mut report = ReencryptReport::default();
    for (key, size) in objects {
        if key == ENCRYPTION_CONFIG_KEY {
            continue; // unencrypted by design
        }
        // A cached copy could be older than what another process wrote.
        backend.evict(&key);
        if size > Cipher::STREAM_START_LEN as u64
            && let Some(start) = stream_start(backend, &key).await
            && ring.active_only().opens_stream_start(&key, &start).await
        {
            report.checked += 1;
            continue;
        }
        if size > max_object_bytes {
            report.checked += 1;
            report.skipped.push((key, SkipReason::TooLarge));
            continue;
        }
        let Some(outcome) = reencrypt_one(backend, ring.active_only(), cipher, held, &key, rewrites).await? else {
            continue; // vanished since it was listed
        };
        report.checked += 1;
        match outcome {
            Outcome::Current => {}
            Outcome::Rewritten => report.rewritten += 1,
            Outcome::Unreadable => report.unreadable.push(key),
            Outcome::Skipped(reason) => report.skipped.push((key, reason)),
        }
    }
    Ok(report)
}

enum Outcome {
    Current,
    Rewritten,
    Unreadable,
    Skipped(SkipReason),
}

async fn reencrypt_one(
    backend: &dyn Backend,
    active: &Cipher,
    cipher: &Cipher,
    held: &Held,
    key: &str,
    rewrites: &mut Rewrites,
) -> Result<Option<Outcome>> {
    for attempt in 0..MAX_UPDATE_ATTEMPTS {
        let (sealed, Some(etag)) = backend.get(key).await? else {
            return Ok(None);
        };
        if stored::opens(active, key, &sealed).await {
            return Ok(Some(Outcome::Current));
        }
        if !stored::opens(cipher, key, &sealed).await {
            return Ok(Some(Outcome::Unreadable));
        }
        if let Some(reason) = held.reason(cipher, key, &sealed, &etag) {
            return Ok(Some(Outcome::Skipped(reason)));
        }
        let resealed = stored::reseal(cipher, key, &sealed, &etag).await?;
        rewrites.add(key, etag.clone(), &resealed);
        if backend.put_cas(key, resealed, Some(&etag)).await? == Cas::Ok {
            return Ok(Some(Outcome::Rewritten));
        }
        backend.evict(key);
        tokio::time::sleep(crate::resilience::full_jitter_backoff(UPDATE_BASE_BACKOFF, attempt)).await;
    }
    Ok(Some(Outcome::Skipped(SkipReason::Contended)))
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
    pending_deletes: Vec<PendingDelete>,
    /// Digests of what migrations made of the versions those are for. The sweep
    /// knows them by these, also when several rewrote one.
    migrated: HashSet<String>,
}

struct PendingDelete {
    collection: String,
    name: String,
    etag: String,
}

/// The one thing the records of both kinds of transaction have in common that
/// matters here.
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
        keys: impl Iterator<Item = &str>,
        rewrites: &mut Rewrites,
    ) -> Result<Self> {
        let mut held = Held::default();
        let mut deletes = HashMap::<&str, Vec<(String, String)>>::new();
        for key in keys {
            let tombstone_of = tombstone_of(key);
            let is_txn = TXN_PREFIXES.iter().any(|prefix| key.starts_with(prefix));
            let mut is_aborted = key.starts_with(ABORTED_PREFIX);
            if tombstone_of.is_none() && !is_txn && !is_aborted {
                continue;
            }
            backend.evict(key);
            let (mut sealed, mut etag) = backend.get(key).await?;
            let mut key = Cow::Borrowed(key);
            // A sweep may have replaced the record since it was listed.
            if etag.is_none()
                && let Some(replacement) = aborted_key(&key)
            {
                (sealed, etag) = backend.get_uncached(&replacement).await?;
                key = Cow::Owned(replacement);
                is_aborted = true;
            }
            // One that doesn't open is reported later, with everything else
            // that doesn't.
            let (Some(_), Ok(plain)) = (etag, cipher.open(&key, &sealed)) else {
                continue;
            };
            if let Some((collection, name)) = tombstone_of {
                let Some(tombstone) = decode_readable::<Tombstone>(&key, &plain)? else {
                    continue;
                };
                if tombstone.purge_state == PurgeState::Pending
                    && let Some(etag) = &tombstone.restore_etag
                {
                    deletes
                        .entry(collection)
                        .or_default()
                        .push((name.to_string(), etag.clone()));
                    held.pending_deletes.push(PendingDelete {
                        collection: format!("{collection}/"),
                        name: name.to_string(),
                        etag: etag.clone(),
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
        for (collection, deletes) in deletes {
            let collection = Collection::new_owned(collection.to_string());
            let made = migrate::rewrites::all_made_of(backend, cipher, &collection, &deletes).await?;
            held.migrated.extend(made);
        }
        Ok(held)
    }

    fn reason(&self, cipher: &Cipher, key: &str, sealed: &[u8], etag: &str) -> Option<SkipReason> {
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
        // A tombstone doesn't say its entry's key: that takes the collection's
        // suffix and hash prefix, which aren't stored. Its etag settles it, or
        // that of the version it was before an earlier run rewrote it for a key
        // since retired too: once more, and nothing would lead back to that.
        if self.pending_deletes.iter().any(|pending| {
            key.strip_prefix(&pending.collection)
                .is_some_and(|rest| rest.contains(&pending.name))
                && (pending.etag == etag || cipher.is_reseal_of_version(key, sealed, &pending.etag).unwrap_or(false))
        }) {
            return Some(SkipReason::PendingDelete);
        }
        if !self.migrated.is_empty() && self.migrated.contains(&migrate::digest(sealed)) {
            return Some(SkipReason::PendingDelete);
        }
        // Its holder takes a lease that changed for one it lost. One of a later
        // format counts as held: nothing here can tell that it isn't.
        let lease_in_use = key.ends_with(WRITER_LEASE_NAME)
            && cipher.open(key, sealed).is_ok_and(|plain| {
                decode_readable::<LeaseRecord>(key, &plain)
                    .map_or(true, |lease| lease.is_some_and(|lease| !lease.is_expired(now_ms())))
            });
        lease_in_use.then_some(SkipReason::HeldLease)
    }
}
